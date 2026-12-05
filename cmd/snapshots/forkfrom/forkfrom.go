// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

// Package forkfrom implements the `erigon snapshots fork-from` CLI
// subcommand. It produces the EL-side artefacts for a shadow-fork: a
// derived chain.Config + a copy of the parent's pre-cut snapshot
// files in a fresh datadir.
//
// The CL-side artefacts (config.yaml + genesis.ssz + validator-set
// mnemonic) come from Phase 2c-CL — fork-from emits EL-only today; a
// fork created with this command requires Phase 2c-CL's CL artefacts
// before it can actually advance past the cut block (post-merge update
// processing is driven by the CL via Engine API).
package forkfrom

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams/forkexport"
	"github.com/erigontech/erigon/common/log/v3"
	dl "github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// CLI flags. Each flag is one input the operator must supply (or an
// optional override). Required flags are marked Required: true so
// urfave/cli errors at parse time rather than at execution.

var ParentRPCFlag = cli.StringFlag{
	Name:  "parent-rpc",
	Usage: "JSON-RPC endpoint of the parent chain (live-capture mode). Mutually exclusive with --parent-cut-file.",
}

var ParentCutFileFlag = cli.StringFlag{
	Name:  "parent-cut-file",
	Usage: "Path to a previously-captured parent-cut.json (frozen-file mode). Mutually exclusive with --parent-rpc.",
}

var ParentChainFlag = cli.StringFlag{
	Name:  "parent-chain",
	Usage: `Parent chain name (e.g. "mainnet", "sepolia"). Required in live-capture mode; ignored in frozen-file mode.`,
}

var ParentDatadirFlag = cli.StringFlag{
	Name:     "parent-datadir",
	Usage:    "Path to the parent's datadir. fork-from reads chain.json + the snap dir from here.",
	Required: true,
}

var CutBlockFlag = cli.Uint64Flag{
	Name:  "cut-block",
	Usage: "EL block number at which the fork diverges. 0 means 'latest' (live mode only). Required in live mode.",
}

var NewChainNameFlag = cli.StringFlag{
	Name:     "new-chain-name",
	Usage:    `Fork's human-readable name (e.g. "mainnet-fork-23760000"). Becomes the derived chain.Config.ChainName.`,
	Required: true,
}

var NewDatadirFlag = cli.StringFlag{
	Name:     "new-datadir",
	Usage:    "Path to the fork's fresh datadir. fork-from refuses to clobber a non-empty existing dir.",
	Required: true,
}

var ParentManifestHashFlag = cli.StringFlag{
	Name:  "parent-manifest-hash",
	Usage: "Hex (40-char) info-hash of the parent's V2 manifest at cut time. Optional override; otherwise empty in the parent-cut.json.",
}

var ParentManifestNameFlag = cli.StringFlag{
	Name:  "parent-manifest-name",
	Usage: "On-disk name of the parent's V2 manifest at cut time (e.g. chain.v2.<enr-fp>.<seq>.toml). Optional.",
}

var SaveParentCutFlag = cli.StringFlag{
	Name:  "save-parent-cut",
	Usage: "Write the captured parent-cut.json to this path. Useful for replayable / shareable cuts.",
}

var DryRunFlag = cli.BoolFlag{
	Name:  "dry-run",
	Usage: "Print the file-copy plan + classifications; do NOT write the fork datadir.",
}

var ForkNetworkIDFlag = cli.Uint64Flag{
	Name:  "fork-network-id",
	Usage: "Fork's p2p network identity (distinct from ChainID, which stays = parent for EL replay protection). Zero uses ChainID (default; may collide with parent). Recommended: pick a value not in use by any known network — the fork's discv5 becomes separable from the parent's.",
}

var CLValidatorsFlag = cli.IntFlag{
	Name: "cl-validators",
	Usage: "Number of genesis validators to give the fork its own consensus layer. Zero (default) makes the fork " +
		"inherit the parent's CL genesis, which leaves it on the parent's gossip topics with no validator of its " +
		"own, so it cannot advance past the cut block. A non-zero count builds the fork a beacon genesis of its " +
		"own, which is what separates it into a chain that can produce blocks.",
}

var CLValidatorSeedFlag = cli.StringFlag{
	Name: "cl-validator-seed",
	Usage: "Seed the fork's genesis validator keys derive from. Recorded in the fork's chain.json because every " +
		"node joining the fork has to derive the identical beacon genesis from it. Empty uses the fork's chain name.",
}

var ForkRootFlag = cli.StringFlag{
	Name: "fork-root",
	Usage: "The fork's own root identity, did:scid:vh:1:<scid>, as fork-root.sh prints it. Recorded as forkRoot in the " +
		"fork's chain spec: a fork's closed swarm admits only peers this root granted /swarm/join, so membership of " +
		"the parent is not membership of the fork.",
}

var ValidParentTrustRootsFlag = cli.StringFlag{
	Name: "valid-parent-trust-roots",
	Usage: "Comma-separated list of parent-chain trust roots the fork is willing to accept the pre-cut state from. " +
		`Each entry is a root identity, did:scid:vh:1:<scid>, or "dev" for the shared development root. Captured into the derived chain.Config's ` +
		"ValidParentTrustRoots field (operator-facing audit record) and into the fork's V2 [parent] section. " +
		"The fork's authority UCAN separately embeds the SPECIFIC trust root used at fork-from time as a " +
		"forked-from capability (cryptographic enforcement). Optional; empty omits the field — fork-followers " +
		"fall back to their own --accept-parent-trust-roots config.",
}

// Command is the urfave/cli registration. Wire into cmd/snapshots/main.go's
// app.Commands.
var Command = cli.Command{
	Name:  "fork-from",
	Usage: "Create the EL-side artefacts for a shadow-fork (derived chain.Config + pre-cut snapshot copy into a fresh datadir)",
	Description: `
fork-from produces the EL artefacts needed for a shadow-fork:

  1. Capture the parent's cut point — either live via --parent-rpc OR
     from a previously-captured frozen file via --parent-cut-file.
  2. Derive the fork's chain.Config from the parent's chain.json: keeps
     parent's ChainID (replay protection), preserves activated forks
     through the cut, drops future activations, populates the fork-
     lineage fields (Parent, CutBlock, ParentManifestHash).
  3. Plan the pre-cut file copy from --parent-datadir's snap dir.
     Files entirely before the cut are copied; files that straddle the
     cut are excluded (the fork retires them fresh); post-cut files
     are skipped.
  4. Write the new datadir at --new-datadir: chain.json + copied snap
     files. Refuses to clobber a non-empty existing dir.

CL-side artefacts (config.yaml, genesis.ssz, validator-set mnemonic)
are out of scope for this command; a fork created here cannot advance
past the cut block until paired with the CL setup (Phase 2c-CL).
`,
	Flags: []cli.Flag{
		&ParentRPCFlag,
		&ParentCutFileFlag,
		&ParentChainFlag,
		&ParentDatadirFlag,
		&CutBlockFlag,
		&NewChainNameFlag,
		&NewDatadirFlag,
		&ParentManifestHashFlag,
		&ParentManifestNameFlag,
		&SaveParentCutFlag,
		&DryRunFlag,
		&ValidParentTrustRootsFlag,
		&ForkRootFlag,
		&ForkNetworkIDFlag,
		&CLValidatorsFlag,
		&CLValidatorSeedFlag,
	},
	Action: action,
}

func action(cmdCtx context.Context, ctx *cli.Command) error {
	logger := log.New("cmd", "fork-from")

	rpcURL := ctx.String(ParentRPCFlag.Name)
	cutFile := ctx.String(ParentCutFileFlag.Name)
	if (rpcURL == "") == (cutFile == "") {
		return fmt.Errorf("exactly one of --%s or --%s is required", ParentRPCFlag.Name, ParentCutFileFlag.Name)
	}

	// Resolve the cut point — capture-live or load-frozen.
	var cut *dl.ParentCut
	var err error
	if rpcURL != "" {
		parentChain := ctx.String(ParentChainFlag.Name)
		if parentChain == "" {
			return fmt.Errorf("--%s is required in live-capture mode", ParentChainFlag.Name)
		}
		cutBlock := ctx.Uint64(CutBlockFlag.Name)
		cut, err = dl.CaptureParentCut(
			cmdCtx, rpcURL, parentChain, cutBlock,
			ctx.String(ParentManifestNameFlag.Name),
			ctx.String(ParentManifestHashFlag.Name),
			logger,
		)
		if err != nil {
			return fmt.Errorf("capture parent cut: %w", err)
		}
		if savePath := ctx.String(SaveParentCutFlag.Name); savePath != "" {
			if err := dl.SaveParentCut(savePath, cut); err != nil {
				return fmt.Errorf("save parent-cut to %s: %w", savePath, err)
			}
			logger.Info("[fork-from] captured parent-cut saved", "path", savePath)
		}
	} else {
		cut, err = dl.LoadParentCut(cutFile)
		if err != nil {
			return fmt.Errorf("load parent-cut from %s: %w", cutFile, err)
		}
	}
	logger.Info("[fork-from] parent cut",
		"chain", cut.ParentChain,
		"chain_id", cut.ParentChainID,
		"cut_block", cut.CutBlock,
		"cut_block_hash", cut.CutBlockHash.Hex(),
		"cut_block_timestamp", cut.CutBlockTimestamp,
		"source", string(cut.Source))

	// Load the parent's chain.Config. Prefer the parent datadir's
	// chain.json (operator-supplied override) — falls back to the
	// built-in chainspec registry when the datadir has none.
	parentDatadir := ctx.String(ParentDatadirFlag.Name)
	parentConfigPath := parentDatadir + "/chain.json"
	var parentConfig *chain.Config
	if _, statErr := os.Stat(parentConfigPath); statErr == nil {
		parentConfig, err = loadChainConfig(parentConfigPath)
		if err != nil {
			return fmt.Errorf("load parent chain.json: %w", err)
		}
	} else if os.IsNotExist(statErr) {
		spec, specErr := chainspec.ChainSpecByName(cut.ParentChain)
		if specErr != nil {
			return fmt.Errorf("parent chain.json absent and parent chain %q not in registry: %w", cut.ParentChain, specErr)
		}
		parentConfig = spec.Config
		logger.Info("[fork-from] parent chain.json absent — using built-in chainspec entry", "chain", cut.ParentChain)
	} else {
		return fmt.Errorf("stat parent chain.json: %w", statErr)
	}

	// Derive the fork's chain.Config.
	forkName := ctx.String(NewChainNameFlag.Name)
	derived, err := dl.DeriveForkChainConfig(parentConfig, cut, forkName)
	if err != nil {
		return fmt.Errorf("derive fork chain.Config: %w", err)
	}

	// Operator-pinned parent-trust-root accept-set: captured into the
	// derived chain.Config (operator-facing audit record). Empty input
	// leaves the field nil — fork-followers fall back to their own
	// accept-set config. The cryptographic enforcement (forked-from
	// capability embed in the fork authority UCAN) happens at UCAN
	// mint time downstream, against ONE of these roots.
	if netID := ctx.Uint64(ForkNetworkIDFlag.Name); netID != 0 {
		derived.NetworkID = netID
	}
	if n := ctx.Int(CLValidatorsFlag.Name); n != 0 {
		if n < 0 {
			return fmt.Errorf("--%s must not be negative", CLValidatorsFlag.Name)
		}
		derived.CLValidatorCount = n
		derived.CLValidatorSeed = ctx.String(CLValidatorSeedFlag.Name)
	}
	trustRootsFlag := ctx.String(ValidParentTrustRootsFlag.Name)
	if trustRootsFlag != "" {
		roots, err := parseValidParentTrustRoots(trustRootsFlag)
		if err != nil {
			return fmt.Errorf("parse --%s: %w", ValidParentTrustRootsFlag.Name, err)
		}
		derived.ValidParentTrustRoots = roots
	}

	if forkRootFlag := ctx.String(ForkRootFlag.Name); forkRootFlag != "" {
		root, err := parseForkRoot(forkRootFlag)
		if err != nil {
			return fmt.Errorf("parse --%s: %w", ForkRootFlag.Name, err)
		}
		derived.ForkRoot = root
	}

	logger.Info("[fork-from] derived fork chain.Config",
		"chain_name", derived.ChainName,
		"chain_id", derived.ChainID,
		"parent", derived.Parent,
		"cut_block", derived.CutBlock,
		"parent_manifest_hash", hex.EncodeToString(derived.ParentManifestHash[:]),
		"valid_parent_trust_roots", len(derived.ValidParentTrustRoots))

	// Plan the pre-cut file copy. v1: no step→block map yet — state
	// files default to "straddle" if their step boundary isn't
	// explicitly mapped. Operators get a visible list of straddles
	// to make this less surprising.
	parentSnapDir := parentDatadir + "/snapshots"
	plan, err := dl.BuildCopyPlan(parentSnapDir, cut.CutBlock, dl.StepToBlock{})
	if err != nil {
		return fmt.Errorf("build copy plan: %w", err)
	}
	logger.Info("[fork-from] copy plan",
		"copy", len(plan.Copy),
		"straddle", len(plan.Straddle),
		"post_cut", len(plan.PostCut),
		"errors", len(plan.Errors))
	for _, e := range plan.Straddle {
		logger.Info("[fork-from] file straddles cut (fork retires fresh)", "name", e.RelPath, "reason", e.Reason)
	}
	for _, errStr := range plan.Errors {
		logger.Warn("[fork-from] classification error", "err", errStr)
	}

	if ctx.Bool(DryRunFlag.Name) {
		logger.Info("[fork-from] dry-run: not writing fork datadir")
		return nil
	}

	// Write the fork datadir.
	newDatadir := ctx.String(NewDatadirFlag.Name)
	forkSnapDir := newDatadir + "/snapshots"
	files, bytes, err := dl.WriteForkDatadir(dl.WriteForkDatadirOpts{
		ParentSnapDir:   parentSnapDir,
		ForkSnapDir:     forkSnapDir,
		ForkChainConfig: derived,
		Plan:            plan,
	})
	if err != nil {
		return fmt.Errorf("write fork datadir: %w", err)
	}
	logger.Info("[fork-from] fork datadir written",
		"datadir", newDatadir,
		"files_copied", files,
		"bytes_copied", bytes)

	genesisItems, genesisPinned, err := snapcfg.LoadPinnedGenesis(forkSnapDir)
	if err != nil {
		return fmt.Errorf("read pinned canonical genesis v0: %w", err)
	}
	if !genesisPinned {
		return fmt.Errorf("no copied file carries a parent metainfo, so the fork has no canonical genesis v0; "+
			"let the parent finish publishing %s, or pin one with `erigon snapshots genesis --location`", parentSnapDir)
	}
	logger.Info("[fork-from] pinned canonical genesis v0",
		"entries", len(genesisItems), "of_copied", len(plan.Copy))

	// Same writer as the in-process debug_setFork post-swap hook, so a datadir
	// prepared by either entry point boots identically.
	anchor := forkexport.ForkCutAnchor{Hash: cut.CutBlockHash, Time: cut.CutBlockTimestamp}
	clConfigPath, genesisPath, err := forkexport.WriteForkCLArtefacts(newDatadir, derived, anchor, logger)
	if err != nil {
		logger.Warn("[fork-from] emit CL artefacts skipped", "err", err)
	} else {
		logger.Info("[fork-from] CL artefacts written",
			"cl_config", clConfigPath, "genesis", genesisPath, "validators", derived.CLValidatorCount)
	}

	if derived.CLValidatorCount == 0 {
		logger.Info("[fork-from] complete; the fork inherits the parent's CL genesis and so stays at the cut — " +
			"pass --cl-validators to give it a consensus layer of its own")
	} else {
		logger.Info("[fork-from] complete; the fork runs its own consensus layer", "validators", derived.CLValidatorCount)
	}
	return nil
}

// parseValidParentTrustRoots parses the --valid-parent-trust-roots
// flag value: a comma-separated list of root identities, as
// --snapshot.trust-roots takes them, so a parent rotating its keys leaves
// the fork's record intact.
//
// Empty input is a programming error in the caller (the caller
// short-circuits when the flag is empty); this function returns an
// error for safety.
func parseValidParentTrustRoots(s string) ([]string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, fmt.Errorf("empty input")
	}
	roots, err := snapshotauth.ParseTrustRoots(s)
	if err != nil {
		return nil, err
	}
	if len(roots) == 0 {
		return nil, fmt.Errorf("no entries parsed from %q", s)
	}
	out := make([]string, len(roots))
	for i, r := range roots {
		out[i] = scid.DIDPrefix + r.SCID
	}
	return out, nil
}

// parseForkRoot parses the --fork-root flag value: one root identity, which
// must not be the development root.
func parseForkRoot(s string) (string, error) {
	roots, err := parseValidParentTrustRoots(s)
	if err != nil {
		return "", err
	}
	if len(roots) != 1 {
		return "", fmt.Errorf("a fork has one root, got %d", len(roots))
	}
	dev, err := snapshotauth.DevRoot()
	if err != nil {
		return "", err
	}
	if roots[0] == scid.DIDPrefix+dev.SCID {
		return "", errors.New("the development root's signing key is published, so it cannot keep a fork private")
	}
	return roots[0], nil
}

// loadChainConfig reads a chain.json file and unmarshals into chain.Config.
func loadChainConfig(path string) (*chain.Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()
	bytes, err := io.ReadAll(f)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var cfg chain.Config
	if err := unmarshalJSONStrict(bytes, &cfg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if cfg.ChainName == "" {
		return nil, fmt.Errorf("%s: chainName field is empty — not a valid chain.json", path)
	}
	if cfg.ChainID == nil || cfg.ChainID.Sign() == 0 {
		return nil, fmt.Errorf("%s: chainId field is missing or zero", path)
	}
	return &cfg, nil
}

// unmarshalJSONStrict is a thin wrapper that decodes with
// json.Decoder + DisallowUnknownFields for early errors on
// malformed configs.
func unmarshalJSONStrict(data []byte, v any) error {
	dec := newStrictDecoder(data)
	if err := dec.Decode(v); err != nil {
		return err
	}
	return nil
}
