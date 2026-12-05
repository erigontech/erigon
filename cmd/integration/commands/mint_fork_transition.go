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

package commands

import (
	"context"
	"encoding/base64"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/debug"
)

var (
	mintTransitionKeyFile     string
	mintTransitionSeedFile    string
	mintTransitionLogFile     string
	mintTransitionTargetChain string
	mintTransitionValidity    time.Duration
	mintTransitionOutFile     string
)

func init() {
	mintForkTransitionCmd.Flags().StringVar(&mintTransitionKeyFile, "trust-root-key", "", "path to a hex-encoded secp256k1 private key configured as one of the target node's --snapshot.trust-roots; issues under the frozen identity that key amounts to")
	mintForkTransitionCmd.Flags().StringVar(&mintTransitionSeedFile, "root-seed", "", "path to the root's authority seed, as written by mint_snapshot_root (alternative to --trust-root-key)")
	mintForkTransitionCmd.Flags().StringVar(&mintTransitionLogFile, "root-log", "", "path to the root identity's log")
	mintForkTransitionCmd.Flags().StringVar(&mintTransitionTargetChain, "chain", "", "target fork chain name (must exactly match the debug_setFork target)")
	mintForkTransitionCmd.Flags().DurationVar(&mintTransitionValidity, "validity", snapshotauth.ForkTransitionValidity, "how long the UCAN remains valid")
	mintForkTransitionCmd.Flags().StringVar(&mintTransitionOutFile, "out", "", "write the base64 UCAN to this file (default: stdout)")
	must(mintForkTransitionCmd.MarkFlagRequired("chain"))
	rootCmd.AddCommand(mintForkTransitionCmd)
}

var mintForkTransitionCmd = &cobra.Command{
	Use:   "mint_fork_transition",
	Short: "Mint a fork-transition UCAN authorising a debug_setFork call",
	Long: `Produces a base64-encoded proof bundle conferring
/fork/transition/<chain>, issued by the root whose log is given and
travelling with that log. Feed the result to 'integration set_fork
--authority-ucan-file' (or --authority-ucan) to authorise a
debug_setFork transition.

The target node accepts it iff the bundle reaches one of its
--snapshot.trust-roots. Because the root's log travels with the grant,
the root can stay cold and the node needs only its anchor.`,
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := debug.SetupCobra(cmd, "integration")

		rootLog, signer, err := transitionIssuer(cmd.Context())
		if err != nil {
			return fmt.Errorf("resolve issuing root: %w", err)
		}
		now := time.Now()
		enc, err := snapshotauth.MintForkTransition(cmd.Context(), rootLog, signer,
			mintTransitionTargetChain, now.Add(mintTransitionValidity))
		if err != nil {
			return fmt.Errorf("mint fork transition chain=%v: %w", mintTransitionTargetChain, err)
		}
		b64 := base64.StdEncoding.EncodeToString(enc)

		if mintTransitionOutFile == "" {
			fmt.Println(b64)
			return nil
		}
		if err := os.WriteFile(mintTransitionOutFile, []byte(b64+"\n"), 0o600); err != nil {
			return fmt.Errorf("write UCAN file path=%v: %w", mintTransitionOutFile, err)
		}
		logger.Info("[mint_fork_transition] wrote bundle",
			"chain", mintTransitionTargetChain,
			"valid_until", now.Add(mintTransitionValidity).Format(time.RFC3339),
			"path", mintTransitionOutFile,
		)

		return nil
	},
}

// transitionIssuer resolves which identity is issuing: a bare key, meaning
// the frozen identity it amounts to, or a seed and the log it derives the
// authority for.
func transitionIssuer(ctx context.Context) ([]map[string]any, scid.Signer, error) {
	switch {
	case mintTransitionKeyFile != "" && mintTransitionSeedFile != "":
		return nil, nil, fmt.Errorf("pass --trust-root-key or --root-seed, not both")
	case mintTransitionKeyFile != "":
		key, err := crypto.LoadECDSA(mintTransitionKeyFile)
		if err != nil {
			return nil, nil, fmt.Errorf("load trust-root key %s: %w", mintTransitionKeyFile, err)
		}
		return snapshotauth.FrozenRoot(crypto.FromECDSA(key))
	case mintTransitionSeedFile != "":
		if mintTransitionLogFile == "" {
			return nil, nil, fmt.Errorf("--root-seed needs --root-log")
		}
		// Never LoadOrCreate: a mistyped path would mint a fresh seed that
		// speaks for nothing and report only that it cannot sign.
		if _, err := os.Stat(mintTransitionSeedFile); err != nil {
			return nil, nil, fmt.Errorf("no root seed at %s; mint_snapshot_root writes one", mintTransitionSeedFile)
		}
		seed, err := snapshotauth.AuthoritySeedStore{Path: mintTransitionSeedFile}.LoadOrCreate()
		if err != nil {
			return nil, nil, err
		}
		rawLog, err := os.ReadFile(mintTransitionLogFile)
		if err != nil {
			return nil, nil, fmt.Errorf("read root log %s: %w", mintTransitionLogFile, err)
		}
		rootLog, err := scid.ParseLog(rawLog)
		if err != nil {
			return nil, nil, fmt.Errorf("parse root log %s: %w", mintTransitionLogFile, err)
		}
		state, err := scid.VerifyLog(rootLog)
		if err != nil {
			return nil, nil, fmt.Errorf("verify root log %s: %w", mintTransitionLogFile, err)
		}
		signer, err := snapshotauth.AuthoritySignerFor(ctx, scid.SeedKeyring{Seed: seed},
			state, len(rootLog), time.Now())
		if err != nil {
			return nil, nil, err
		}
		if signer == nil {
			return nil, nil, fmt.Errorf("this seed does not derive the key %s names as its authority", state.SCID)
		}
		return rootLog, signer, nil
	default:
		return nil, nil, fmt.Errorf("one of --trust-root-key or --root-seed is required")
	}
}
