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

package forkexport

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

// TestForkCLConfigFilename_Convention pins the fork-name-scoped
// filename convention. Callers rely on both branches (fork chain vs
// legacy fallback) — a change here breaks datadir discovery at boot.
func TestForkCLConfigFilename_Convention(t *testing.T) {
	require.Equal(t, "cl-config.hoodi-fork-42.yaml", ForkCLConfigFilename("hoodi-fork-42"))
	require.Equal(t, "cl-config.yaml", ForkCLConfigFilename(""))
}

// TestWriteForkCLConfig_TwoEntryPointsMatch asserts that the two
// callers of WriteForkCLConfig (`snapshots fork-from` in cmd/, and
// Ethereum.applyForkWriteCLArtefacts in node/eth/backend.go) produce
// BYTE-IDENTICAL output for the same (parentChain, forkChainName)
// pair. Since they now share the single WriteForkCLConfig
// implementation, "two entry points" is modelled as two invocations
// into separate datadirs — any drift here means the shared writer
// itself started producing non-deterministic output, which would
// silently divide fork datadirs into "produced by CLI" vs
// "produced by RPC" flavours.
func TestWriteForkCLConfig_TwoEntryPointsMatch(t *testing.T) {
	dirA := t.TempDir()
	dirB := t.TempDir()

	pathA, err := WriteForkCLConfig(dirA, "hoodi", "hoodi-fork-1", log.Root())
	require.NoError(t, err)
	pathB, err := WriteForkCLConfig(dirB, "hoodi", "hoodi-fork-1", log.Root())
	require.NoError(t, err)

	// Both writers land on the same fork-scoped filename.
	require.Equal(t, filepath.Base(pathA), filepath.Base(pathB))
	require.Equal(t, ForkCLConfigFilename("hoodi-fork-1"), filepath.Base(pathA))

	bodyA, err := os.ReadFile(pathA)
	require.NoError(t, err)
	bodyB, err := os.ReadFile(pathB)
	require.NoError(t, err)
	require.Equal(t, bodyA, bodyB,
		"two invocations for the same fork must emit byte-identical files — divergence here breaks the invariant that offline `snapshots fork-from` and in-process debug_setFork prepare interchangeable datadirs")
}

// TestWriteForkCLConfig_ForkNameOverridesConfigName confirms the
// marshalled YAML actually carries the fork's ConfigName (not the
// parent's). Guards against a future refactor that forgets to apply
// the override before Marshal.
func TestWriteForkCLConfig_ForkNameOverridesConfigName(t *testing.T) {
	dir := t.TempDir()
	path, err := WriteForkCLConfig(dir, "hoodi", "hoodi-fork-42", log.Root())
	require.NoError(t, err)

	body, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(body), "hoodi-fork-42",
		"emitted YAML must carry the fork's ConfigName, not the parent's")
}

// TestWriteForkCLConfig_RejectsEmptyInputs enforces the fail-fast
// contract at the writer boundary. Every caller relies on these
// checks — if we ever relax them, an empty forkChainName would land
// on disk as "cl-config..yaml", indistinguishable from the legacy
// fallback name.
func TestWriteForkCLConfig_RejectsEmptyInputs(t *testing.T) {
	_, err := WriteForkCLConfig("", "hoodi", "hoodi-fork-1", log.Root())
	require.ErrorContains(t, err, "empty datadir")

	_, err = WriteForkCLConfig(t.TempDir(), "", "hoodi-fork-1", log.Root())
	require.ErrorContains(t, err, "empty parentChain")

	_, err = WriteForkCLConfig(t.TempDir(), "hoodi", "", log.Root())
	require.ErrorContains(t, err, "empty forkChainName")
}

// TestWriteForkCLConfig_UnknownParentChainErrors covers the
// pass-through error from clparams — an unknown parent name means we
// can't derive a CL config, and the caller must abort rather than
// emit a bogus artefact.
func TestWriteForkCLConfig_UnknownParentChainErrors(t *testing.T) {
	_, err := WriteForkCLConfig(t.TempDir(), "not-a-real-chain", "not-a-real-chain-fork-1", log.Root())
	require.Error(t, err)
	require.Contains(t, err.Error(), "parent CL config")
}

// TestWriteForkGenesisSSZ_TwoEntryPointsMatch pins the genesis.ssz
// byte-equivalence contract: `snapshots fork-from` and
// Ethereum.applyForkWriteCLArtefacts share the same writer and must
// land byte-identical files in two independent datadirs. Uses
// "sepolia" as the parent — its genesis is embedded in the binary
// (no network call), so this test runs offline.
func TestWriteForkGenesisSSZ_TwoEntryPointsMatch(t *testing.T) {
	dirA := t.TempDir()
	dirB := t.TempDir()

	pathA, err := WriteForkGenesisSSZ(dirA, "sepolia", "sepolia-fork-1", log.Root())
	require.NoError(t, err)
	pathB, err := WriteForkGenesisSSZ(dirB, "sepolia", "sepolia-fork-1", log.Root())
	require.NoError(t, err)

	require.Equal(t, ForkGenesisSSZFilename, filepath.Base(pathA))
	require.Equal(t, ForkGenesisSSZFilename, filepath.Base(pathB))

	bodyA, err := os.ReadFile(pathA)
	require.NoError(t, err)
	bodyB, err := os.ReadFile(pathB)
	require.NoError(t, err)
	require.Equal(t, bodyA, bodyB,
		"two invocations for the same parent must emit byte-identical genesis.ssz — divergence here breaks the invariant that offline `snapshots fork-from` and in-process debug_setFork prepare interchangeable datadirs")
	require.NotEmpty(t, bodyA, "genesis.ssz must not be empty")
}

// TestWriteForkGenesisSSZ_RejectsEmptyInputs enforces the fail-fast
// contract at the writer boundary — parallel to WriteForkCLConfig's
// checks.
func TestWriteForkGenesisSSZ_RejectsEmptyInputs(t *testing.T) {
	_, err := WriteForkGenesisSSZ("", "sepolia", "sepolia-fork-1", log.Root())
	require.ErrorContains(t, err, "empty datadir")

	_, err = WriteForkGenesisSSZ(t.TempDir(), "", "sepolia-fork-1", log.Root())
	require.ErrorContains(t, err, "empty parentChain")

	_, err = WriteForkGenesisSSZ(t.TempDir(), "sepolia", "", log.Root())
	require.ErrorContains(t, err, "empty forkChainName")
}

// TestWriteForkGenesisSSZ_UnknownParentChainErrors mirrors the CL
// config variant — an unknown parent means we can't derive genesis.
func TestWriteForkGenesisSSZ_UnknownParentChainErrors(t *testing.T) {
	_, err := WriteForkGenesisSSZ(t.TempDir(), "not-a-real-chain", "not-a-real-chain-fork-1", log.Root())
	require.Error(t, err)
	require.Contains(t, err.Error(), "resolve parent network id")
}

// A fork needs a beacon chain of its own, and what separates one beacon
// network from another is the fork digest, which is derived from the current
// fork version and the GENESIS VALIDATORS ROOT. Copying the parent's genesis
// state copies that root, so a fork node gossiped on the parent's topics and
// no validator of the fork's own could ever propose. Building the genesis with
// the fork's own validator set is what makes it a separate chain.
func TestBuildForkGenesisSSZ_IsASeparateNetworkFromTheParent(t *testing.T) {
	cutHash := common.HexToHash("0xfeedfacefeedfacefeedfacefeedfacefeedfacefeedfacefeedfacefeedface")
	const cutTime = uint64(1_900_000_000)

	p := ForkGenesisParams{
		Seed:           "fork-validators-a",
		ValidatorCount: 4,
		CutBlockHash:   cutHash,
		CutBlockTime:   cutTime,
	}
	path, err := BuildForkGenesisSSZ(t.TempDir(), "sepolia", "sepolia-fork-cl-1", p, log.Root())
	require.NoError(t, err)
	require.Equal(t, ForkGenesisSSZFilename, filepath.Base(path))

	forkState := decodeForkGenesis(t, path, "sepolia")

	require.Equal(t, cutTime, forkState.GenesisTime(),
		"the fork's beacon clock starts at the cut, not at the parent's genesis")
	require.Equal(t, cutHash, forkState.Eth1Data().BlockHash,
		"the fork's genesis names the EL block it continues from")

	parentState, err := initial_state.GetGenesisState(t.Context(), chainspec.SepoliaChainID)
	require.NoError(t, err)
	require.NotEqual(t, parentState.GenesisValidatorsRoot(), forkState.GenesisValidatorsRoot(),
		"a different validators root is what gives the fork its own fork digest, "+
			"and so its own gossip topics")
	require.NotEqual(t, common.Hash{}, forkState.GenesisValidatorsRoot())
}

// Two forks of the same parent must not land on each other's network either.
func TestBuildForkGenesisSSZ_DistinctSeedsAreDistinctNetworks(t *testing.T) {
	base := ForkGenesisParams{
		ValidatorCount: 4,
		CutBlockHash:   common.HexToHash("0x01"),
		CutBlockTime:   1_900_000_000,
	}
	a, b := base, base
	a.Seed, b.Seed = "fork-a", "fork-b"

	pathA, err := BuildForkGenesisSSZ(t.TempDir(), "sepolia", "sepolia-fork-cl-a", a, log.Root())
	require.NoError(t, err)
	pathB, err := BuildForkGenesisSSZ(t.TempDir(), "sepolia", "sepolia-fork-cl-b", b, log.Root())
	require.NoError(t, err)

	require.NotEqual(t,
		decodeForkGenesis(t, pathA, "sepolia").GenesisValidatorsRoot(),
		decodeForkGenesis(t, pathB, "sepolia").GenesisValidatorsRoot())
}

// The offline builder and the in-process transition must still prepare
// interchangeable datadirs, so the same inputs must give the same bytes.
func TestBuildForkGenesisSSZ_SameInputsSameBytes(t *testing.T) {
	p := ForkGenesisParams{
		Seed:           "fork-determinism",
		ValidatorCount: 4,
		CutBlockHash:   common.HexToHash("0x02"),
		CutBlockTime:   1_900_000_001,
	}
	pathA, err := BuildForkGenesisSSZ(t.TempDir(), "sepolia", "sepolia-fork-cl-det", p, log.Root())
	require.NoError(t, err)
	pathB, err := BuildForkGenesisSSZ(t.TempDir(), "sepolia", "sepolia-fork-cl-det", p, log.Root())
	require.NoError(t, err)

	bodyA, err := os.ReadFile(pathA)
	require.NoError(t, err)
	bodyB, err := os.ReadFile(pathB)
	require.NoError(t, err)
	require.Equal(t, bodyA, bodyB)
}

func TestBuildForkGenesisSSZ_RejectsNoValidators(t *testing.T) {
	p := ForkGenesisParams{Seed: "x", ValidatorCount: 0, CutBlockTime: 1}
	_, err := BuildForkGenesisSSZ(t.TempDir(), "sepolia", "sepolia-fork-cl-none", p, log.Root())
	require.Error(t, err, "a chain nobody can propose on is not a chain")
}

func decodeForkGenesis(t *testing.T, path, parentChain string) *state.CachingBeaconState {
	t.Helper()
	body, err := os.ReadFile(path)
	require.NoError(t, err)
	_, cfg, _, err := clparams.GetConfigsByNetworkName(parentChain)
	require.NoError(t, err)
	s := state.New(cfg)
	require.NoError(t, s.DecodeSSZ(body, int(cfg.GetCurrentStateVersion(0))))
	return s
}

// A fork reads its parent's fork epochs against its OWN clock, where epoch 0
// precedes all of them. Inheriting the schedule therefore puts the fork at
// Phase 0 — no execution payload — while the execution layer it continues is
// post-merge. What the parent had already activated at the cut has to start at
// the fork's epoch 0 instead.
func TestForkBeaconConfig_ActivatesWhatTheParentHadAtTheCut(t *testing.T) {
	_, parent, _, err := clparams.GetConfigsByNetworkName("sepolia")
	require.NoError(t, err)

	// A cut taken after the parent's Deneb but before its Fulu.
	cutEpoch := parent.FuluForkEpoch - 1
	cfg, err := ForkBeaconConfig("sepolia", "sepolia-fork-sched", cutEpoch)
	require.NoError(t, err)

	require.Zero(t, cfg.AltairForkEpoch, "already active at the cut")
	require.Zero(t, cfg.BellatrixForkEpoch, "already active at the cut")
	require.Zero(t, cfg.CapellaForkEpoch, "already active at the cut")
	require.Zero(t, cfg.DenebForkEpoch, "already active at the cut")
	require.Equal(t, uint64(math.MaxUint64), cfg.FuluForkEpoch,
		"not reached at the cut, so not scheduled on the fork until an operator says so")
	require.Equal(t, "sepolia-fork-sched", cfg.ConfigName)
}

func TestCutEpoch_CountsFromTheParentGenesis(t *testing.T) {
	_, cfg, _, err := clparams.GetConfigsByNetworkName("sepolia")
	require.NoError(t, err)
	const genesis = uint64(1_000_000)
	slotsWorth := 10 * cfg.SlotsPerEpoch * cfg.SecondsPerSlot

	got, err := CutEpoch(genesis, genesis+slotsWorth, cfg)
	require.NoError(t, err)
	require.Equal(t, uint64(10), got)

	_, err = CutEpoch(genesis, genesis-1, cfg)
	require.Error(t, err, "a cut before the parent existed is not a cut")
}

// The observable consequence: a genesis built for a post-merge cut carries a
// sync committee, which a Phase 0 state has no field for.
func TestBuildForkGenesisSSZ_GenesisIsPostMergeNotPhase0(t *testing.T) {
	p := ForkGenesisParams{
		Seed:           "fork-postmerge",
		ValidatorCount: 4,
		CutBlockHash:   common.HexToHash("0x03"),
		CutBlockTime:   1_900_000_000,
	}
	path, err := BuildForkGenesisSSZ(t.TempDir(), "sepolia", "sepolia-fork-postmerge", p, log.Root())
	require.NoError(t, err)

	cutEpoch, err := cutEpochForParent(t, "sepolia", p.CutBlockTime)
	require.NoError(t, err)
	cfg, err := ForkBeaconConfig("sepolia", "sepolia-fork-postmerge", cutEpoch)
	require.NoError(t, err)
	require.GreaterOrEqual(t, int(cfg.GetCurrentStateVersion(0)), int(clparams.AltairVersion),
		"precondition: this cut must be past the parent's Altair")

	body, err := os.ReadFile(path)
	require.NoError(t, err)
	st := state.New(&cfg)
	require.NoError(t, st.DecodeSSZ(body, int(cfg.GetCurrentStateVersion(0))),
		"the genesis on disk must decode at the version the fork's own config says")
	require.NotNil(t, st.CurrentSyncCommittee(),
		"a post-merge genesis has a sync committee; a Phase 0 one could not")
}

func cutEpochForParent(t *testing.T, parentChain string, cutTime uint64) (uint64, error) {
	t.Helper()
	_, cfg, networkID, err := clparams.GetConfigsByNetworkName(parentChain)
	require.NoError(t, err)
	gen, err := initial_state.GetGenesisState(t.Context(), networkID)
	require.NoError(t, err)
	return CutEpoch(gen.GenesisTime(), cutTime, cfg)
}

// Caplin loads the fork's config and its genesis state together, and cannot
// reconcile a disagreement between them, so the pair has to be written from
// one answer. This is that pair, loaded the way Caplin loads it.
func TestForkCLArtefacts_ConfigAndGenesisAgree(t *testing.T) {
	datadir := t.TempDir()
	const forkName = "sepolia-fork-pair"
	p := ForkGenesisParams{
		Seed:           "fork-pair",
		ValidatorCount: 4,
		CutBlockHash:   common.HexToHash("0x04"),
		CutBlockTime:   1_900_000_000,
	}

	cfgPath, err := WriteForkCLConfigAt(datadir, "sepolia", forkName, p.CutBlockTime, log.Root())
	require.NoError(t, err)
	genesisPath, err := BuildForkGenesisSSZ(datadir, "sepolia", forkName, p, log.Root())
	require.NoError(t, err)

	loaded, _, err := clparams.CustomConfig(cfgPath)
	require.NoError(t, err)
	require.Equal(t, forkName, loaded.ConfigName)
	require.Zero(t, loaded.BellatrixForkEpoch, "the yaml carries the flattened schedule, not the parent's")

	body, err := os.ReadFile(genesisPath)
	require.NoError(t, err)
	st := state.New(&loaded)
	require.NoError(t, st.DecodeSSZ(body, int(loaded.GetCurrentStateVersion(0))),
		"the genesis must decode under the config written beside it")
	require.Equal(t, p.CutBlockTime, st.GenesisTime())
}

// The legacy writer keeps the parent's schedule, which is what a fork datadir
// written before forks had a consensus layer of their own expects.
func TestWriteForkCLConfig_StillInheritsTheParentSchedule(t *testing.T) {
	path, err := WriteForkCLConfig(t.TempDir(), "sepolia", "sepolia-fork-legacy", log.Root())
	require.NoError(t, err)
	loaded, _, err := clparams.CustomConfig(path)
	require.NoError(t, err)

	_, parent, _, err := clparams.GetConfigsByNetworkName("sepolia")
	require.NoError(t, err)
	require.Equal(t, parent.BellatrixForkEpoch, loaded.BellatrixForkEpoch)
}

// WriteForkCLArtefacts is the one place that chooses the pair, so both of its
// branches are pinned here: the two callers (offline fork-from and the
// in-process transition) only pass it a config and an anchor.
func TestWriteForkCLArtefacts_OwnConsensusLayerWhenTheSpecNamesValidators(t *testing.T) {
	datadir := t.TempDir()
	cfg := &chain.Config{
		ChainName:        "sepolia-fork-artefacts",
		Parent:           "sepolia",
		CutBlock:         5_000_000,
		CLValidatorSeed:  "artefacts-seed",
		CLValidatorCount: 4,
	}
	anchor := ForkCutAnchor{Hash: common.HexToHash("0x05"), Time: 1_900_000_000}

	cfgPath, genesisPath, err := WriteForkCLArtefacts(datadir, cfg, anchor, log.Root())
	require.NoError(t, err)

	loaded, _, err := clparams.CustomConfig(cfgPath)
	require.NoError(t, err)
	require.Zero(t, loaded.BellatrixForkEpoch, "schedule flattened to the cut")

	body, err := os.ReadFile(genesisPath)
	require.NoError(t, err)
	st := state.New(&loaded)
	require.NoError(t, st.DecodeSSZ(body, int(loaded.GetCurrentStateVersion(0))))
	require.Equal(t, anchor.Time, st.GenesisTime())
	require.Equal(t, anchor.Hash, st.Eth1Data().BlockHash)
}

func TestWriteForkCLArtefacts_InheritsTheParentWithoutValidators(t *testing.T) {
	datadir := t.TempDir()
	cfg := &chain.Config{
		ChainName: "sepolia-fork-artefacts-legacy",
		Parent:    "sepolia",
		CutBlock:  5_000_000,
	}

	cfgPath, genesisPath, err := WriteForkCLArtefacts(datadir, cfg, ForkCutAnchor{}, log.Root())
	require.NoError(t, err)
	require.FileExists(t, genesisPath)

	loaded, _, err := clparams.CustomConfig(cfgPath)
	require.NoError(t, err)
	_, parent, _, err := clparams.GetConfigsByNetworkName("sepolia")
	require.NoError(t, err)
	require.Equal(t, parent.BellatrixForkEpoch, loaded.BellatrixForkEpoch,
		"no validators of its own means it keeps the parent's schedule and genesis")
}

func TestWriteForkCLArtefacts_RejectsANonForkConfig(t *testing.T) {
	_, _, err := WriteForkCLArtefacts(t.TempDir(), &chain.Config{ChainName: "sepolia"}, ForkCutAnchor{}, log.Root())
	require.Error(t, err)
}
