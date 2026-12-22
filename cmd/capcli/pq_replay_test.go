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

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/ssz"
)

var pqDevnetConfig = filepath.Join("..", "..", "cl", "clparams", "testdata", "pq_devnet_config.yaml")

func replayState(t *testing.T, cfg *clparams.BeaconChainConfig, version clparams.StateVersion, slot uint64) *state.CachingBeaconState {
	t.Helper()
	s := state.New(cfg)
	s.SetVersion(version)
	s.SetFork(&cltypes.Fork{
		CurrentVersion: utils.Uint32ToBytes4(cfg.GetForkVersionByVersion(version)),
		Epoch:          cfg.GetForkEpochByVersion(version),
	})
	require.NoError(t, s.SetSlot(slot))
	return s
}

func writePQState(t *testing.T, dir string, slot uint64) string {
	t.Helper()
	cfg, _, err := clparams.CustomConfig(pqDevnetConfig)
	require.NoError(t, err)
	path := filepath.Join(dir, "state.ssz")
	writeReplaySSZ(t, path, replayState(t, &cfg, clparams.IzarVersion, slot))
	return path
}

func writePQBlock(t *testing.T, dir string, slot uint64) {
	t.Helper()
	cfg, _, err := clparams.CustomConfig(pqDevnetConfig)
	require.NoError(t, err)
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.IzarVersion)
	block.Block.Slot = slot
	writeReplaySSZ(t, filepath.Join(dir, fmt.Sprintf("%d.ssz", slot)), block)
}

func writePQEnvelope(t *testing.T, dir string, slot uint64) {
	t.Helper()
	cfg, _, err := clparams.CustomConfig(pqDevnetConfig)
	require.NoError(t, err)
	envelope := cltypes.NewSignedExecutionPayloadEnvelope(&cfg, clparams.IzarVersion)
	envelope.XMSSSignature = make([]byte, clparams.XMSSSignatureSize)
	writeReplaySSZ(t, filepath.Join(dir, fmt.Sprintf("%d.envelope.ssz", slot)), envelope)
}

func writeReplaySSZ(t *testing.T, path string, obj ssz.Marshaler) {
	t.Helper()
	data, err := obj.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data, 0o644))
}

func TestPQReplayGloasBlock(t *testing.T) {
	fixture := tests.GetGloasFixture("finality_no_updates_at_genesis", false, 0)
	dir := t.TempDir()
	r := PQReplay{Config: filepath.Join(dir, "config.yaml"), State: filepath.Join(dir, "state.ssz"), Blocks: dir}
	require.NoError(t, os.WriteFile(r.Config, []byte(replaySchedule), 0o644))
	writeReplaySSZ(t, r.State, fixture.PreState)
	block := fixture.Blocks[0]
	blockName := fmt.Sprintf("%d.ssz", block.Block.Slot)
	writeReplaySSZ(t, filepath.Join(r.Blocks, blockName), block)
	checkReplaySuccess(t, r, "block")

	require.NoError(t, os.WriteFile(r.Config, []byte(replaySchedule+"GLOAS_FORK_VERSION: 0x07000001\n"), 0o644))
	checkReplayError(t, r, "start state fork version at slot 0: got 0x07000000, want 0x07000001", nil)
	require.NoError(t, os.WriteFile(r.Config, []byte(replaySchedule), 0o644))

	envelope := cltypes.NewSignedExecutionPayloadEnvelope(fixture.Config, clparams.GloasVersion)
	envelopePath := filepath.Join(dir, fmt.Sprintf("%d.envelope.ssz", block.Block.Slot))
	writeReplaySSZ(t, envelopePath, envelope)
	checkReplayError(t, r, "process envelope:", nil)

	envelope.Message.ExecutionRequests = envelope.Message.ExecutionRequests.ToHeze()
	writeReplaySSZ(t, envelopePath, envelope)
	checkReplayError(t, r, "decode envelope:", ssz.ErrFirstOffset)

	r.Blocks = t.TempDir()
	block.Block.Body.ParentExecutionRequests = block.Block.Body.ParentExecutionRequests.ToHeze()
	writeReplaySSZ(t, filepath.Join(r.Blocks, blockName), block)
	checkReplayError(t, r, "decode block:", ssz.ErrFirstOffset)
}

func checkReplaySuccess(t *testing.T, r PQReplay, name string) {
	t.Helper()
	for _, checks := range []bool{false, true} {
		t.Run(fmt.Sprintf("%s/checks=%t", name, checks), func(t *testing.T) {
			r.Checks = checks
			require.NoError(t, r.Run(t.Context()))
		})
	}
}

func checkReplayError(t *testing.T, r PQReplay, want string, cause error) {
	t.Helper()
	for _, checks := range []bool{false, true} {
		t.Run(fmt.Sprintf("%s/checks=%t", want, checks), func(t *testing.T) {
			r.Checks = checks
			err := r.Run(t.Context())
			require.ErrorContains(t, err, want)
			if cause != nil {
				require.ErrorIs(t, err, cause)
			}
		})
	}
}

const replayThroughElectra = `
ALTAIR_FORK_EPOCH: 0
BELLATRIX_FORK_EPOCH: 0
CAPELLA_FORK_EPOCH: 0
DENEB_FORK_EPOCH: 0
ELECTRA_FORK_EPOCH: 0
`

const replaySchedule = replayThroughElectra + `
FULU_FORK_EPOCH: 0
GLOAS_FORK_EPOCH: 0
HEZE_FORK_EPOCH: 1
IZAR_FORK_EPOCH: 5
`

const minimalReplaySchedule = "PRESET_BASE: minimal\n" + replaySchedule

func TestPQReplayElectraStartState(t *testing.T) {
	dir := t.TempDir()
	r := PQReplay{Config: filepath.Join(dir, "config.yaml"), State: filepath.Join(dir, "state.ssz"), Blocks: dir}
	blocks, s, _ := tests.GetElectraRandom()
	writeReplaySSZ(t, r.State, s)
	require.NoError(t, os.WriteFile(r.Config, []byte(replayThroughElectra+"GLOAS_FORK_EPOCH: 5\n"), 0o644))
	checkReplayError(t, r, "GLOAS_FORK_EPOCH requires FULU_FORK_EPOCH", nil)

	require.NoError(t, os.WriteFile(r.Config, []byte(replayThroughElectra), 0o644))
	require.NoError(t, r.Run(t.Context()))
	slot := blocks[0].Block.Slot
	writeReplaySSZ(t, filepath.Join(dir, fmt.Sprintf("%d.ssz", slot)), blocks[0])
	require.NoError(t, r.Run(t.Context()))
	r.Checks = true
	require.NoError(t, r.Run(t.Context()))
	envelope := cltypes.NewSignedExecutionPayloadEnvelope(s.BeaconConfig(), clparams.ElectraVersion)
	writeReplaySSZ(t, filepath.Join(dir, fmt.Sprintf("%d.envelope.ssz", slot)), envelope)
	checkReplayError(t, r, "decode envelope: unsupported execution payload envelope consensus version", nil)

	r.Blocks = t.TempDir()
	require.NoError(t, s.UpgradeToFulu())
	writeReplaySSZ(t, r.State, s)
	checkReplayError(t, r, "decode start state:", ssz.ErrBadOffset)
	require.NoError(t, os.WriteFile(r.Config, []byte(replayThroughElectra+"FULU_FORK_EPOCH: 0\n"), 0o644))
	require.NoError(t, r.Run(t.Context()))
}

func TestPQReplayForkSchedule(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(config, []byte(minimalReplaySchedule), 0o644))
	cfg, _, err := clparams.CustomConfig(config)
	require.NoError(t, err)
	for _, tc := range []struct {
		slot uint64
		from clparams.StateVersion
		to   clparams.StateVersion
	}{
		{0, clparams.GloasVersion, clparams.GloasVersion},
		{cfg.SlotsPerEpoch - 1, clparams.GloasVersion, clparams.HezeVersion},
		{cfg.SlotsPerEpoch, clparams.HezeVersion, clparams.HezeVersion},
		{5*cfg.SlotsPerEpoch - 1, clparams.HezeVersion, clparams.IzarVersion},
		{5 * cfg.SlotsPerEpoch, clparams.IzarVersion, clparams.IzarVersion},
	} {
		t.Run(tc.from.String()+" to "+tc.to.String(), func(t *testing.T) {
			slot := tc.slot
			r := PQReplay{Config: config, State: filepath.Join(dir, "state.ssz"), Blocks: t.TempDir()}
			writeReplaySSZ(t, r.State, replayState(t, &cfg, tc.from, slot))
			require.NoError(t, r.Run(t.Context()))

			block := cltypes.NewSignedBeaconBlock(&cfg, tc.to)
			block.Block.Slot = slot + 1
			path := filepath.Join(r.Blocks, fmt.Sprintf("%d.ssz", block.Block.Slot))
			writeReplaySSZ(t, path, block)
			checkReplayError(t, r, "process block:", nil)
			block.Block.Slot++
			writeReplaySSZ(t, path, block)
			checkReplayError(t, r, "block slot does not match", nil)
		})
	}
}

func writeSignedReplayBlock(t *testing.T, r PQReplay, cfg *clparams.BeaconChainConfig, version clparams.StateVersion) *cltypes.SignedExecutionPayloadEnvelope {
	t.Helper()
	epoch := cfg.GetForkEpochByVersion(version)
	s := replayState(t, cfg, version, epoch*cfg.SlotsPerEpoch)
	s.SetLatestBlockHash(common.Hash{1})
	slot := s.Slot() + 1
	block := cltypes.NewSignedBeaconBlock(cfg, version)
	body := block.Block.Body
	bid := body.SignedExecutionPayloadBid.Message
	bid.BuilderIndex = clparams.BuilderIndexSelfBuild
	bid.ParentBlockHash = s.GetLatestBlockHash()
	bid.BlockHash = common.Hash{2}
	bid.Slot = slot

	var blsKey *bls.PrivateKey
	var xmssKey *leanpq.XmssSecretKey
	var err error
	if version == clparams.IzarVersion {
		xmssKey, err = leanpq.XmssSecretKeyFromSeedPruned([32]byte{1}, 0, 1)
		require.NoError(t, err)
		t.Cleanup(xmssKey.Close)
		pubkey, err := xmssKey.PublicKey()
		require.NoError(t, err)
		vrf, err := leanpq.VrfKeyFromSeedPruned([32]byte{2}, uint32(slot), uint32(slot))
		require.NoError(t, err)
		t.Cleanup(vrf.Close)
		root, err := vrf.Root()
		require.NoError(t, err)
		proof, err := vrf.Proof(uint32(slot))
		require.NoError(t, err)
		require.NoError(t, statechange.AddValidatorToRegistry(s, state.PadXMSSPubkey(pubkey), root, common.Hash{}, cfg.MaxEffectiveBalance))
		copy(body.VRFProof[:], proof[:])
	} else {
		blsKey, err = bls.NewPrivateKeyFromIKM(make([]byte, 32))
		require.NoError(t, err)
		pubkey := common.Bytes48(bls.CompressPublicKey(blsKey.PublicKey()))
		require.NoError(t, statechange.AddValidatorToRegistry(s, pubkey, common.Bytes40{}, common.Hash{}, cfg.MaxEffectiveBalance))
		committee := slices.Repeat([]common.Bytes48{pubkey}, int(cfg.SyncCommitteeSize))
		require.NoError(t, s.SetCurrentSyncCommittee(solid.NewSyncCommitteeFromParameters(committee, common.Bytes48{})))
		body.SyncAggregate = cltypes.NewSyncAggregateWithSize(int(cfg.SyncCommitteeSize) / 8)
		body.SyncAggregate.SyncCommiteeSignature = common.Bytes96(bls.InfiniteSignature)
		body.SignedExecutionPayloadBid.Signature = common.Bytes96(bls.InfiniteSignature)
		domain, err := s.GetDomain(cfg.DomainRandao, epoch)
		require.NoError(t, err)
		epochRoot := merkle_tree.Uint64Root(epoch)
		reveal := crypto.Sha256(epochRoot[:], domain)
		body.RandaoReveal = common.Bytes96(blsKey.Sign(reveal[:]).Bytes())
	}
	require.NoError(t, s.SetActivationEligibilityEpochForValidatorAtIndex(0, 0))
	require.NoError(t, s.SetActivationEpochForValidatorAtIndex(0, 0))
	writeReplaySSZ(t, r.State, s)

	envelope := cltypes.NewSignedExecutionPayloadEnvelope(cfg, version)
	msg := envelope.Message
	bid.ExecutionRequestsRoot, err = msg.ExecutionRequests.HashSSZ()
	require.NoError(t, err)
	block.Block.Slot = slot
	block.Block.ParentRoot, err = s.BlockRoot()
	require.NoError(t, err)
	bid.ParentBlockRoot = block.Block.ParentRoot
	require.NoError(t, transition.TransitionStateForReplay(s, block, nil))
	block.Block.StateRoot, err = s.HashSSZ()
	require.NoError(t, err)
	msg.BeaconBlockRoot, err = block.Block.HashSSZ()
	require.NoError(t, err)
	msg.BuilderIndex = bid.BuilderIndex
	msg.ParentBeaconBlockRoot = bid.ParentBlockRoot
	msg.Payload.SlotNumber = slot
	msg.Payload.Time = state.ComputeTimestampAtSlot(s, slot)
	msg.Payload.ParentHash = bid.ParentBlockHash
	msg.Payload.BlockHash = bid.BlockHash

	signingRoot := func(obj ssz.HashableSSZ, domainType [4]byte) [32]byte {
		domain, err := s.GetDomain(domainType, epoch)
		require.NoError(t, err)
		root, err := fork.ComputeSigningRoot(obj, domain)
		require.NoError(t, err)
		return root
	}
	blockRoot := signingRoot(block.Block, cfg.DomainBeaconProposer)
	envelopeRoot := signingRoot(msg, cfg.DomainBeaconBuilder)
	if version == clparams.IzarVersion {
		blockSig, err := xmssKey.Sign(pq.SigningMessage(blockRoot), 0)
		require.NoError(t, err)
		envelopeSig, err := xmssKey.Sign(pq.SigningMessage(envelopeRoot), 1)
		require.NoError(t, err)
		block.XMSSSignature = blockSig[:]
		envelope.XMSSSignature = envelopeSig[:]
	} else {
		block.Signature = common.Bytes96(blsKey.Sign(blockRoot[:]).Bytes())
		envelope.Signature = common.Bytes96(blsKey.Sign(envelopeRoot[:]).Bytes())
	}
	writeReplaySSZ(t, filepath.Join(r.Blocks, fmt.Sprintf("%d.ssz", slot)), block)
	return envelope
}

func TestPQReplayEnvelope(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.HezeVersion, clparams.IzarVersion} {
		t.Run(version.String(), func(t *testing.T) {
			dir := t.TempDir()
			r := PQReplay{Config: filepath.Join(dir, "config.yaml"), State: filepath.Join(dir, "state.ssz"), Blocks: dir}
			require.NoError(t, os.WriteFile(r.Config, []byte(minimalReplaySchedule), 0o644))
			cfg, _, err := clparams.CustomConfig(r.Config)
			require.NoError(t, err)
			envelope := writeSignedReplayBlock(t, r, &cfg, version)
			path := filepath.Join(dir, fmt.Sprintf("%d.envelope.ssz", envelope.Message.Payload.SlotNumber))
			checkReplaySuccess(t, r, "block")
			writeReplaySSZ(t, path, envelope)
			checkReplaySuccess(t, r, "block and envelope")

			mismatch := r
			mismatch.Config = filepath.Join(dir, "mismatch.yaml")
			wrongVersion := strings.ToUpper(version.String()) + "_FORK_VERSION: 0x12345678\n"
			require.NoError(t, os.WriteFile(mismatch.Config, []byte(minimalReplaySchedule+wrongVersion), 0o644))
			checkReplayError(t, mismatch, "start state fork version", nil)

			envelope.Message.BeaconBlockRoot[0] ^= 1
			writeReplaySSZ(t, path, envelope)
			for _, checks := range []bool{false, true} {
				t.Run(fmt.Sprintf("process envelope:/checks=%t", checks), func(t *testing.T) {
					r.Checks = checks
					want := "invalid envelope signature"
					if !checks {
						want = fmt.Sprintf("beacon_block_root %v does not match latest_block_header root", envelope.Message.BeaconBlockRoot)
					}
					require.ErrorContains(t, r.Run(t.Context()), "process envelope: ProcessExecutionPayloadEnvelope: "+want)
				})
			}

			writeReplaySSZ(t, path, cltypes.NewSignedExecutionPayloadEnvelope(&cfg, clparams.GloasVersion))
			checkReplayError(t, r, "decode envelope:", ssz.ErrLowBufferSize)
		})
	}
}

func TestPQReplayShortState(t *testing.T) {
	dir := t.TempDir()
	r := &PQReplay{Config: pqDevnetConfig, State: filepath.Join(dir, "state.ssz"), Blocks: dir}
	require.NoError(t, os.WriteFile(r.State, make([]byte, 47), 0o644))
	require.ErrorContains(t, r.Run(t.Context()), "decode start state: serialized beacon state too short")
}

func TestPQBlockSlots(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"10.ssz", "10.envelope.ssz", "10.json", "9.ssz", "100.ssz", "missing.txt", "x.ssz"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), nil, 0o644))
	}
	slots, err := pqBlockSlots(dir)
	require.NoError(t, err)
	require.Equal(t, []uint64{9, 10, 100}, slots)
}

func TestPQReplayReportsFailingSlot(t *testing.T) {
	dir := t.TempDir()
	blocks := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(blocks, 0o755))
	writePQBlock(t, blocks, 1)
	writePQEnvelope(t, blocks, 1)

	// The state has no validators, so block 1 cannot be processed.
	r := &PQReplay{Config: pqDevnetConfig, State: writePQState(t, dir, 0), Blocks: blocks}
	require.ErrorContains(t, r.Run(context.Background()), "slot 1:")
}

func TestPQReplaySkipsBlocksAtOrBeforeStateSlot(t *testing.T) {
	dir := t.TempDir()
	blocks := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(blocks, 0o755))
	writePQBlock(t, blocks, 1)

	r := &PQReplay{Config: pqDevnetConfig, State: writePQState(t, dir, 1), Blocks: blocks}
	require.NoError(t, r.Run(context.Background()))
}

func TestPQReplayStopsAfterToSlot(t *testing.T) {
	dir := t.TempDir()
	blocks := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(blocks, 0o755))
	writePQBlock(t, blocks, 52)

	// Block 52 fails on an empty state, so only a run that stops before it succeeds.
	r := &PQReplay{Config: pqDevnetConfig, State: writePQState(t, dir, 1), Blocks: blocks}
	require.ErrorContains(t, r.Run(context.Background()), "slot 52:")
	r.To = 51
	require.NoError(t, r.Run(context.Background()))
}
