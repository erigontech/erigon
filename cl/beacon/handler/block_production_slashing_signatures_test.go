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

package handler

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/transition/machine"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/ssz"
)

type slashingForks struct {
	cfg                  clparams.BeaconChainConfig
	key                  *bls.PrivateKey
	deneb, electra, fulu *state.CachingBeaconState
}

func newSlashingForks(t *testing.T) *slashingForks {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 1, 2
	cfg.InitializeForkSchedule()
	key, err := bls.GenerateKey()
	require.NoError(t, err)
	f := &slashingForks{cfg: cfg, key: key}
	newState := func(version clparams.StateVersion, epoch uint64, previous, current clparams.ConfigForkVersion) *state.CachingBeaconState {
		s := state.New(&f.cfg)
		s.SetVersion(version)
		require.NoError(t, s.SetSlot(epoch*cfg.SlotsPerEpoch))
		s.SetFork(&cltypes.Fork{PreviousVersion: utils.Uint32ToBytes4(uint32(previous)), CurrentVersion: utils.Uint32ToBytes4(uint32(current)), Epoch: epoch})
		pk := [48]byte(bls.CompressPublicKey(key.PublicKey()))
		v := solid.NewValidatorFromParameters(pk, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(v, cfg.MaxEffectiveBalance))
		return s
	}
	f.deneb = newState(clparams.DenebVersion, 0, cfg.CapellaForkVersion, cfg.DenebForkVersion)
	f.electra = newState(clparams.ElectraVersion, 1, cfg.DenebForkVersion, cfg.ElectraForkVersion)
	f.fulu = newState(clparams.FuluVersion, 2, cfg.ElectraForkVersion, cfg.FuluForkVersion)
	return f
}

func (f *slashingForks) sign(t *testing.T, signer *state.CachingBeaconState, domainType common.Bytes4, epoch uint64, obj ssz.HashableSSZ) common.Bytes96 {
	domain, err := signer.GetDomain(domainType, epoch)
	require.NoError(t, err)
	root, err := fork.ComputeSigningRoot(obj, domain)
	require.NoError(t, err)
	return common.Bytes96(f.key.Sign(root[:]).Bytes())
}

func (f *slashingForks) attesterSlashing(t *testing.T, signer *state.CachingBeaconState, targetEpoch uint64) *cltypes.AttesterSlashing {
	slashing := cltypes.NewAttesterSlashing(signer.Version())
	for i, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		att.AttestingIndices.Append(0)
		att.Data.BeaconBlockRoot = common.Hash{byte(i + 1)}
		att.Data.Target.Epoch = targetEpoch
		att.Signature = f.sign(t, signer, f.cfg.DomainBeaconAttester, targetEpoch, att.Data)
	}
	return slashing
}

func (f *slashingForks) proposerSlashing(t *testing.T, signer *state.CachingBeaconState, slot uint64) *cltypes.ProposerSlashing {
	slashing := &cltypes.ProposerSlashing{}
	for i, header := range []**cltypes.SignedBeaconBlockHeader{&slashing.Header1, &slashing.Header2} {
		h := &cltypes.BeaconBlockHeader{Slot: slot, Root: common.Hash{byte(i + 1)}}
		*header = &cltypes.SignedBeaconBlockHeader{Header: h, Signature: f.sign(t, signer, f.cfg.DomainBeaconProposer, slot/f.cfg.SlotsPerEpoch, h)}
	}
	return slashing
}

func (f *slashingForks) handler(attester []*cltypes.AttesterSlashing, proposer []*cltypes.ProposerSlashing) *ApiHandler {
	opPool := pool.NewOperationsPool(&f.cfg)
	for _, s := range attester {
		opPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(s), s)
	}
	for _, s := range proposer {
		opPool.ProposerSlashingsPool.Insert(pool.ComputeKeyForProposerSlashing(s), s)
	}
	return &ApiHandler{beaconChainCfg: &f.cfg, operationsPool: opPool}
}

// requireBodyOperationsValid runs the block operations of the transition, signatures included, on a copy of s.
func requireBodyOperationsValid(t *testing.T, s *state.CachingBeaconState, attester *solid.ListSSZ[*cltypes.AttesterSlashing], proposer *solid.ListSSZ[*cltypes.ProposerSlashing]) {
	body := cltypes.NewBeaconBody(s.BeaconConfig(), s.Version())
	body.AttesterSlashings, body.ProposerSlashings = attester, proposer
	cp, err := s.Copy()
	require.NoError(t, err)
	sigs, msgs, pks, err := machine.ProcessOperations(&eth2.Impl{FullValidation: true, BlockRewardsCollector: &eth2.BlockRewardsCollector{}}, cp, body, 0)
	require.NoError(t, err)
	if len(sigs) > 0 {
		valid, err := bls.VerifyMultipleSignatures(sigs, msgs, pks)
		require.NoError(t, err)
		require.True(t, valid)
	}
	require.True(t, cp.ValidatorSet().Get(0).Slashed())
}

func TestGetBlockOperationsSkipsSlashingsSignedTwoForksBefore(t *testing.T) {
	f := newSlashingForks(t)
	for _, tc := range []struct {
		name     string
		s        *state.CachingBeaconState
		selected int
	}{
		{"same fork", f.deneb, 1},
		{"next fork", f.electra, 1},
		{"two forks later", f.fulu, 0},
	} {
		t.Run("attester "+tc.name, func(t *testing.T) {
			h := f.handler([]*cltypes.AttesterSlashing{f.attesterSlashing(t, f.deneb, 0)}, nil)
			attester, proposer, _, _ := h.getBlockOperations(tc.s, tc.s.Slot())
			require.Equal(t, tc.selected, attester.Len())
			require.Zero(t, proposer.Len())
			if tc.selected > 0 {
				requireBodyOperationsValid(t, tc.s, attester, proposer)
			}
		})
		t.Run("proposer "+tc.name, func(t *testing.T) {
			h := f.handler(nil, []*cltypes.ProposerSlashing{f.proposerSlashing(t, f.deneb, 0)})
			attester, proposer, _, _ := h.getBlockOperations(tc.s, tc.s.Slot())
			require.Zero(t, attester.Len())
			require.Equal(t, tc.selected, proposer.Len())
			if tc.selected > 0 {
				requireBodyOperationsValid(t, tc.s, attester, proposer)
			}
		})
	}
}

func TestGetBlockOperationsSkipsSlashingWithOneInvalidSignature(t *testing.T) {
	f := newSlashingForks(t)
	other, err := bls.GenerateKey()
	require.NoError(t, err)
	forged := common.Bytes96(other.Sign([]byte("forged")).Bytes())
	for i := range 2 {
		t.Run("attestation "+string(rune('1'+i)), func(t *testing.T) {
			slashing := f.attesterSlashing(t, f.fulu, 2)
			[]*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2}[i].Signature = forged
			attester, _, _, _ := f.handler([]*cltypes.AttesterSlashing{slashing}, nil).getBlockOperations(f.fulu, f.fulu.Slot())
			require.Zero(t, attester.Len())
		})
		t.Run("header "+string(rune('1'+i)), func(t *testing.T) {
			slashing := f.proposerSlashing(t, f.fulu, f.fulu.Slot())
			[]*cltypes.SignedBeaconBlockHeader{slashing.Header1, slashing.Header2}[i].Signature = forged
			_, proposer, _, _ := f.handler(nil, []*cltypes.ProposerSlashing{slashing}).getBlockOperations(f.fulu, f.fulu.Slot())
			require.Zero(t, proposer.Len())
		})
	}
}

func TestGetBlockOperationsSelectsValidSlashingAfterStaleOne(t *testing.T) {
	f := newSlashingForks(t)
	staleAttester := f.attesterSlashing(t, f.deneb, 0)
	validAttester := f.attesterSlashing(t, f.electra, 1)
	staleProposer := f.proposerSlashing(t, f.deneb, 0)
	validProposer := f.proposerSlashing(t, f.electra, f.electra.Slot())

	for _, tc := range []struct {
		name             string
		attester         []*cltypes.AttesterSlashing
		proposer         []*cltypes.ProposerSlashing
		selectedAttester *cltypes.AttesterSlashing
		selectedProposer *cltypes.ProposerSlashing
	}{
		{"attester after stale attester", []*cltypes.AttesterSlashing{staleAttester, validAttester}, nil, validAttester, nil},
		{"proposer after stale attester", []*cltypes.AttesterSlashing{staleAttester}, []*cltypes.ProposerSlashing{validProposer}, nil, validProposer},
		{"proposer after stale proposer", nil, []*cltypes.ProposerSlashing{staleProposer, validProposer}, nil, validProposer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := f.handler(tc.attester, tc.proposer)
			require.True(t, slices.Equal(tc.attester, h.operationsPool.AttesterSlashingsPool.Raw()))
			require.True(t, slices.Equal(tc.proposer, h.operationsPool.ProposerSlashingsPool.Raw()))
			attester, proposer, _, _ := h.getBlockOperations(f.fulu, f.fulu.Slot())
			if tc.selectedAttester != nil {
				require.Equal(t, 1, attester.Len())
				want, err := tc.selectedAttester.HashSSZ()
				require.NoError(t, err)
				got, err := attester.Get(0).HashSSZ()
				require.NoError(t, err)
				require.Equal(t, want, got)
			} else {
				require.Zero(t, attester.Len())
			}
			if tc.selectedProposer != nil {
				require.Equal(t, 1, proposer.Len())
				require.Equal(t, tc.selectedProposer, proposer.Get(0))
			} else {
				require.Zero(t, proposer.Len())
			}
			requireBodyOperationsValid(t, f.fulu, attester, proposer)
		})
	}
}
