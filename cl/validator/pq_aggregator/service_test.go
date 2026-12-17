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

package pq_aggregator

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/utils/pqcrypto"
	"github.com/erigontech/erigon/common"
)

// fakeClock releases the waits that are due when the time is set.
type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []fakeWaiter
}

type fakeWaiter struct {
	at      time.Time
	release chan struct{}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) set(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = now
	var waiting []fakeWaiter
	for _, w := range c.waiters {
		if w.at.After(now) {
			waiting = append(waiting, w)
		} else {
			close(w.release)
		}
	}
	c.waiters = waiting
}

func (c *fakeClock) waitUntil(ctx context.Context, at time.Time) error {
	c.mu.Lock()
	if !at.After(c.now) {
		c.mu.Unlock()
		return nil
	}
	release := make(chan struct{})
	c.waiters = append(c.waiters, fakeWaiter{at: at, release: release})
	c.mu.Unlock()
	select {
	case <-release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// fixture is a PQ head state at slot 2 with 64 validators, so each slot of epoch 0 has one committee of 2
// validators. Both members of the slot 1 committee have XMSS keys and are its aggregators, in committee order.
type fixture struct {
	cfg        *clparams.BeaconChainConfig
	headState  *state.CachingBeaconState
	committee  []uint64
	keys       map[uint64]*leanpq.XmssSecretKey
	data       *solid.AttestationData
	ethClock   eth_clock.EthereumClock
	clock      *fakeClock
	slotStart  time.Time
	pool       *pool.PQAttestationPool
	syncedData *synced_data.SyncedDataManager
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.PQForkEpoch = 0, 0, 0, 0, 0
	s := state.New(&cfg)
	s.SetVersion(clparams.PQVersion)
	pqForkVersion := utils.Uint32ToBytes4(uint32(cfg.PQForkVersion))
	s.SetFork(&cltypes.Fork{PreviousVersion: pqForkVersion, CurrentVersion: pqForkVersion})
	require.NoError(t, s.SetSlot(2))
	newValidator := func() solid.Validator {
		v := solid.NewValidatorPQ()
		v.SetEffectiveBalance(cfg.MaxEffectiveBalance)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		return v
	}
	for range 64 {
		require.NoError(t, s.AddValidator(newValidator(), cfg.MaxEffectiveBalance))
	}
	committee, err := s.GetBeaconCommitee(1, 0)
	require.NoError(t, err)
	require.Len(t, committee, 2)
	f := &fixture{cfg: &cfg, headState: s, keys: make(map[uint64]*leanpq.XmssSecretKey)}
	for i, index := range committee {
		key, err := leanpq.XmssSecretKeyFromSeed([32]byte{byte(i + 1)})
		require.NoError(t, err)
		t.Cleanup(key.Close)
		pubkey, err := key.PublicKey()
		require.NoError(t, err)
		var padded common.Bytes48
		copy(padded[16:], pubkey[:])
		v := newValidator()
		v.SetPublicKey(padded)
		s.SetValidatorAtIndex(int(index), v)
		f.committee = append(f.committee, uint64(index))
		f.keys[uint64(index)] = key
	}
	window := solid.NewAggregationCommitteeWindow(int((2 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch))
	for i := range window.Length() {
		window.Set(i, &solid.AggregationCommittees{Committees: [][]uint64{{}}})
	}
	window.Set(int(cfg.SlotsPerEpoch)+1, &solid.AggregationCommittees{Committees: [][]uint64{f.committee}})
	s.SetAggregationCommitteeWindow(window)

	f.data = &solid.AttestationData{Slot: 1, BeaconBlockRoot: common.Hash{0x01}, Target: solid.Checkpoint{Root: common.Hash{0x02}}}
	f.syncedData = synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, f.syncedData.OnHeadState(s))
	genesis := uint64(time.Now().Unix())
	f.ethClock = eth_clock.NewEthereumClock(genesis, common.Hash{}, &cfg)
	f.slotStart = f.ethClock.GetSlotTime(f.data.Slot)
	f.clock = &fakeClock{now: f.slotStart}
	f.pool = pool.NewPQAttestationPool()
	return f
}

func (f *fixture) service(t *testing.T) *Service {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s := NewService(ctx, f.cfg, f.ethClock, f.syncedData, f.pool)
	s.now, s.waitUntil = f.clock.Now, f.clock.waitUntil
	return s
}

func (f *fixture) at(ms uint64) time.Time {
	return f.slotStart.Add(time.Duration(ms) * time.Millisecond)
}

func (f *fixture) dataRoot(t *testing.T) common.Hash {
	t.Helper()
	root, err := f.data.HashSSZ()
	require.NoError(t, err)
	return root
}

func (f *fixture) addSingle(t *testing.T, attester uint64) {
	t.Helper()
	domain, err := fork.ComputeDomainAtEpoch(f.cfg, f.cfg.DomainBeaconAttester, 0, f.headState.GenesisValidatorsRoot())
	require.NoError(t, err)
	message, err := fork.ComputeSigningRoot(f.data, domain)
	require.NoError(t, err)
	sig, err := f.keys[attester].Sign(message, uint32(pqcrypto.AttestationLeafIndex(0)))
	require.NoError(t, err)
	require.True(t, f.pool.AddSingle(&solid.SingleAttestation{AttesterIndex: attester, Data: f.data, XMSSSignature: sig[:]}))
}

func (f *fixture) requireValidAggregate(t *testing.T, aggregate *pool.PQAggregate, bits byte) {
	t.Helper()
	require.NotNil(t, aggregate)
	require.Equal(t, []byte{bits}, aggregate.Attestation.AggregationBits.Bytes())
	require.Equal(t, []int{0}, aggregate.Attestation.CommitteeBits.GetOnIndices())
	statements, err := state.GetAttestationStatements(f.headState, aggregate.Attestation)
	require.NoError(t, err)
	require.NoError(t, pqcrypto.VerifyAggregates(statements, aggregate.Proof))
}

func TestAggregatorsProveAtTheCutoffOfTheirPosition(t *testing.T) {
	f := newFixture(t)
	s := f.service(t)
	first, second := f.committee[0], f.committee[1]
	require.NoError(t, s.AddDuty(f.data.Slot, 0, second))
	require.NoError(t, s.AddDuty(f.data.Slot, 0, first))
	f.addSingle(t, first)

	f.clock.set(f.at(f.cfg.AggregationCutoffMs(0) - 1))
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err := s.Aggregate(ctx, f.data.Slot, 0, f.dataRoot(t))
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// Position 0 collects until its cutoff, so an attestation that comes later goes only to position 1.
	f.clock.set(f.at(f.cfg.AggregationCutoffMs(0)))
	aggregate, err := s.Aggregate(t.Context(), f.data.Slot, 0, f.dataRoot(t))
	require.NoError(t, err)
	f.requireValidAggregate(t, aggregate, 0b101)
	f.addSingle(t, second)

	// Until the broadcast time of position 1, a request gets the aggregate of position 0.
	f.clock.set(f.at(f.cfg.AggregateDueMsPQ(0)))
	aggregate, err = s.Aggregate(t.Context(), f.data.Slot, 0, f.dataRoot(t))
	require.NoError(t, err)
	f.requireValidAggregate(t, aggregate, 0b101)

	f.clock.set(f.at(f.cfg.AggregateDueMsPQ(1)))
	aggregate, err = s.Aggregate(t.Context(), f.data.Slot, 0, f.dataRoot(t))
	require.NoError(t, err)
	f.requireValidAggregate(t, aggregate, 0b111)

	aggregate, err = s.Aggregate(t.Context(), f.data.Slot, 0, common.Hash{0xff})
	require.NoError(t, err)
	require.Nil(t, aggregate)
}

func TestAggregatorReusesACoveringAggregate(t *testing.T) {
	f := newFixture(t)
	f.addSingle(t, f.committee[0])
	f.addSingle(t, f.committee[1])
	committeeBits := solid.NewBitVector(int(f.cfg.MaxCommitteesPerSlotPQ))
	require.NoError(t, committeeBits.SetBitAt(0, true))
	received := &solid.Attestation{
		Data:            f.data,
		CommitteeBits:   committeeBits,
		AggregationBits: solid.BitlistFromBytes([]byte{0b111}, int(f.cfg.MaxValidatorsPerCommittee*f.cfg.MaxCommitteesPerSlotPQ)),
	}
	added, err := f.pool.AddAggregate(pool.PQAggregate{Attestation: received, Proof: []byte{1}})
	require.NoError(t, err)
	require.True(t, added)

	s := f.service(t)
	require.NoError(t, s.AddDuty(f.data.Slot, 0, f.committee[0]))
	f.clock.set(f.at(f.cfg.AggregateDueMsPQ(0)))
	aggregate, err := s.Aggregate(t.Context(), f.data.Slot, 0, f.dataRoot(t))
	require.NoError(t, err)
	require.Equal(t, &pool.PQAggregate{Attestation: received, Proof: []byte{1}}, aggregate)
}

func TestAggregatorWithoutAttestations(t *testing.T) {
	f := newFixture(t)
	s := f.service(t)
	// A request with no registered aggregator is served as position 0.
	f.clock.set(f.at(f.cfg.AggregateDueMsPQ(0)))
	aggregate, err := s.Aggregate(t.Context(), f.data.Slot, 0, f.dataRoot(t))
	require.NoError(t, err)
	require.Nil(t, aggregate)
}

func TestAggregatorDuties(t *testing.T) {
	f := newFixture(t)
	s := f.service(t)
	notAggregator := uint64(0)
	for slices.Contains(f.committee, notAggregator) {
		notAggregator++
	}
	require.ErrorIs(t, s.AddDuty(f.data.Slot, 0, notAggregator), ErrNotAggregator)

	// A slot after the next epoch has no duty yet, so a request for it schedules nothing.
	farSlot := 3 * f.cfg.SlotsPerEpoch
	f.clock.set(f.ethClock.GetSlotTime(farSlot))
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	aggregate, err := s.Aggregate(ctx, farSlot+2*f.cfg.SlotsPerEpoch, 0, f.dataRoot(t))
	require.NoError(t, err)
	require.Nil(t, aggregate)

	// A validator client subscribes to its whole epoch again, so a slot that is gone does not come back.
	f.clock.set(f.ethClock.GetSlotTime(f.data.Slot + 3))
	require.NoError(t, s.AddDuty(f.data.Slot, 0, f.committee[0]))
	aggregate, err = s.Aggregate(t.Context(), f.data.Slot, 0, f.dataRoot(t))
	require.NoError(t, err)
	require.Nil(t, aggregate)
}
