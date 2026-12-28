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
	"context"
	"encoding/binary"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/devgenesis"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	mock_services2 "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

const boundaryBenchValidators = 1_100_000

type epochBoundaryBenchFixture struct {
	handler     *ApiHandler
	fcu         *mock_services2.ForkChoiceStorageMock
	headRoot    common.Hash
	precomputed *state.CachingBeaconState
	requested   uint64
}

func newEpochBoundaryBenchFixture(b *testing.B) epochBoundaryBenchFixture {
	b.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = math.MaxUint64
	cfg.GloasForkEpoch = math.MaxUint64
	cfg.InitializeForkSchedule()

	head, _, err := devgenesis.BuildGenesisState("duties-bench", 64, &cfg, 1, common.Hash{0x80})
	require.NoError(b, err)
	for i := head.ValidatorLength(); i < boundaryBenchValidators; i++ {
		var pubkey common.Bytes48
		binary.LittleEndian.PutUint64(pubkey[:], uint64(i))
		validator := solid.NewValidatorFromParameters(pubkey, [32]byte{0x01}, cfg.MaxEffectiveBalance, false, 0, 0, math.MaxUint64, math.MaxUint64)
		require.NoError(b, head.AddValidator(validator, cfg.MaxEffectiveBalance))
		head.AddCurrentEpochParticipationFlags(cltypes.ParticipationFlags(0))
		head.AddPreviousEpochParticipationFlags(cltypes.ParticipationFlags(0))
		head.AddInactivityScore(0)
	}
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	cfg.InitializeForkSchedule()
	require.NoError(b, head.UpgradeToFulu())
	require.NoError(b, head.UpgradeToGloas())
	require.Equal(b, clparams.GloasVersion, head.Version())

	const headEpoch = uint64(3)
	require.NoError(b, head.SetSlot((headEpoch+1)*cfg.SlotsPerEpoch-1))
	_, err = head.HashSSZ()
	require.NoError(b, err)

	precomputed, err := head.Copy()
	require.NoError(b, err)
	require.NoError(b, transition.DefaultMachine.ProcessSlots(precomputed, (headEpoch+1)*cfg.SlotsPerEpoch))
	_, err = precomputed.HashSSZ()
	require.NoError(b, err)

	headRoot := common.Hash{0x82}
	syncedData := synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(b, syncedData.OnHeadStateWithBlockRoot(head, headRoot))
	fcu := &mock_services2.ForkChoiceStorageMock{}
	clock := eth_clock.NewEthereumClockWithNow(0, common.Hash{}, &cfg, func() time.Time {
		return time.Unix(int64((headEpoch+1)*cfg.SlotsPerEpoch*cfg.SecondsPerSlot), 0)
	})
	return epochBoundaryBenchFixture{
		handler:     &ApiHandler{beaconChainCfg: &cfg, ethClock: clock, forkchoiceStore: fcu, syncedData: syncedData},
		fcu:         fcu,
		headRoot:    headRoot,
		precomputed: precomputed,
		requested:   headEpoch + 2,
	}
}

func (f epochBoundaryBenchFixture) request(method string, body string) *http.Request {
	r := httptest.NewRequestWithContext(context.Background(), method, "/", strings.NewReader(body))
	routeCtx := chi.NewRouteContext()
	routeCtx.URLParams.Add("epoch", strconv.FormatUint(f.requested, 10))
	return r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, routeCtx))
}

func BenchmarkEpochBoundaryDuties(b *testing.B) {
	fixture := newEpochBoundaryBenchFixture(b)
	requests := map[string]func() error{
		"proposer": func() error {
			_, err := fixture.handler.getDutiesProposerForVersion(fixture.request(http.MethodGet, ""), false)
			return err
		},
		"ptc": func() error {
			_, err := fixture.handler.PostEthV1ValidatorDutiesPtc(httptest.NewRecorder(), fixture.request(http.MethodPost, `["1","2","3"]`))
			return err
		},
	}
	for _, name := range []string{"proposer", "ptc"} {
		run := requests[name]
		b.Run(name, func(b *testing.B) {
			for _, precomputed := range []bool{true, false} {
				label := "advance"
				fixture.fcu.NextEpochState = nil
				if precomputed {
					label = "precomputed"
					fixture.fcu.NextEpochStateParentRoot, fixture.fcu.NextEpochState = fixture.headRoot, fixture.precomputed
				}
				b.Run(label, func(b *testing.B) {
					b.ReportAllocs()
					require.NoError(b, run())
					for b.Loop() {
						if err := run(); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}
