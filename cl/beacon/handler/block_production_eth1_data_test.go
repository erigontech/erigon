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
	"math/big"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
)

func stateEth1Data() *cltypes.Eth1Data {
	return &cltypes.Eth1Data{
		Root:         common.Hash{0x01},
		DepositCount: 7,
		BlockHash:    common.Hash{0x02},
	}
}

func TestProduceBeaconBodyUsesTheStateEth1DataFromFulu(t *testing.T) {
	t.Run("Fulu", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		engine := execution_client.NewMockExecutionEngine(ctrl)
		engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return([]byte{1}, true, nil)
		_, blocks, _, _, postState, h, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
		cfg := h.beaconChainCfg
		baseBlock := blocks[len(blocks)-1].Block
		cfg.FuluForkEpoch = (baseBlock.Slot + 1) / cfg.SlotsPerEpoch
		cfg.InitializeForkSchedule()
		h.engine = engine
		baseRoot, err := baseBlock.HashSSZ()
		require.NoError(t, err)
		postState.SetEth1Data(stateEth1Data())
		payload := cltypes.NewEth1BlockFromExecutionHeader(postState.LatestExecutionPayloadHeader(), clparams.FuluVersion, cfg)
		engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.FuluVersion).Return(payload, &engine_types.BlobsBundle{}, nil, big.NewInt(1), nil)

		body, _, err := h.produceBeaconBody(t.Context(), baseBlock.Slot, baseRoot, postState, baseBlock.Slot+1, common.Bytes96{0xc0}, common.Hash{})

		require.NoError(t, err)
		require.Equal(t, clparams.FuluVersion, body.Version)
		require.Equal(t, stateEth1Data(), body.Eth1Data)
	})

	t.Run("Gloas", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newParentProduction(t)
			f.baseState.SetEth1Data(stateEth1Data())
			f.start(t, cltypes.NewExecutionRequestsWithVersion(f.handler.beaconChainCfg, clparams.GloasVersion), 0, cltypes.PayloadStatusEmpty)

			body := f.produce(t)

			require.Equal(t, stateEth1Data(), body.Eth1Data)
		})
	})
}
