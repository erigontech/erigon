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

package registry

import (
	"context"
	"errors"
	"testing"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	clgossip "github.com/erigontech/erigon/cl/gossip"
	forkchoice_mock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
)

func TestAttesterSlashingTopicIgnoresSubjectSlotBeforeDecoding(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = 2
	subjectSlot := 2 * cfg.SlotsPerEpoch
	for _, tc := range []struct {
		name        string
		storeSlot   uint64
		enforce     bool
		undecodable bool
		ignored     bool
	}{
		{name: "subject slot, valid message", storeSlot: subjectSlot, enforce: true, ignored: true},
		{name: "subject slot, undecodable message", storeSlot: subjectSlot, enforce: true, undecodable: true, ignored: true},
		{name: "before Gloas, undecodable message", storeSlot: subjectSlot - 1, enforce: true, undecodable: true},
		{name: "before Gloas, valid message", storeSlot: subjectSlot - 1, enforce: true},
		{name: "enforcement off, valid message", storeSlot: subjectSlot},
	} {
		t.Run(tc.name, func(t *testing.T) {
			forkChoice := forkchoice_mock.NewForkChoiceStorageMock(t)
			forkChoice.SlotVal = tc.storeSlot
			forkChoice.RejectsAttesterSlashingsFn = func(slot uint64) bool { return tc.enforce && cfg.AttesterSlashingsDisabled(slot) }
			gm, m := newGossipManagerWithOneService(t, clgossip.TopicNameAttesterSlashing)
			if !tc.ignored {
				if tc.undecodable {
					m.attesterSlashing.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, errors.New("bad ssz"))
				} else {
					m.attesterSlashing.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(decodeNew[cltypes.AttesterSlashing])
					m.attesterSlashing.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, *uint64, *cltypes.AttesterSlashing) error { return nil })
				}
			}

			registerMockServices(t, gm, m, forkChoice)

			err := gm.Publish(t.Context(), clgossip.TopicNameAttesterSlashing, []byte("slashing"))

			switch {
			case tc.ignored:
				require.EqualError(t, err, pubsub.RejectValidationIgnored)
			case tc.undecodable:
				require.EqualError(t, err, pubsub.RejectValidationFailed)
			default:
				require.NoError(t, err)
			}
		})
	}
}
