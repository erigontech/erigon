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
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/metrics"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	clgossip "github.com/erigontech/erigon/cl/gossip"
	p2p_mock "github.com/erigontech/erigon/cl/p2p/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/gossip"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	service_mock "github.com/erigontech/erigon/cl/phase1/network/services/mock_services"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

// graftSignal reports when a sender adds the node to its mesh, so its publishes reach the node.
type graftSignal chan struct{}

func (g graftSignal) Trace(event *pubsubpb.TraceEvent) {
	if event.GetType() == pubsubpb.TraceEvent_GRAFT {
		select {
		case g <- struct{}{}:
		default:
		}
	}
}

// validatedTrace counts the messages a node finished validating, accepted or not.
type validatedTrace struct{ n atomic.Int64 }

func (v *validatedTrace) Trace(event *pubsubpb.TraceEvent) {
	switch event.GetType() {
	case pubsubpb.TraceEvent_DELIVER_MESSAGE, pubsubpb.TraceEvent_REJECT_MESSAGE:
		v.n.Add(1)
	}
}

// A peer that sends a window's worth of attestations that end in IGNORE must not use up the budget of other peers:
// an attestation ignored by the budget is also dropped when other peers relay it.
func TestAttestationGossipBudgetIsPerPeer(t *testing.T) {
	const budget = 250 // the floor, with no head state
	beaconConfig := clparams.BeaconConfigs[chainspec.MainnetChainID]
	networkConfig := clparams.NetworkConfigs[chainspec.MainnetChainID]
	ctrl := gomock.NewController(t)
	digest := common.Bytes4{0x11, 0x22, 0x33, 0x44}
	name := clgossip.TopicNameBeaconAttestation(0)
	topic := fmt.Sprintf("/eth2/%x/%s/%s", digest, name, clgossip.SSZSnappyCodec)

	newHost := func(tracer pubsub.EventTracer) (host.Host, *pubsub.PubSub) {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = h.Close() })
		options := []pubsub.Option{
			pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign), pubsub.WithNoAuthor(), pubsub.WithPeerOutboundQueueSize(1024),
			pubsub.WithMessageIdFn(func(m *pubsubpb.Message) string { id := sha256.Sum256(m.Data); return string(id[:20]) }),
		}
		if tracer != nil {
			options = append(options, pubsub.WithEventTracer(tracer))
		}
		ps, err := pubsub.NewGossipSub(t.Context(), h, options...)
		require.NoError(t, err)
		return h, ps
	}
	validated := &validatedTrace{}
	node, nodePubsub := newHost(validated)

	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().CurrentForkDigest().Return(digest, nil).AnyTimes()
	clock.EXPECT().StateVersionByForkDigest(digest).Return(clparams.Phase0Version, nil).AnyTimes()
	clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	clock.EXPECT().GetCurrentSlot().Return(uint64(0)).AnyTimes()
	clock.EXPECT().GetEpochAtSlot(gomock.Any()).Return(uint64(0)).AnyTimes()
	clock.EXPECT().ComputeForkDigest(gomock.Any()).Return(digest, nil).AnyTimes()
	p2pManager := p2p_mock.NewMockP2PManager(ctrl)
	p2pManager.EXPECT().Pubsub().Return(nodePubsub).AnyTimes()
	p2pManager.EXPECT().Host().Return(nil).AnyTimes()
	p2pManager.EXPECT().BandwidthCounter().Return(metrics.NewBandwidthCounter()).AnyTimes()
	p2pManager.EXPECT().MarkPeerUseful(gomock.Any()).AnyTimes()
	gm := gossip.NewGossipManager(t.Context(), p2pManager, &beaconConfig, &networkConfig, clock, false, 0, datasize.MB, datasize.MB, false)
	t.Cleanup(func() { _ = gm.Close() })

	// Messages starting with "ignored" end in IGNORE, as an attestation for an old slot does; others are accepted.
	attestationService := service_mock.NewMockAttestationService(ctrl)
	attestationService.EXPECT().Names().Return([]string{name})
	var payloads sync.Map
	var decoded, accepted atomic.Int64
	attestationService.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ peer.ID, data []byte, _ clparams.StateVersion) (*services.AttestationForGossip, error) {
			decoded.Add(1)
			attestation := new(services.AttestationForGossip)
			payloads.Store(attestation, bytes.HasPrefix(data, []byte("ignored")))
			return attestation, nil
		}).AnyTimes()
	attestationService.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ *uint64, attestation *services.AttestationForGossip) error {
			if ignored, _ := payloads.Load(attestation); ignored.(bool) {
				return fmt.Errorf("%w: attestation slot is too old", services.ErrIgnore)
			}
			accepted.Add(1)
			return nil
		}).AnyTimes()
	registerWithAttestationService(t, ctrl, gm, clock, &beaconConfig, func() uint64 { return 0 }, attestationService)
	require.NoError(t, gm.SubscribeWithExpiry(name, time.Now().Add(time.Minute)))

	join := func() *pubsub.Topic {
		grafted := make(graftSignal, 1)
		sender, ps := newHost(grafted)
		require.NoError(t, sender.Connect(t.Context(), peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()}))
		handle, err := ps.Join(topic)
		require.NoError(t, err)
		sub, err := handle.Subscribe()
		require.NoError(t, err)
		t.Cleanup(sub.Cancel)
		select {
		case <-grafted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the mesh")
		}
		return handle
	}
	attacker, honest := join(), join()

	// One message at a time: a burst overflows the node's validation queue, which drops messages before any validator.
	for i := range budget + 10 {
		require.NoError(t, attacker.Publish(t.Context(), utils.CompressSnappy([]byte(fmt.Sprintf("ignored-%d", i)))))
		require.Eventually(t, func() bool { return validated.n.Load() == int64(i+1) }, 5*time.Second, time.Millisecond)
	}
	require.EqualValues(t, budget, decoded.Load(), "the attacker's messages beyond its budget are ignored before decoding")

	require.NoError(t, honest.Publish(t.Context(), utils.CompressSnappy([]byte("attestation"))))
	require.Eventually(t, func() bool { return accepted.Load() == 1 }, 5*time.Second, 10*time.Millisecond,
		"an honest peer's attestation is processed after another peer used its whole budget")
}
