package stages

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type stallRangePeer struct {
	chainTipAncestorSentinel
}

func (s *stallRangePeer) SendRequest(ctx context.Context, req *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	return s.SendPeerRequest(ctx, &sentinelproto.RequestDataWithPeer{Pid: ancestorPeer, Topic: req.Topic, Data: req.Data})
}

func TestForwardSyncRewindCannotMarkHeadStalled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newForwardSyncTipFixture(t, 400, true)
		head, _ := newChildOnEmptyParent(t, f.cfg.beaconCfg, f.tip, 400)
		newer, _ := newChildOnEmptyParent(t, f.cfg.beaconCfg, head, 401)
		store := f.cfg.forkChoice
		store.OnTick(f.currentSlot * f.cfg.beaconCfg.SecondsPerSlot * 1000)
		require.NoError(t, store.OnBlock(t.Context(), head, false, false, false))
		require.Equal(t, head.Block.Slot, store.HighestSeen())
		_, selectedSlot, err := store.GetHead(nil)
		require.NoError(t, err)
		require.Equal(t, store.HighestSeen(), selectedSlot)
		require.False(t, store.StallObserved(f.currentSlot))

		peer := &stallRangePeer{chainTipAncestorSentinel{
			t: t, clock: f.clock, cfg: f.cfg.beaconCfg, serve: servingChain(0, f.tip, head, newer),
		}}
		f.cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), peer, f.cfg.beaconCfg, f.clock)
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, forwardSync(ctx, log.Root(), f.cfg, Args{}), context.DeadlineExceeded)
		require.Len(t, peer.requests, 1)
		request := peer.requests[0]
		if observed := store.StallObserved(f.currentSlot); observed {
			t.Fatalf("StallObserved = %t, want false (request %d..%d, highest seen %d, peer has %d)", observed, request.start, request.start+request.count-1, store.HighestSeen(), newer.Block.Slot)
		}
	})
}
