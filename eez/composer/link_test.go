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

package composer

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/seqsig"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
)

func (c windowChain) CanonicalBlock(_ context.Context, hash common.Hash) (*types.Block, error) {
	for _, b := range c {
		if b.Hash() == hash {
			return b, nil
		}
	}
	return nil, nil
}

// link has the settlement s of f's window on blocks, whose head is the Sync
// block's parent, ask f's composer over compose.v1: in the same process, or
// over gRPC as remote.
func (f *crossFixture) link(t *testing.T, s *Settlement, blocks windowChain, remote bool) {
	t.Helper()
	sync := f.w.sync.Header()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	config := compose.Config{
		RollupID: 1, L2ChainID: f.w.config.ChainID.Uint64(), GenesisHash: common.Hash{3}, Registry: common.Address{4}, EEZL2: common.Address{5},
		L1BlockTimeMs: 12_000, L2BlockTimeMs: 2_000, ChainSpecDigest: common.Hash{8}, BlockRulesVersion: compose.BlockRulesVersion,
	}
	domain := seqsig.Domain{ChainID: config.L2ChainID, Registry: config.Registry, RollupID: config.RollupID}
	signer, err := sequencer.NewHeadSigner(sequencer.SignerConfig{Key: key, Domain: domain, Blocks: blocks}, log.New())
	require.NoError(t, err)
	require.NoError(t, signer.Start())
	t.Cleanup(func() { _ = signer.Stop() })
	composers := compose.NewRemote(compose.RemoteConfig{
		RollupID: config.RollupID, L1ChainID: chain.TestChainOsakaConfig.ChainID.Uint64(), L2ChainID: config.L2ChainID,
		Inputs: func(parent *types.Header) deriver.HeaderInputs {
			return deriver.HeaderInputs{Number: parent.Number.Uint64() + 1, ParentHash: parent.Hash(), Time: sync.Time, GasLimit: sync.GasLimit, MixDigest: sync.MixDigest}
		},
		Header: blocks.HeaderByNumber,
	}, log.New())
	server := compose.NewServer(config, signer.Address(), signer, blocks, composers, log.New())
	client, heads := compose.NewLocalClient(server, "in-process", log.New()), 0
	if remote {
		lis, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		g := server.GRPC(nil)
		go func() { _ = g.Serve(lis) }()
		t.Cleanup(g.Stop)
		client, err = compose.NewClient("http://"+lis.Addr().String(), nil, config, signer.Address(), domain, "remote", log.New())
		require.NoError(t, err)
		heads = 8
	}
	p := compose.NewProcess(client, heads, func(err error) { t.Errorf("refused: %v", err) }, log.New())
	p.Produce(compose.ProducerConfig{
		Header: func(ctx context.Context, hash common.Hash) (*types.Header, error) {
			b, err := blocks.CanonicalBlock(ctx, hash)
			if b == nil {
				return nil, err
			}
			return b.Header(), err
		},
		Propose: func(context.Context, *types.Header, uint64) (*types.Block, error) {
			return nil, errors.New("no block ticket is issued")
		},
		Composer: f.c,
	})
	require.NoError(t, p.Start())
	t.Cleanup(func() { _ = p.Stop() })
	signer.Moved(sync.ParentHash)
	p.Moved(sync.ParentHash)
	require.Eventually(t, func() bool { return client.Peers() == 1 }, 5*time.Second, time.Millisecond)
	s.ComposeWith(composers)
}

// TestSettlementAsksItsComposerOverTheLink: in one process and across gRPC
// alike, the settlement proves, signs and posts the rich Sync block its
// composer answers, and charges the block's transactions for a proof that
// failed, before it asks again.
func TestSettlementAsksItsComposerOverTheLink(t *testing.T) {
	for _, remote := range []bool{false, true} {
		t.Run(map[bool]string{false: "in process", true: "grpc"}[remote], func(t *testing.T) {
			f := newCrossFixture(t)
			trigger := f.hold(t, 0, f.call.Source, f.call.Data)
			s, prover, poster, blocks := f.poster(t, nil)
			f.link(t, s, blocks, remote)
			ask := func() sequencer.Composed {
				return s.ComposeSyncSlot(t.Context(), blocks.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
			}

			prover.err = status.Error(codes.DeadlineExceeded, "too late")
			require.Nil(t, ask().Block)
			require.Eventually(t, func() bool { return counts(f.pool)[0].attempts == 1 }, 5*time.Second, time.Millisecond, "charged by the outcome frame")

			prover.err = nil
			sync := ask().Block
			require.NotNil(t, sync)
			require.Len(t, sync.Transactions(), 1)
			require.Equal(t, &seqsig.BlockID{Number: sync.NumberU64(), Hash: sync.Hash()}, built(f.pool, trigger))
			blocks[sync.NumberU64()] = sync
			s.SyncCommitted(t.Context(), sync.Header())
			require.Eventually(t, func() bool {
				poster.mu.Lock()
				defer poster.mu.Unlock()
				return len(poster.bundles) == 1 && len(poster.bundles[0]) == 2 && poster.bundles[0][1] == trigger.Hash
			}, 5*time.Second, time.Millisecond)
		})
	}
}
