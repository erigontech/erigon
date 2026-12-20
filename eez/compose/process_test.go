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

package compose

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/types"
)

// TestProcessHaltsOnRefusal: a sequencer that refuses the composer halts
// its process, which reports the refusal and stops cleanly.
func TestProcessHaltsOnRefusal(t *testing.T) {
	h := signedHarness(t)
	other := testConfig
	other.L2BlockTimeMs++
	client, err := NewClient("http://"+h.addr, nil, other, testSequencer, testDomain, "test", log.New())
	require.NoError(t, err)
	halted := make(chan error, 1)
	p := NewProcess(client, 8, func(err error) { halted <- err }, log.New())
	p.Produce(ProducerConfig{Composer: &fakeComposer{}})
	require.NoError(t, p.Start())
	require.ErrorIs(t, receive(t, halted), ErrRefused)
	require.ErrorIs(t, p.Err(), ErrRefused)
	require.NoError(t, p.Stop())
}

// TestLocalComposerJoinsAFullTable: MaxComposers others leave the composer in
// the sequencer's process its place.
func TestLocalComposerJoinsAFullTable(t *testing.T) {
	h := signedHarness(t)
	for i := range MaxComposers {
		require.NotNil(t, next(t, h.subscribe(t, testConfig, secretOf(byte(i+1)))).GetWelcome())
	}
	p := NewProcess(NewLocalClient(h.server, "own", log.New()), 0, func(err error) { t.Error(err) }, log.New())
	p.Produce(ProducerConfig{Composer: &fakeComposer{}})
	require.NoError(t, p.Start())
	require.Eventually(t, func() bool { return p.Client().Peers() == 1 }, 5*time.Second, time.Millisecond)
	require.NoError(t, p.Stop())
}

// TestLocalComposerBuildsTheSequencersBlock: the composer in the sequencer's
// process answers its tickets with no head to follow: once the node reports
// the parent as its head and the sequencer has signed it. Stopped, it leaves
// the sequencer without a composer.
func TestLocalComposerBuildsTheSequencersBlock(t *testing.T) {
	h := signedHarness(t)
	parent := sealedChain(1)[0]
	var lines bytes.Buffer
	logger := log.New()
	logger.SetHandler(log.LvlFilterHandler(log.LvlWarn, log.StreamHandler(&lines, log.LogfmtFormat())))
	h.server.logger = logger
	p := NewProcess(NewLocalClient(h.server, "own", logger), 0, func(err error) { t.Error(err) }, log.New())
	require.Nil(t, p.Heads())
	p.Produce(ProducerConfig{
		Header: func(context.Context, common.Hash) (*types.Header, error) { return parent.Header(), nil },
		Propose: func(_ context.Context, parent *types.Header, ts uint64) (*types.Block, error) {
			in := inputs(parent)
			return types.NewBlock(&types.Header{Number: *uint256.NewInt(in.Number), ParentHash: in.ParentHash, Time: ts, GasLimit: in.GasLimit}, nil, nil, nil, nil, nil), nil
		},
		Composer: &fakeComposer{},
	})
	require.NoError(t, p.Start())
	require.Eventually(t, func() bool { return p.Client().Peers() == 1 }, 5*time.Second, time.Millisecond)
	p.Moved(parent.Hash())
	h.heads.sign(parent)
	b, err := h.remote.Build(t.Context(), sequencer.Live, parent.Header(), parent.Time()+2, 2*time.Second)
	require.NoError(t, err)
	require.Equal(t, []common.Hash{b.Hash()}, h.imported)
	require.NoError(t, p.Stop())
	require.Empty(t, lines.String(), "neither a head it does not follow nor its stop is remarked")
	require.Eventually(t, func() bool {
		h.remote.mu.Lock()
		defer h.remote.mu.Unlock()
		return len(h.remote.sessions.connected()) == 0
	}, 5*time.Second, time.Millisecond)
	_, err = h.remote.Build(t.Context(), sequencer.Live, parent.Header(), parent.Time()+2, 2*time.Second)
	require.ErrorContains(t, err, "no composer is connected")
}
