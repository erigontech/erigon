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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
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
