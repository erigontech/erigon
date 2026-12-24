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

package antiquary

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

func everySlotWord(slot uint64) ([]byte, []byte, error) {
	word := make([]byte, length.Hash)
	binary.BigEndian.PutUint64(word, slot)
	return nil, word, nil
}

func dumpSlotWord(slot uint64) ([]byte, []byte, error) {
	if slot%clparams.SlotsPerDump != 0 {
		return nil, nil, nil
	}
	return everySlotWord(slot)
}

func mergeStateGetters() map[string]snapshotsync.KeyValueGetter {
	return map[string]snapshotsync.KeyValueGetter{kv.BlockRoot: everySlotWord, kv.BalancesDump: dumpSlotWord}
}

func openStateSnapshots(t *testing.T, dirs datadir.Dirs, getters map[string]snapshotsync.KeyValueGetter) *snapshotsync.CaplinStateSnapshots {
	t.Helper()
	s := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs,
		snapshotsync.SnapshotTypes{KeyValueGetters: getters}, log.New())
	t.Cleanup(s.Close)
	require.NoError(t, s.OpenFolder())
	return s
}

func writeStateFiles(t *testing.T, dirs datadir.Dirs, to, width uint64) {
	t.Helper()
	writer := openStateSnapshots(t, dirs, mergeStateGetters())
	for end := width; end <= to; end += width {
		require.NoError(t, writer.DumpCaplinState(t.Context(), end, width, 0, dirs, 1, log.LvlDebug, log.New()))
		require.NoError(t, writer.OpenFolder())
	}
}

func stateFileRanges(t *testing.T, s *snapshotsync.CaplinStateSnapshots, table string) string {
	t.Helper()
	view := s.View()
	defer view.Close()
	var ranges snapshotsync.Ranges
	for _, sn := range view.VisibleSegments(table) {
		ranges = append(ranges, snapshotsync.NewRange(sn.From(), sn.To()))
	}
	return ranges.String()
}

func stepRanges(to, width uint64) string {
	var ranges snapshotsync.Ranges
	for from := uint64(0); from < to; from += width {
		ranges = append(ranges, snapshotsync.NewRange(from, from+width))
	}
	return ranges.String()
}

func TestDumpCaplinStateIfDueWritesTenThousandSlotFiles(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeStateFiles(t, dirs, 10_000, 10_000)
	a := &Antiquary{
		snapgen:            true,
		stateSn:            openStateSnapshots(t, dirs, mergeStateGetters()),
		sn:                 &freezeblocks.CaplinSnapshots{},
		dirs:               dirs,
		logger:             log.New(),
		statePruneDisabled: true,
		currentState:       state.New(&clparams.MainnetBeaconConfig),
	}
	due := uint64(10_000 + safetyMargin + 2*10_000)

	require.NoError(t, a.currentState.SetSlot(due-1))
	dumpedTo, err := a.dumpCaplinStateIfDue(t.Context())
	require.NoError(t, err)
	require.Zero(t, dumpedTo)
	require.Equal(t, stepRanges(10_000, 10_000), stateFileRanges(t, a.stateSn, kv.BlockRoot))

	require.NoError(t, a.currentState.SetSlot(due))
	dumpedTo, err = a.dumpCaplinStateIfDue(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(20_000), dumpedTo)
	require.Equal(t, stepRanges(20_000, 10_000), stateFileRanges(t, a.stateSn, kv.BlockRoot))
	require.Equal(t, stepRanges(20_000, 10_000), stateFileRanges(t, a.stateSn, kv.BalancesDump))
}
