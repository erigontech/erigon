package execctx

import (
	"bufio"
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
)

func TestSlotOracleRoundTrip(t *testing.T) {
	var out bytes.Buffer
	r := &slotRecorder{w: bufio.NewWriter(&out)}
	defer slotOracleBlock.Store(0)
	slotOracleBlock.Store(7)
	r.add([]byte("a"), []byte("v1"), 3)
	r.add([]byte("a"), []byte("v1"), 3)
	r.add([]byte("b"), nil, 0)
	r.add([]byte("c"), []byte("x"), 1)
	r.add([]byte("c"), []byte("y"), 1)
	slotOracleBlock.Store(8)
	r.add([]byte("a"), []byte("v2"), 4)
	require.NoError(t, r.w.Flush())

	m, recs, conflicts, err := loadSlotOracle(&out)
	require.NoError(t, err)
	require.Equal(t, 6, recs)
	require.Equal(t, 1, conflicts)
	require.Len(t, m, 3)

	defer func() { slotOracle = nil }()
	slotOracle = m
	for _, c := range []struct {
		bn   uint64
		k    string
		v    []byte
		step kv.Step
		ok   bool
	}{{7, "a", []byte("v1"), 3, true}, {8, "a", []byte("v2"), 4, true}, {7, "b", nil, 0, true}, {7, "c", nil, 0, false}, {9, "a", nil, 0, false}} {
		slotOracleBlock.Store(c.bn)
		v, step, ok := slotOracleGet([]byte(c.k))
		require.Equal(t, c.ok, ok, "%d %s", c.bn, c.k)
		require.Equal(t, c.v, v)
		require.Equal(t, c.step, step)
	}
}
