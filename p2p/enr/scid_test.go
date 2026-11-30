package enr

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSCID_RoundTripsThroughARecord(t *testing.T) {
	var want SCID
	for i := range want {
		want[i] = byte(i + 1)
	}

	var r Record
	r.Set(want)

	var got SCID
	require.NoError(t, r.Load(&got))
	require.Equal(t, want, got)
}

// The whole point of a 32-byte digest over its base58 spelling is that the
// record has barely any room left.
func TestSCID_CostsLessThanFortyBytesInTheRecord(t *testing.T) {
	var before, after Record
	before.Set(BT(42))
	after.Set(BT(42))

	var id SCID
	for i := range id {
		id[i] = byte(i)
	}
	after.Set(id)

	require.NoError(t, signTest([]byte{5}, &before))
	require.NoError(t, signTest([]byte{5}, &after))

	var b1, b2 bytes.Buffer
	require.NoError(t, before.EncodeRLP(&b1))
	require.NoError(t, after.EncodeRLP(&b2))

	cost := b2.Len() - b1.Len()
	require.LessOrEqual(t, cost, 40, "scid entry costs %d bytes", cost)
	require.Greater(t, cost, 32)
}

func TestSCID_AbsentFromARecordIsNotAnError(t *testing.T) {
	var r Record
	r.Set(BT(42))

	var got SCID
	err := r.Load(&got)
	require.Error(t, err)
	require.True(t, IsNotFound(err), "a node without an identity simply has no scid entry")
}
