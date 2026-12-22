package utils

import (
	"testing"

	"github.com/erigontech/erigon/common"
	"github.com/stretchr/testify/require"
)

func TestIsValidMerkleBranchInvalidBounds(t *testing.T) {
	var leaf common.Hash
	var root [32]byte

	require.NotPanics(t, func() {
		require.False(t, IsValidMerkleBranch(leaf, nil, 1, 0, root))
	})
	require.NotPanics(t, func() {
		require.False(t, IsValidMerkleBranch(leaf, make([]common.Hash, 1), 2, 0, root))
	})
	require.NotPanics(t, func() {
		require.False(t, IsValidMerkleBranch(leaf, make([]common.Hash, 65), 65, 0, root))
	})
}
