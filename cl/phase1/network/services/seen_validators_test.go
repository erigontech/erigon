package services

import (
	"testing"

	"github.com/erigontech/erigon/common"
	"github.com/stretchr/testify/require"
)

func TestSeenValidatorsRememberHighIndexSparsely(t *testing.T) {
	var seen seenValidators
	var signature common.Bytes96
	signature[0] = 1

	seen.remember(2_000_000, signature)

	require.Equal(t, 1, len(seen.signatures))
	require.True(t, seen.signatureMatches(2_000_000, signature))
}
