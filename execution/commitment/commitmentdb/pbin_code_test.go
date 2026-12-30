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

package commitmentdb_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/commitment"
)

func pbinTestCode(n int) []byte {
	code := make([]byte, n)
	for i := range code {
		code[i] = byte(n + i)
	}
	return code
}

func TestPBinSharedDomainsCommitsCodeBearingAccount(t *testing.T) {
	cfg := commitment.DefaultTrieConfig()
	cfg.Variant = commitment.VariantBinPatriciaTrie

	code := pbinTestCode(1000)
	addr := pbinCodeSizeAddr(8)
	acc := pbinCodeSizeAccount(crypto.Keccak256Hash(code))

	sd, tx := pbinCodeSizeSharedDomains(t, []execctx.SharedDomainOption{execctx.WithTrieConfig(cfg)}, addr, acc, code)
	withCode, err := sd.ComputeCommitment(t.Context(), tx, false, 0, 0, "pbin-code", nil)
	require.NoError(t, err)

	// Chunk leaves are part of what is committed, not a side table.
	short := pbinTestCode(1)
	shortSd, shortTx := pbinCodeSizeSharedDomains(t,
		[]execctx.SharedDomainOption{execctx.WithTrieConfig(cfg)}, addr, pbinCodeSizeAccount(crypto.Keccak256Hash(short)), short)
	withShortCode, err := shortSd.ComputeCommitment(t.Context(), shortTx, false, 0, 0, "pbin-code-short", nil)
	require.NoError(t, err)
	require.NotEqual(t, withShortCode, withCode)
}

// The account header holds the first 128 code chunks; this code is one byte
// past that, so it spills into the code zone.
func TestPBinSharedDomainsCommitsCodeBeyondHeader(t *testing.T) {
	cfg := commitment.DefaultTrieConfig()
	cfg.Variant = commitment.VariantBinPatriciaTrie

	code := pbinTestCode(128*31 + 1)
	addr := pbinCodeSizeAddr(9)
	sd, tx := pbinCodeSizeSharedDomains(t,
		[]execctx.SharedDomainOption{execctx.WithTrieConfig(cfg)}, addr, pbinCodeSizeAccount(crypto.Keccak256Hash(code)), code)

	overflowing, err := sd.ComputeCommitment(t.Context(), tx, false, 0, 0, "pbin-code-overflow", nil)
	require.NoError(t, err)

	// Dropping the spilling byte must change the root: the overflow chunk is
	// committed, not silently left out.
	header := code[:len(code)-1]
	headerSd, headerTx := pbinCodeSizeSharedDomains(t,
		[]execctx.SharedDomainOption{execctx.WithTrieConfig(cfg)}, addr, pbinCodeSizeAccount(crypto.Keccak256Hash(header)), header)
	withinHeader, err := headerSd.ComputeCommitment(t.Context(), headerTx, false, 0, 0, "pbin-code-header", nil)
	require.NoError(t, err)
	require.NotEqual(t, withinHeader, overflowing)
}
