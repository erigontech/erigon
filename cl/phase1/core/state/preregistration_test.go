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

package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// Vectors are computed by a Python reference of the Izar spec functions.
func TestLegacyKeysIzar(t *testing.T) {
	bytes40 := func(s string) common.Bytes40 { return common.Bytes40(hexutil.MustDecode(s)) }
	bytes48 := func(s string) common.Bytes48 { return common.Bytes48(hexutil.MustDecode(s)) }
	legacy := bytes48("0x800102000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000")
	seq := bytes48("0xa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecf")
	wc1 := common.Hash{0x01, 12: 0xee}
	wc2 := common.Hash{0x02, 12: 0xee}

	require.Equal(t, bytes40("0xf94aff5a1680301d72538c4a31a31018bae2afe7278059fd8a0bd8efa639e4fc0000000000000000"), ComputeLegacyXMSSPubkey(legacy))
	require.Equal(t, bytes40("0xcec9d5d9cd1a1e2ea0ae5a9f65bc66a4fe2dae1ae25fea38618f779bd3e26bcc0000000000000000"), ComputeLegacyVrfRoot(legacy))
	require.Equal(t, bytes40("0x5475af0a7e770e2e37f501461a33a1e317e81b8173b790d54615453727a9ed8b0000000000000000"), ComputeDepositPubkey(legacy, wc1))
	require.Equal(t, bytes40("0x73a4d3c6934c1463a080d6db549475f6ae5d470aee33ebb11b048ce16896ef520000000000000000"), ComputeDepositPubkey(legacy, wc2))
	require.Equal(t, bytes40("0x9efdfcb6c1d621b6ea33d3d8cf93c080c0be8af2b97a12654e5078a271ff0f4a0000000000000000"), ComputeLegacyXMSSPubkey(seq))
	require.Equal(t, bytes40("0xa3e5828021df28d5800460d32e4ea156bf4195f819d42925afebf61b0fd0d2d60000000000000000"), ComputeLegacyVrfRoot(seq))
	require.Equal(t, bytes40("0xd3c41f6f85d4a74f7ca11ea168333d50c8bc210f0b47df06f43f279a834d82670000000000000000"), ComputeDepositPubkey(seq, wc1))

	xmss := PadXMSSPubkey(common.Bytes40{0x11, 39: 0x22})
	require.False(t, IsLegacyPubkey(xmss))
	require.Equal(t, common.Bytes40{0x11, 39: 0x22}, ComputeDepositPubkey(xmss, wc1))

	require.Equal(t, ComputeLegacyVrfRoot(legacy), ComputeDepositVrfRoot(&solid.PendingDeposit{PubKey: legacy, WithdrawalCredentials: wc1}))
	signature := common.Bytes96{0x55, 39: 0x66, 40: 0x77}
	require.Equal(t, common.Bytes40(signature[:40]), ComputeDepositVrfRoot(&solid.PendingDeposit{PubKey: xmss, Signature: signature}))
}

func TestIsPendingValidatorPQUsesWithdrawalCredentials(t *testing.T) {
	legacy := common.Bytes48{0x80, 0x01}
	wc := common.Hash{0x01, 12: 0xee}
	deposits := solid.NewPendingDepositList(&clparams.MainnetBeaconConfig)
	deposits.Append(&solid.PendingDeposit{PubKey: legacy, WithdrawalCredentials: wc})

	require.True(t, IsPendingValidatorPQ(deposits, ComputeDepositPubkey(legacy, wc)))
	require.False(t, IsPendingValidatorPQ(deposits, ComputeDepositPubkey(legacy, common.Hash{0x01, 12: 0xef})))
	require.False(t, IsPendingValidatorPQ(deposits, ComputeLegacyXMSSPubkey(legacy)))
}
