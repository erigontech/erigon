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

package solid

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// Vectors are computed by an SSZ reference written in Python from the PQ spec containers.
const pqValidator7Root = "0x883a658e825ce1130df6251f5426973aba4f8040a2709492af20eb9760be7ce4"

var pqValidatorSetRoots = map[int]string{
	1:   "0xfa09e25b21c7a1dbc96ee475d3de353f62b9b45aff7d2ad86a03b1202c78489b",
	85:  "0x2d1d2d20c219cf84cc1bf7bf39c36f40de450348a872de8ecc607d4511eab9e0",
	400: "0x5d48f5e2ed5ac2fbaebe2bddcbef9ec9f9d8ad72e209daeba0a4febc05c62ba2",
}

var pqValidatorSetSHA256 = map[int]string{
	1:   "0xc8b188e1331d79ce27fb13ed2d45742c95ba09f0cc03df4ae7678d47eca8c369",
	85:  "0xf9c155a1c0d380695d7bc9d26a18cb00a8b1a5d98390196f05dabc290e925f53",
	400: "0xd0d11a4fe068746e22e31210ab692b8dccc29522343e6d1bfb249a2d4a9a66cb",
}

func pqBytes32(b int) (o [32]byte) {
	for i := range o {
		o[i] = byte(b + i)
	}
	return o
}

func pqBytes40(b int) (o common.Bytes40) {
	for i := range o {
		o[i] = byte(b + i)
	}
	return o
}

func pqValidatorSSZ(i int) []byte {
	pk, vrf, wc := pqBytes40(i), pqBytes40(i+0x40), pqBytes32(i+0x80)
	enc := append(append(append([]byte{}, pk[:]...), vrf[:]...), wc[:]...)
	enc = binary.LittleEndian.AppendUint64(enc, 32_000_000_000+uint64(i))
	enc = append(enc, byte(i%2))
	for _, e := range []uint64{uint64(i), uint64(i + 1), math.MaxUint64, uint64(i + 3)} {
		enc = binary.LittleEndian.AppendUint64(enc, e)
	}
	return enc
}

func TestValidatorPQ(t *testing.T) {
	enc := pqValidatorSSZ(7)
	v := NewValidatorPQ()
	require.NoError(t, v.DecodeSSZ(enc, int(clparams.IzarVersion)))
	require.Equal(t, ValidatorSizePQ, v.EncodingSizeSSZ())

	require.Equal(t, pqBytes40(7), v.XMSSPublicKey())
	var requestKey [48]byte
	copy(requestKey[8:], enc[:40])
	require.Equal(t, requestKey, v.PublicKey())
	require.Equal(t, pqBytes40(7+0x40), v.VrfRoot())
	require.Equal(t, common.Hash(pqBytes32(7+0x80)), v.WithdrawalCredentials())
	require.Equal(t, uint64(32_000_000_007), v.EffectiveBalance())
	require.True(t, v.Slashed())
	require.Equal(t, uint64(7), v.ActivationEligibilityEpoch())
	require.Equal(t, uint64(8), v.ActivationEpoch())
	require.Equal(t, uint64(math.MaxUint64), v.ExitEpoch())
	require.Equal(t, uint64(10), v.WithdrawableEpoch())

	root, err := v.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(pqValidator7Root), common.Hash(root))

	out, err := v.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)

	built := NewValidatorPQ()
	built.SetPublicKey(requestKey)
	built.SetVrfRoot(pqBytes40(7 + 0x40))
	built.SetWithdrawalCredentials(pqBytes32(7 + 0x80))
	built.SetEffectiveBalance(32_000_000_007)
	built.SetSlashed(true)
	built.SetActivationEligibilityEpoch(7)
	built.SetActivationEpoch(8)
	built.SetExitEpoch(math.MaxUint64)
	built.SetWithdrawableEpoch(10)
	require.Equal(t, v, built)
	require.Len(t, v.Clone().(Validator), ValidatorSizePQ)
}

func TestValidatorPQJSON(t *testing.T) {
	v := NewValidatorPQ()
	require.NoError(t, v.DecodeSSZ(pqValidatorSSZ(7), 0))
	enc, err := json.Marshal(v)
	require.NoError(t, err)
	pk, vrf, wc := pqBytes40(7), pqBytes40(7+0x40), pqBytes32(7+0x80)
	require.JSONEq(t, `{"pubkey":"`+hexutil.Encode(pk[:])+`","vrf_root":"`+hexutil.Encode(vrf[:])+`","withdrawal_credentials":"`+hexutil.Encode(wc[:])+
		`","effective_balance":"32000000007","slashed":true,"activation_eligibility_epoch":"7","activation_epoch":"8",`+
		`"exit_epoch":"18446744073709551615","withdrawable_epoch":"10"}`, string(enc))
}

func TestValidatorSetPQ(t *testing.T) {
	for n, wantRoot := range pqValidatorSetRoots {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			var enc []byte
			for i := range n {
				enc = append(enc, pqValidatorSSZ(i)...)
			}
			require.Equal(t, common.HexToHash(pqValidatorSetSHA256[n]), common.Hash(sha256.Sum256(enc)))

			newSet := func() *ValidatorSet {
				s := NewValidatorSet(1 << 40)
				s.SetProgressiveHashing(true)
				s.SetPQLayout(true)
				return s
			}
			decoded, streamed, appended := newSet(), newSet(), newSet()
			require.NoError(t, decoded.DecodeSSZ(enc, int(clparams.IzarVersion)))
			require.NoError(t, streamed.DecodeSSZFrom(bytes.NewReader(enc), len(enc), int(clparams.IzarVersion)))
			for i := range n {
				appended.Append(Validator(pqValidatorSSZ(i)))
			}
			for name, s := range map[string]*ValidatorSet{"decoded": decoded, "streamed": streamed, "appended": appended} {
				require.Equal(t, n, s.Length(), name)
				require.Equal(t, len(enc), s.EncodingSizeSSZ(), name)
				out, err := s.EncodeSSZ(nil)
				require.NoError(t, err, name)
				require.Equal(t, enc, out, name)
				root, err := s.HashSSZProgressive()
				require.NoError(t, err, name)
				require.Equal(t, common.HexToHash(wantRoot), common.Hash(root), name)
				require.Equal(t, pqBytes40(n-1), s.Get(n-1).XMSSPublicKey(), name)
				require.Equal(t, pqBytes40(n-1+0x40), s.Get(n-1).VrfRoot(), name)
			}

			copied := newSet()
			decoded.CopyTo(copied)
			copied.SetExitEpochForValidatorAtIndex(n-1, 99)
			mutated := bytes.Clone(enc)
			binary.LittleEndian.PutUint64(mutated[len(mutated)-16:], 99)
			fresh := newSet()
			require.NoError(t, fresh.DecodeSSZ(mutated, int(clparams.IzarVersion)))
			want, err := fresh.HashSSZProgressive()
			require.NoError(t, err)
			got, err := copied.HashSSZProgressive()
			require.NoError(t, err)
			require.Equal(t, want, got)
			require.Equal(t, uint64(99), copied.Get(n-1).ExitEpoch())
			require.Equal(t, uint64(math.MaxUint64), decoded.Get(n-1).ExitEpoch())
		})
	}
}

func TestValidatorSetPQRejects(t *testing.T) {
	s := NewValidatorSet(1 << 40)
	s.SetPQLayout(true)
	require.Error(t, s.DecodeSSZ(make([]byte, ValidatorSize), int(clparams.IzarVersion)))

	enc := pqValidatorSSZ(0)
	enc[120] = 2
	require.ErrorContains(t, s.DecodeSSZFrom(bytes.NewReader(enc), len(enc), int(clparams.IzarVersion)), "slashed byte")
}

func TestValidatorSetPQLayoutDropsRecords(t *testing.T) {
	s := NewValidatorSet(16)
	s.Append(NewValidator())
	s.SetPQLayout(true)
	require.Zero(t, s.Length())
	s.Append(NewValidatorPQ())
	require.Equal(t, ValidatorSizePQ, s.EncodingSizeSSZ())
	require.Panics(t, func() { s.Append(NewValidator()) })
	require.Panics(t, func() { s.Set(0, NewValidator()) })
}
