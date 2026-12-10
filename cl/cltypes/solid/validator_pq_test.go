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

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// Vectors are computed by an SSZ reference written in Python from the PQ spec containers.
const pqValidator7Root = "0x1fd5e39a4b59b2ec2750519e665b218a129e4b2a37febaeee61fd7185d617724"

var pqValidatorSetRoots = map[int]string{
	1:   "0x69094f157c3f772bbc74b682b04912c924397898c836c4b21c40a50e762742fb",
	85:  "0xf0c1722a4449523285cad72846325dad1ea1848138fe7cecf61c478f72fc89cd",
	400: "0x9feda4ea150ea48bfe12e71d49eee97e17491fb882560320bebe22a5e9aff24b",
}

var pqValidatorSetSHA256 = map[int]string{
	1:   "0x0d0848c980412dc8166af4d2e39b117a5a0ecfa6b5bc3f8e6e1671e63fdd0d1d",
	85:  "0xca1736e7a3bf4dba98eec3129dde642c5d3dce4b8d03d34d79e5dc1aa9a84abe",
	400: "0x3880181fc34ec15bd48a4966c15c8021c8e8b0a30cf165b7daaf13056806000a",
}

func pqBytes32(b int) (o [32]byte) {
	for i := range o {
		o[i] = byte(b + i)
	}
	return o
}

func pqValidatorSSZ(i int) []byte {
	pk, vrf, wc := pqBytes32(i), pqBytes32(i+0x40), pqBytes32(i+0x80)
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
	require.NoError(t, v.DecodeSSZ(enc, 0))
	require.Equal(t, ValidatorSizePQ, v.EncodingSizeSSZ())

	require.Equal(t, pqBytes32(7), v.XMSSPublicKey())
	var requestKey [48]byte
	copy(requestKey[16:], enc[:32])
	require.Equal(t, requestKey, v.PublicKey())
	require.Equal(t, common.Hash(pqBytes32(7+0x40)), v.VrfRoot())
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
	built.SetVrfRoot(pqBytes32(7 + 0x40))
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
	pk, vrf, wc := pqBytes32(7), pqBytes32(7+0x40), pqBytes32(7+0x80)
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
			require.NoError(t, decoded.DecodeSSZ(enc, 0))
			require.NoError(t, streamed.DecodeSSZFrom(bytes.NewReader(enc), len(enc)))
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
				require.Equal(t, pqBytes32(n-1), s.Get(n-1).XMSSPublicKey(), name)
				require.Equal(t, common.Hash(pqBytes32(n-1+0x40)), s.Get(n-1).VrfRoot(), name)
			}

			copied := newSet()
			decoded.CopyTo(copied)
			copied.SetExitEpochForValidatorAtIndex(n-1, 99)
			mutated := bytes.Clone(enc)
			binary.LittleEndian.PutUint64(mutated[len(mutated)-16:], 99)
			fresh := newSet()
			require.NoError(t, fresh.DecodeSSZ(mutated, 0))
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
	require.Error(t, s.DecodeSSZ(make([]byte, ValidatorSize), 0))

	enc := pqValidatorSSZ(0)
	enc[104] = 2
	require.ErrorContains(t, s.DecodeSSZFrom(bytes.NewReader(enc), len(enc)), "slashed byte")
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
