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

// Vectors are computed by an SSZ reference written in Python from the Izar spec containers.
const pqValidator7Root = "0x628de7b509ec955d35df67a9f2373d5f8475d6934a6c83790286b52a8dcac811"

const pqValidator7SSZ = "0x030708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e4748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e8788898a8b8c8d8e8f909192939495969798999a070050d6dc01000007405973070000000107000000000000000800000000000000ffffffffffffffff0a00000000000000"

var pqValidatorSetRoots = map[int]string{
	1:   "0xaebd4643dcb608f76242d67d3cdf49894de1dc6321d863dd0fd32aab8baafb6f",
	85:  "0x587d83d1e2a5163893c1dd03ab13ff7bb92acfd9404200508e8a566cbff54cc9",
	400: "0x6044854a3cf8600c35ef6f5e67a424059a58c5e3c4eb61f76e0db3459ebae4e6",
}

var pqValidatorSetSHA256 = map[int]string{
	1:   "0xfc6d91aea1030c6a5462b7843399dbaa9b0b289da267b7dbf2baa22e11748f57",
	85:  "0x99e8f486d6398fc09f010f5fa6928f11e306a9f1b7d32d94f69a398271376cf0",
	400: "0xaa9ec36c2707110f324ed27a4df1ba21b97c90db3dd26883809524c710e9f1ae",
}

func pqBytes40(b int) (o common.Bytes40) {
	for i := range o {
		o[i] = byte(b + i)
	}
	return o
}

func pqAddress(b int) (o common.Address) {
	for i := range o {
		o[i] = byte(b + i)
	}
	return o
}

func pqValidatorSSZ(i int) []byte {
	pk, vrf, addr := pqBytes40(i), pqBytes40(i+0x40), pqAddress(i+0x80)
	enc := []byte{byte(i % 4)}
	enc = append(append(append(enc, pk[:]...), vrf[:]...), addr[:]...)
	enc = binary.LittleEndian.AppendUint64(enc, 2048_000_000_000+uint64(i))
	enc = binary.LittleEndian.AppendUint64(enc, 32_000_000_000+uint64(i))
	enc = append(enc, byte(i%2))
	for _, e := range []uint64{uint64(i), uint64(i + 1), math.MaxUint64, uint64(i + 3)} {
		enc = binary.LittleEndian.AppendUint64(enc, e)
	}
	return enc
}

func TestValidatorPQ(t *testing.T) {
	enc := pqValidatorSSZ(7)
	require.Equal(t, pqValidator7SSZ, hexutil.Encode(enc))
	v := NewValidatorPQ()
	require.NoError(t, v.DecodeSSZ(enc, int(clparams.IzarVersion)))
	require.Equal(t, ValidatorSizePQ, v.EncodingSizeSSZ())

	require.Equal(t, uint8(3), v.Version())
	require.Equal(t, pqBytes40(7), v.XMSSPublicKey())
	require.Equal(t, enc[1:41], v.PublicKeyBytes())
	var requestKey [48]byte
	copy(requestKey[8:], enc[1:41])
	require.Equal(t, requestKey, v.PublicKey())
	require.Equal(t, pqBytes40(7+0x40), v.VrfRoot())
	require.Equal(t, pqAddress(7+0x80), v.ExecutionAddress())
	require.Equal(t, uint64(2048_000_000_007), v.MaxEffectiveBalance())
	require.Equal(t, common.Hash{}, v.WithdrawalCredentials())
	require.Equal(t, uint64(32_000_000_007), v.EffectiveBalance())
	require.True(t, v.Slashed())
	require.Equal(t, uint64(7), v.ActivationEligibilityEpoch())
	require.Equal(t, uint64(8), v.ActivationEpoch())
	require.Equal(t, uint64(math.MaxUint64), v.ExitEpoch())
	require.Equal(t, uint64(10), v.WithdrawableEpoch())

	view := v.View()
	require.Equal(t, uint8(3), view.Version())
	require.Equal(t, pqAddress(7+0x80), view.ExecutionAddress())
	require.Equal(t, uint64(2048_000_000_007), view.MaxEffectiveBalance())

	root, err := v.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(pqValidator7Root), common.Hash(root))
	var leaf [32]byte
	validatorLeaf(v, leaf[:])
	require.Equal(t, root, leaf)

	out, err := v.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)

	built := NewValidatorPQ()
	built.SetVersion(3)
	built.SetPublicKey(requestKey)
	built.SetVrfRoot(pqBytes40(7 + 0x40))
	built.SetExecutionAddress(pqAddress(7 + 0x80))
	built.SetMaxEffectiveBalance(2048_000_000_007)
	built.SetWithdrawalCredentials(common.Hash{0x01})
	built.SetEffectiveBalance(32_000_000_007)
	built.SetSlashed(true)
	built.SetActivationEligibilityEpoch(7)
	built.SetActivationEpoch(8)
	built.SetExitEpoch(math.MaxUint64)
	built.SetWithdrawableEpoch(10)
	require.Equal(t, v, built)
	require.Len(t, v.Clone().(Validator), ValidatorSizePQ)

	copied := NewValidatorPQ()
	v.CopyTo(copied)
	require.Equal(t, v, copied)
}

func TestValidatorBLSHasNoIzarFields(t *testing.T) {
	v := goldenValidator(0x11, 0x22, 32_000_000_000, false, 0, 0, math.MaxUint64, math.MaxUint64)
	before := v.Clone().(Validator)
	copy(before, v)
	v.SetVersion(1)
	v.SetExecutionAddress(common.Address{0x01})
	v.SetMaxEffectiveBalance(1)
	require.Equal(t, before, v)
	require.Zero(t, v.Version())
	require.Equal(t, common.Address{}, v.ExecutionAddress())
	require.Zero(t, v.MaxEffectiveBalance())
}

func TestValidatorPQJSON(t *testing.T) {
	v := NewValidatorPQ()
	require.NoError(t, v.DecodeSSZ(pqValidatorSSZ(7), 0))
	enc, err := json.Marshal(v)
	require.NoError(t, err)
	pk, vrf, addr := pqBytes40(7), pqBytes40(7+0x40), pqAddress(7+0x80)
	require.JSONEq(t, `{"version":"3","pubkey":"`+hexutil.Encode(pk[:])+`","vrf_root":"`+hexutil.Encode(vrf[:])+`","execution_address":"`+hexutil.Encode(addr[:])+
		`","max_effective_balance":"2048000000007","effective_balance":"32000000007","slashed":true,"activation_eligibility_epoch":"7","activation_epoch":"8",`+
		`"exit_epoch":"18446744073709551615","withdrawable_epoch":"10"}`, string(enc))

	var decoded Validator
	require.NoError(t, json.Unmarshal(enc, &decoded))
	require.Equal(t, v, decoded)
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
	enc[ValidatorSizePQ-33] = 2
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
