package solid

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common/ssz"
)

func pqKey(b byte) []byte {
	pk := goldenPubkey(b)
	return pk[:32]
}

func pqValidatorFixture() Validator {
	return NewValidatorWithKey(
		pqKey(0x41),
		goldenHash(0x42),
		31_000_000_000,
		true,
		2, 3, 4, 5,
	)
}

func TestValidatorLayouts(t *testing.T) {
	bls, ok := LayoutForRecordLen(ValidatorSize)
	require.True(t, ok)
	require.Equal(t, 48, bls.PubKeySize)
	require.False(t, bls.HasVrfRoot)
	require.Equal(t, 8, bls.HashLeafCount())

	pq, ok := LayoutForRecordLen(MaxValidatorSize)
	require.True(t, ok)
	require.Equal(t, 32, pq.PubKeySize)
	require.True(t, pq.HasVrfRoot)
	require.Equal(t, 9, pq.HashLeafCount())
	require.Equal(t, 137, pq.RecordSize())

	_, ok = LayoutForRecordLen(0)
	require.False(t, ok)
	_, ok = LayoutForRecordLen(120)
	require.False(t, ok)
	_, ok = LayoutForRecordLen(136)
	require.False(t, ok)
	_, ok = LayoutForRecordLen(138)
	require.False(t, ok)
}

func TestLayoutForVersion(t *testing.T) {
	for version := int(clparams.Phase0Version); version <= int(clparams.HighestStateVersion); version++ {
		layout, err := LayoutForVersion(version)
		require.NoError(t, err)
		require.Equal(t, ValidatorSize, layout.RecordSize())
	}
	_, err := LayoutForVersion(int(clparams.HighestStateVersion) + 1)
	require.Error(t, err)
	_, err = LayoutForVersion(255)
	require.Error(t, err)
	_, err = LayoutForVersion(-1)
	require.Error(t, err)
}

func TestValidatorSelfDescribingPQ(t *testing.T) {
	v := pqValidatorFixture()
	require.Len(t, []byte(v), 137)
	_, err := v.Layout()
	require.NoError(t, err)
	require.Equal(t, pqKey(0x41), v.PublicKeyBytes())
	require.Equal(t, goldenHash(0x42), v.WithdrawalCredentials())
	require.Equal(t, uint64(31_000_000_000), v.EffectiveBalance())
	require.True(t, v.Slashed())
	require.Equal(t, uint64(2), v.ActivationEligibilityEpoch())
	require.Equal(t, uint64(3), v.ActivationEpoch())
	require.Equal(t, uint64(4), v.ExitEpoch())
	require.Equal(t, uint64(5), v.WithdrawableEpoch())

	encoded, err := v.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Len(t, encoded, 137)

	decoded := make(Validator, 137)
	require.NoError(t, decoded.DecodeSSZ(encoded, int(clparams.Phase0Version)))
	require.Equal(t, v, decoded)

	clone := v.Clone().(Validator)
	require.Len(t, []byte(clone), 137)
	require.Equal(t, make(Validator, 137), clone)
}

func TestValidatorDecodeRejectsBadSizes(t *testing.T) {
	var empty Validator
	require.Error(t, empty.DecodeSSZ(make([]byte, ValidatorSize), 0))

	short := make(Validator, ValidatorSize)
	require.Error(t, short.DecodeSSZ(make([]byte, ValidatorSize-1), 0))
	require.Error(t, short.DecodeSSZ(make([]byte, MaxValidatorSize), 0))

	odd := make(Validator, 120)
	_, ok := LayoutForRecordLen(len(odd))
	require.False(t, ok)
	require.Nil(t, odd.PublicKeyBytes())

	for _, n := range []int{120, 138} {
		unregistered := make(Validator, n)
		require.Error(t, unregistered.DecodeSSZ(make([]byte, n), 0))
	}
}

func TestValidatorHashPQMatchesReference(t *testing.T) {
	v := pqValidatorFixture()
	root, err := v.HashSSZ()
	require.NoError(t, err)

	layout, err := v.Layout()
	require.NoError(t, err)
	flat := make([]byte, layout.HashLeafCount()*32)
	require.NoError(t, v.CopyHashBufferTo(flat))
	var want [32]byte
	require.NoError(t, merkle_tree.MerkleRootFromFlatLeavesWithLimit(flat, want[:], 16))
	require.Equal(t, want, root)
}

func TestCopyHashBufferClearsPrefill(t *testing.T) {
	for _, v := range []Validator{
		goldenValidator(0x11, 0x22, 32_000_000_000, false, 0, 0, math.MaxUint64, math.MaxUint64),
		pqValidatorFixture(),
	} {
		layout, err := v.Layout()
		require.NoError(t, err)
		size := layout.HashLeafCount() * 32

		zero := make([]byte, size)
		require.NoError(t, v.CopyHashBufferTo(zero))

		dirty := make([]byte, size)
		for i := range dirty {
			dirty[i] = 0xff
		}
		require.NoError(t, v.CopyHashBufferTo(dirty))
		require.Equal(t, zero, dirty)
	}
}

func TestValidatorSetPQRoundTrip(t *testing.T) {
	v0 := pqValidatorFixture()
	v1 := NewValidatorWithKey(pqKey(0x51), goldenHash(0x52), 30_000_000_000, false, 6, 7, math.MaxUint64, math.MaxUint64)

	set := NewValidatorSetWithSize(int(clparams.MainnetBeaconConfig.ValidatorRegistryLimit), MaxValidatorSize)
	set.Append(v0)
	set.Append(v1)
	require.Equal(t, 2, set.Length())
	require.Equal(t, 2*MaxValidatorSize, set.EncodingSizeSSZ())

	encoded, err := set.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Len(t, encoded, 2*MaxValidatorSize)

	decoded := NewValidatorSet(int(clparams.MainnetBeaconConfig.ValidatorRegistryLimit))
	require.NoError(t, decoded.decodeWithLayout(encoded, pqValidatorLayout))

	for _, set := range []*ValidatorSet{set, decoded} {
		require.NotPanics(t, func() {
			_, _ = set.HashSSZ()
		})
	}
}

func TestValidatorSetRejectsMixedRecordSize(t *testing.T) {
	set := NewValidatorSetWithSize(16, MaxValidatorSize)
	require.PanicsWithValue(t, "ValidatorSet -- Append: record size 121, want 137", func() {
		set.Append(NewValidator())
	})
	set.Append(pqValidatorFixture())
	require.PanicsWithValue(t, "ValidatorSet -- Set: record size 121, want 137", func() {
		set.Set(0, NewValidator())
	})
}

func TestValidatorSetDecodePicksLayoutByVersion(t *testing.T) {
	pq := pqValidatorFixture()

	set := NewValidatorSet(int(clparams.MainnetBeaconConfig.ValidatorRegistryLimit))
	encoded, err := pq.EncodeSSZ(nil)
	require.NoError(t, err)

	require.Equal(t, ssz.ErrBufferNotRounded, set.DecodeSSZ(encoded, int(clparams.Phase0Version)))
	require.NoError(t, set.decodeWithLayout(encoded, pqValidatorLayout))
	require.Equal(t, MaxValidatorSize, set.list.elemSize())
	require.Equal(t, pq.PublicKeyBytes(), set.Get(0).PublicKeyBytes())

	err = set.DecodeSSZ(encoded, 255)
	require.Error(t, err)
}

func TestValidatorSetLengthCollision(t *testing.T) {
	buf := make([]byte, MaxValidatorSize*ValidatorSize)
	require.Zero(t, len(buf)%ValidatorSize)

	blsSet := NewValidatorSet(int(clparams.MainnetBeaconConfig.ValidatorRegistryLimit))
	require.NoError(t, blsSet.DecodeSSZ(buf, int(clparams.Phase0Version)))
	require.Equal(t, MaxValidatorSize, blsSet.Length())

	pqSet := NewValidatorSetWithSize(int(clparams.MainnetBeaconConfig.ValidatorRegistryLimit), MaxValidatorSize)
	require.NoError(t, pqSet.decodeWithLayout(buf, pqValidatorLayout))
	require.Equal(t, ValidatorSize, pqSet.Length())

	require.Error(t, pqSet.decodeWithLayout(make([]byte, ValidatorSize), pqValidatorLayout))
}

func TestValidatorSetShareChunksRequiresSameSize(t *testing.T) {
	blsSet := NewValidatorSet(16)
	blsSet.Append(NewValidator())
	pqSet := NewValidatorSetWithSize(16, MaxValidatorSize)
	pqSet.Append(pqValidatorFixture())

	require.Zero(t, pqSet.ShareChunks(blsSet))
	require.False(t, pqSet.SamePubkeys(blsSet, 1))
}

func TestValidatorLeafMatchesHashSSZ(t *testing.T) {
	for _, v := range []Validator{
		goldenValidator(0x11, 0x22, 32_000_000_000, false, 0, 0, math.MaxUint64, math.MaxUint64),
		pqValidatorFixture(),
	} {
		want, err := v.HashSSZ()
		require.NoError(t, err)
		var got [32]byte
		validatorLeaf(v, got[:])
		require.Equal(t, want, got)
	}
}

func TestValidatorSetPQMethods(t *testing.T) {
	v0 := pqValidatorFixture()
	v1 := NewValidatorWithKey(pqKey(0x51), goldenHash(0x52), 30_000_000_000, false, 6, 7, math.MaxUint64, math.MaxUint64)

	set := NewValidatorSetWithSize(16, MaxValidatorSize)
	set.Append(v0)
	set.Append(v1)

	var keys [][]byte
	for _, v := range set.All(0, set.Length()) {
		keys = append(keys, append([]byte(nil), v.PublicKeyBytes()...))
	}
	require.Equal(t, [][]byte{pqKey(0x41), pqKey(0x51)}, keys)

	copied := NewValidatorSet(16)
	set.CopyTo(copied)
	require.Equal(t, set.EncodingSizeSSZ(), copied.EncodingSizeSSZ())
	require.Equal(t, v0.PublicKeyBytes(), copied.Get(0).PublicKeyBytes())
	require.True(t, set.SamePubkeys(copied, 2))

	clone := set.Clone().(*ValidatorSet)
	require.NotPanics(t, func() { clone.Append(pqValidatorFixture()) })
	require.Panics(t, func() { clone.Append(NewValidator()) })
}

func TestValidatorJSONBLS(t *testing.T) {
	v := goldenValidator(0x11, 0x22, 32_000_000_000, false, 0, 0, math.MaxUint64, math.MaxUint64)

	encoded, err := json.Marshal(v)
	require.NoError(t, err)
	require.Equal(t, `{"pubkey":"0x111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111","withdrawal_credentials":"0x2222222222222222222222222222222222222222222222222222222222222222","effective_balance":"32000000000","slashed":false,"activation_eligibility_epoch":"0","activation_epoch":"0","exit_epoch":"18446744073709551615","withdrawable_epoch":"18446744073709551615"}`, string(encoded))

	var decoded Validator
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.Equal(t, v, decoded)
}

func TestValidatorJSONPQ(t *testing.T) {
	v := pqValidatorFixture()
	root := goldenHash(0x33)
	copy(v[pqValidatorLayout.PubKeySize:], root[:])

	encoded, err := json.Marshal(v)
	require.NoError(t, err)
	require.Equal(t, `{"pubkey":"0x4141414141414141414141414141414141414141414141414141414141414141","vrf_root":"0x3333333333333333333333333333333333333333333333333333333333333333","withdrawal_credentials":"0x4242424242424242424242424242424242424242424242424242424242424242","effective_balance":"31000000000","slashed":true,"activation_eligibility_epoch":"2","activation_epoch":"3","exit_epoch":"4","withdrawable_epoch":"5"}`, string(encoded))

	var decoded Validator
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.Len(t, decoded, MaxValidatorSize)
	require.Equal(t, v, decoded)
}

func TestValidatorJSONVrfRootErrors(t *testing.T) {
	pq, err := json.Marshal(pqValidatorFixture())
	require.NoError(t, err)

	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(pq, &fields))

	delete(fields, "vrf_root")
	missing, err := json.Marshal(fields)
	require.NoError(t, err)
	var decoded Validator
	require.ErrorContains(t, json.Unmarshal(missing, &decoded), "vrf_root")

	fields["vrf_root"] = json.RawMessage(`"0x3333"`)
	short, err := json.Marshal(fields)
	require.NoError(t, err)
	require.ErrorContains(t, json.Unmarshal(short, &decoded), "vrf_root")

	bls, err := json.Marshal(goldenValidator(0x11, 0x22, 32_000_000_000, false, 0, 0, math.MaxUint64, math.MaxUint64))
	require.NoError(t, err)
	var blsFields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(bls, &blsFields))
	blsFields["vrf_root"] = json.RawMessage(`"0x3333333333333333333333333333333333333333333333333333333333333333"`)
	unexpected, err := json.Marshal(blsFields)
	require.NoError(t, err)
	require.ErrorContains(t, json.Unmarshal(unexpected, &decoded), "vrf_root")
}

func TestValidatorJSONExplicitEmptyPubkey(t *testing.T) {
	var decoded Validator
	require.ErrorContains(t, json.Unmarshal([]byte(`{"pubkey":"0x"}`), &decoded), "unsupported public key size 0")

	require.NoError(t, json.Unmarshal([]byte(`{}`), &decoded))
	require.Len(t, decoded, ValidatorSize)
}

func TestValidatorSetJSONBLSRoundTrip(t *testing.T) {
	v := goldenValidator(0x11, 0x22, 32_000_000_000, false, 0, 0, math.MaxUint64, math.MaxUint64)
	set := NewValidatorSet(16)
	set.Append(v)

	data, err := json.Marshal(set)
	require.NoError(t, err)

	decoded := NewValidatorSet(16)
	require.NoError(t, decoded.UnmarshalJSON(data))
	require.Equal(t, 1, decoded.Length())
	require.Equal(t, v, decoded.Get(0).Clone())
}

func TestValidatorSetJSONPQRoundTrip(t *testing.T) {
	v := pqValidatorFixture()
	root := goldenHash(0x33)
	copy(v[pqValidatorLayout.PubKeySize:], root[:])

	set := NewValidatorSetWithSize(16, MaxValidatorSize)
	set.Append(v)

	data, err := json.Marshal(set)
	require.NoError(t, err)

	decoded := NewValidatorSetWithSize(16, MaxValidatorSize)
	require.NoError(t, decoded.UnmarshalJSON(data))
	require.Equal(t, 1, decoded.Length())
	require.Equal(t, v, decoded.Get(0).Clone())
}

func TestValidatorSetJSONRejectsWidthMismatch(t *testing.T) {
	bls := goldenValidator(0x11, 0x22, 32_000_000_000, false, 0, 0, math.MaxUint64, math.MaxUint64)
	blsJSON, err := json.Marshal(bls)
	require.NoError(t, err)
	pqJSON, err := json.Marshal(pqValidatorFixture())
	require.NoError(t, err)

	blsSet := NewValidatorSet(16)
	blsSet.Append(bls)
	require.ErrorContains(t, blsSet.UnmarshalJSON([]byte("["+string(pqJSON)+"]")), "record size")
	require.Equal(t, 1, blsSet.Length())

	pqSet := NewValidatorSetWithSize(16, MaxValidatorSize)
	pqSet.Append(pqValidatorFixture())
	require.ErrorContains(t, pqSet.UnmarshalJSON([]byte("["+string(blsJSON)+"]")), "record size")
	require.Equal(t, 1, pqSet.Length())

	mixed, err := json.Marshal([]Validator{bls, pqValidatorFixture()})
	require.NoError(t, err)
	require.ErrorContains(t, blsSet.UnmarshalJSON(mixed), "record size")
	require.Equal(t, 1, blsSet.Length())
}
