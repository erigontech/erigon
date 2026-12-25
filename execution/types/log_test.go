// Copyright 2016 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package types

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/jsonstream/ethjsontest"

	"github.com/davecgh/go-spew/spew"
	"github.com/stretchr/testify/require"
)

func TestLogsCopyPreservesNilEntries(t *testing.T) {
	logs := Logs{
		nil,
		{
			Address: common.HexToAddress("0x1"),
			Topics:  []common.Hash{common.HexToHash("0xaa")},
			Data:    []byte{1, 2},
		},
		nil,
	}
	cp := logs.Copy()
	require.Len(t, cp, 3)
	require.Nil(t, cp[0])
	require.Nil(t, cp[2])
	require.NotSame(t, logs[1], cp[1])
	require.Equal(t, logs[1], cp[1])

	logs[1].Topics[0] = common.HexToHash("0xbb")
	logs[1].Data[0] = 0xff
	require.Equal(t, common.HexToHash("0xaa"), cp[1].Topics[0])
	require.Equal(t, hexutil.Bytes{1, 2}, cp[1].Data)
}

// A copy owns its timestamp, so writing through one log's pointer cannot reach the other.
func TestLogCopyOwnsItsTimestamp(t *testing.T) {
	src := &Log{Address: common.HexToAddress("0x1"), BlockTimestamp: at(7)}

	for name, cp := range map[string]*Log{"Log.Copy": src.Copy(), "Logs.Copy": Logs{src}.Copy()[0]} {
		t.Run(name, func(t *testing.T) {
			require.NotSame(t, src.BlockTimestamp, cp.BlockTimestamp)
			*cp.BlockTimestamp = 9
			require.Equal(t, at(7), src.BlockTimestamp)
		})
	}
}

// A LOG0 entry carries nil Topics. Both copy paths normalize that to an empty
// slice, which is what keeps the JSON at `"topics":[]`.
func TestLogCopyNormalizesNilTopics(t *testing.T) {
	src := &Log{Address: common.HexToAddress("0x1"), Data: []byte{1}}
	require.Nil(t, src.Topics)

	pooled := (&LogsBuf{}).fill(Logs{src})
	for name, cp := range map[string]*Log{"Log.Copy": src.Copy(), "Logs.Copy": Logs{src}.Copy()[0], "LogsBuf.fill": pooled[0]} {
		t.Run(name, func(t *testing.T) {
			require.NotNil(t, cp.Topics)
			require.Empty(t, cp.Topics)
			b, err := json.Marshal(cp)
			require.NoError(t, err)
			require.Contains(t, string(b), `"topics":[]`)
		})
	}
}

// A pooled copy built on recycled backing must equal its source, and live copies must not
// share memory with the source, with each other or between their own logs.
func TestLogsCopyPooledReusedBackingIsIsolated(t *testing.T) {
	h := func(b byte) common.Hash { return common.Hash{b} }
	big := Logs{
		{Address: common.HexToAddress("0x1"), Topics: []common.Hash{h(1), h(2), h(3)}, Data: bytes.Repeat([]byte{9}, 64)},
		nil,
		{Address: common.HexToAddress("0x2"), Topics: []common.Hash{h(4)}, Data: []byte{8}},
	}
	small := Logs{
		{Address: common.HexToAddress("0x3"), Topics: []common.Hash{h(5)}, Data: []byte{1, 2}},
		{Address: common.HexToAddress("0x4"), Topics: []common.Hash{h(6), h(7)}, Data: []byte{3}},
	}
	_, warm := big.CopyPooled()
	RecycleLogs(warm)

	smallCp, smallBuf := small.CopyPooled()
	defer RecycleLogs(smallBuf)
	bigCp, bigBuf := big.CopyPooled()
	defer RecycleLogs(bigBuf)
	require.Equal(t, small, smallCp)
	require.Equal(t, big, bigCp)

	smallCp[0].Topics[0], smallCp[0].Data[0] = h(0xff), 0xff
	smallCp[0].Topics = append(smallCp[0].Topics, h(0xee))
	smallCp[0].Data = append(smallCp[0].Data, 0xee)
	require.Equal(t, h(5), small[0].Topics[0])
	require.EqualValues(t, []byte{1, 2}, small[0].Data)
	require.Equal(t, []common.Hash{h(6), h(7)}, smallCp[1].Topics)
	require.EqualValues(t, []byte{3}, smallCp[1].Data)
	require.Equal(t, big, bigCp)

	reused := &LogsBuf{}
	reused.fill(small)
	require.Equal(t, big, reused.fill(big), "a nil log must stay nil on backing that held a log in its slot")
}

var unmarshalLogTests = map[string]struct {
	input     string
	want      *Log
	wantError error
}{
	"ok": {
		input: `{"address":"0xecf8f87f810ecf450940c9f60066b4a7a501d6a7","blockHash":"0x656c34545f90a730a19008c0e7a7cd4fb3895064b48d6d69761bd5abad681056","blockNumber":"0x1ecfa4","timestamp":"0x57a53d3a","data":"0x000000000000000000000000000000000000000000000001a055690d9db80000","logIndex":"0x2","topics":["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef","0x00000000000000000000000080b2c9d7cbbf30a1b0fc8983c647d754c6525615"],"transactionHash":"0x3b198bfd5d2907285af009e9ae84a0ecd63677110d89d7e030251acb87f6487e","transactionIndex":"0x3"}`,
		want: &Log{
			Address:     common.HexToAddress("0xecf8f87f810ecf450940c9f60066b4a7a501d6a7"),
			BlockHash:   common.HexToHash("0x656c34545f90a730a19008c0e7a7cd4fb3895064b48d6d69761bd5abad681056"),
			BlockNumber: 2019236,
			Data:        hexutil.MustDecode("0x000000000000000000000000000000000000000000000001a055690d9db80000"),
			Index:       2,
			TxIndex:     3,
			TxHash:      common.HexToHash("0x3b198bfd5d2907285af009e9ae84a0ecd63677110d89d7e030251acb87f6487e"),
			Topics: []common.Hash{
				common.HexToHash("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"),
				common.HexToHash("0x00000000000000000000000080b2c9d7cbbf30a1b0fc8983c647d754c6525615"),
			},
		},
	},

	"empty data": {
		input: `{"address":"0xecf8f87f810ecf450940c9f60066b4a7a501d6a7","blockHash":"0x656c34545f90a730a19008c0e7a7cd4fb3895064b48d6d69761bd5abad681056","blockNumber":"0x1ecfa4","timestamp":"0x57a53d3a","data":"0x","logIndex":"0x2","topics":["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef","0x00000000000000000000000080b2c9d7cbbf30a1b0fc8983c647d754c6525615"],"transactionHash":"0x3b198bfd5d2907285af009e9ae84a0ecd63677110d89d7e030251acb87f6487e","transactionIndex":"0x3"}`,
		want: &Log{
			Address:     common.HexToAddress("0xecf8f87f810ecf450940c9f60066b4a7a501d6a7"),
			BlockHash:   common.HexToHash("0x656c34545f90a730a19008c0e7a7cd4fb3895064b48d6d69761bd5abad681056"),
			BlockNumber: 2019236,
			Data:        []byte{},
			Index:       2,
			TxIndex:     3,
			TxHash:      common.HexToHash("0x3b198bfd5d2907285af009e9ae84a0ecd63677110d89d7e030251acb87f6487e"),
			Topics: []common.Hash{
				common.HexToHash("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"),
				common.HexToHash("0x00000000000000000000000080b2c9d7cbbf30a1b0fc8983c647d754c6525615"),
			},
		},
	},
	"missing block fields (pending logs)": {
		input: `{"address":"0xecf8f87f810ecf450940c9f60066b4a7a501d6a7","data":"0x","logIndex":"0x0","topics":["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"],"transactionHash":"0x3b198bfd5d2907285af009e9ae84a0ecd63677110d89d7e030251acb87f6487e","transactionIndex":"0x3"}`,
		want: &Log{
			Address:     common.HexToAddress("0xecf8f87f810ecf450940c9f60066b4a7a501d6a7"),
			BlockHash:   common.Hash{},
			BlockNumber: 0,

			Data:    []byte{},
			Index:   0,
			TxIndex: 3,
			TxHash:  common.HexToHash("0x3b198bfd5d2907285af009e9ae84a0ecd63677110d89d7e030251acb87f6487e"),
			Topics: []common.Hash{
				common.HexToHash("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"),
			},
		},
	},
	"Removed: true": {
		input: `{"address":"0xecf8f87f810ecf450940c9f60066b4a7a501d6a7","blockHash":"0x656c34545f90a730a19008c0e7a7cd4fb3895064b48d6d69761bd5abad681056","blockNumber":"0x1ecfa4","timestamp":"0x57a53d3a","data":"0x","logIndex":"0x2","topics":["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"],"transactionHash":"0x3b198bfd5d2907285af009e9ae84a0ecd63677110d89d7e030251acb87f6487e","transactionIndex":"0x3","removed":true}`,
		want: &Log{
			Address:     common.HexToAddress("0xecf8f87f810ecf450940c9f60066b4a7a501d6a7"),
			BlockHash:   common.HexToHash("0x656c34545f90a730a19008c0e7a7cd4fb3895064b48d6d69761bd5abad681056"),
			BlockNumber: 2019236,

			Data:    []byte{},
			Index:   2,
			TxIndex: 3,
			TxHash:  common.HexToHash("0x3b198bfd5d2907285af009e9ae84a0ecd63677110d89d7e030251acb87f6487e"),
			Topics: []common.Hash{
				common.HexToHash("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"),
			},
			Removed: true,
		},
	},
	"missing data": {
		input:     `{"address":"0xecf8f87f810ecf450940c9f60066b4a7a501d6a7","blockHash":"0x656c34545f90a730a19008c0e7a7cd4fb3895064b48d6d69761bd5abad681056","blockNumber":"0x1ecfa4","timestamp":"0x57a53d3a","logIndex":"0x2","topics":["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef","0x00000000000000000000000080b2c9d7cbbf30a1b0fc8983c647d754c6525615","0x000000000000000000000000f9dff387dcb5cc4cca5b91adb07a95f54e9f1bb6"],"transactionHash":"0x3b198bfd5d2907285af009e9ae84a0ecd63677110d89d7e030251acb87f6487e","transactionIndex":"0x3"}`,
		wantError: errors.New("missing required field 'data' for Log"),
	},
}

func TestUnmarshalLog(t *testing.T) {
	t.Parallel()
	dumper := spew.ConfigState{DisableMethods: true, Indent: "    "}
	for name, test := range unmarshalLogTests {
		var log *Log
		err := json.Unmarshal([]byte(test.input), &log)
		checkError(t, name, err, test.wantError)
		if test.wantError == nil && err == nil {
			if !reflect.DeepEqual(log, test.want) {
				t.Errorf("test %q:\nGOT %sWANT %s", name, dumper.Sdump(log), dumper.Sdump(test.want))
			}
		}
	}
}

func checkError(t *testing.T, testname string, got, want error) bool {
	t.Helper()

	if got == nil {
		if want != nil {
			t.Errorf("test %q: got no error, want %q", testname, want)
			return false
		}
		return true
	}
	if want == nil {
		t.Errorf("test %q: unexpected error %q", testname, got)
	} else if got.Error() != want.Error() {
		t.Errorf("test %q: got error %q, want %q", testname, got, want)
	}
	return false
}

func TestFilterLogsTopics(t *testing.T) {
	t.Parallel()
	// hashes and addresses to make test more readable
	var (
		A common.Hash = [32]byte{1}
		B common.Hash = [32]byte{2}
		C common.Hash = [32]byte{3}
		D common.Hash = [32]byte{4}
		E common.Hash = [32]byte{5}
		F common.Hash = [32]byte{6}

		a1 common.Address = [20]byte{1}
		a2 common.Address = [20]byte{2}
		a3 common.Address = [20]byte{3}
		a4 common.Address = [20]byte{4}
		a5 common.Address = [20]byte{5}
		a6 common.Address = [20]byte{6}
	)

	type filterLogTest struct {
		input  Logs             // logs, each with an address and slice of topics
		filter [][]common.Hash  // the topic filter we want to use
		want   []common.Address // slice of addresses that should pass the filter
	}
	basicSet := Logs{
		{
			Address: a1,
			Topics:  []common.Hash{F, F, F, F, F, B, B},
		},
		{
			Address: a2,
			Topics:  []common.Hash{A, B, F, F, F, A, B},
		},
		{
			Address: a3,
			Topics:  []common.Hash{B, A},
		},
		{
			Address: a4,
			Topics:  []common.Hash{C, D, A, D, E},
		},
		{
			Address: a5,
			Topics:  []common.Hash{C, B, C, A, E},
		},
		{
			Address: a6,
			Topics:  []common.Hash{F, F, F, D},
		},
	}
	filterLogTests := map[string]filterLogTest{
		"1. no topics, should return all topics": {
			input:  basicSet,
			filter: [][]common.Hash{},
			want:   []common.Address{a1, a2, a3, a4, a5, a6},
		},
		"2. three empty topics, should return all topics other than a3": {
			input:  basicSet,
			filter: [][]common.Hash{{}, {}, {}},
			want:   []common.Address{a1, a2, a4, a5, a6},
		},
		"3. filter for hash A in slot 0 should only be a2": {
			input:  basicSet,
			filter: [][]common.Hash{{A}},
			want:   []common.Address{a2},
		},
		"4. filter for hash B in slot 0 should be a2 and a5": {
			input:  basicSet,
			filter: [][]common.Hash{{}, {B}},
			want:   []common.Address{a2, a5},
		},
		"5. filter for hash C in slot 0 and hash B in slot 1 should be a2, a4, and a5": {
			input:  basicSet,
			filter: [][]common.Hash{{C}, {B}},
			want:   []common.Address{a5},
		},
		"6. {{A, B}, {C, D}} to match log entry {A, D}": {
			input:  Logs{{Address: a1, Topics: []common.Hash{A, D}}},
			filter: [][]common.Hash{{A, B}, {C, D}},
			want:   []common.Address{a1},
		},
		"7. filter for hashes [B,B,B...,A,B] in slot 3 and hashes [D, C] in slot 4 should be a4 ": {
			input:  basicSet,
			filter: [][]common.Hash{{}, {}, {B, B, B, B, B, B, B, B, B, B, B, A, B}, {D, C}},
			want:   []common.Address{a4},
		},
		`8. filter for hashes
		[F] in slot 0, [F, C] in slot 1, [F, B] in slot 2, [F, C, B] in slot3, [B] in slot 5, and [] in slot 6
		should be a1 only`: {
			input:  basicSet,
			filter: [][]common.Hash{{F}, {F, C}, {F, B}, {B, F, C}, {}, {B}, {}},
			want:   []common.Address{a1},
		},
	}
	for name, v := range filterLogTests {
		ares := testFLExtractAddress(v.input.Filter(nil, v.filter, 0))
		if !reflect.DeepEqual(ares, v.want) {
			t.Errorf("Fail %s, got %v want %v", name, ares, v.want)
		}
		oldRes := testFLExtractAddress(v.input.Filter(nil, v.filter, 0))
		if !reflect.DeepEqual(oldRes, v.want) {
			t.Errorf("Fail Old %s, got %v want %v", name, oldRes, v.want)
		}
	}
}

func testFLExtractAddress(xs Logs) (o []common.Address) {
	for _, v := range xs {
		o = append(o, v.Address)
	}
	return
}

func TestLogJSONBlockTimestamp(t *testing.T) {
	t.Parallel()

	el := &Log{
		Address:        common.HexToAddress("0x1111111111111111111111111111111111111111"),
		Topics:         []common.Hash{common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")},
		Data:           hexutil.MustDecode("0x112233"),
		TxHash:         common.HexToHash("0x1111222233334444555566667777888899990000aaaabbbbccccddddeeeeffff"),
		BlockTimestamp: at(1700000000),
	}

	b, err := json.Marshal(el)
	require.NoError(t, err)
	s := string(b)

	require.Contains(t, s, `"blockTimestamp":"0x6553f100"`)
	require.NotContains(t, s, `"timestamp"`)

	var decoded Log
	require.NoError(t, json.Unmarshal(b, &decoded))
	require.Equal(t, el.BlockTimestamp, decoded.BlockTimestamp)
	require.Equal(t, el.Address, decoded.Address)
	require.Equal(t, el.TxHash, decoded.TxHash)
}

func TestLogUnmarshalJSONBlockTimestamp(t *testing.T) {
	t.Parallel()

	input := `{"address":"0x2222222222222222222222222222222222222222","blockHash":"0x222233334444555566667777888899990000aaaabbbbccccddddeeeeffff1111","blockNumber":"0x200000","blockTimestamp":"0x60000000","data":"0x4455","logIndex":"0x5","topics":["0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"],"transactionHash":"0x33334444555566667777888899990000aaaabbbbccccddddeeeeffff11112222","transactionIndex":"0x6"}`

	var log Log
	require.NoError(t, json.Unmarshal([]byte(input), &log))
	require.Equal(t, at(0x60000000), log.BlockTimestamp)
	require.Equal(t, common.HexToAddress("0x2222222222222222222222222222222222222222"), log.Address)
}

func TestLogUnmarshalJSONLegacyTimestampIgnored(t *testing.T) {
	t.Parallel()

	input := `{"address":"0x3333333333333333333333333333333333333333","blockHash":"0x4444555566667777888899990000aaaabbbbccccddddeeeeffff111122223333","blockNumber":"0x300000","timestamp":"0x70000000","data":"0x6677","logIndex":"0x8","topics":["0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"],"transactionHash":"0x555566667777888899990000aaaabbbbccccddddeeeeffff1111222233334444","transactionIndex":"0x9"}`

	var log Log
	require.NoError(t, json.Unmarshal([]byte(input), &log))
	require.Nil(t, log.BlockTimestamp, "the legacy `timestamp` key is not blockTimestamp")
	require.Equal(t, common.HexToAddress("0x3333333333333333333333333333333333333333"), log.Address)
}

func TestAppendFilteredLogs(t *testing.T) {
	t.Parallel()

	logs := Logs{
		{
			Address:     common.HexToAddress("0x5555555555555555555555555555555555555555"),
			Topics:      []common.Hash{common.HexToHash("0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee")},
			Data:        hexutil.Bytes{0xaa},
			BlockNumber: 0x1234,
			TxHash:      common.HexToHash("0x1111222233334444555566667777888899990000aaaabbbbccccddddeeeeffff"),
			TxIndex:     7,
			BlockHash:   common.HexToHash("0x99990000aaaabbbbccccddddeeeeffff11112222333344445555666677778888"),
			Index:       1,
			Removed:     false,
		},
		{
			Address:     common.HexToAddress("0x6666666666666666666666666666666666666666"),
			Topics:      []common.Hash{common.HexToHash("0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")},
			Data:        hexutil.Bytes{0xbb},
			BlockNumber: 0x1234,
			TxHash:      common.HexToHash("0x2222333344445555666677778888999900001111aaaabbbbccccddddeeeeffff"),
			TxIndex:     8,
			BlockHash:   common.HexToHash("0x99990000aaaabbbbccccddddeeeeffff11112222333344445555666677778888"),
			Index:       2,
			Removed:     true,
		},
	}

	rpcLogs := logs.AppendFilteredLogs(nil, NewLogFilter(nil, nil), 1900000000, 0)

	require.Len(t, rpcLogs, len(logs))
	for i, rpcLog := range rpcLogs {
		require.Equal(t, at(1900000000), rpcLog.BlockTimestamp)
		// Stamping must copy: the source keeps no timestamp and the reply is a distinct log.
		require.Nil(t, logs[i].BlockTimestamp, "the source log must not be stamped in place")
		require.NotSame(t, logs[i], rpcLog)
		unstamped := *rpcLog
		unstamped.BlockTimestamp = nil
		require.Equal(t, *logs[i], unstamped, "only the timestamp differs")
	}
}

func TestAppendFilteredLogsAllocatesOncePerCall(t *testing.T) {
	logs := make(Logs, 8)
	for i := range logs {
		logs[i] = &Log{Address: common.Address{byte(i)}}
	}
	f := NewLogFilter(nil, nil)
	dst := make(Logs, 0, len(logs))
	allocs := testing.AllocsPerRun(10, func() {
		dst = logs.AppendFilteredLogs(dst[:0], f, 7, 0)
	})
	require.Equal(t, 1.0, allocs)

	*dst[0].BlockTimestamp = 0
	require.Equal(t, at(7), dst[1].BlockTimestamp, "each log owns its timestamp")
}

func TestAppendFilteredLogsEmpty(t *testing.T) {
	t.Parallel()

	// Appending nothing must leave dst as it was, so an empty eth_getLogs result
	// stays non-nil and serialises `[]` and not `null`.
	for _, logs := range []Logs{{}, nil} {
		rpcLogs := logs.AppendFilteredLogs(Logs{}, NewLogFilter(nil, nil), 1, 0)
		require.NotNil(t, rpcLogs)
		require.Len(t, rpcLogs, 0)
	}
}

// A set of one value is matched without a map, so every case runs with one and with several values.
func TestLogFilterSelects(t *testing.T) {
	t.Parallel()

	a1, a2, a3 := common.HexToAddress("0xa1"), common.HexToAddress("0xa2"), common.HexToAddress("0xa3")
	x, y, z := common.HexToHash("0x11"), common.HexToHash("0x22"), common.HexToHash("0x33")
	logs := Logs{
		{Address: a1, Topics: []common.Hash{x, y, z}},
		{Address: a2, Topics: []common.Hash{y, x}},
		{Address: a3, Topics: []common.Hash{x}},
		{Address: a1},
	}

	for name, tc := range map[string]struct {
		addrs  []common.Address
		topics [][]common.Hash
		want   []int
	}{
		"no filter":                         {want: []int{0, 1, 2, 3}},
		"one address":                       {addrs: []common.Address{a1}, want: []int{0, 3}},
		"one address, duplicated":           {addrs: []common.Address{a2, a2}, want: []int{1}},
		"two addresses":                     {addrs: []common.Address{a2, a3}, want: []int{1, 2}},
		"unknown address":                   {addrs: []common.Address{common.HexToAddress("0xcc")}},
		"one topic at 0":                    {topics: [][]common.Hash{{x}}, want: []int{0, 2}},
		"two topics at 0":                   {topics: [][]common.Hash{{x, y}}, want: []int{0, 1, 2}},
		"wildcard then one topic":           {topics: [][]common.Hash{nil, {x}}, want: []int{1}},
		"wildcard in the middle":            {topics: [][]common.Hash{{x}, {}, {z}}, want: []int{0}},
		"more positions than topics":        {topics: [][]common.Hash{nil, nil, nil, nil}},
		"one address and one topic":         {addrs: []common.Address{a1}, topics: [][]common.Hash{{x}}, want: []int{0}},
		"two addresses and two topics at 1": {addrs: []common.Address{a1, a2}, topics: [][]common.Hash{nil, {x, y}}, want: []int{0, 1}},
	} {
		t.Run(name, func(t *testing.T) {
			var want Logs
			for _, i := range tc.want {
				want = append(want, StampedLog(logs[i], 7))
			}
			require.Equal(t, want, logs.AppendFilteredLogs(nil, NewLogFilter(tc.addrs, tc.topics), 7, 0))
		})
	}
}

// AppendFilteredLogs must select exactly what FilterWith selects.
func TestAppendFilteredLogsMatchesFilter(t *testing.T) {
	t.Parallel()

	addrA := common.HexToAddress("0xaa")
	addrB := common.HexToAddress("0xbb")
	topicX := common.HexToHash("0x11")
	topicY := common.HexToHash("0x22")
	logs := Logs{
		{Address: addrA, Topics: []common.Hash{topicX, topicY}},
		{Address: addrA, Topics: []common.Hash{topicY, topicX}},
		{Address: addrB, Topics: []common.Hash{topicX}},
		{Address: addrB},
	}

	for name, tc := range map[string]struct {
		addrs  []common.Address
		topics [][]common.Hash
	}{
		"no filter":        {},
		"address":          {addrs: []common.Address{addrB}},
		"topic position 0": {topics: [][]common.Hash{{topicX}}},
		"topic position 1": {topics: [][]common.Hash{nil, {topicX}}},
		"topic union":      {topics: [][]common.Hash{{topicX, topicY}}},
		"address + topic":  {addrs: []common.Address{addrA}, topics: [][]common.Hash{{topicX}}},
		"no match":         {addrs: []common.Address{common.HexToAddress("0xcc")}},
	} {
		t.Run(name, func(t *testing.T) {
			f := NewLogFilter(tc.addrs, tc.topics)

			var want Logs
			for _, l := range logs.FilterWith(f, 0) {
				want = append(want, StampedLog(l, 7))
			}
			require.Equal(t, want, logs.AppendFilteredLogs(nil, f, 7, 0))

			if len(want) > 1 {
				// limit stops the walk, so an over-cap receipt is not fully converted.
				require.Len(t, logs.AppendFilteredLogs(nil, f, 7, 1), 1)
			}
		})
	}
}

// Pins the maxLogs accounting matchFilter's two return values exist to preserve: the
// budget is spent on every log the filter considers, matching or not, and never on one
// it skips outright.
func TestFilterWithMaxLogsCountsNonMatching(t *testing.T) {
	t.Parallel()

	addr := common.HexToAddress("0xaa")
	topicX := common.HexToHash("0x11")
	topicY := common.HexToHash("0x22")
	logs := Logs{
		{Address: addr, Topics: []common.Hash{topicY}},
		{Address: addr, Topics: []common.Hash{topicX}},
	}
	f := NewLogFilter([]common.Address{addr}, [][]common.Hash{{topicX}})

	require.Empty(t, logs.FilterWith(f, 1))
	require.Len(t, logs.FilterWith(f, 2), 1)

	// A skipped log does not spend the budget.
	other := Logs{{Address: common.HexToAddress("0xbb"), Topics: []common.Hash{topicX}}, logs[1]}
	require.Len(t, other.FilterWith(f, 1), 1)
}

// MarshalFastJSONTo replaces json.Marshal for these results, so it must match it byte for byte,
// maximal values included.
func TestLogsMarshalFastJSON(t *testing.T) {
	maxed := func(topics []common.Hash, data []byte, removed bool) *Log {
		return &Log{
			Address:        common.HexToAddress("0xdAC17F958D2ee523a2206206994597C13D831ec7"),
			Topics:         topics,
			Data:           data,
			BlockNumber:    hexutil.Uint64(^uint64(0)),
			TxHash:         common.HexToHash("0xaabb"),
			TxIndex:        hexutil.Uint(^uint(0)),
			BlockHash:      common.HexToHash("0xccdd"),
			Index:          hexutil.Uint(^uint(0)),
			Removed:        removed,
			BlockTimestamp: at(^uint64(0)),
		}
	}
	topic := common.HexToHash("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef")

	for name, logs := range map[string]Logs{
		"nil":                nil,
		"empty":              {},
		"zero":               {{}},
		"nil-topics":         {maxed(nil, []byte{1, 2, 3}, false)},
		"empty-topics":       {maxed([]common.Hash{}, nil, false)},
		"many-topics":        {maxed([]common.Hash{topic, {}, topic, {}}, make([]byte, 4096), false)},
		"removed-nil-topics": {maxed(nil, nil, true)},
		"nil-entries":        {nil, maxed([]common.Hash{topic}, []byte{9}, false), nil},
		"many-nil-topics":    {maxed(nil, nil, false), maxed(nil, nil, true), maxed(nil, nil, false)},
	} {
		t.Run(name, func(t *testing.T) {
			want, err := json.Marshal(logs)
			require.NoError(t, err)
			got, err := jsonstream.Marshal(logs)
			require.NoError(t, err)
			require.Equal(t, string(want), string(got))

			for _, l := range logs {
				want, err := json.Marshal(l)
				require.NoError(t, err)
				got, err := jsonstream.Marshal(l)
				require.NoError(t, err)
				require.Equal(t, string(want), string(got))
			}
		})
	}
}

func TestLogsMarshalFastJSONTo(t *testing.T) {
	full := &Log{
		Address:        common.HexToAddress("0x1234567890123456789012345678901234567890"),
		Topics:         []common.Hash{common.HexToHash("0xaa"), common.HexToHash("0xbb")},
		Data:           hexutil.Bytes{0xde, 0xad, 0xbe, 0xef},
		BlockNumber:    0x1234,
		TxHash:         common.HexToHash("0xcc"),
		TxIndex:        7,
		BlockHash:      common.HexToHash("0xdd"),
		Index:          3,
		Removed:        true,
		BlockTimestamp: at(0x64),
	}
	for name, logs := range map[string]Logs{
		"nil":          nil,
		"empty":        {},
		"zero log":     {{}},
		"nil element":  {nil},
		"nil topics":   {{Data: hexutil.Bytes{}}},
		"empty topics": {{Topics: []common.Hash{}}},
		"full":         {full},
		"several":      {full, {}, full},
		"shared fields change one at a time": func() Logs {
			out := Logs{full}
			for _, change := range []func(*Log){
				func(l *Log) { l.Index++ },
				func(l *Log) { l.BlockNumber++ },
				func(l *Log) { l.TxHash[0]++ },
				func(l *Log) { l.TxIndex++ },
				func(l *Log) { l.BlockHash[0]++ },
				func(l *Log) { l.Removed = !l.Removed },
				func(l *Log) { l.BlockTimestamp = at(uint64(*l.BlockTimestamp) + 1) },
				func(l *Log) { l.BlockTimestamp = nil },
				func(l *Log) { l.BlockTimestamp = at(0) },
			} {
				next := *out[len(out)-1]
				change(&next)
				out = append(out, &next)
			}
			return out
		}(),
		"large": func() Logs {
			out := make(Logs, 2*jsonstream.FlushThreshold/128)
			for i := range out {
				out[i] = full
			}
			return out
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			want, err := json.Marshal(logs)
			require.NoError(t, err)
			var sink bytes.Buffer
			s := jsonstream.Get(&sink)
			defer jsonstream.Put(s)
			require.NoError(t, logs.MarshalFastJSONTo(s))
			require.NoError(t, s.Flush())
			require.NoError(t, s.Err())
			require.Equal(t, string(want), sink.String())
		})
	}
}

// Every Log field says which of the spec's forms it is written as, and the encoder
// is held to that: a dropped field, a wrong form or a reordered key fails here.
func TestLogMatchesItsTags(t *testing.T) {
	t.Parallel()
	topic := common.HexToHash("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef")
	for name, l := range map[string]*Log{
		"every field set": {
			Address:        common.HexToAddress("0xdAC17F958D2ee523a2206206994597C13D831ec7"),
			Topics:         []common.Hash{topic, {}},
			Data:           []byte{1, 2, 3},
			BlockNumber:    hexutil.Uint64(^uint64(0)),
			TxHash:         common.HexToHash("0xaabb"),
			TxIndex:        hexutil.Uint(^uint(0)),
			BlockHash:      common.HexToHash("0xccdd"),
			Index:          hexutil.Uint(^uint(0)),
			Removed:        true,
			BlockTimestamp: at(^uint64(0)),
		},
		"zero": {},
	} {
		t.Run(name, func(t *testing.T) {
			want, err := ethjsontest.ExpectedJSON(l)
			require.NoError(t, err)
			got, err := jsonstream.Marshal(l)
			require.NoError(t, err)
			require.Equal(t, string(want), string(got))

			got, err = jsonstream.Marshal(Logs{l})
			require.NoError(t, err)
			require.Equal(t, "["+string(want)+"]", string(got))
		})
	}
}

// at is a stamped timestamp, which a reply carries as a pointer so an unstamped log omits the key.
func at(v uint64) *hexutil.Uint64 {
	h := hexutil.Uint64(v)
	return &h
}

// A log already stamped with the block time, as receipts are when they enter the RPC cache, is
// returned as it is: no copy and no allocation.
func TestAppendFilteredLogsReusesStampedLogs(t *testing.T) {
	logs := Logs{{Address: common.Address{1}}, {Address: common.Address{2}}}
	logs.SetBlockTimestamp(7)
	f := NewLogFilter(nil, nil)
	dst := make(Logs, 0, len(logs))
	allocs := testing.AllocsPerRun(10, func() {
		dst = logs.AppendFilteredLogs(dst[:0], f, 7, 0)
	})
	require.Zero(t, allocs)
	require.Same(t, logs[0], dst[0])
	require.Same(t, logs[1], dst[1])
}

func TestAppendFilteredLogsCopiesLogsStampedWithAnotherTime(t *testing.T) {
	logs := Logs{{Address: common.Address{1}}, {Address: common.Address{2}}}
	logs[0].BlockTimestamp = at(5)
	got := logs.AppendFilteredLogs(nil, NewLogFilter(nil, nil), 7, 0)
	require.NotSame(t, logs[0], got[0])
	require.Equal(t, at(7), got[0].BlockTimestamp)
	require.Equal(t, at(5), logs[0].BlockTimestamp)
	require.Equal(t, at(7), got[1].BlockTimestamp)
}

func TestSetBlockTimestamp(t *testing.T) {
	logs := Logs{{}, {}}
	logs.SetBlockTimestamp(7)
	require.Equal(t, at(7), logs[0].BlockTimestamp)
	*logs[0].BlockTimestamp = 0
	require.Equal(t, at(7), logs[1].BlockTimestamp, "each log owns its timestamp")
}
