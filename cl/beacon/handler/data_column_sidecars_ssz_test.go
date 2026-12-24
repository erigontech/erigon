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

package handler

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
)

func setupColumnSidecarsSSZTest(t *testing.T, version clparams.StateVersion) blobsTestFixture {
	t.Helper()
	f := setupDataColumnSidecarsTest(t).blobsTestFixture
	if version >= clparams.GloasVersion {
		f.handler.beaconChainCfg.GloasForkEpoch = 1
	}
	require.Equal(t, version, f.handler.ethClock.StateVersionByEpoch(f.slot/f.handler.beaconChainCfg.SlotsPerEpoch))
	require.Equal(t, version, f.handler.beaconChainCfg.GetCurrentStateVersion(f.slot/f.handler.beaconChainCfg.SlotsPerEpoch))
	return f
}

func makeSSZTestColumnSidecar(version clparams.StateVersion, slot uint64, blockRoot common.Hash, index uint64, cellCount int) *cltypes.DataColumnSidecar {
	sidecar := cltypes.NewDataColumnSidecarWithVersion(version)
	sidecar.Index = index
	sidecar.BlockRoot = blockRoot
	sidecar.Slot = slot
	if version >= clparams.GloasVersion {
		sidecar.BeaconBlockRoot = blockRoot
	} else {
		sidecar.SignedBlockHeader.Header.Slot = slot
		sidecar.SignedBlockHeader.Header.ProposerIndex = index + 10
		sidecar.SignedBlockHeader.Header.ParentRoot = common.Hash{byte(index + 1)}
	}
	for i := range cellCount {
		var cell cltypes.Cell
		cell[0] = byte(index + 1)
		cell[1] = byte(i + 1)
		cell[len(cell)-1] = byte(index ^ uint64(i))
		sidecar.Column.Append(&cell)

		var proof cltypes.KZGProof
		proof[0] = byte(index + 0x40)
		proof[1] = byte(i + 1)
		sidecar.KzgProofs.Append(&proof)

		if version < clparams.GloasVersion {
			var commitment cltypes.KZGCommitment
			commitment[0] = byte(index + 0x80)
			commitment[1] = byte(i + 1)
			sidecar.KzgCommitments.Append(&commitment)
		}
	}
	return sidecar
}

func requestColumnSidecarsWithAccept(t *testing.T, f blobsTestFixture, accept, query string) (int, http.Header, []byte) {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/v1/debug/beacon/data_column_sidecars/%d?%s", f.slot, query), http.NoBody)
	req.Header.Set("Accept", accept)
	recorder := httptest.NewRecorder()
	f.handler.mux.ServeHTTP(recorder, req)
	return recorder.Code, recorder.Header(), recorder.Body.Bytes()
}

func assertColumnSidecarsSSZResponse(t *testing.T, f blobsTestFixture, version clparams.StateVersion, body []byte, expected []*cltypes.DataColumnSidecar) {
	t.Helper()
	wantElems := make([][]byte, len(expected))
	for i, sc := range expected {
		enc, err := sc.EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, sc.EncodingSizeSSZ(), len(enc))
		wantElems[i] = enc
	}

	offset := uint32(len(wantElems) * 4)
	require.GreaterOrEqual(t, len(body), int(offset))
	for i, enc := range wantElems {
		from := binary.LittleEndian.Uint32(body[i*4:])
		to := uint32(len(body))
		if i+1 < len(wantElems) {
			to = binary.LittleEndian.Uint32(body[(i+1)*4:])
		}
		require.Equal(t, offset, from)
		require.Equal(t, enc, body[from:to])
		offset = to
	}
	require.Equal(t, int(offset), len(body))

	offset = uint32(len(wantElems) * 4)
	for i, want := range expected {
		end := offset + uint32(len(wantElems[i]))
		got := cltypes.NewDataColumnSidecarWithVersion(version)
		schema := []any{&got.Index, got.Column, got.KzgCommitments, got.KzgProofs, got.SignedBlockHeader, got.KzgCommitmentsInclusionProof}
		if version >= clparams.GloasVersion {
			schema = []any{&got.Index, got.Column, got.KzgProofs, &got.Slot, got.BeaconBlockRoot[:]}
		}
		require.NoError(t, ssz2.UnmarshalSSZStrict(body[offset:end], int(version), schema...))
		offset = end
		require.Equal(t, want.Index, got.Index)
		require.Equal(t, version, got.Version())
		require.Equal(t, want.Column.Len(), got.Column.Len())
		require.Equal(t, want.KzgProofs.Len(), got.KzgProofs.Len())
		for j := range want.Column.Len() {
			require.Equal(t, *want.Column.Get(j), *got.Column.Get(j))
		}
		for j := range want.KzgProofs.Len() {
			require.Equal(t, *want.KzgProofs.Get(j), *got.KzgProofs.Get(j))
		}
		if version >= clparams.GloasVersion {
			require.Equal(t, want.Slot, got.Slot)
			require.Equal(t, want.BeaconBlockRoot, got.BeaconBlockRoot)
		} else {
			require.Equal(t, want.KzgCommitments.Len(), got.KzgCommitments.Len())
			for j := range want.KzgCommitments.Len() {
				require.Equal(t, *want.KzgCommitments.Get(j), *got.KzgCommitments.Get(j))
			}
			require.Equal(t, want.SignedBlockHeader.Header.Slot, got.SignedBlockHeader.Header.Slot)
			require.Equal(t, want.SignedBlockHeader.Header.ProposerIndex, got.SignedBlockHeader.Header.ProposerIndex)
			require.Equal(t, want.SignedBlockHeader.Header.ParentRoot, got.SignedBlockHeader.Header.ParentRoot)
		}
		reEncoded, err := got.EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, wantElems[i], reEncoded)
	}
}

func TestDataColumnSidecarsSSZEmptyAndPopulated(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion} {
		t.Run(version.String()+"/empty_unfiltered", func(t *testing.T) {
			f := setupColumnSidecarsSSZTest(t, version)

			status, header, body := requestColumnSidecarsWithAccept(t, f, "application/octet-stream", "")
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, "application/octet-stream", header.Get("Content-Type"))
			require.Equal(t, version.String(), header.Get("Eth-Consensus-Version"))
			require.Empty(t, body)
			assertColumnSidecarsSSZResponse(t, f, version, body, nil)

			status, header, jsonBody := requestColumnSidecarsWithAccept(t, f, "application/json", "")
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, "application/json", header.Get("Content-Type"))
			require.Equal(t, version.String(), header.Get("Eth-Consensus-Version"))

			var env blobSidecarsEnvelope
			require.NoError(t, json.Unmarshal(jsonBody, &env))
			require.NotNil(t, env.Version)
			require.Equal(t, version.String(), *env.Version)
			require.NotNil(t, env.ExecutionOptimistic)
			require.NotNil(t, env.Finalized)
			require.JSONEq(t, "[]", string(env.Data))
		})

		t.Run(version.String()+"/columns_idx0_ssz", func(t *testing.T) {
			f := setupColumnSidecarsSSZTest(t, version)

			status, header, body := requestColumnSidecarsWithAccept(t, f, "application/octet-stream", "indices=0")
			require.Equal(t, http.StatusOK, status, string(body))
			require.Equal(t, "application/octet-stream", header.Get("Content-Type"))
			require.Equal(t, version.String(), header.Get("Eth-Consensus-Version"))
			require.Empty(t, body)
		})

		t.Run(version.String()+"/populated_variable_sizes", func(t *testing.T) {
			f := setupColumnSidecarsSSZTest(t, version)
			f.fcu.IsRootOptimisticVal = true
			f.fcu.FinalizedSlotVal = f.slot + 1

			expected := []*cltypes.DataColumnSidecar{
				makeSSZTestColumnSidecar(version, f.slot, f.root, 0, 1),
				makeSSZTestColumnSidecar(version, f.slot, f.root, 3, 2),
				makeSSZTestColumnSidecar(version, f.slot, f.root, 7, 0),
			}
			for _, sidecar := range expected {
				require.NoError(t, f.handler.columnStorage.WriteColumnSidecars(t.Context(), f.root, int64(sidecar.Index), sidecar))
			}

			status, header, body := requestColumnSidecarsWithAccept(t, f, "application/octet-stream", "")
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, "application/octet-stream", header.Get("Content-Type"))
			require.Equal(t, version.String(), header.Get("Eth-Consensus-Version"))
			assertColumnSidecarsSSZResponse(t, f, version, body, expected)

			status, _, filtered := requestColumnSidecarsWithAccept(t, f, "application/octet-stream", "indices=7,1,0")
			require.Equal(t, http.StatusOK, status, string(filtered))
			assertColumnSidecarsSSZResponse(t, f, version, filtered, []*cltypes.DataColumnSidecar{expected[2], expected[0]})

			status, header, jsonBody := requestColumnSidecarsWithAccept(t, f, "application/json", "")
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, "application/json", header.Get("Content-Type"))
			require.Equal(t, version.String(), header.Get("Eth-Consensus-Version"))

			var env blobSidecarsEnvelope
			require.NoError(t, json.Unmarshal(jsonBody, &env))
			require.NotNil(t, env.Version)
			require.Equal(t, version.String(), *env.Version)
			require.NotNil(t, env.ExecutionOptimistic)
			require.True(t, *env.ExecutionOptimistic)
			require.NotNil(t, env.Finalized)
			require.True(t, *env.Finalized)

			wantJSON, err := json.Marshal(expected)
			require.NoError(t, err)
			require.JSONEq(t, string(wantJSON), string(env.Data))
		})
	}
}

func TestDataColumnSidecarsSSZNegotiationAndHeaders(t *testing.T) {
	f := setupColumnSidecarsSSZTest(t, clparams.FuluVersion)
	expected := []*cltypes.DataColumnSidecar{
		makeSSZTestColumnSidecar(clparams.FuluVersion, f.slot, f.root, 1, 1),
		makeSSZTestColumnSidecar(clparams.FuluVersion, f.slot, f.root, 4, 2),
	}
	for _, sidecar := range expected {
		require.NoError(t, f.handler.columnStorage.WriteColumnSidecars(t.Context(), f.root, int64(sidecar.Index), sidecar))
	}

	cases := []struct {
		name            string
		accept          string
		wantStatus      int
		wantContentType string
		wantSSZ         bool
	}{
		{
			name:            "ssz_only",
			accept:          "application/octet-stream",
			wantStatus:      http.StatusOK,
			wantContentType: "application/octet-stream",
			wantSSZ:         true,
		},
		{
			name:            "ssz_preferred_over_json",
			accept:          "application/octet-stream, application/json;q=0.9",
			wantStatus:      http.StatusOK,
			wantContentType: "application/octet-stream",
			wantSSZ:         true,
		},
		{
			name:            "ssz_beats_wildcard_equal_q",
			accept:          "application/octet-stream, */*",
			wantStatus:      http.StatusOK,
			wantContentType: "application/octet-stream",
			wantSSZ:         true,
		},
		{
			name:            "json_preferred_over_ssz",
			accept:          "application/json, application/octet-stream;q=0.9",
			wantStatus:      http.StatusOK,
			wantContentType: "application/json",
		},
		{
			name:            "default_json",
			accept:          "",
			wantStatus:      http.StatusOK,
			wantContentType: "application/json",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, header, body := requestColumnSidecarsWithAccept(t, f, tc.accept, "")
			require.Equal(t, tc.wantStatus, status)
			require.Equal(t, tc.wantContentType, header.Get("Content-Type"))
			require.Equal(t, clparams.FuluVersion.String(), header.Get("Eth-Consensus-Version"))
			if tc.wantSSZ {
				assertColumnSidecarsSSZResponse(t, f, clparams.FuluVersion, body, expected)
			}
		})
	}
}
