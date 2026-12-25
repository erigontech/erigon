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
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	blob_storage_mock "github.com/erigontech/erigon/cl/persistence/blob_storage/mock_services"
	"github.com/erigontech/erigon/common"
)

type dataColumnSidecarsFixture struct {
	blobsTestFixture
	fs afero.Fs
}

func setupDataColumnSidecarsTest(t *testing.T) dataColumnSidecarsFixture {
	t.Helper()
	f := setupBlobsTest(t)
	f.handler.beaconChainCfg.FuluForkEpoch = 1
	require.Equal(t, clparams.FuluVersion, f.handler.ethClock.StateVersionByEpoch(f.slot/f.handler.beaconChainCfg.SlotsPerEpoch))
	fs := afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())
	f.handler.columnStorage = blob_storage.NewDataColumnStore(fs, f.handler.beaconChainCfg, beaconevents.NewEventEmitter())
	return dataColumnSidecarsFixture{blobsTestFixture: f, fs: fs}
}

func looseColumnPath(slot uint64, root common.Hash, index uint64) string {
	return fmt.Sprintf("%d/%s_%d", slot/10_000, root.String(), index)
}

func makeTestDataColumnSidecar(slot uint64, index uint64) *cltypes.DataColumnSidecar {
	return makeSSZTestColumnSidecar(clparams.FuluVersion, slot, common.Hash{}, index, 0)
}

func requestDataColumnSidecars(t *testing.T, f blobsTestFixture, blockID, query string) *httptest.ResponseRecorder {
	t.Helper()
	return get(t, f.handler, "/eth/v1/debug/beacon/data_column_sidecars/"+blockID+"?"+query)
}

func decodeDataColumnSidecars(t *testing.T, resp *httptest.ResponseRecorder, version clparams.StateVersion) (blobSidecarsEnvelope, []uint64) {
	t.Helper()
	body := resp.Body.Bytes()
	require.Equal(t, http.StatusOK, resp.Code, string(body))
	require.Equal(t, "application/json", resp.Header().Get("Content-Type"))
	require.Equal(t, version.String(), resp.Header().Get("Eth-Consensus-Version"))

	var envelope blobSidecarsEnvelope
	require.NoError(t, json.Unmarshal(body, &envelope), string(body))
	require.NotNil(t, envelope.Version)
	require.NotNil(t, envelope.ExecutionOptimistic)
	require.NotNil(t, envelope.Finalized)
	require.Equal(t, version.String(), *envelope.Version)

	var items []struct {
		Index uint64 `json:"index,string"`
	}
	require.NoError(t, json.Unmarshal(envelope.Data, &items), string(envelope.Data))
	indices := make([]uint64, 0, len(items))
	for _, item := range items {
		indices = append(indices, item.Index)
	}
	return envelope, indices
}

func TestDataColumnSidecarsAbsentRequestedColumnsReturnEmpty(t *testing.T) {
	for _, meta := range []struct {
		name       string
		optimistic bool
		finalized  bool
	}{
		{name: "unfinalized optimistic", optimistic: true, finalized: false},
		{name: "finalized non-optimistic", optimistic: false, finalized: true},
	} {
		t.Run(meta.name, func(t *testing.T) {
			f := setupDataColumnSidecarsTest(t)
			f.fcu.IsRootOptimisticVal = meta.optimistic
			if meta.finalized {
				f.fcu.FinalizedSlotVal = f.slot + 1
			} else {
				f.fcu.FinalizedSlotVal = f.slot - 1
			}

			for name, query := range map[string]string{
				"unfiltered":           "",
				"columns_idx0":         "indices=0",
				"multiple absent":      "indices=0,5",
				"columns_out_of_range": "indices=128",
				"high uint64 index":    "indices=9223372036854775808",
			} {
				t.Run(name, func(t *testing.T) {
					resp := requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), query)

					envelope, indices := decodeDataColumnSidecars(t, resp, clparams.FuluVersion)
					require.Equal(t, "[]", string(envelope.Data))
					require.Empty(t, indices)
					require.Equal(t, meta.optimistic, *envelope.ExecutionOptimistic)
					require.Equal(t, meta.finalized, *envelope.Finalized)
				})
			}
		})
	}
}

func TestDataColumnSidecarsMixedPresentAndAbsentIndices(t *testing.T) {
	for _, storageMode := range []string{"loose", "packed"} {
		t.Run(storageMode, func(t *testing.T) {
			f := setupDataColumnSidecarsTest(t)
			f.fcu.IsRootOptimisticVal = true
			f.fcu.FinalizedSlotVal = f.slot + 1

			col0 := makeTestDataColumnSidecar(f.slot, 0)
			col2 := makeTestDataColumnSidecar(f.slot, 2)
			if storageMode == "loose" {
				require.NoError(t, f.handler.columnStorage.WriteColumnSidecars(t.Context(), f.root, 0, col0))
				require.NoError(t, f.handler.columnStorage.WriteColumnSidecars(t.Context(), f.root, 2, col2))
			} else {
				require.NoError(t, f.handler.columnStorage.WriteColumnSidecarsBatch(t.Context(), f.root, []*cltypes.DataColumnSidecar{col0, col2}))
			}

			for name, tc := range map[string]struct {
				query string
				want  []uint64
			}{
				"unfiltered":              {"", []uint64{0, 2}},
				"present only":            {"indices=2", []uint64{2}},
				"absent only":             {"indices=1", []uint64{}},
				"mixed ascending":         {"indices=0,1,2", []uint64{0, 2}},
				"mixed request order":     {"indices=2,1,0", []uint64{0, 2}},
				"mixed with out of range": {"indices=999,2", []uint64{2}},
				"repeated query param":    {"indices=2&indices=1&indices=0", []uint64{0, 2}},
			} {
				t.Run(name, func(t *testing.T) {
					resp := requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), tc.query)

					envelope, indices := decodeDataColumnSidecars(t, resp, clparams.FuluVersion)
					require.Equal(t, tc.want, indices)
					require.True(t, *envelope.ExecutionOptimistic)
					require.True(t, *envelope.Finalized)
				})
			}
		})
	}
}

func TestDataColumnSidecarsUndecodableColumnIsSkipped(t *testing.T) {
	f := setupDataColumnSidecarsTest(t)
	for _, index := range []uint64{0, 2} {
		require.NoError(t, f.handler.columnStorage.WriteColumnSidecars(t.Context(), f.root, int64(index), makeTestDataColumnSidecar(f.slot, index)))
	}

	for name, tc := range map[string]struct {
		query string
		want  []uint64
	}{
		"unfiltered":            {"", []uint64{2}},
		"filtered corrupt":      {"indices=0", []uint64{}},
		"mixed corrupt present": {"indices=0,2", []uint64{2}},
	} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, afero.WriteFile(f.fs, looseColumnPath(f.slot, f.root, 0), []byte("corrupt"), 0o644))
			_, indices := decodeDataColumnSidecars(t, requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), tc.query), clparams.FuluVersion)
			require.Equal(t, tc.want, indices)
		})
	}
}

func TestDataColumnSidecarsColumnRemovedDuringRequestIsSkipped(t *testing.T) {
	for _, query := range []string{"", "indices=0,1"} {
		t.Run(query, func(t *testing.T) {
			f := setupDataColumnSidecarsTest(t)
			storage := blob_storage_mock.NewMockDataColumnStorage(gomock.NewController(t))
			storage.EXPECT().GetSavedColumnIndex(gomock.Any(), f.slot, f.root).Return([]uint64{0, 1}, nil)
			storage.EXPECT().ReadColumnSidecarByColumnIndex(gomock.Any(), f.slot, f.root, int64(0)).Return(makeTestDataColumnSidecar(f.slot, 0), nil)
			storage.EXPECT().ReadColumnSidecarByColumnIndex(gomock.Any(), f.slot, f.root, int64(1)).Return(nil, os.ErrNotExist)
			f.handler.columnStorage = storage

			_, indices := decodeDataColumnSidecars(t, requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), query), clparams.FuluVersion)
			require.Equal(t, []uint64{0}, indices)
		})
	}
}

type unreadableColumnFs struct {
	afero.Fs
	path string
}

func (f unreadableColumnFs) Open(name string) (afero.File, error) {
	fh, err := f.Fs.Open(name)
	if err != nil || name != f.path {
		return fh, err
	}
	return unreadableFile{fh}, nil
}

type unreadableFile struct{ afero.File }

func (unreadableFile) Read([]byte) (int, error) { return 0, errors.New("disk io error") }

func TestDataColumnSidecarsFileReadErrorReturnsInternalError(t *testing.T) {
	f := setupDataColumnSidecarsTest(t)
	fs := unreadableColumnFs{Fs: f.fs, path: looseColumnPath(f.slot, f.root, 0)}
	f.handler.columnStorage = blob_storage.NewDataColumnStore(fs, f.handler.beaconChainCfg, beaconevents.NewEventEmitter())
	for _, index := range []uint64{0, 1} {
		require.NoError(t, f.handler.columnStorage.WriteColumnSidecars(t.Context(), f.root, int64(index), makeTestDataColumnSidecar(f.slot, index)))
	}

	for _, query := range []string{"", "indices=0,1"} {
		t.Run(query, func(t *testing.T) {
			resp := requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), query)
			require.Equal(t, http.StatusInternalServerError, resp.Code, resp.Body.String())
		})
	}
}

func TestDataColumnSidecarsStorageErrorReturnsInternalError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		query    string
		saved    []uint64
		savedErr error
		readErrs []error
	}{
		{name: "mixed list permission error", query: "indices=0,1", saved: []uint64{0, 1}, readErrs: []error{nil, os.ErrPermission}},
		{name: "filtered index scan error", query: "indices=0", savedErr: errors.New("scan io error")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setupDataColumnSidecarsTest(t)
			storage := blob_storage_mock.NewMockDataColumnStorage(gomock.NewController(t))
			storage.EXPECT().GetSavedColumnIndex(gomock.Any(), f.slot, f.root).Return(tc.saved, tc.savedErr)
			for index, err := range tc.readErrs {
				storage.EXPECT().ReadColumnSidecarByColumnIndex(gomock.Any(), f.slot, f.root, int64(index)).Return(makeTestDataColumnSidecar(f.slot, uint64(index)), err)
			}
			f.handler.columnStorage = storage

			resp := requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), tc.query)
			require.Equal(t, http.StatusInternalServerError, resp.Code)
		})
	}
}

func TestDataColumnSidecarsInvalidSelectorReturnsBadRequest(t *testing.T) {
	for _, withColumns := range []bool{false, true} {
		state := "empty"
		if withColumns {
			state = "populated"
		}
		t.Run(state, func(t *testing.T) {
			f := setupDataColumnSidecarsTest(t)
			if withColumns {
				require.NoError(t, f.handler.columnStorage.WriteColumnSidecars(t.Context(), f.root, 0, makeTestDataColumnSidecar(f.slot, 0)))
			}
			for name, query := range map[string]string{
				"malformed":          "indices=abc",
				"negative":           "indices=-1",
				"empty":              "indices=",
				"mixed invalid":      "indices=0,abc",
				"columns_dup":        "indices=0,0",
				"duplicate leading0": "indices=1,01",
				"duplicate params":   "indices=0&indices=0",
				"overflow":           "indices=18446744073709551616",
			} {
				t.Run(name, func(t *testing.T) {
					resp := requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), query)
					require.Equal(t, http.StatusBadRequest, resp.Code)
				})
			}
		})
	}

	t.Run("invalid selector before unknown block lookup", func(t *testing.T) {
		f := setupDataColumnSidecarsTest(t)
		resp := requestDataColumnSidecars(t, f.blobsTestFixture, common.Hash{0x42}.Hex(), "indices=abc")
		require.Equal(t, http.StatusBadRequest, resp.Code)
	})
}

func TestDataColumnSidecarsUnknownBlockReturnsNotFound(t *testing.T) {
	f := setupDataColumnSidecarsTest(t)

	for name, tc := range map[string]struct{ blockID, query string }{
		"unknown slot filtered": {"999999", "indices=0"},
		"unknown root filtered": {common.Hash{0x42}.Hex(), "indices=0"},
	} {
		t.Run(name, func(t *testing.T) {
			resp := requestDataColumnSidecars(t, f.blobsTestFixture, tc.blockID, tc.query)
			require.Equal(t, http.StatusNotFound, resp.Code)
		})
	}
}
