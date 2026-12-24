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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/common"
)

type failingReadColumnStorage struct {
	blob_storage.DataColumnStorage
	savedErr error
	readErrs map[int64]error
}

func (s *failingReadColumnStorage) GetSavedColumnIndex(ctx context.Context, slot uint64, blockRoot common.Hash) ([]uint64, error) {
	if s.savedErr != nil {
		return nil, s.savedErr
	}
	return s.DataColumnStorage.GetSavedColumnIndex(ctx, slot, blockRoot)
}

func (s *failingReadColumnStorage) ReadColumnSidecarByColumnIndex(ctx context.Context, slot uint64, blockRoot common.Hash, columnIndex int64) (*cltypes.DataColumnSidecar, error) {
	if err, ok := s.readErrs[columnIndex]; ok {
		return nil, err
	}
	return s.DataColumnStorage.ReadColumnSidecarByColumnIndex(ctx, slot, blockRoot, columnIndex)
}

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
	sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)
	sidecar.Index = index
	sidecar.SignedBlockHeader.Header.Slot = slot
	return sidecar
}

func requestDataColumnSidecars(t *testing.T, f blobsTestFixture, blockID, query string) *http.Response {
	t.Helper()
	server := httptest.NewServer(f.handler.mux)
	t.Cleanup(server.Close)

	url := server.URL + "/eth/v1/debug/beacon/data_column_sidecars/" + blockID
	if query != "" {
		url += "?" + query
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	require.NoError(t, err)
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	return resp
}

func decodeDataColumnSidecars(t *testing.T, resp *http.Response) (blobSidecarsEnvelope, []uint64) {
	t.Helper()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
	require.Equal(t, "application/json", resp.Header.Get("Content-Type"))
	require.Equal(t, "fulu", resp.Header.Get("Eth-Consensus-Version"))

	var envelope blobSidecarsEnvelope
	require.NoError(t, json.Unmarshal(body, &envelope), string(body))
	require.NotNil(t, envelope.Version)
	require.NotNil(t, envelope.ExecutionOptimistic)
	require.NotNil(t, envelope.Finalized)
	require.Equal(t, "fulu", *envelope.Version)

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
		{name: "unfinalized non-optimistic", optimistic: false, finalized: false},
		{name: "finalized optimistic", optimistic: true, finalized: true},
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
					defer resp.Body.Close()

					envelope, indices := decodeDataColumnSidecars(t, resp)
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
				"mixed request order":     {"indices=2,1,0", []uint64{2, 0}},
				"mixed with out of range": {"indices=999,2", []uint64{2}},
				"repeated query param":    {"indices=2&indices=1&indices=0", []uint64{2, 0}},
			} {
				t.Run(name, func(t *testing.T) {
					resp := requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), tc.query)
					defer resp.Body.Close()

					envelope, indices := decodeDataColumnSidecars(t, resp)
					require.Equal(t, tc.want, indices)
					require.True(t, *envelope.ExecutionOptimistic)
					require.True(t, *envelope.Finalized)
				})
			}
		})
	}
}

func TestDataColumnSidecarsCorruptSavedColumnReturnsInternalError(t *testing.T) {
	t.Run("undecodable saved column", func(t *testing.T) {
		f := setupDataColumnSidecarsTest(t)
		require.NoError(t, f.handler.columnStorage.WriteColumnSidecars(t.Context(), f.root, 0, makeTestDataColumnSidecar(f.slot, 0)))
		require.NoError(t, afero.WriteFile(f.fs, looseColumnPath(f.slot, f.root, 0), []byte("corrupt"), 0o644))

		for name, query := range map[string]string{
			"unfiltered":           "",
			"filtered corrupt":     "indices=0",
			"mixed corrupt absent": "indices=1,0",
		} {
			t.Run(name, func(t *testing.T) {
				resp := requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), query)
				defer resp.Body.Close()
				require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
			})
		}

		t.Run("filtered absent ignores other corrupt column", func(t *testing.T) {
			resp := requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), "indices=1")
			defer resp.Body.Close()
			envelope, indices := decodeDataColumnSidecars(t, resp)
			require.Equal(t, "[]", string(envelope.Data))
			require.Empty(t, indices)
		})
	})

	t.Run("index mismatched saved column", func(t *testing.T) {
		f := setupDataColumnSidecarsTest(t)
		require.NoError(t, f.handler.columnStorage.WriteColumnSidecars(t.Context(), f.root, 2, makeTestDataColumnSidecar(f.slot, 2)))
		require.NoError(t, f.fs.Rename(looseColumnPath(f.slot, f.root, 2), looseColumnPath(f.slot, f.root, 1)))
		f.handler.columnStorage = blob_storage.NewDataColumnStore(f.fs, f.handler.beaconChainCfg, beaconevents.NewEventEmitter())

		for name, query := range map[string]string{
			"unfiltered":        "",
			"filtered mismatch": "indices=1",
		} {
			t.Run(name, func(t *testing.T) {
				resp := requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), query)
				defer resp.Body.Close()
				require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
			})
		}
	})
}

func TestDataColumnSidecarsStorageErrorReturnsInternalError(t *testing.T) {
	t.Run("filtered read io error", func(t *testing.T) {
		f := setupDataColumnSidecarsTest(t)
		require.NoError(t, f.handler.columnStorage.WriteColumnSidecars(t.Context(), f.root, 0, makeTestDataColumnSidecar(f.slot, 0)))
		f.handler.columnStorage = &failingReadColumnStorage{
			DataColumnStorage: f.handler.columnStorage,
			readErrs:          map[int64]error{0: errors.New("disk io error")},
		}

		resp := requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), "indices=0")
		defer resp.Body.Close()
		require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	})

	t.Run("mixed list permission error", func(t *testing.T) {
		f := setupDataColumnSidecarsTest(t)
		require.NoError(t, f.handler.columnStorage.WriteColumnSidecars(t.Context(), f.root, 0, makeTestDataColumnSidecar(f.slot, 0)))
		require.NoError(t, f.handler.columnStorage.WriteColumnSidecars(t.Context(), f.root, 1, makeTestDataColumnSidecar(f.slot, 1)))
		f.handler.columnStorage = &failingReadColumnStorage{
			DataColumnStorage: f.handler.columnStorage,
			readErrs:          map[int64]error{1: os.ErrPermission},
		}

		resp := requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), "indices=0,1")
		defer resp.Body.Close()
		require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	})

	t.Run("unfiltered index scan error", func(t *testing.T) {
		f := setupDataColumnSidecarsTest(t)
		f.handler.columnStorage = &failingReadColumnStorage{
			DataColumnStorage: f.handler.columnStorage,
			savedErr:          errors.New("scan io error"),
		}

		resp := requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), "")
		defer resp.Body.Close()
		require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	})

	t.Run("filtered index scan error", func(t *testing.T) {
		f := setupDataColumnSidecarsTest(t)
		f.handler.columnStorage = &failingReadColumnStorage{
			DataColumnStorage: f.handler.columnStorage,
			savedErr:          errors.New("scan io error"),
		}

		resp := requestDataColumnSidecars(t, f.blobsTestFixture, strconv.FormatUint(f.slot, 10), "indices=0")
		defer resp.Body.Close()
		require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	})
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
					defer resp.Body.Close()
					require.Equal(t, http.StatusBadRequest, resp.StatusCode)
				})
			}
		})
	}

	t.Run("invalid selector before unknown block lookup", func(t *testing.T) {
		f := setupDataColumnSidecarsTest(t)
		resp := requestDataColumnSidecars(t, f.blobsTestFixture, common.Hash{0x42}.Hex(), "indices=abc")
		defer resp.Body.Close()
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	})

	t.Run("invalid block id", func(t *testing.T) {
		f := setupDataColumnSidecarsTest(t)
		resp := requestDataColumnSidecars(t, f.blobsTestFixture, "current", "indices=0")
		defer resp.Body.Close()
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	})
}

func TestDataColumnSidecarsUnknownBlockReturnsNotFound(t *testing.T) {
	f := setupDataColumnSidecarsTest(t)

	for name, tc := range map[string]struct{ blockID, query string }{
		"unknown slot unfiltered": {"999999", ""},
		"unknown slot filtered":   {"999999", "indices=0"},
		"unknown root filtered":   {common.Hash{0x42}.Hex(), "indices=0"},
	} {
		t.Run(name, func(t *testing.T) {
			resp := requestDataColumnSidecars(t, f.blobsTestFixture, tc.blockID, tc.query)
			defer resp.Body.Close()
			require.Equal(t, http.StatusNotFound, resp.StatusCode)
		})
	}
}
