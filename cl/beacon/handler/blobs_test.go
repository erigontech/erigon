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
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	forkchoicemock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/node/ethconfig"
)

type frozenBlobSnapshotReader struct {
	header   *cltypes.SignedBeaconBlockHeader
	sidecars []*cltypes.BlobSidecar
	err      error
}

func (r frozenBlobSnapshotReader) ReadBlobSidecars(slot uint64) ([]*cltypes.BlobSidecar, error) {
	if r.err != nil {
		return nil, r.err
	}
	for _, sidecar := range r.sidecars {
		sidecar.SignedBlockHeader = r.header
	}
	return r.sidecars, nil
}

type blobsTestFixture struct {
	handler         *ApiHandler
	fcu             *forkchoicemock.ForkChoiceStorageMock
	slot            uint64
	root            common.Hash
	header          *cltypes.SignedBeaconBlockHeader
	versionedHashes []common.Hash
}

func TestGetBlobsFromFrozenSnapshots(t *testing.T) {
	f := setupBlobsTest(t)

	f.handler.caplinSnapshots = frozenBlobSnapshotReader{
		header: f.header,
		sidecars: []*cltypes.BlobSidecar{
			{Index: 0, Blob: cltypes.Blob{1}},
			{Index: 1, Blob: cltypes.Blob{2}},
		},
	}

	out := getBeaconBlobs(t, f, "versioned_hashes="+f.versionedHashes[1].Hex())

	require.Len(t, out.Data, 1)
	require.True(t, strings.HasPrefix(out.Data[0], "0x02"))
}

func TestGetBlobsEmptyWhenFrozenSidecarsMissing(t *testing.T) {
	f := setupBlobsTest(t)

	f.handler.caplinSnapshots = frozenBlobSnapshotReader{}

	out := getBeaconBlobs(t, f, "versioned_hashes="+f.versionedHashes[1].Hex())

	require.Empty(t, out.Data)
}

func TestBlobEndpointsReadTheStoreWhenTheFrozenSegmentHasNoBlob(t *testing.T) {
	for _, tc := range []struct {
		name          string
		segmentsAbove uint64
	}{
		{"the segment entry is empty", 0},
		{"the slot is below the first segment", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setupBlobsTest(t)
			f.handler.caplinSnapshots = emptyBlobSegment(t, f, tc.segmentsAbove)
			sidecars := columnSidecars(0, 1, 2)
			for _, sidecar := range sidecars {
				sidecar.SignedBlockHeader, sidecar.CommitmentInclusionProof = f.header, solid.NewHashVector(cltypes.CommitmentBranchSize)
			}
			require.NoError(t, f.handler.blobStoage.WriteBlobSidecars(t.Context(), f.root, sidecars))

			require.Equal(t, []uint64{0, 1, 2}, getBlobSidecarIndices(t, f, ""))
			require.Len(t, getBeaconBlobs(t, f, "").Data, 3)
		})
	}
}

func emptyBlobSegment(t *testing.T, f blobsTestFixture, segmentsAbove uint64) *freezeblocks.CaplinSnapshots {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	from := (f.slot/snaptype.CaplinMergeLimit + segmentsAbove) * snaptype.CaplinMergeLimit
	noBlobs := func(kv.Tx, uint64) (uint64, bool, error) { return 0, true, nil }
	require.NoError(t, freezeblocks.DumpBlobSidecarsRange(t.Context(), f.handler.indiciesDB, f.handler.blobStoage, from, from+snaptype.CaplinMergeLimit, 1, dirs, 1, noBlobs, log.LvlDebug, log.New()))

	snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.OpenFolder())
	require.Greater(t, snapshots.FrozenBlobs(), f.slot)
	return snapshots
}

func TestGetBlobsErrorsWhenFrozenSnapshotReadFails(t *testing.T) {
	f := setupBlobsTest(t)

	f.handler.caplinSnapshots = frozenBlobSnapshotReader{
		header: f.header,
		err:    errors.New("snapshot read failed"),
	}

	resp := requestBlobEndpoint(t, f, "blobs", "versioned_hashes="+f.versionedHashes[1].Hex())
	defer resp.Body.Close()

	require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}

func TestBlobEndpointsSkipSegmentsOnlyForARootTheCanonicalRowRulesOut(t *testing.T) {
	f := setupBlobsTest(t)
	canonical, err := f.handler.blockReader.ReadBlockByRoot(t.Context(), nil, f.root)
	require.NoError(t, err)
	forkBlock := *canonical.Block
	forkBlock.ProposerIndex++
	fork := &cltypes.SignedBeaconBlock{Block: &forkBlock}
	forkRoot, err := forkBlock.HashSSZ()
	require.NoError(t, err)
	reader := tests.NewMockBlockReader()
	reader.U[f.slot] = fork
	require.NoError(t, f.handler.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHeaderSlot(tx, forkRoot, f.slot)
	}))
	sidecars := columnSidecars(0, 1, 2)
	for _, sidecar := range sidecars {
		sidecar.SignedBlockHeader, sidecar.CommitmentInclusionProof = fork.SignedBeaconBlockHeader(), solid.NewHashVector(cltypes.CommitmentBranchSize)
	}
	require.NoError(t, f.handler.blobStoage.WriteBlobSidecars(t.Context(), forkRoot, sidecars))

	requireBlobs := func(t *testing.T, root common.Hash, want int) {
		t.Helper()
		for _, endpoint := range []string{"blobs", "blob_sidecars"} {
			t.Run(endpoint, func(t *testing.T) {
				resp := requestBlobEndpointForBlock(t, f, endpoint, root.Hex(), "")
				defer resp.Body.Close()
				require.Equal(t, http.StatusOK, resp.StatusCode)
				var out struct {
					Data []json.RawMessage `json:"data"`
				}
				require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
				require.Len(t, out.Data, want)
			})
		}
	}

	t.Run("fork root", func(t *testing.T) {
		canonicalReader := f.handler.blockReader
		defer func() { f.handler.blockReader = canonicalReader }()
		f.handler.blockReader = reader
		f.handler.caplinSnapshots = frozenBlobSnapshotReader{err: errors.New("snapshot read failed")}
		requireBlobs(t, forkRoot, 3)
	})
	t.Run("no canonical row", func(t *testing.T) {
		require.NoError(t, f.handler.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
			return beacon_indicies.TruncateCanonicalChain(tx, f.slot)
		}))
		f.handler.caplinSnapshots = frozenBlobSnapshotReader{header: f.header, sidecars: []*cltypes.BlobSidecar{{Index: 0}, {Index: 1}, {Index: 2}}}
		requireBlobs(t, f.root, 3)
	})
}

func TestGetBlobsReturnsCommitmentOrder(t *testing.T) {
	f := setupBlobsTest(t)
	f.handler.caplinSnapshots = frozenBlobSnapshotReader{
		header: f.header,
		sidecars: []*cltypes.BlobSidecar{
			{Index: 0, Blob: cltypes.Blob{1}},
			{Index: 1, Blob: cltypes.Blob{2}},
			{Index: 2, Blob: cltypes.Blob{3}},
		},
	}

	out := getBeaconBlobs(t, f, "versioned_hashes="+f.versionedHashes[2].Hex()+","+f.versionedHashes[0].Hex())

	require.Len(t, out.Data, 2)
	require.True(t, strings.HasPrefix(out.Data[0], "0x01"))
	require.True(t, strings.HasPrefix(out.Data[1], "0x03"))
}

func TestGetBlobsRepeatedCommitmentReturnsFirstMatchingBlob(t *testing.T) {
	// One blob per requested versioned hash, in the order of the first
	// occurrence of its commitment, also when the block repeats it.
	f := setupBlobsTestWithCommitments(t, []cltypes.KZGCommitment{{69}, {1}, {69}})
	require.Equal(t, f.versionedHashes[0], f.versionedHashes[2])
	f.handler.caplinSnapshots = frozenBlobSnapshotReader{
		header: f.header,
		sidecars: []*cltypes.BlobSidecar{
			{Index: 0, Blob: cltypes.Blob{1}},
			{Index: 1, Blob: cltypes.Blob{2}},
			{Index: 2, Blob: cltypes.Blob{3}},
		},
	}

	out := getBeaconBlobs(t, f, "versioned_hashes="+f.versionedHashes[0].Hex())
	require.Len(t, out.Data, 1)
	require.True(t, strings.HasPrefix(out.Data[0], "0x01"))

	// order follows the first occurrence in the block, not the request
	out = getBeaconBlobs(t, f, "versioned_hashes="+f.versionedHashes[1].Hex()+","+f.versionedHashes[0].Hex())
	require.Len(t, out.Data, 2)
	require.True(t, strings.HasPrefix(out.Data[0], "0x01"))
	require.True(t, strings.HasPrefix(out.Data[1], "0x02"))

	// without versioned_hashes every blob is returned, repeats included
	out = getBeaconBlobs(t, f, "")
	require.Len(t, out.Data, 3)
	require.True(t, strings.HasPrefix(out.Data[0], "0x01"))
	require.True(t, strings.HasPrefix(out.Data[1], "0x02"))
	require.True(t, strings.HasPrefix(out.Data[2], "0x03"))
}

func TestGetBlobsIgnoresUnknownVersionedHash(t *testing.T) {
	f := setupBlobsTest(t)
	f.handler.caplinSnapshots = frozenBlobSnapshotReader{
		header:   f.header,
		sidecars: []*cltypes.BlobSidecar{{Index: 0}, {Index: 1}, {Index: 2}},
	}

	out := getBeaconBlobs(t, f, "versioned_hashes="+common.Hash{0x42}.Hex())

	require.Empty(t, out.Data)
}

func TestBlobSidecarsReturnOnlyRequestedIndices(t *testing.T) {
	f := setupBlobsTest(t)
	f.handler.caplinSnapshots = frozenBlobSnapshotReader{
		header:   f.header,
		sidecars: []*cltypes.BlobSidecar{{Index: 0}, {Index: 1}, {Index: 2}},
	}

	for name, tc := range map[string]struct {
		query string
		want  []uint64
	}{
		"subset":   {"indices=2,0", []uint64{0, 2}},
		"no match": {"indices=7", []uint64{}},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, getBlobSidecarIndices(t, f, tc.query))
		})
	}
}

func TestBlobEndpointsRejectInvalidSelector(t *testing.T) {
	f := setupBlobsTest(t)
	hash := f.versionedHashes[0].Hex()

	for name, tc := range map[string]struct{ endpoint, query string }{
		"blobs duplicate hash":      {"blobs", "versioned_hashes=" + hash + "," + hash},
		"blobs duplicate hash case": {"blobs", "versioned_hashes=" + hash + ",0x" + strings.ToUpper(hash[2:])},
		"blobs empty hash":          {"blobs", "versioned_hashes="},
		"blobs short hash":          {"blobs", "versioned_hashes=" + hash[:len(hash)-2]},
		"blobs no 0x prefix":        {"blobs", "versioned_hashes=" + hash[2:]},
		"blobs 0X prefix":           {"blobs", "versioned_hashes=0X" + hash[2:]},
		"blobs non-hex hash":        {"blobs", "versioned_hashes=0x" + strings.Repeat("zz", 32)},
		"blobs long hash":           {"blobs", "versioned_hashes=" + hash + "00"},
		"blobs odd length hash":     {"blobs", "versioned_hashes=" + hash + "0"},
		"blobs one bad of two":      {"blobs", "versioned_hashes=" + hash + ",0x1234"},
		"sidecars duplicate index":  {"blob_sidecars", "indices=1,1"},
		"sidecars malformed index":  {"blob_sidecars", "indices=abc"},
		"sidecars negative index":   {"blob_sidecars", "indices=-1"},
		"sidecars empty index":      {"blob_sidecars", "indices="},
	} {
		for storage, sidecars := range map[string][]*cltypes.BlobSidecar{
			"no stored sidecars": nil,
			"stored sidecars":    {{Index: 0}, {Index: 1}, {Index: 2}},
		} {
			t.Run(name+"/"+storage, func(t *testing.T) {
				f.handler.caplinSnapshots = frozenBlobSnapshotReader{header: f.header, sidecars: sidecars}
				resp := requestBlobEndpoint(t, f, tc.endpoint, tc.query)
				defer resp.Body.Close()
				require.Equal(t, http.StatusBadRequest, resp.StatusCode)
			})
		}
	}
}

func TestBlobEndpointsValidateSelectorBeforeBlockLookup(t *testing.T) {
	f := setupBlobsTest(t)
	unknownBlockRoot := common.Hash{0x42}.Hex()

	for endpoint, query := range map[string]string{
		"blobs":         "versioned_hashes=0x1234",
		"blob_sidecars": "indices=abc",
	} {
		t.Run(endpoint, func(t *testing.T) {
			resp := requestBlobEndpointForBlock(t, f, endpoint, unknownBlockRoot, query)
			defer resp.Body.Close()
			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
		})
	}
}

func requestBlobEndpoint(t *testing.T, f blobsTestFixture, endpoint, query string) *http.Response {
	t.Helper()
	return requestBlobEndpointForBlock(t, f, endpoint, strconv.FormatUint(f.slot, 10), query)
}

func requestBlobEndpointForBlock(t *testing.T, f blobsTestFixture, endpoint, blockID, query string) *http.Response {
	t.Helper()

	server := httptest.NewServer(f.handler.mux)
	t.Cleanup(server.Close)

	req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/"+endpoint+"/"+blockID+"?"+query, nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	return resp
}

type beaconBlobsResponse struct {
	Data []string `json:"data"`
}

func getBeaconBlobs(t *testing.T, f blobsTestFixture, query string) beaconBlobsResponse {
	t.Helper()

	resp := requestBlobEndpoint(t, f, "blobs", query)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var out beaconBlobsResponse
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
	return out
}

func getBlobSidecarIndices(t *testing.T, f blobsTestFixture, query string) []uint64 {
	t.Helper()

	resp := requestBlobEndpoint(t, f, "blob_sidecars", query)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var out struct {
		Data []struct {
			Index uint64 `json:"index,string"`
		} `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
	indices := make([]uint64, 0, len(out.Data))
	for _, sidecar := range out.Data {
		indices = append(indices, sidecar.Index)
	}
	return indices
}

func setupBlobsTest(t *testing.T) blobsTestFixture {
	t.Helper()
	return setupBlobsTestWithCommitments(t, []cltypes.KZGCommitment{{69}, {1}, {2}})
}

func setupBlobsTestWithCommitments(t *testing.T, commitments []cltypes.KZGCommitment) blobsTestFixture {
	t.Helper()
	return setupBlobsTestOfVersion(t, clparams.ElectraVersion, commitments)
}

// setupBlobsTestOfVersion is setupBlobsTestWithCommitments for a block of the given version, which keeps its commitments
// where that version does.
func setupBlobsTestOfVersion(t *testing.T, version clparams.StateVersion, commitments []cltypes.KZGCommitment) blobsTestFixture {
	t.Helper()

	db, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	block := blocks[0]
	slot := block.Block.Slot
	if version != clparams.ElectraVersion {
		versioned := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, version)
		versioned.Block.Slot = slot
		block.Block = versioned.Block
	}
	require.Equal(t, version, block.Version())

	blockCommitments := block.Block.Body.GetBlobKzgCommitments()
	blockCommitments.Clear()
	versionedHashes := make([]common.Hash, len(commitments))
	for i := range commitments {
		blockCommitments.Append(&commitments[i])
		var err error
		versionedHashes[i], err = utils.KzgCommitmentToVersionedHash(common.Bytes48(commitments[i]))
		require.NoError(t, err)
	}
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, beacon_indicies.WriteHeaderSlot(tx, blockRoot, slot))
	require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, blockRoot))
	require.NoError(t, tx.Commit())

	return blobsTestFixture{
		handler:         handler,
		fcu:             fcu,
		slot:            slot,
		root:            blockRoot,
		header:          block.SignedBeaconBlockHeader(),
		versionedHashes: versionedHashes,
	}
}

// blobSidecarsEnvelope captures the full response shape for blob_sidecars.
type blobSidecarsEnvelope struct {
	Version             *string         `json:"version"`
	ExecutionOptimistic *bool           `json:"execution_optimistic"`
	Finalized           *bool           `json:"finalized"`
	Data                json.RawMessage `json:"data"`
}

// TestBlobSidecarsResponseEnvelope verifies that GET /eth/v1/beacon/blob_sidecars/{block_id}
// returns the required envelope fields (version, execution_optimistic, finalized) per the
// Beacon API specification. This test checks the non-finalized and optimistic state.
func TestBlobSidecarsResponseEnvelope(t *testing.T) {
	f := setupBlobsTest(t)

	// Set up forkchoice mock to simulate non-finalized and optimistic block.
	f.fcu.IsRootOptimisticVal = true
	f.fcu.FinalizedSlotVal = f.slot - 1

	// Set up frozen snapshots with actual blob data.
	f.handler.caplinSnapshots = frozenBlobSnapshotReader{
		header: f.header,
		sidecars: []*cltypes.BlobSidecar{
			{Index: 0, Blob: cltypes.Blob{1}},
		},
	}

	resp := requestBlobEndpoint(t, f, "blob_sidecars", "")
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var envelope blobSidecarsEnvelope
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&envelope))

	// All three envelope fields must be present (non-nil pointers).
	require.NotNil(t, envelope.Version, "response must include 'version'")
	require.NotNil(t, envelope.ExecutionOptimistic, "response must include 'execution_optimistic'")
	require.NotNil(t, envelope.Finalized, "response must include 'finalized'")
	require.NotNil(t, envelope.Data, "response must include 'data'")

	// Verify values.
	require.Equal(t, "electra", *envelope.Version)
	require.True(t, *envelope.ExecutionOptimistic, "execution_optimistic must be true")
	require.False(t, *envelope.Finalized, "finalized must be false")
}

// TestBlobSidecarsEmptyResponseEnvelope verifies that even when no blobs are found,
// the response envelope still includes all required fields. This test checks the finalized and non-optimistic state.
func TestBlobSidecarsEmptyResponseEnvelope(t *testing.T) {
	f := setupBlobsTest(t)

	// Set up forkchoice mock to simulate finalized and non-optimistic block.
	f.fcu.IsRootOptimisticVal = false
	f.fcu.FinalizedSlotVal = f.slot + 1

	// No snapshots, no blob storage data for this block → empty response.
	f.handler.caplinSnapshots = frozenBlobSnapshotReader{}

	resp := requestBlobEndpoint(t, f, "blob_sidecars", "")
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var envelope blobSidecarsEnvelope
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&envelope))

	// All envelope fields must still be present even with empty data.
	require.NotNil(t, envelope.Version, "empty response must include 'version'")
	require.NotNil(t, envelope.ExecutionOptimistic, "empty response must include 'execution_optimistic'")
	require.NotNil(t, envelope.Finalized, "empty response must include 'finalized'")
	require.NotNil(t, envelope.Data, "empty response must include 'data'")

	// Verify values.
	require.Equal(t, "electra", *envelope.Version)
	require.False(t, *envelope.ExecutionOptimistic, "execution_optimistic must be false")
	require.True(t, *envelope.Finalized, "finalized must be true")
}
