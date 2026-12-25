// Copyright 2024 The Erigon Authors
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

package snapshot_format_test

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"testing/iotest"

	"github.com/klauspost/compress/zstd"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format/getters"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/types"
	"github.com/stretchr/testify/require"
)

//go:embed test_data/phase0.ssz_snappy
var phase0BlockSSZSnappy []byte

//go:embed test_data/altair.ssz_snappy
var altairBlockSSZSnappy []byte

//go:embed test_data/bellatrix.ssz_snappy
var bellatrixBlockSSZSnappy []byte

//go:embed test_data/capella.ssz_snappy
var capellaBlockSSZSnappy []byte

//go:embed test_data/deneb.ssz_snappy
var denebBlockSSZSnappy []byte

var emptyBlock = cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)

// obtain the test blocks
func getTestBlocks(t *testing.T) []*cltypes.SignedBeaconBlock {
	emptyBlock.EncodingSizeSSZ()

	denebBlock := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	capellaBlock := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.CapellaVersion)
	bellatrixBlock := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.BellatrixVersion)
	altairBlock := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.AltairVersion)
	phase0Block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)

	require.NoError(t, utils.DecodeSSZSnappy(denebBlock, denebBlockSSZSnappy, int(clparams.DenebVersion)))
	require.NoError(t, utils.DecodeSSZSnappy(capellaBlock, capellaBlockSSZSnappy, int(clparams.CapellaVersion)))
	require.NoError(t, utils.DecodeSSZSnappy(bellatrixBlock, bellatrixBlockSSZSnappy, int(clparams.BellatrixVersion)))
	require.NoError(t, utils.DecodeSSZSnappy(altairBlock, altairBlockSSZSnappy, int(clparams.AltairVersion)))
	require.NoError(t, utils.DecodeSSZSnappy(phase0Block, phase0BlockSSZSnappy, int(clparams.Phase0Version)))
	return []*cltypes.SignedBeaconBlock{phase0Block, altairBlock, bellatrixBlock, capellaBlock, denebBlock, emptyBlock}
}

func TestBlockSnapshotEncoding(t *testing.T) {
	for _, blk := range getTestBlocks(t) {
		var br snapshot_format.MockBlockReader
		if blk.Version() >= clparams.BellatrixVersion {
			br = snapshot_format.MockBlockReader{Block: blk.Block.Body.ExecutionPayload}
		}
		var b bytes.Buffer
		_, err := snapshot_format.WriteBlockForSnapshot(&b, blk, nil)
		require.NoError(t, err)
		blk2, err := snapshot_format.ReadBlockFromSnapshot(&b, &br, &clparams.MainnetBeaconConfig)
		require.NoError(t, err)

		require.Equal(t, blk.Version().HasSyncCommittee(), blk2.Block.Body.SyncAggregate != nil)
		hash1, err := blk.HashSSZ()
		require.NoError(t, err)
		hash2, err := blk2.HashSSZ()
		require.NoError(t, err)
		// Rewrite for header test
		b.Reset()
		_, err = snapshot_format.WriteBlockForSnapshot(&b, blk, nil)
		require.NoError(t, err)
		header, bn, bHash, err := snapshot_format.ReadBlockHeaderFromSnapshotWithExecutionData(&b, &clparams.MainnetBeaconConfig)
		require.NoError(t, err)
		hash3, err := header.HashSSZ()
		require.NoError(t, err)
		// now do it with blinded
		require.Equal(t, hash1, hash2)

		require.Equal(t, header.Signature, blk.Signature)
		require.Equal(t, header.Header.Slot, blk.Block.Slot)

		b.Reset()
		_, err = snapshot_format.WriteBlockForSnapshot(&b, blk, nil)
		require.NoError(t, err)
		blk4, err := snapshot_format.ReadBeaconBlockBodyFromSnapshot(&b, &clparams.MainnetBeaconConfig)
		require.NoError(t, err)

		hash4, err := blk4.HashSSZ()
		require.NoError(t, err)
		// ReadBeaconBlockBodyFromSnapshot does not reconstruct execution data,
		// so hash equality only holds for pre-Bellatrix blocks.
		if blk.Version() < clparams.BellatrixVersion {
			require.Equal(t, hash1, hash4)
		}

		if blk.Version() >= clparams.BellatrixVersion {
			require.Equal(t, bn, blk.Block.Body.ExecutionPayload.BlockNumber)
			require.Equal(t, bHash, blk.Block.Body.ExecutionPayload.BlockHash)
		}
		require.Equal(t, hash3, hash2)
	}
}

func TestReadBlockFromSnapshotFetchesBodyOnce(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.DenebVersion)
	require.NoError(t, utils.DecodeSSZSnappy(block, denebBlockSSZSnappy, int(clparams.DenebVersion)))
	frame := writeBlockFrame(t, block)
	payload := block.Block.Body.ExecutionPayload
	body := payload.Body()
	require.NotEmpty(t, body.Transactions)
	require.NotEmpty(t, body.Withdrawals)
	engine := &countingBodyFetcher{hash: payload.BlockHash, body: body}
	reader := getters.NewExecutionEngineReader(t.Context(), engine)
	reader.SetBeaconChainConfig(cfg)

	for i := 1; i <= 2; i++ {
		got, err := snapshot_format.ReadBlockFromSnapshot(bytes.NewReader(frame), reader, cfg)
		require.NoError(t, err)
		require.Equal(t, body, got.Block.Body.ExecutionPayload.Body())
		require.Equal(t, i, engine.calls)
	}

	engine.body = nil
	_, err := snapshot_format.ReadBlockFromSnapshot(bytes.NewReader(frame), reader, cfg)
	require.ErrorIs(t, err, snapshot_format.ErrExecutionBodyNotFound)
	require.Equal(t, 3, engine.calls)

	reader.CacheBody(payload.BlockNumber, payload.BlockHash, body.Transactions, body.Withdrawals)
	got, err := snapshot_format.ReadBlockFromSnapshot(bytes.NewReader(frame), reader, cfg)
	require.NoError(t, err)
	require.Equal(t, body, got.Block.Body.ExecutionPayload.Body())
	require.Equal(t, 3, engine.calls)
}

type countingBodyDB struct {
	kv.RoDB
	dbservices.FullBlockReader
	opens int
	reads int
}

func (r *countingBodyDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	r.opens++
	return r.RoDB.BeginRo(ctx)
}

func (r *countingBodyDB) BodyWithTransactions(_ context.Context, tx kv.Getter, hash common.Hash, number uint64) (*types.Body, error) {
	r.reads++
	return rawdb.ReadBodyWithTransactions(tx, hash, number)
}

func localSnapshot(t testing.TB, cfg *clparams.BeaconChainConfig) (*cltypes.SignedBeaconBlock, *getters.ExecutionSnapshotReader, *countingBodyDB) {
	t.Helper()
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.DenebVersion)
	require.NoError(t, utils.DecodeSSZSnappy(block, denebBlockSSZSnappy, int(clparams.DenebVersion)))
	payload := block.Block.Body.ExecutionPayload
	txs, err := types.MarshalTransactionsBinary(types.Transactions{types.NewTransaction(1, common.Address{1}, nil, 21000, nil, nil)})
	require.NoError(t, err)
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(txs)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		_, err := rawdb.WriteRawBody(tx, payload.BlockHash, payload.BlockNumber, payload.Body())
		return err
	}))
	counts := &countingBodyDB{RoDB: db}
	reader := getters.NewExecutionSnapshotReader(t.Context(), counts, counts)
	reader.SetBeaconChainConfig(cfg)
	return block, reader, counts
}

func TestReadBlockFromSnapshotReadsLocalBodyOnce(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxWithdrawalsPerPayload = 32
	block, reader, counts := localSnapshot(t, &cfg)
	frame := writeBlockFrame(t, block)
	got, err := snapshot_format.ReadBlockFromSnapshot(bytes.NewReader(frame), reader, &cfg)
	require.NoError(t, err)
	require.Equal(t, block.Block.Body.ExecutionPayload.Body(), got.Block.Body.ExecutionPayload.Body())
	require.Equal(t, int(cfg.MaxWithdrawalsPerPayload), got.Block.Body.ExecutionPayload.Withdrawals.Cap())
	require.Equal(t, 1, counts.opens)
	require.Equal(t, 1, counts.reads)
}

func TestSnapshotBlockJSONForkFields(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for version := clparams.Phase0Version; version <= clparams.HighestStateVersion; version++ {
		t.Run(version.String(), func(t *testing.T) {
			check := func(value any, blinded bool) {
				t.Helper()
				data, err := json.Marshal(value)
				require.NoError(t, err)
				var body map[string]json.RawMessage
				require.NoError(t, json.Unmarshal(data, &body))
				checkField := func(fields map[string]json.RawMessage, name string, want bool) {
					t.Helper()
					_, ok := fields[name]
					if ok != want {
						t.Errorf("%T: %s present = %t", value, name, ok)
					}
				}
				gloas := version >= clparams.GloasVersion
				payload := version >= clparams.BellatrixVersion && !gloas
				checkField(body, "eth1_data", version < clparams.HezeVersion)
				checkField(body, "deposits", version < clparams.HezeVersion)
				checkField(body, "sync_aggregate", version >= clparams.AltairVersion)
				checkField(body, "execution_payload", payload && !blinded)
				checkField(body, "execution_payload_header", payload && blinded)
				checkField(body, "bls_to_execution_changes", version >= clparams.CapellaVersion)
				checkField(body, "blob_kzg_commitments", version >= clparams.DenebVersion && !gloas)
				checkField(body, "execution_requests", version >= clparams.ElectraVersion && !gloas)
				checkField(body, "signed_execution_payload_bid", gloas)
				checkField(body, "payload_attestations", gloas)
				checkField(body, "parent_execution_requests", gloas)
				if payload {
					key, withdrawals := "execution_payload", "withdrawals"
					if blinded {
						key, withdrawals = "execution_payload_header", "withdrawals_root"
					}
					var execution map[string]json.RawMessage
					require.NoError(t, json.Unmarshal(body[key], &execution))
					checkField(execution, withdrawals, version >= clparams.CapellaVersion)
					checkField(execution, "blob_gas_used", version >= clparams.DenebVersion)
					checkField(execution, "excess_blob_gas", version >= clparams.DenebVersion)
					if version == clparams.DenebVersion {
						require.Equal(t, `"0"`, string(execution["blob_gas_used"]))
						require.Equal(t, `"42"`, string(execution["excess_blob_gas"]))
					}
				}
			}
			source := cltypes.NewSignedBeaconBlock(cfg, version)
			reader := snapshot_format.MockBlockReader{Block: source.Block.Body.ExecutionPayload}
			if version == clparams.DenebVersion {
				reader.Block.ExcessBlobGas = 42
			}
			if version >= clparams.BellatrixVersion && version < clparams.GloasVersion {
				reader.Block.BlockHash[0] = 1
			}
			frame := writeBlockFrame(t, source)
			check(source.Block.Body, false)
			block, err := snapshot_format.ReadBlockFromSnapshot(bytes.NewReader(frame), &reader, cfg)
			require.NoError(t, err)
			if version == clparams.Phase0Version {
				block.Block.Body.SyncAggregate = cltypes.NewSyncAggregate()
			}
			check(block.Block.Body, false)
			if version < clparams.GloasVersion {
				blinded, err := block.Blinded()
				require.NoError(t, err)
				check(blinded.Block.Body, true)
				stored, err := snapshot_format.ReadBlindedBlockFromSnapshot(bytes.NewReader(frame), cfg)
				require.NoError(t, err)
				check(stored.Block.Body, true)
			}
		})
	}
}

func TestReadBlockHeaderForIntegrityWithShortReads(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.Phase0Version)
	var snapshot bytes.Buffer
	_, err := snapshot_format.WriteBlockForSnapshot(&snapshot, block, nil)
	require.NoError(t, err)

	header, bodyRoot, err := snapshot_format.ReadBlockHeaderFromSnapshotForIntegrity(
		iotest.OneByteReader(&snapshot), nil, cfg, block.Block.Slot, block.Version(),
	)
	require.NoError(t, err)
	require.Equal(t, block.SignedBeaconBlockHeader(), header)
	require.Equal(t, header.Header.BodyRoot, bodyRoot)
}

// TestPreMergeBellatrixBlockSkipsExecutionLookup is a regression test for the
// Caplin archive infinite retry loop at the Bellatrix transition.
//
// Pre-Merge Bellatrix blocks carry a default (all-zero) execution payload
// header, including BlockNumber=0 and BlockHash=0x0000...0000. Before the fix,
// ReadBlockFromSnapshot unconditionally tried to fetch EL transactions for any
// post-Altair block, causing "transactions not found for block 0" errors that
// looped forever during historical state reconstruction.
//
// The fix checks for a zero BlockHash (matching the consensus spec's
// is_execution_enabled semantics) and skips the EL lookup entirely.
func TestPreMergeBellatrixBlockSkipsExecutionLookup(t *testing.T) {
	// Create a Bellatrix block with a default (all-zero) execution payload.
	// This represents a pre-Merge Bellatrix block where execution is not yet enabled.
	preMergeBlock := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.BellatrixVersion)
	preMergeBlock.Block.Slot = 4636672 // First Bellatrix slot on mainnet
	// ExecutionPayload fields are already zero-valued (BlockNumber=0, BlockHash=0x0)

	// Write the block to snapshot format
	var b bytes.Buffer
	_, err := snapshot_format.WriteBlockForSnapshot(&b, preMergeBlock, nil)
	require.NoError(t, err)

	// Use a mock execution reader that panics if called.
	// If the fix is correct, ReadBlockFromSnapshot should detect the zero BlockHash
	// and skip the execution lookup entirely.
	panicReader := &panicOnCallBlockReader{}

	// Read it back — this must NOT attempt to fetch EL transactions
	readBack, err := snapshot_format.ReadBlockFromSnapshot(&b, panicReader, &clparams.MainnetBeaconConfig)
	require.NoError(t, err)
	require.NotNil(t, readBack)

	// The block should have the correct version and slot
	require.Equal(t, clparams.BellatrixVersion, readBack.Version())
	require.Equal(t, uint64(4636672), readBack.Block.Slot)

	// Execution payload should preserve zero values
	require.Equal(t, uint64(0), readBack.Block.Body.ExecutionPayload.BlockNumber)
	require.Equal(t, common.Hash{}, readBack.Block.Body.ExecutionPayload.BlockHash)
}

func TestBlockReadersRejectUnsupportedVersion(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	for _, version := range []clparams.StateVersion{clparams.PQVersion, clparams.PQVersion + 1} {
		t.Run(strconv.Itoa(int(version)), func(t *testing.T) {
			frame := writeBlockFrame(t, block)
			frame[0] = byte(version)

			_, err := snapshot_format.ReadBlockFromSnapshot(bytes.NewReader(frame), nil, cfg)
			require.ErrorContains(t, err, "unsupported snapshot block version")
			_, _, _, err = snapshot_format.ReadBlockHeaderFromSnapshotWithExecutionData(bytes.NewReader(frame), cfg)
			require.ErrorContains(t, err, "unsupported snapshot block version")
			_, err = snapshot_format.ReadBeaconBlockBodyFromSnapshotForIntegrity(bytes.NewReader(frame), cfg)
			require.ErrorContains(t, err, "unsupported snapshot block version")
		})
	}
}

func TestIntegrityBlockReadersRejectNonCanonicalSSZ(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version clparams.StateVersion
	}{
		{"full", clparams.GloasVersion},
		{"blinded", clparams.DenebVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, tc.version)
			block.Block.Slot = 7

			canonical := writeBlockFrame(t, block)
			_, _, err := snapshot_format.ReadBlockHeaderFromSnapshotForIntegrity(bytes.NewReader(canonical), nil, &clparams.MainnetBeaconConfig, 7, tc.version)
			require.NoError(t, err)
			_, err = snapshot_format.ReadBeaconBlockBodyFromSnapshotForIntegrity(bytes.NewReader(canonical), &clparams.MainnetBeaconConfig)
			require.NoError(t, err)

			nonCanonical := writeNonCanonicalBlockFrame(t, block)
			_, _, err = snapshot_format.ReadBlockHeaderFromSnapshotForIntegrity(bytes.NewReader(nonCanonical), nil, &clparams.MainnetBeaconConfig, 7, tc.version)
			require.ErrorContains(t, err, "not canonically SSZ encoded")
			_, err = snapshot_format.ReadBeaconBlockBodyFromSnapshotForIntegrity(bytes.NewReader(nonCanonical), &clparams.MainnetBeaconConfig)
			require.ErrorContains(t, err, "not canonically SSZ encoded")
		})
	}
}

func TestOrdinaryBlockReadersAcceptNonCanonicalSSZ(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version clparams.StateVersion
	}{
		{"full", clparams.GloasVersion},
		{"blinded", clparams.DenebVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, tc.version)
			block.Block.Slot = 7
			nonCanonical := writeNonCanonicalBlockFrame(t, block)

			readBack, err := snapshot_format.ReadBlockFromSnapshot(bytes.NewReader(nonCanonical), nil, &clparams.MainnetBeaconConfig)
			require.NoError(t, err)
			require.Equal(t, uint64(7), readBack.Block.Slot)

			header, _, _, err := snapshot_format.ReadBlockHeaderFromSnapshotWithExecutionData(bytes.NewReader(nonCanonical), &clparams.MainnetBeaconConfig)
			require.NoError(t, err)
			require.Equal(t, uint64(7), header.Header.Slot)

			body, err := snapshot_format.ReadBeaconBlockBodyFromSnapshot(bytes.NewReader(nonCanonical), &clparams.MainnetBeaconConfig)
			require.NoError(t, err)
			require.Equal(t, uint64(7), body.Block.Slot)
		})
	}
}

func writeBlockFrame(t testing.TB, block *cltypes.SignedBeaconBlock) []byte {
	t.Helper()
	var raw bytes.Buffer
	_, err := snapshot_format.WriteBlockForSnapshot(&raw, block, nil)
	require.NoError(t, err)
	return raw.Bytes()
}

// writeNonCanonicalBlockFrame shifts the signed-block offset by one and inserts a gap byte
// before the block, which permissive SSZ decoding accepts as the same block.
func writeNonCanonicalBlockFrame(t *testing.T, block *cltypes.SignedBeaconBlock) []byte {
	t.Helper()
	frame := writeBlockFrame(t, block)
	payload := frame[41:]
	require.Greater(t, len(payload), 100)
	require.Equal(t, uint32(100), binary.LittleEndian.Uint32(payload))

	inflated := make([]byte, 0, len(payload)+1)
	inflated = append(inflated, payload[:100]...)
	inflated = append(inflated, 0)
	inflated = append(inflated, payload[100:]...)
	binary.LittleEndian.PutUint32(inflated, 101)

	out := make([]byte, 41, 41+len(inflated))
	copy(out, frame[:41])
	binary.BigEndian.PutUint64(out[33:41], uint64(len(inflated)))
	return append(out, inflated...)
}

type panicOnCallBlockReader struct{}

func (p *panicOnCallBlockReader) TransactionsAndWithdrawals(number uint64, hash common.Hash) (*solid.TransactionsSSZ, *solid.ListSSZ[*cltypes.Withdrawal], error) {
	panic("TransactionsAndWithdrawals should not be called for pre-Merge Bellatrix blocks with zero BlockHash")
}

func (p *panicOnCallBlockReader) SetBeaconChainConfig(*clparams.BeaconChainConfig) {}

func (p *panicOnCallBlockReader) CacheBody(blockNumber uint64, blockHash common.Hash, transactions [][]byte, withdrawals []*types.Withdrawal) {
}

// TestReadBlockHeaderForIntegrityAcceptsLegacyFlushedFrame pins the frame shapes the integrity reader
// accepts: a frame finalized with Close, and the unterminated prefix a Flush-only writer left behind.
// Every other truncation of either frame stays an error.
func TestReadBlockHeaderForIntegrityAcceptsLegacyFlushedFrame(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.Phase0Version)
	var raw bytes.Buffer
	_, err := snapshot_format.WriteBlockForSnapshot(&raw, block, nil)
	require.NoError(t, err)

	encode := func(finalize func(*zstd.Encoder) error, payload []byte) []byte {
		var encoded bytes.Buffer
		encoder, err := zstd.NewWriter(&encoded)
		require.NoError(t, err)
		_, err = encoder.Write(payload)
		require.NoError(t, err)
		require.NoError(t, finalize(encoder))
		word := bytes.Clone(encoded.Bytes())
		require.NoError(t, encoder.Close())
		return word
	}
	flushed := func(payload []byte) []byte { return encode((*zstd.Encoder).Flush, payload) }
	closed := func(payload []byte) []byte { return encode((*zstd.Encoder).Close, payload) }

	checksumMismatch := closed(raw.Bytes())
	checksumMismatch[len(checksumMismatch)-1] ^= 0xff
	// Appending to a flushed frame keeps the payload decodable, so these reach the drain check instead of
	// failing the payload copy: an empty last block without its checksum, and a truncated block.
	lastBlockWithoutChecksum := append(flushed(raw.Bytes()), 0x01, 0x00, 0x00)
	truncatedBlock := append(flushed(raw.Bytes()), 0x28, 0x00, 0x00, 0x00)

	for _, tc := range []struct {
		name    string
		frame   []byte
		wantErr string
	}{
		{name: "closed", frame: closed(raw.Bytes())},
		{name: "flushed", frame: flushed(raw.Bytes())},
		{name: "last block without checksum", frame: lastBlockWithoutChecksum, wantErr: "zstd frame"},
		{name: "block truncated", frame: truncatedBlock, wantErr: "zstd frame"},
		{name: "payload truncated", frame: flushed(raw.Bytes()[:len(raw.Bytes())-1]), wantErr: "unexpected EOF"},
		{name: "checksum mismatch", frame: checksumMismatch, wantErr: zstd.ErrCRCMismatch.Error()},
		{name: "extra decoded bytes", frame: flushed(append(raw.Bytes(), 0)), wantErr: "zstd frame has trailing data"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decoder, err := zstd.NewReader(nil)
			require.NoError(t, err)
			defer decoder.Close()
			require.NoError(t, decoder.Reset(bytes.NewReader(tc.frame)))
			_, _, err = snapshot_format.ReadBlockHeaderFromSnapshotForIntegrity(decoder, tc.frame, cfg, block.Block.Slot, block.Version())
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

type failingBodyReader struct{ panicOnCallBlockReader }

var errBodyUnavailable = errors.New("execution body unavailable")

func (*failingBodyReader) TransactionsAndWithdrawals(uint64, common.Hash) (*solid.TransactionsSSZ, *solid.ListSSZ[*cltypes.Withdrawal], error) {
	return nil, nil, errBodyUnavailable
}

func TestReadBlockFromSnapshotTransactionList(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for version := clparams.BellatrixVersion; version < clparams.GloasVersion; version++ {
		for _, tc := range []struct {
			name      string
			blockHash common.Hash
			reader    snapshot_format.ExecutionBlockReaderByNumber
			wantJSON  string
			wantErr   error
		}{
			{name: "zero hash", reader: &panicOnCallBlockReader{}, wantJSON: "[]"},
			{name: "zero hash, no reader", wantJSON: "[]"},
			{name: "unknown body, no reader", blockHash: common.Hash{1}, wantJSON: "null"},
			{name: "unknown body, failing reader", blockHash: common.Hash{1}, reader: &failingBodyReader{}, wantErr: errBodyUnavailable},
		} {
			t.Run(version.String()+"/"+tc.name, func(t *testing.T) {
				source := cltypes.NewSignedBeaconBlock(cfg, version)
				source.Block.Body.ExecutionPayload.BlockHash = tc.blockHash
				frame := writeBlockFrame(t, source)

				block, err := snapshot_format.ReadBlockFromSnapshot(bytes.NewReader(frame), tc.reader, cfg)
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
					return
				}
				require.NoError(t, err)
				payload := block.Block.Body.ExecutionPayload
				read, readWithdrawals := payload.Transactions, payload.Withdrawals

				data, err := json.Marshal(payload)
				require.NoError(t, err)
				var fields map[string]json.RawMessage
				require.NoError(t, json.Unmarshal(data, &fields))
				require.JSONEq(t, tc.wantJSON, string(fields["transactions"]))
				require.Same(t, read, payload.Transactions)
				if tc.blockHash != (common.Hash{}) {
					require.Nil(t, payload.Transactions)
					require.Nil(t, readWithdrawals)
					return
				}
				require.NotNil(t, read)

				if version >= clparams.CapellaVersion {
					require.NotNil(t, payload.Withdrawals)
					require.Zero(t, payload.Withdrawals.Len())
				} else {
					require.Nil(t, payload.Withdrawals)
				}
				wantBlinded, err := source.Blinded()
				require.NoError(t, err)
				gotBlinded, err := block.Blinded()
				require.NoError(t, err)
				wantBlindedSSZ, err := wantBlinded.EncodeSSZ(nil)
				require.NoError(t, err)
				gotBlindedSSZ, err := gotBlinded.EncodeSSZ(nil)
				require.NoError(t, err)
				require.Equal(t, wantBlindedSSZ, gotBlindedSSZ)

				wantSSZ, err := source.EncodeSSZ(nil)
				require.NoError(t, err)
				gotSSZ, err := block.EncodeSSZ(nil)
				require.NoError(t, err)
				require.Equal(t, wantSSZ, gotSSZ)
				wantRoot, err := source.HashSSZ()
				require.NoError(t, err)
				gotRoot, err := block.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, wantRoot, gotRoot)
			})
		}
	}
}
