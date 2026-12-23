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

package snapshot_format

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/klauspost/compress/zstd"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/pool"
	"github.com/erigontech/erigon/common/ssz"
	"github.com/erigontech/erigon/execution/types"
)

var ErrExecutionBodyNotFound = errors.New("execution body not found")

type ExecutionBlockReaderByNumber interface {
	Transactions(number uint64, hash common.Hash) (*solid.TransactionsSSZ, error)
	Withdrawals(number uint64, hash common.Hash) (*solid.ListSSZ[*cltypes.Withdrawal], error)
	SetBeaconChainConfig(beaconCfg *clparams.BeaconChainConfig)
	// CacheBody stores a recently produced block body for immediate retrieval.
	// Implementations that don't support caching should no-op.
	CacheBody(blockNumber uint64, blockHash common.Hash, transactions [][]byte, withdrawals []*types.Withdrawal)
}

type executionBodyReader interface {
	TransactionsAndWithdrawals(number uint64, hash common.Hash) (*solid.TransactionsSSZ, *solid.ListSSZ[*cltypes.Withdrawal], error)
}

// WriteBlockForSnapshot writes a block to the given writer in the format expected by the snapshot.
// buf is just a reusable buffer. if it had to grow it will be returned back as grown.
//
// Format: [1 byte version][32 bytes bodyRoot][8 bytes length][N bytes SSZ payload]
//
// For pre-GLOAS blocks the SSZ payload is a SignedBlindedBeaconBlock (ExecutionPayload stripped
// to save space; transactions/withdrawals live in the EL snapshots).
// For GLOAS blocks (version >= GloasVersion) the SSZ payload is the full SignedBeaconBlock,
// because the beacon block contains no ExecutionPayload — there is nothing to blind.
func WriteBlockForSnapshot(w io.Writer, block *cltypes.SignedBeaconBlock, reusable []byte) ([]byte, error) {
	bodyRoot, err := block.Block.Body.HashSSZ()
	if err != nil {
		return reusable, err
	}
	reusable = reusable[:0]
	version := block.Version()

	var encoded []byte
	if version >= clparams.GloasVersion {
		// [New in Gloas:EIP7732] No ExecutionPayload in beacon block; store the full block directly.
		encoded, err = block.EncodeSSZ(reusable)
	} else {
		// Pre-GLOAS: strip the execution payload to avoid duplicating data already held by the EL.
		blinded, blindErr := block.Blinded()
		if blindErr != nil {
			return reusable, blindErr
		}
		encoded, err = blinded.EncodeSSZ(reusable)
	}
	if err != nil {
		return reusable, err
	}

	reusable = encoded
	if _, err := w.Write([]byte{byte(version)}); err != nil {
		return reusable, err
	}
	if _, err := w.Write(bodyRoot[:]); err != nil {
		return reusable, err
	}
	// Write the length of the buffer
	length := make([]byte, 8)
	binary.BigEndian.PutUint64(length, uint64(len(reusable)))
	if _, err := w.Write(length); err != nil {
		return reusable, err
	}
	// Write the buffer
	if _, err := w.Write(reusable); err != nil {
		return reusable, err
	}
	return reusable, nil
}

func readMetadataForBlock(r io.Reader, b []byte) (clparams.StateVersion, common.Hash, error) {
	if _, err := io.ReadFull(r, b); err != nil {
		return 0, common.Hash{}, err
	}
	v := clparams.StateVersion(b[0])
	if v > clparams.HighestStateVersion {
		return 0, common.Hash{}, fmt.Errorf("unsupported snapshot block version %d", v)
	}
	return v, common.BytesToHash(b[1:]), nil
}

func ReadBlockFromSnapshot(r io.Reader, executionReader ExecutionBlockReaderByNumber, cfg *clparams.BeaconChainConfig) (*cltypes.SignedBeaconBlock, error) {
	buffer := pool.GetBuffer()
	defer pool.PutBuffer(buffer)

	// Read the metadata
	metadataSlab := make([]byte, 33)
	v, _, err := readMetadataForBlock(r, metadataSlab)
	if err != nil {
		return nil, err
	}
	if err := readLengthPrefixed(r, buffer); err != nil {
		return nil, err
	}

	// [New in Gloas:EIP7732] GLOAS blocks are stored as full SignedBeaconBlock (no blinding).
	if v >= clparams.GloasVersion {
		block := cltypes.NewSignedBeaconBlock(cfg, v)
		if err := block.DecodeSSZ(buffer.Bytes(), int(v)); err != nil {
			return nil, err
		}
		return block, nil
	}

	// Pre-GLOAS: stored as blinded block; reconstruct full block with execution data from EL.
	blindedBlock := cltypes.NewSignedBlindedBeaconBlock(cfg, v)
	if err := blindedBlock.DecodeSSZ(buffer.Bytes(), int(v)); err != nil {
		return nil, err
	}
	// No execution data for pre-altair blocks
	if v <= clparams.AltairVersion {
		return blindedBlock.Full(nil, nil), nil
	}
	// No execution reader: return with nil txs/withdrawals (sufficient for block parent lookup).
	if executionReader == nil {
		return blindedBlock.Full(nil, nil), nil
	}
	blockNumber := blindedBlock.Block.Body.ExecutionPayload.BlockNumber
	blockHash := blindedBlock.Block.Body.ExecutionPayload.BlockHash
	// Pre-Merge Bellatrix blocks carry a default (all-zero) execution payload header.
	// Their BlockHash is the zero hash, meaning no EL block exists to fetch transactions
	// from. This matches the consensus spec's is_execution_enabled check:
	// is_merge_transition_complete(state) || block.body.execution_payload.block_hash != Bytes32()
	// We don't have beacon state here, but a zero BlockHash is a reliable indicator that
	// execution is not yet enabled for this block.
	if blockHash == (common.Hash{}) {
		return blindedBlock.Full(nil, nil), nil
	}
	txs, ws, err := readExecutionBody(executionReader, blockNumber, blockHash)
	if err != nil {
		return nil, err
	}
	return blindedBlock.Full(txs, ws), nil
}

func readExecutionBody(reader ExecutionBlockReaderByNumber, number uint64, hash common.Hash) (*solid.TransactionsSSZ, *solid.ListSSZ[*cltypes.Withdrawal], error) {
	if r, ok := reader.(executionBodyReader); ok {
		return r.TransactionsAndWithdrawals(number, hash)
	}
	txs, err := reader.Transactions(number, hash)
	if err != nil {
		return nil, nil, err
	}
	ws, err := reader.Withdrawals(number, hash)
	return txs, ws, err
}

// ReadBlockHeaderFromSnapshotWithExecutionData reads the beacon block header and the EL block number and block hash.
func ReadBlockHeaderFromSnapshotWithExecutionData(r io.Reader, cfg *clparams.BeaconChainConfig) (*cltypes.SignedBeaconBlockHeader, uint64, common.Hash, error) {
	header, blockNumber, blockHash, _, err := readBlockHeaderFromSnapshot(r, nil, cfg, nil, 0)
	return header, blockNumber, blockHash, err
}

// ReadBlockHeaderFromSnapshotForIntegrity reads the beacon block header and the body root decoded from the
// stored body, so the caller can check that the stored body root belongs to the stored body. The stored
// version must match expectedVersion and the block must consume the whole frame. frame is the compressed
// word r decodes, and is only inspected to recognize a frame the legacy Flush-only writer left unterminated;
// nil keeps every truncated frame an error.
func ReadBlockHeaderFromSnapshotForIntegrity(r io.Reader, frame []byte, cfg *clparams.BeaconChainConfig, slot uint64, expectedVersion clparams.StateVersion) (*cltypes.SignedBeaconBlockHeader, common.Hash, error) {
	header, _, _, decodedBodyRoot, err := readBlockHeaderFromSnapshot(r, frame, cfg, &expectedVersion, slot)
	return header, decodedBodyRoot, err
}

func readBlockHeaderFromSnapshot(r io.Reader, frame []byte, cfg *clparams.BeaconChainConfig, expectedVersion *clparams.StateVersion, slot uint64) (*cltypes.SignedBeaconBlockHeader, uint64, common.Hash, common.Hash, error) {
	buffer := pool.GetBuffer()
	defer pool.PutBuffer(buffer)

	// Read the metadata
	metadataSlab := make([]byte, 33)
	v, bodyRoot, err := readMetadataForBlock(r, metadataSlab)
	if err != nil {
		return nil, 0, common.Hash{}, common.Hash{}, err
	}
	if expectedVersion != nil && v != *expectedVersion {
		return nil, 0, common.Hash{}, common.Hash{}, fmt.Errorf("slot %d: expected version %d, got %d", slot, *expectedVersion, v)
	}
	if err := readLengthPrefixed(r, buffer); err != nil {
		return nil, 0, common.Hash{}, common.Hash{}, err
	}
	if expectedVersion != nil {
		trailing, err := io.Copy(io.Discard, r)
		if err != nil && !(errors.Is(err, io.ErrUnexpectedEOF) && legacyFlushFrame(frame)) {
			return nil, 0, common.Hash{}, common.Hash{}, fmt.Errorf("zstd frame: %w", err)
		}
		if trailing != 0 {
			return nil, 0, common.Hash{}, common.Hash{}, errors.New("zstd frame has trailing data")
		}
	}

	// [New in Gloas:EIP7732] GLOAS blocks are stored as full SignedBeaconBlock (no blinding).
	// Execution block number and hash are not present in the beacon block; they come from the
	// SignedExecutionPayloadEnvelope and are tracked separately via WriteExecutionPayloadEnvelopeIndicies.
	if v >= clparams.GloasVersion {
		block := cltypes.NewSignedBeaconBlock(cfg, v)
		if err := block.DecodeSSZ(buffer.Bytes(), int(v)); err != nil {
			return nil, 0, common.Hash{}, common.Hash{}, err
		}
		var decodedBodyRoot common.Hash
		if expectedVersion != nil {
			if err := checkCanonicalBlockEncoding(buffer.Bytes(), block); err != nil {
				return nil, 0, common.Hash{}, common.Hash{}, err
			}
			root, err := block.Block.Body.HashSSZ()
			if err != nil {
				return nil, 0, common.Hash{}, common.Hash{}, err
			}
			decodedBodyRoot = root
		}
		blockHeader := &cltypes.SignedBeaconBlockHeader{
			Signature: block.Signature,
			Header: &cltypes.BeaconBlockHeader{
				Slot:          block.Block.Slot,
				ProposerIndex: block.Block.ProposerIndex,
				ParentRoot:    block.Block.ParentRoot,
				Root:          block.Block.StateRoot,
				BodyRoot:      bodyRoot,
			},
		}
		return blockHeader, 0, common.Hash{}, decodedBodyRoot, nil
	}

	// Pre-GLOAS: stored as blinded block.
	blindedBlock := cltypes.NewSignedBlindedBeaconBlock(cfg, v)
	if err := blindedBlock.DecodeSSZ(buffer.Bytes(), int(v)); err != nil {
		return nil, 0, common.Hash{}, common.Hash{}, err
	}
	var decodedBodyRoot common.Hash
	if expectedVersion != nil {
		if err := checkCanonicalBlockEncoding(buffer.Bytes(), blindedBlock); err != nil {
			return nil, 0, common.Hash{}, common.Hash{}, err
		}
		decodedBodyRoot, err = hashStoredBlindedBody(blindedBlock.Block.Body)
		if err != nil {
			return nil, 0, common.Hash{}, common.Hash{}, err
		}
	}
	blockHeader := &cltypes.SignedBeaconBlockHeader{
		Signature: blindedBlock.Signature,
		Header: &cltypes.BeaconBlockHeader{
			Slot:          blindedBlock.Block.Slot,
			ProposerIndex: blindedBlock.Block.ProposerIndex,
			ParentRoot:    blindedBlock.Block.ParentRoot,
			Root:          blindedBlock.Block.StateRoot,
			BodyRoot:      bodyRoot,
		},
	}
	// No execution data for pre-altair blocks
	if v <= clparams.AltairVersion {
		return blockHeader, 0, common.Hash{}, decodedBodyRoot, nil
	}
	blockNumber := blindedBlock.Block.Body.ExecutionPayload.BlockNumber
	blockHash := blindedBlock.Block.Body.ExecutionPayload.BlockHash
	return blockHeader, blockNumber, blockHash, decodedBodyRoot, nil
}

// Legacy snapshot writers flushed at a block boundary without writing the final block or checksum.
// That frame is readable up to the boundary but decoding it to EOF reports io.ErrUnexpectedEOF.
func legacyFlushFrame(frame []byte) bool {
	var header zstd.Header
	if err := header.Decode(frame); err != nil || header.Skippable {
		return false
	}
	blocks := frame[header.HeaderSize:]
	for {
		if len(blocks) < 3 {
			return false
		}
		blockHeader := uint32(blocks[0]) | uint32(blocks[1])<<8 | uint32(blocks[2])<<16
		if blockHeader&1 != 0 {
			return false
		}
		size := int(blockHeader >> 3)
		switch (blockHeader >> 1) & 3 {
		case 3:
			return false
		case 1:
			size = 1 // an RLE block stores its single byte in place of the declared run
		}
		blocks = blocks[3:]
		if size > len(blocks) {
			return false
		}
		blocks = blocks[size:]
		if len(blocks) == 0 {
			return true
		}
	}
}

func checkCanonicalBlockEncoding(encoded []byte, block ssz.Marshaler) error {
	buf := pool.GetBuffer()
	defer pool.PutBuffer(buf)
	buf.Grow(len(encoded))
	canonical, err := block.EncodeSSZ(buf.AvailableBuffer())
	if err != nil {
		return err
	}
	if !bytes.Equal(canonical, encoded) {
		return errors.New("beacon snapshot block is not canonically SSZ encoded")
	}
	return nil
}

func hashStoredBlindedBody(body *cltypes.BlindedBeaconBody) (common.Hash, error) {
	payload := body.ExecutionPayload
	if payload != nil && payload.BlockHash == (common.Hash{}) && payload.TransactionsRoot == (common.Hash{}) {
		emptyTransactionsRoot, err := solid.NewTransactionsSSZFromTransactions(nil).HashSSZ()
		if err != nil {
			return common.Hash{}, err
		}
		payload.TransactionsRoot = emptyTransactionsRoot
	}
	root, err := body.HashSSZ()
	return common.Hash(root), err
}

// ReadBeaconBlockBodyFromSnapshot reads a beacon block from the snapshot without reconstructing
// execution payload transactions or withdrawals. Works for both pre- and post-GLOAS:
//   - Pre-GLOAS: stored as SignedBlindedBeaconBlock; decoded and promoted to SignedBeaconBlock
//     with nil transactions/withdrawals (suitable for attestation replay, blob counting, etc.).
//     Callers that need full EL data should use ReadBlockFromSnapshot instead.
//   - GLOAS: stored as full SignedBeaconBlock (no payload to blind); decoded directly.
func ReadBeaconBlockBodyFromSnapshot(r io.Reader, cfg *clparams.BeaconChainConfig) (*cltypes.SignedBeaconBlock, error) {
	return readBeaconBlockBodyFromSnapshot(r, cfg, false)
}

// ReadBeaconBlockBodyFromSnapshotForIntegrity verifies the stored body root while decoding.
func ReadBeaconBlockBodyFromSnapshotForIntegrity(r io.Reader, cfg *clparams.BeaconChainConfig) (*cltypes.SignedBeaconBlock, error) {
	return readBeaconBlockBodyFromSnapshot(r, cfg, true)
}

// ReadBlindedBlockFromSnapshot reads a pre-GLOAS block as stored, without promoting it to a full block, so its
// body root is the real one. A GLOAS block is stored full and has no blinded form.
func ReadBlindedBlockFromSnapshot(r io.Reader, cfg *clparams.BeaconChainConfig) (*cltypes.SignedBlindedBeaconBlock, error) {
	buffer := pool.GetBuffer()
	defer pool.PutBuffer(buffer)

	v, _, err := readStoredBlock(r, buffer)
	if err != nil {
		return nil, err
	}
	if v >= clparams.GloasVersion {
		return nil, cltypes.ErrGloasCannotBlind
	}
	block := cltypes.NewSignedBlindedBeaconBlock(cfg, v)
	if err := block.DecodeSSZ(buffer.Bytes(), int(v)); err != nil {
		return nil, err
	}
	return block, nil
}

func readLengthPrefixed(r io.Reader, buffer *bytes.Buffer) error {
	var length [8]byte
	if _, err := io.ReadFull(r, length[:]); err != nil {
		return err
	}
	n := binary.BigEndian.Uint64(length[:])
	if n > clparams.MaxChunkSize {
		return fmt.Errorf("stored block length %d exceeds the maximum of %d", n, clparams.MaxChunkSize)
	}
	_, err := io.CopyN(buffer, r, int64(n))
	return err
}

func readStoredBlock(r io.Reader, buffer *bytes.Buffer) (v clparams.StateVersion, bodyRoot common.Hash, err error) {
	metadataSlab := make([]byte, 33)
	v, bodyRoot, err = readMetadataForBlock(r, metadataSlab)
	if err != nil {
		return 0, common.Hash{}, err
	}
	if err := readLengthPrefixed(r, buffer); err != nil {
		return 0, common.Hash{}, err
	}
	return v, bodyRoot, nil
}

func readBeaconBlockBodyFromSnapshot(r io.Reader, cfg *clparams.BeaconChainConfig, verifyBodyRoot bool) (*cltypes.SignedBeaconBlock, error) {
	buffer := pool.GetBuffer()
	defer pool.PutBuffer(buffer)

	v, bodyRoot, err := readStoredBlock(r, buffer)
	if err != nil {
		return nil, err
	}

	// [New in Gloas:EIP7732] GLOAS blocks are stored as full SignedBeaconBlock.
	if v >= clparams.GloasVersion {
		block := cltypes.NewSignedBeaconBlock(cfg, v)
		if err := block.DecodeSSZ(buffer.Bytes(), int(v)); err != nil {
			return nil, err
		}
		if verifyBodyRoot {
			if err := checkCanonicalBlockEncoding(buffer.Bytes(), block); err != nil {
				return nil, err
			}
			decodedBodyRoot, err := block.Block.Body.HashSSZ()
			if err != nil {
				return nil, err
			}
			if decodedBodyRoot != bodyRoot {
				return nil, errors.New("beacon snapshot body root does not match decoded body")
			}
		}
		return block, nil
	}

	// Pre-GLOAS: stored as blinded block; promote to full block with empty execution data.
	blindedBlock := cltypes.NewSignedBlindedBeaconBlock(cfg, v)
	if err := blindedBlock.DecodeSSZ(buffer.Bytes(), int(v)); err != nil {
		return nil, err
	}
	if verifyBodyRoot {
		if err := checkCanonicalBlockEncoding(buffer.Bytes(), blindedBlock); err != nil {
			return nil, err
		}
		decodedBodyRoot, err := hashStoredBlindedBody(blindedBlock.Block.Body)
		if err != nil {
			return nil, err
		}
		if decodedBodyRoot != bodyRoot {
			return nil, errors.New("beacon snapshot body root does not match decoded body")
		}
	}
	txs := &solid.TransactionsSSZ{}
	var ws *solid.ListSSZ[*cltypes.Withdrawal]
	if v >= clparams.CapellaVersion {
		ws = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	}
	return blindedBlock.Full(txs, ws), nil
}
