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

package block_collector

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"github.com/c2h5oh/datasize"
	"github.com/golang/snappy"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/execution/types"
)

// Flush drops the whole database directory only when the file has grown past
// this size; smaller databases are cleared in place so chain-tip flushes don't
// recreate the directory on every block.
var dropDBSizeThreshold = uint64(1 * datasize.GB)

// PersistentBlockCollector stores downloaded blocks to an MDBX database
// so they survive restarts. The database is cleared after successful loading.
type PersistentBlockCollector struct {
	db             kv.RwDB
	persistDir     string
	beaconChainCfg *clparams.BeaconChainConfig
	logger         log.Logger
	engine         execution_client.ExecutionEngine

	mu sync.Mutex
	// encodeBlock scratch buffers; guarded by mu.
	encodeBlockBuf   []byte
	blockCompressBuf []byte
}

func openPersistentDB(ctx context.Context, logger log.Logger, persistDir string) (kv.RwDB, error) {
	return mdbx.New(kv.Label(dbcfg.CaplinDB), logger).
		Path(persistDir).
		WithTableCfg(func(_ kv.TableCfg) kv.TableCfg {
			return kv.TableCfg{
				kv.Headers: kv.TableCfgItem{},
			}
		}).
		GrowthStep(16 * datasize.MB).
		MapSize(1 * datasize.TB).
		Open(ctx)
}

// NewPersistentBlockCollector creates a new persistent block collector
// that stores blocks in an MDBX database at the given directory
func NewPersistentBlockCollector(
	logger log.Logger,
	engine execution_client.ExecutionEngine,
	beaconChainCfg *clparams.BeaconChainConfig,
	persistDir string,
) *PersistentBlockCollector {
	db, err := openPersistentDB(context.Background(), logger, persistDir)
	if err != nil {
		logger.Error("[PersistentBlockCollector] Failed to open database", "err", err, "path", persistDir)
		return nil
	}

	return &PersistentBlockCollector{
		db:             db,
		persistDir:     persistDir,
		beaconChainCfg: beaconChainCfg,
		logger:         logger,
		engine:         engine,
	}
}

// AddBlock adds a block to the collector, persisting it to the database
func (p *PersistentBlockCollector) AddBlock(block *cltypes.BeaconBlock) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.db == nil {
		return errors.New("database not initialized")
	}

	payload := block.Body.ExecutionPayload
	encodedBlock, err := p.encodeBlock(payload, block.ParentRoot, block.Body.GetExecutionRequestsList())
	if err != nil {
		return fmt.Errorf("failed to encode block: %w", err)
	}

	return p.db.Update(context.Background(), func(tx kv.RwTx) error {
		return tx.Put(kv.Headers, payloadKey(payload), encodedBlock)
	})
}

// AddGloasBlock adds a GLOAS (EIP-7732) FULL block with its execution payload envelope to the collector.
// The execution payload is extracted from the envelope, not the beacon block body.
func (p *PersistentBlockCollector) AddGloasBlock(block *cltypes.BeaconBlock, envelope *cltypes.SignedExecutionPayloadEnvelope) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.db == nil {
		return errors.New("database not initialized")
	}

	payload := envelope.Message.Payload
	executionRequestsList := cltypes.GetExecutionRequestsList(p.beaconChainCfg, envelope.Message.ExecutionRequests)
	encodedBlock, err := p.encodeBlock(payload, block.ParentRoot, executionRequestsList)
	if err != nil {
		return fmt.Errorf("failed to encode gloas block: %w", err)
	}

	return p.db.Update(context.Background(), func(tx kv.RwTx) error {
		return tx.Put(kv.Headers, payloadKey(payload), encodedBlock)
	})
}

// Stored-value prefix: version byte + beacon parent root; Electra+ values also
// embed the execution-requests hash. decodeBlock parses the same layout.
const (
	blockPrefixLen        = 1 + length.Hash
	electraBlockPrefixLen = blockPrefixLen + length.Hash
)

// encodeBlock serializes the block value: snappy(version + parentRoot +
// [requestsHash +] SSZ(payload)). The result aliases p.blockCompressBuf and is
// valid only until the next call, so callers must copy it or fully consume it
// before encoding again. Callers must hold p.mu.
func (p *PersistentBlockCollector) encodeBlock(payload *cltypes.Eth1Block, parentRoot common.Hash, executionRequestsList []hexutil.Bytes) ([]byte, error) {
	p.encodeBlockBuf = append(p.encodeBlockBuf[:0], byte(payload.Version()))
	p.encodeBlockBuf = append(p.encodeBlockBuf, parentRoot[:]...)
	if payload.Version() >= clparams.ElectraVersion {
		requestsHash := cltypes.ComputeExecutionRequestHash(executionRequestsList)
		p.encodeBlockBuf = append(p.encodeBlockBuf, requestsHash[:]...)
	}
	encoded, err := payload.EncodeSSZ(p.encodeBlockBuf)
	if err != nil {
		return nil, fmt.Errorf("error encoding execution payload during download: %w", err)
	}
	p.encodeBlockBuf = encoded

	p.blockCompressBuf = snappy.Encode(p.blockCompressBuf[:cap(p.blockCompressBuf)], p.encodeBlockBuf)
	return p.blockCompressBuf, nil
}

// AddBlock bursts end at Flush; dropping outlier-sized scratch there keeps one
// huge payload from staying resident for the collector's lifetime.
const maxRetainedScratchCap = int(datasize.MB)

func (p *PersistentBlockCollector) releaseOversizedScratch() {
	if cap(p.encodeBlockBuf) > maxRetainedScratchCap {
		p.encodeBlockBuf = nil
	}
	if cap(p.blockCompressBuf) > maxRetainedScratchCap {
		p.blockCompressBuf = nil
	}
}

// Flush loads all collected blocks into the execution engine and clears the database.
// Keys are block-number + payload SSZ root. Identical execution payloads therefore
// collide on payloadKey and tx.Put overwrites the existing row, so multiple rows at
// the same block number only exist when the execution payload itself differs (that
// is, competing execution forks at the same height). The variant chosen is the one
// whose BlockHash matches the ParentHash of the next row — a single-row look-ahead.
// If a real gap is detected, rows past the gap are kept so the next Flush can retry
// once the missing range is re-downloaded.
func (p *PersistentBlockCollector) Flush(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	defer p.releaseOversizedScratch()

	if p.db == nil {
		return errors.New("database not initialized")
	}

	blocksBatch := []*types.Block{}
	inserted := uint64(0)
	var lastInsertedBlock *types.Block

	minInsertableBlockNumber := p.engine.FrozenBlocks(ctx)
	var pending []*types.Block // variants at pendingHeight, awaiting resolution
	var pendingHeight uint64
	var lastCommittedHeight uint64
	gapDetected := false
	hasRows := false

	// resolvePending picks the variant from `pending` whose BlockHash matches
	// next.ParentHash. With one variant (no ambiguity) or next == nil (end of
	// cursor, nothing to match against), the first variant is returned. Returns
	// nil only when pending has multiple variants and none chains onto next.
	resolvePending := func(next *types.Block) *types.Block {
		if len(pending) == 0 {
			return nil
		}
		if len(pending) == 1 || next == nil {
			return pending[0]
		}
		for _, c := range pending {
			if c.Hash() == next.ParentHash() {
				return c
			}
		}
		return nil
	}

	if err := p.db.View(ctx, func(tx kv.Tx) error {
		cursor, err := tx.Cursor(kv.Headers)
		if err != nil {
			return err
		}
		defer cursor.Close()

		for k, v, err := cursor.First(); k != nil; k, v, err = cursor.Next() {
			if err != nil {
				return err
			}
			hasRows = true

			block, err := p.decodeBlock(v)
			if err != nil {
				p.logger.Warn("[BlockCollector] Failed to decode block", "key", common.Bytes2Hex(k), "err", err)
				continue
			}
			if block == nil {
				continue
			}
			if block.NumberU64() < minInsertableBlockNumber {
				continue
			}
			// Another variant at the current height: buffer it for look-ahead resolution.
			if pendingHeight > 0 && block.NumberU64() == pendingHeight {
				pending = append(pending, block)
				continue
			}

			// Different height. If not the immediate successor, it's a real gap —
			// we can't use this block to disambiguate competing variants at pendingHeight.
			if pendingHeight > 0 && block.NumberU64() != pendingHeight+1 {
				// Commit the pending group only if it's unambiguous. With multiple
				// variants and no successor to match against, leave rows for retry.
				if len(pending) == 1 {
					blocksBatch = append(blocksBatch, pending[0])
					lastCommittedHeight = pendingHeight
				}
				p.logger.Warn("[BlockCollector] Gap detected in collected blocks, will re-download missing range",
					"lastBlock", pendingHeight, "nextBlock", block.NumberU64(),
					"gap", block.NumberU64()-pendingHeight-1)
				gapDetected = true
				break
			}

			// Immediate successor: resolve the pending group against this block's parent.
			if pendingHeight > 0 {
				resolved := resolvePending(block)
				if resolved == nil {
					p.logger.Warn("[BlockCollector] Fork detected: no stored variant matches next block's parent, leaving rows for retry",
						"height", pendingHeight, "nextBlock", block.NumberU64(), "variants", len(pending))
					gapDetected = true
					break
				}
				blocksBatch = append(blocksBatch, resolved)
				lastCommittedHeight = pendingHeight
				if len(blocksBatch) >= batchSize {
					if err := p.insertBatch(ctx, blocksBatch, &inserted, &lastInsertedBlock); err != nil {
						return err
					}
					// Drive FCU after each batch so execution + prune can drain
					// BlockTransaction as InsertBlocks proceeds. Without this,
					// the entire backfill (potentially 100k+ blocks → 20+ GB
					// of tx data) accumulates in chaindata before any drain
					// can occur.
					if lastInsertedBlock != nil {
						p.doForkChoiceUpdate(ctx, lastInsertedBlock)
					}
					blocksBatch = []*types.Block{}
				}
			}

			pending = []*types.Block{block}
			pendingHeight = block.NumberU64()
		}

		// End of cursor: resolve the final pending group with no successor to match
		// against. Single variants are unambiguous. With multiple variants we can't
		// disambiguate, so leave them for a future Flush (same policy as the
		// mid-cursor gap branch) rather than guessing a pick the clean-path DB wipe
		// could permanently discard.
		if !gapDetected && pendingHeight > 0 {
			if len(pending) == 1 {
				blocksBatch = append(blocksBatch, pending[0])
				lastCommittedHeight = pendingHeight
			} else {
				p.logger.Warn("[BlockCollector] Fork at final height with no successor, leaving rows for retry",
					"height", pendingHeight, "variants", len(pending))
				gapDetected = true
			}
		}

		return nil
	}); err != nil {
		return fmt.Errorf("failed to flush blocks from database: %w", err)
	}

	// Insert remaining blocks
	if len(blocksBatch) > 0 {
		if err := p.insertBatch(ctx, blocksBatch, &inserted, &lastInsertedBlock); err != nil {
			return err
		}
	}

	if lastInsertedBlock != nil {
		p.doForkChoiceUpdate(ctx, lastInsertedBlock)
	}

	if gapDetected {
		// Prune only rows the caller is done with; rows past the gap stay so a
		// future re-download of the missing range unblocks the next Flush.
		cutoff := max(lastCommittedHeight+1, minInsertableBlockNumber)
		if err := p.db.Update(ctx, func(tx kv.RwTx) error {
			cursor, err := tx.RwCursor(kv.Headers)
			if err != nil {
				return err
			}
			defer cursor.Close()
			for k, _, err := cursor.First(); k != nil; k, _, err = cursor.Next() {
				if err != nil {
					return err
				}
				if len(k) < 8 {
					// Defensive: payloadKey always produces 8-byte keys.
					continue
				}
				if binary.BigEndian.Uint64(k[:8]) >= cutoff {
					break
				}
				if err := cursor.DeleteCurrent(); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			p.logger.Warn("[BlockCollector] Failed to prune consumed blocks", "err", err)
		}
		return nil
	}

	if !hasRows {
		return nil
	}

	if p.dbSize() <= dropDBSizeThreshold {
		if err := p.db.Update(ctx, func(tx kv.RwTx) error {
			return tx.ClearTable(kv.Headers)
		}); err != nil {
			p.logger.Warn("[BlockCollector] Failed to clear consumed blocks", "err", err)
		}
		return nil
	}

	p.db.Close()

	if err := dir.RemoveAll(p.persistDir); err != nil {
		p.logger.Warn("[BlockCollector] Failed to remove database directory", "err", err)
	}

	db, err := openPersistentDB(ctx, p.logger, p.persistDir)
	if err != nil {
		p.logger.Error("[BlockCollector] Failed to reopen database", "err", err)
		p.db = nil
		return fmt.Errorf("failed to reopen database: %w", err)
	}
	p.db = db

	return nil
}

// dbSize returns the current database file size, or 0 when unavailable —
// which routes cleanup to the safe clear-in-place path.
func (p *PersistentBlockCollector) dbSize() uint64 {
	sizer, ok := p.db.(interface{ DBSize() (uint64, error) })
	if !ok {
		return 0
	}
	size, err := sizer.DBSize()
	if err != nil {
		p.logger.Warn("[BlockCollector] Failed to read database size", "err", err)
		return 0
	}
	return size
}

func (p *PersistentBlockCollector) decodePayload(v []byte) (*cltypes.Eth1Block, []byte, error) {
	if len(v) == 0 {
		return nil, nil, nil
	}

	v, err := utils.DecompressSnappy(v, false)
	if err != nil {
		return nil, nil, err
	}
	if len(v) < blockPrefixLen {
		return nil, nil, fmt.Errorf("persistent block value too short: have %d, want at least %d", len(v), blockPrefixLen)
	}

	version := clparams.StateVersion(v[0])
	prefixLen := blockPrefixLen
	if version >= clparams.ElectraVersion {
		prefixLen = electraBlockPrefixLen
		if len(v) < electraBlockPrefixLen {
			return nil, nil, fmt.Errorf("persistent block value too short for execution requests: have %d, want at least %d", len(v), electraBlockPrefixLen)
		}
	}

	executionPayload := cltypes.NewEth1Block(version, p.beaconChainCfg)
	if err := executionPayload.DecodeSSZ(v[prefixLen:], int(version)); err != nil {
		return nil, nil, err
	}
	return executionPayload, v[:prefixLen], nil
}

func (p *PersistentBlockCollector) decodeBlock(v []byte) (*types.Block, error) {
	executionPayload, prefix, err := p.decodePayload(v)
	if err != nil || executionPayload == nil {
		return nil, err
	}
	parentRoot := common.BytesToHash(prefix[1:blockPrefixLen])
	requestsHash := common.BytesToHash(prefix[blockPrefixLen:])

	body := executionPayload.Body()
	txs, err := execution_client.DecodePayloadTransactions(executionPayload)
	if err != nil {
		return nil, err
	}

	// Skip genesis block
	if executionPayload.BlockNumber == 0 {
		return nil, nil
	}

	bal, err := execution_client.DecodeAndValidateBlockAccessList(executionPayload)
	if err != nil {
		return nil, err
	}

	header, err := executionPayload.RlpHeader(&parentRoot, requestsHash, bal)
	if err != nil {
		return nil, err
	}

	return types.NewBlockFromStorageWithBinaryTxs(executionPayload.BlockHash, header, txs, body.Transactions, nil, body.Withdrawals, bal), nil
}

func (p *PersistentBlockCollector) insertBatch(ctx context.Context, blocksBatch []*types.Block, inserted *uint64, lastInserted **types.Block) error {
	p.logger.Info("[BlockCollector] Inserting blocks",
		"from", blocksBatch[0].NumberU64(),
		"to", blocksBatch[len(blocksBatch)-1].NumberU64())

	if err := p.engine.InsertBlocks(ctx, blocksBatch); err != nil {
		p.logger.Warn("[BlockCollector] Failed to insert blocks", "err", err)
		return err
	}

	*inserted += uint64(len(blocksBatch))
	*lastInserted = blocksBatch[len(blocksBatch)-1]
	p.logger.Info("[BlockCollector] Inserted blocks", "progress", blocksBatch[len(blocksBatch)-1].NumberU64())

	return nil
}

// doForkChoiceUpdate sends a ForkChoiceUpdate to the EL for the given block.
func (p *PersistentBlockCollector) doForkChoiceUpdate(ctx context.Context, lastBlock *types.Block) {
	lastBlockHash := lastBlock.Hash()
	currentHeader, err := p.engine.CurrentHeader(ctx)
	if err != nil {
		p.logger.Warn("[BlockCollector] Failed to get current header", "err", err)
	}

	isForkchoiceNeeded := currentHeader == nil || lastBlock.NumberU64() > currentHeader.Number.Uint64()
	if !isForkchoiceNeeded {
		return
	}

	fcuVersion := clparams.DenebVersion
	if lastBlock.HeaderNoCopy().SlotNumber != nil {
		fcuVersion = clparams.GloasVersion
	}
	// Only consensus checkpoints may set safe and finalized; zero hashes leave the EL's markers unchanged.
	if _, err := p.engine.ForkChoiceUpdate(ctx, common.Hash{}, common.Hash{}, lastBlockHash, nil, fcuVersion); err != nil {
		p.logger.Warn("[BlockCollector] Failed to update fork choice", "err", err)
	}
}

// HasBlock checks if a block with the given number is already in the collector
func (p *PersistentBlockCollector) HasBlock(blockNumber uint64) bool {
	return p.hasBlock(blockNumber, nil)
}

func (p *PersistentBlockCollector) HasBlockHash(blockNumber uint64, hash common.Hash) bool {
	return p.hasBlock(blockNumber, &hash)
}

func (p *PersistentBlockCollector) hasBlock(blockNumber uint64, hash *common.Hash) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.db == nil {
		return false
	}

	var hasBlock bool
	if err := p.db.View(context.Background(), func(tx kv.Tx) error {
		cursor, err := tx.Cursor(kv.Headers)
		if err != nil {
			return err
		}
		defer cursor.Close()
		// Keys are prefixed with block number (8 bytes big-endian)
		prefix := make([]byte, 8)
		binary.BigEndian.PutUint64(prefix, blockNumber)
		k, v, err := cursor.Seek(prefix)
		if err != nil {
			return err
		}
		// Check if the key starts with our block number
		hasBlock = len(k) >= 8 && binary.BigEndian.Uint64(k[:8]) == blockNumber
		if hasBlock && hash != nil {
			payload, _, err := p.decodePayload(v)
			if err != nil {
				return err
			}
			hasBlock = payload != nil && payload.BlockHash == *hash
		}
		return nil
	}); err != nil {
		p.logger.Warn("[BlockCollector] Failed to check for block", "err", err)
		return false
	}

	return hasBlock
}

// Close closes the database
func (p *PersistentBlockCollector) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.db != nil {
		p.db.Close()
		p.db = nil
	}
	return nil
}
