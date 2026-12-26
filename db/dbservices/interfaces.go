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

package dbservices

import (
	"context"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/downloaderproto"
)

type BlockReader interface {
	BlockByNumber(ctx context.Context, db kv.Tx, number uint64) (*types.Block, error)
	BlockByHash(ctx context.Context, db kv.Tx, hash common.Hash) (*types.Block, error)
	CurrentBlock(db kv.Tx) (*types.Block, error)
	BlockWithSenders(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (block *types.Block, senders []common.Address, err error)
	IterateFrozenBodies(tx kv.Getter, f func(blockNum, baseTxNum, txCount uint64) error) error
	MinimumBlockAvailable(ctx context.Context, tx kv.Tx) (uint64, error)
}

type HeaderReader interface {
	Header(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (*types.Header, error)
	HeaderByNumber(ctx context.Context, tx kv.Getter, blockNum uint64) (*types.Header, error)
	HeaderNumber(ctx context.Context, tx kv.Getter, hash common.Hash) (*uint64, error)
	HeaderByHash(ctx context.Context, tx kv.Getter, hash common.Hash) (*types.Header, error)
	ReadAncestor(db kv.Getter, hash common.Hash, number, ancestor uint64, maxNonCanonical *uint64) (common.Hash, uint64)

	Integrity(ctx context.Context, tx kv.Getter) error
}

type CanonicalReader interface {
	CanonicalHash(ctx context.Context, tx kv.Getter, blockNum uint64) (h common.Hash, ok bool, err error)
	IsCanonical(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (bool, error)
	BadHeaderNumber(ctx context.Context, tx kv.Getter, hash common.Hash) (blockHeight *uint64, err error)
}

type BodyReader interface {
	BodyWithTransactions(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (body *types.Body, err error)
	// BodyWithRawTransactions returns the body with its transactions in their binary (canonical
	// EIP-2718) encoding, skipping the decode where the storage allows.
	BodyWithRawTransactions(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (body *types.RawBody, err error)
	BodyRlp(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (bodyRlp rlp.RawValue, err error)
	// Body reads body metadata and the user transaction count without loading transactions.
	Body(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (body *types.Body, txCount uint32, err error)
	CanonicalBodyForStorage(ctx context.Context, tx kv.Getter, blockNum uint64) (body *types.BodyForStorage, err error)
	HasSenders(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (bool, error)
	BlockForTxNum(ctx context.Context, tx kv.Tx, txNum uint64) (uint64, bool, error)
}

type TxnReader interface {
	TxnLookup(ctx context.Context, tx kv.Tx, txnHash common.Hash) (blockNum uint64, txNum uint64, ok bool, err error)
	TxnByIdxInBlock(ctx context.Context, tx kv.Getter, blockNum uint64, i int) (txn types.Transaction, ok bool, err error)
	TxnHashByIdxInBlock(ctx context.Context, tx kv.Getter, blockNum, txNum uint64, i int) (hash common.Hash, ok bool, err error)
	RawTransactions(ctx context.Context, tx kv.Getter, fromBlock, toBlock uint64) (txs [][]byte, err error)
	FirstTxnNumNotInSnapshots(tx kv.Getter) uint64
}

type HeaderAndCanonicalReader interface {
	HeaderReader
	CanonicalReader
}

type BlockAndTxnReader interface {
	BlockReader
	TxnReader
}

type HeaderAndBodyReader interface {
	BlockReader
	BodyReader
	HeaderReader
}

type FullBlockReader interface {
	BlockReader
	BodyReader
	HeaderReader
	TxnReader
	CanonicalReader

	// BlockWithSendersAndTxnHashes is BlockWithSenders for callers that read every txn hash.
	BlockWithSendersAndTxnHashes(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (block *types.Block, senders []common.Address, err error)
	// BlockTxnHashes returns the block without transactions, their IDs in block order
	// and the encoded size of the whole block. The block is nil when not found.
	BlockTxnHashes(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (block *types.Block, txnHashes []common.Hash, size uint64, err error)

	FrozenBlocks() uint64
	// FrozenBlocksObserved reports the count and whether it was observed rather than defaulted.
	FrozenBlocksObserved() (uint64, bool)
	// IsFrozen may use a cached range to confirm a frozen block, but requires a
	// fresh observation to rule one out. It returns an error if the range cannot
	// be established.
	IsFrozen(ctx context.Context, blockNum uint64) (bool, error)
	FrozenBlocksInView(tx kv.Getter) uint64
	// HeadersRangeInView walks every header of tx's pinned generation, the one the
	// rest of a pass's block reads come from.
	// TODO: change it to `stream`
	HeadersRangeInView(tx kv.Getter, walker func(header *types.Header) error) error
	FreezingCfg() ethconfig.BlocksFreezing
	CanPruneTo(currentBlockInDB uint64) (canPruneBlocksTo uint64)

	Snapshots() BlockSnapshots

	Ready(ctx context.Context) <-chan error

	AllTypes() []snaptype.Type

	TxnumReader() rawdbv3.TxNumsReader
}

// BlockRetire - freezing blocks: moving old data from DB to snapshot files
type BlockRetire interface {
	PruneAncientBlocks(tx kv.RwTx, limit int, timeout time.Duration) (deleted int, err error)
	BuildFilesInBackground(
		ctx context.Context,
		retireToBlock uint64,
		lvl log.Lvl,
		seeder SeederClient,
		onFinishRetire func() error,
		onDone func()) bool
	BuildMissedIndicesIfNeed(ctx context.Context, logPrefix string, notifier DBEventNotifier) error
	RetireTransactionFiles(blockTo uint64, onDelete func(l []string) error) (bool, error)
	SetWorkers(workers int)
	GetWorkers() int
	// Working / MaxScheduledBlock / CancelInFlight expose the admin
	// SetHead Mode-B cancellation lever. SetHead cancels an in-flight
	// retire whose range crosses the unwind target — letting it
	// finish would race the unwind's EthTx wipe (recsplit-collision
	// retry loop) and leave inventory entries past target.
	Working() bool
	MaxScheduledBlock() uint64
	CancelInFlight(timeout time.Duration) error
	// CleanOrphanSegsPastTarget removes orphan .seg files past
	// target left behind when CancelInFlight interrupted retire
	// mid-build (.seg written, .torrent not yet produced).
	CleanOrphanSegsPastTarget(target uint64) ([]string, error)
	Close()
}

type DBEventNotifier interface {
	OnNewSnapshot()
}

type BlockSnapshots interface {
	LogStat(label string)
	OpenFolder() error
	OpenSegments(types []snaptype.Type, alignMin bool) error
	SegmentsMax() uint64
	RetireFilesAbove(blockNum uint64, onDelete func(l []string) error) error
	Types() []snaptype.Type
	Close()
	DownloadComplete()
	RemoveOverlaps(onDelete func(l []string) error) error
	DownloadReady() bool
	Ready(context.Context) <-chan error
}

type DownloadRequest struct {
	Path        string
	TorrentHash string
}

// Seed and Delete methods, used by pruning and block retiring.
type SeederClient interface {
	// Seed generated file. Downloader will hash.
	Seed(_ context.Context, paths []string) error
	// Remove files from the Downloader.
	Delete(_ context.Context, paths []string) error
}

// Full Client also allowing blocking on downloads. Simplified interface rather than using GRPC directly.
type DownloaderClient interface {
	SeederClient
	// Request files be downloaded. Returns when the download is complete. Downloader seeds. Note
	// that we have dbservices.DownloadRequest per path, but haven't yet incorporated the download
	// "target name" into the API here.
	Download(context.Context, *downloaderproto.DownloadRequest) error
}

// DownloadProgressReport is an optional capability of a DownloaderClient: it
// reports snapshot-download progress in bytes so eth_syncing can surface it.
type DownloadProgressReport interface {
	// Completed reports downloaded and total bytes; total == 0 means unknown.
	Completed() (done, total uint64)
	// ResetProgress drops any stale sample, so that a phase downloading a small
	// subset of the files cannot be mistaken for progress on the full set.
	ResetProgress()
}

// DownloadProgressProvider is implemented by clients that wrap another
// downloader client: it exposes the wrapped downloader's progress capability,
// or nil when that downloader cannot report progress.
type DownloadProgressProvider interface {
	DownloadProgress() DownloadProgressReport
}

// A Seeder client that does nothing when delete or seed is requested, a common configuration pattern.
type NoopSeederClient struct{}

func (NoopSeederClient) Seed(context.Context, []string) error { return nil }

func (NoopSeederClient) Delete(context.Context, []string) error { return nil }
