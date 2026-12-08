// Copyright 2021 The Erigon Authors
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

package mdbx

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/c2h5oh/datasize"
	"github.com/erigontech/mdbx-go/mdbx"
	stack2 "github.com/go-stack/stack"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/mmap"
	_ "github.com/erigontech/erigon/common/race"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/diagnostics/metrics"
)

var dbRoTxOverloaded = metrics.GetOrCreateCounter(`db_rotx_overloaded_total`)

// A deferred sync that keeps failing means no new steady commit-point, so a crash rolls back
// further than the deadline promises - worth alerting on, not just logging.
var dbDeferredSyncFailed = metrics.GetOrCreateCounter(`db_deferred_flush_failed_total`)

// mdbxBusy is MDBX_BUSY: another thread holds the write lock. mdbx does not map it onto
// syscall.EBUSY, so errors.Is against the syscall never matches.
const mdbxBusy = mdbx.Errno(-30778)

func init() {
	mdbx.MapFullErrorMessage += " You can try remove the database files (e.g., by running rm -rf /path/to/db)"
}

const NonExistingDBI kv.DBI = 999_999_999

type TableCfgFunc func(defaultBuckets kv.TableCfg) kv.TableCfg

func WithChaindataTables(defaultBuckets kv.TableCfg) kv.TableCfg {
	return defaultBuckets
}

type MdbxOpts struct {
	// must be in the range from 12.5% (almost empty) to 50% (half empty)
	// which corresponds to the range from 8192 and to 32768 in units respectively
	log                       log.Logger
	bucketsCfg                TableCfgFunc
	path                      string
	pollerSyncPeriod          time.Duration      // to be used only in combination with SafeNoSync flag. The dirty data will automatically be synced to disk periodically in the background.
	syncInCommitIfUnsyncedFor time.Duration      // SafeNoSync only
	syncBytes                 *datasize.ByteSize // to be used only in combination with SafeNoSync flag. The dirty data will be synced to disk when this threshold is reached.
	mapSize                   datasize.ByteSize
	growthStep                datasize.ByteSize
	shrinkThreshold           int
	flags                     uint
	pageSize                  datasize.ByteSize
	dirtySpace                uint64 // if exceed this space, modified pages will `spill` to disk
	mergeThreshold            uint64
	verbosity                 kv.DBVerbosityLvl
	label                     kv.Label // marker to distinct db instances - one process may open many databases. for example to collect metrics of only 1 database

	inMem, autoRemove bool

	// roTxsLimiter - without this limiter - it's possible to reach 10K threads (if 10K rotx will wait for IO) - and golang will crush https://groups.google.com/g/golang-dev/c/igMoDruWNwo
	// most of db must set explicit `roTxsLimiter <= 9K`.
	// There is way to increase the 10,000 thread limit: https://golang.org/pkg/runtime/debug/#SetMaxThreads
	roTxsLimiter *semaphore.Weighted

	metrics bool
}

const (
	DefaultMapSize    = 2 * datasize.TB
	DefaultGrowthStep = 1 * datasize.GB

	DefaultSyncInCommitIfUnsyncedFor = 30 * time.Second
	maxSyncInCommitIfUnsyncedFor     = 18 * time.Hour // mdbx keeps the period in 16 bits of seconds: 65535 s, above that it wraps
)

// SafeNoSync. Poller: calls env.Sync every PollerSyncPeriod.
// Commit: syncs inside itself, like Durable, only if unsynced data is above SyncInCommitIfAboveUnsyncedBytes
// or the last sync is older than SyncInCommitIfUnsyncedFor.
var (
	SyncInCommitIfAboveUnsyncedBytes = dbg.EnvDataSize("MDBX_SYNC_BYTES", 1*datasize.GB)
	DefaultPollerSyncPeriod          = dbg.EnvDuration("MDBX_SYNC_PERIOD", time.Second)

	// DefaultSafeNoSync gives every database the deferred sync. Set it before any database
	// opens - the erigon binary does so from --db.safe.nosync.
	DefaultSafeNoSync = !dbg.EnvBool("MDBX_DURABLE", false)
)

func New(label kv.Label, log log.Logger) MdbxOpts {
	opts := MdbxOpts{
		bucketsCfg: WithChaindataTables,
		flags:      mdbx.NoReadahead | mdbx.Durable,
		log:        log,
		pageSize:   defaultPageSize(),

		mapSize:         DefaultMapSize,
		growthStep:      DefaultGrowthStep,
		mergeThreshold:  2 * 8192,
		shrinkThreshold: -1, // default
		label:           label,
		metrics:         label == dbcfg.ChainDB,
	}
	if DefaultSafeNoSync {
		opts = opts.SafeNoSync()
	}
	if label == dbcfg.ChainDB {
		if dbg.EnvBool("CHAINDATA_READAHEAD", true) {
			// enable readahead for chaindata by default. Erigon3 require fast updates and prune. Also it's chaindata is small (dosen GB)
			opts = opts.RemoveFlags(mdbx.NoReadahead)
		}
		if dbg.MdbxNoSync {
			opts = opts.SafeNoSync()
		}
		if dbg.MdbxNoSyncUnsafe {
			opts = opts.Flags(func(f uint) uint { return f&^mdbx.Durable | mdbx.UtterlyNoSync | mdbx.NoMetaSync })
		}
	}

	return opts
}

func (opts MdbxOpts) GetLabel() kv.Label             { return opts.label }
func (opts MdbxOpts) GetPageSize() datasize.ByteSize { return opts.pageSize }

// Setters
func (opts MdbxOpts) DirtySpace(s uint64) MdbxOpts { opts.dirtySpace = s; return opts }

func (opts MdbxOpts) RoTxsLimiter(l *semaphore.Weighted) MdbxOpts { opts.roTxsLimiter = l; return opts }
func (opts MdbxOpts) PageSize(v datasize.ByteSize) MdbxOpts       { opts.pageSize = v; return opts }
func (opts MdbxOpts) GrowthStep(v datasize.ByteSize) MdbxOpts     { opts.growthStep = v; return opts }
func (opts MdbxOpts) Path(path string) MdbxOpts                   { opts.path = path; return opts }
func (opts MdbxOpts) PollerSyncPeriod(period time.Duration) MdbxOpts {
	opts.pollerSyncPeriod = period
	return opts
}

func (opts MdbxOpts) SyncInCommitIfUnsyncedFor(d time.Duration) MdbxOpts {
	opts.syncInCommitIfUnsyncedFor = d
	return opts
}

// SafeNoSync defers the sync to the poller. Mdbx keeps the last synced commit-point, so a crash
// rolls back to it and never corrupts the file. It is the default; Durable opts out.
func (opts MdbxOpts) SafeNoSync() MdbxOpts {
	return opts.Flags(func(f uint) uint { return f&^mdbx.Durable | mdbx.SafeNoSync })
}

// Durable syncs on every commit, undoing SafeNoSync.
func (opts MdbxOpts) Durable() MdbxOpts {
	return opts.Flags(func(f uint) uint {
		return f&^(mdbx.UtterlyNoSync|mdbx.SafeNoSync|mdbx.NoMetaSync) | mdbx.Durable
	})
}

// resolveSync settles the sync mode once every option is in, so no setter order can leave a
// database asking mdbx for something it rejects: read-only refuses the thresholds outright,
// accede must not take the write lock at open, and utterly-nosync wants no sync at all.
func (opts MdbxOpts) resolveSync() MdbxOpts {
	if opts.utterlyNoSync() { // asked for no sync at all, and the bit set includes SafeNoSync
		opts.syncBytes, opts.pollerSyncPeriod = nil, 0
		return opts
	}
	if opts.HasFlag(mdbx.Readonly) || opts.HasFlag(mdbx.Accede) {
		opts.syncBytes, opts.pollerSyncPeriod = nil, 0
		return opts.Flags(func(f uint) uint { return f &^ mdbx.SafeNoSync })
	}
	if !opts.HasFlag(mdbx.SafeNoSync) {
		return opts
	}
	if opts.syncBytes == nil {
		opts = opts.SyncBytes(SyncInCommitIfAboveUnsyncedBytes)
	}
	if opts.pollerSyncPeriod == 0 {
		opts = opts.PollerSyncPeriod(DefaultPollerSyncPeriod)
	}
	if opts.syncInCommitIfUnsyncedFor == 0 {
		opts = opts.SyncInCommitIfUnsyncedFor(DefaultSyncInCommitIfUnsyncedFor)
	}
	return opts
}

func (opts MdbxOpts) SyncBytes(threshold datasize.ByteSize) MdbxOpts {
	opts.syncBytes = &threshold
	return opts
}
func (opts MdbxOpts) DBVerbosity(v kv.DBVerbosityLvl) MdbxOpts { opts.verbosity = v; return opts }
func (opts MdbxOpts) MapSize(sz datasize.ByteSize) MdbxOpts    { opts.mapSize = sz; return opts }
func (opts MdbxOpts) WriteMergeThreshold(v uint64) MdbxOpts    { opts.mergeThreshold = v; return opts }
func (opts MdbxOpts) WithTableCfg(f TableCfgFunc) MdbxOpts     { opts.bucketsCfg = f; return opts }
func (opts MdbxOpts) WithMetrics() MdbxOpts                    { opts.metrics = true; return opts }

// Flags
func (opts MdbxOpts) HasFlag(flag uint) bool { return opts.flags&flag != 0 }

// utterlyNoSync reports the mode that wipes previous steady commits. HasFlag cannot answer it:
// MDBX_UTTERLY_NOSYNC contains MDBX_SAFE_NOSYNC, so only the extra bit tells them apart.
func (opts MdbxOpts) utterlyNoSync() bool {
	return opts.flags&(mdbx.UtterlyNoSync&^mdbx.SafeNoSync) != 0
}
func (opts MdbxOpts) Flags(f func(uint) uint) MdbxOpts { opts.flags = f(opts.flags); return opts }
func (opts MdbxOpts) AddFlags(flags uint) MdbxOpts     { opts.flags |= flags; return opts }
func (opts MdbxOpts) RemoveFlags(flags uint) MdbxOpts  { opts.flags &^= flags; return opts }
func (opts MdbxOpts) boolToFlag(enabled bool, flag uint) MdbxOpts {
	if enabled {
		return opts.AddFlags(flag)
	}
	return opts.RemoveFlags(flag)
}
func (opts MdbxOpts) WriteMap(v bool) MdbxOpts   { return opts.boolToFlag(v, mdbx.WriteMap) }
func (opts MdbxOpts) Exclusive(v bool) MdbxOpts  { return opts.boolToFlag(v, mdbx.Exclusive) }
func (opts MdbxOpts) Readonly(v bool) MdbxOpts   { return opts.boolToFlag(v, mdbx.Readonly) }
func (opts MdbxOpts) Accede(v bool) MdbxOpts     { return opts.boolToFlag(v, mdbx.Accede) }
func (opts MdbxOpts) AutoRemove(v bool) MdbxOpts { opts.autoRemove = v; return opts }

func (opts MdbxOpts) InMem(tmpDir string) MdbxOpts {
	if tmpDir != "" {
		if err := os.MkdirAll(tmpDir, 0o755); err != nil {
			panic(err)
		}
	}
	path, err := os.MkdirTemp(tmpDir, "erigon-memdb-")
	if err != nil {
		panic(err)
	}
	opts.path = path
	opts.inMem = true
	opts.autoRemove = true
	opts.flags = mdbx.UtterlyNoSync | mdbx.NoMetaSync | mdbx.NoMemInit
	opts.growthStep = 2 * datasize.MB
	opts.mapSize = 16 * datasize.GB
	opts.dirtySpace = uint64(16 * datasize.MB)
	opts.shrinkThreshold = 0 // disable
	opts.pageSize = 4096
	return opts
}

var ErrDBDoesNotExists = errors.New("can't create database - because opening in `Accede` mode. probably another (main) process can create it")

func (opts MdbxOpts) Open(ctx context.Context) (_ kv.RwDB, err error) {
	opts = opts.resolveSync()
	if dbg.DirtySpace() > 0 {
		opts = opts.DirtySpace(dbg.DirtySpace()) //nolint
	}
	if dbg.MergeTr() > 0 {
		opts = opts.WriteMergeThreshold(uint64(dbg.MergeTr() * 8192)) //nolint
	}

	if opts.metrics {
		kv.InitSummaries(opts.label)
	}
	if opts.HasFlag(mdbx.Accede) || opts.HasFlag(mdbx.Readonly) {
		for retry := 0; ; retry++ {
			exists, err := dir.FileExist(filepath.Join(opts.path, "mdbx.dat"))
			if err != nil {
				return nil, err
			}
			if exists {
				break
			}
			if retry >= 5 {
				return nil, fmt.Errorf("%w, label: %s, path: %s", ErrDBDoesNotExists, opts.label, opts.path)
			}
			select {
			case <-time.After(500 * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}

	env, err := mdbx.NewEnv(mdbx.Default)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			env.Close()
		}
	}()
	if opts.label == dbcfg.ChainDB && opts.verbosity != -1 {
		err = env.SetDebug(mdbx.LogLvl(opts.verbosity), mdbx.DbgDoNotChange, mdbx.LoggerDoNotChange) // temporary disable error, because it works if call it 1 time, but returns error if call it twice in same process (what often happening in tests)
		if err != nil {
			return nil, fmt.Errorf("db verbosity set: %w", err)
		}
	}
	if err := env.SetOption(mdbx.OptMaxDB, 200); err != nil {
		return nil, err
	}
	if err := env.SetOption(mdbx.OptMaxReaders, kv.ReadersLimit); err != nil {
		return nil, err
	}
	if err := env.SetOption(mdbx.OptRpAugmentLimit, 1_000_000_000); err != nil { // default: 262144
		return nil, err
	}

	exists, err := dir.FileExist(filepath.Join(opts.path, "mdbx.dat"))
	if err != nil {
		return nil, err
	}

	if !opts.HasFlag(mdbx.Accede) && !exists {
		if err := env.SetGeometry(-1, -1, int(opts.mapSize), int(opts.growthStep), opts.shrinkThreshold, int(opts.pageSize)); err != nil {
			return nil, err
		}
		if err = os.MkdirAll(opts.path, 0o744); err != nil {
			return nil, fmt.Errorf("could not create dir: %s, %w", opts.path, err)
		}
	} else if exists && !opts.HasFlag(mdbx.Accede) {
		if err := env.SetGeometry(-1, -1, int(opts.mapSize), int(opts.growthStep), opts.shrinkThreshold, -1); err != nil {
			return nil, err
		}
	}

	requestedPageSize := opts.pageSize
	if requestedPageSize == 0 {
		requestedPageSize = defaultPageSize()
	}
	var dirtySpace uint64

	// erigon using big transactions
	// increase "page measured" options. need do it after env.Open() because default are depend on pageSize known only after env.Open()
	if !opts.HasFlag(mdbx.Readonly) {
		// 1/8 is good for transactions with a lot of modifications - to reduce invalidation size.
		// But Erigon app now using Batch and etl.Collectors to avoid writing to DB frequently changing data.
		// It means most of our writes are: APPEND or "single UPSERT per key during transaction"
		//if err = env.SetOption(mdbx.OptSpillMinDenominator, 8); err != nil {
		//	return nil, err
		//}

		txnDpInitial, err := env.GetOption(mdbx.OptTxnDpInitial)
		if err != nil {
			return nil, err
		}
		if opts.label == dbcfg.ChainDB {
			if err := env.SetOption(mdbx.OptTxnDpInitial, txnDpInitial*2); err != nil {
				return nil, err
			}
			dpReserveLimit, err := env.GetOption(mdbx.OptDpReverseLimit)
			if err != nil {
				return nil, err
			}
			if err := env.SetOption(mdbx.OptDpReverseLimit, dpReserveLimit*2); err != nil {
				return nil, err
			}
		}

		// before env.Open() we don't know real pageSize. but will be implemented soon: https://gitflic.ru/project/erthink/libmdbx/issue/15
		// but we want call all `SetOption` before env.Open(), because:
		//   - after they will require rwtx-lock, which is not acceptable in ACCEDEE mode.
		if opts.dirtySpace > 0 {
			dirtySpace = opts.dirtySpace
		} else {
			dirtySpace = estimate.TotalMemory() / 42 // it's default of mdbx, but our package also supports cgroups and GOMEMLIMIT
			// clamp to max size
			const dirtySpaceMaxChainDB = uint64(1 * datasize.GB)
			const dirtySpaceMaxDefault = uint64(64 * datasize.MB)

			if opts.label == dbcfg.ChainDB && dirtySpace > dirtySpaceMaxChainDB {
				dirtySpace = dirtySpaceMaxChainDB
			} else if opts.label != dbcfg.ChainDB && dirtySpace > dirtySpaceMaxDefault {
				dirtySpace = dirtySpaceMaxDefault
			}
		}
		// can't use real pagesize here - it will be known only after env.Open()
		if err := env.SetOption(mdbx.OptTxnDpLimit, dirtySpace/requestedPageSize.Bytes()); err != nil {
			return nil, err
		}

		// must be in the range from 12.5% (almost empty) to 50% (half empty)
		// which corresponds to the range from 8192 and to 32768 in units respectively
		if err := env.SetOption(mdbx.OptMergeThreshold16dot16Percent, opts.mergeThreshold); err != nil {
			return nil, err
		}
	}

	err = env.Open(opts.path, opts.flags, 0o664)
	if err != nil {
		return nil, fmt.Errorf("%w, label: %s, trace: %s", err, opts.label, stack2.Trace().String())
	}

	// mdbx will not change pageSize if db already exists. means need read real value after env.open()
	in, err := env.Info(nil)
	if err != nil {
		return nil, fmt.Errorf("%w, label: %s, trace: %s", err, opts.label, stack2.Trace().String())
	}

	opts.pageSize = datasize.ByteSize(in.PageSize)
	opts.mapSize = datasize.ByteSize(in.MapSize)

	// OptTxnDpLimit counts pages, but the budget we want is a byte one. mdbx keeps the pageSize of
	// an existing db, so a stale limit would scale the dirty-page memory by the size ratio.
	// Accede must stay lock-free here - SetOption after Open takes the rwtx-lock.
	if dirtySpace > 0 && opts.pageSize != requestedPageSize && !opts.HasFlag(mdbx.Accede) {
		if err := env.SetOption(mdbx.OptTxnDpLimit, dirtySpace/opts.pageSize.Bytes()); err != nil {
			return nil, fmt.Errorf("%w, label: %s", err, opts.label)
		}
	}
	if opts.label == dbcfg.ChainDB {
		opts.log.Info("[db] open", "label", opts.label, "sizeLimit", opts.mapSize, "pageSize", opts.pageSize)
	} else {
		opts.log.Debug("[db] open", "label", opts.label, "sizeLimit", opts.mapSize, "pageSize", opts.pageSize)
	}

	dirtyPagesLimit, err := env.GetOption(mdbx.OptTxnDpLimit)
	if err != nil {
		return nil, err
	}

	if opts.HasFlag(mdbx.SafeNoSync) && opts.pollerSyncPeriod != 0 {
		if err := env.SetSyncPeriod(min(opts.syncInCommitIfUnsyncedFor, maxSyncInCommitIfUnsyncedFor)); err != nil {
			return nil, err
		}
	}

	if opts.HasFlag(mdbx.SafeNoSync) && opts.syncBytes != nil {
		if err := env.SetSyncBytes(uint(opts.syncBytes.Bytes())); err != nil {
			return nil, err
		}
	}

	if opts.roTxsLimiter == nil {
		// Golang panics over 10K threads.
		// RoTx doesn't create thread, but if user's goroutine facing PageFault in RoTx - such goroutine gets out of CPU-bounded-threads-pool (to unlimited-IO-bounded-threads-pool).
		// So, 9K goroutines can produce 0 new threads (if no PageFaults) - or 9K io-threads (if read only cold data).
		targetSemCount := int64(9_000)
		opts.roTxsLimiter = semaphore.NewWeighted(targetSemCount) // 1 less than max to allow unlocking to happen
	}

	txsCountMutex := &sync.Mutex{}

	db := &MdbxKV{
		opts:         opts,
		env:          env,
		log:          opts.log,
		buckets:      kv.TableCfg{},
		txSize:       dirtyPagesLimit * opts.pageSize.Bytes(),
		roTxsLimiter: opts.roTxsLimiter,
		roTxPool:     make(chan *mdbx.Txn, roTxPoolSize),

		txsCountMutex:         txsCountMutex,
		txsAllDoneOnCloseCond: sync.NewCond(txsCountMutex),

		liveTxs: make(map[*MdbxTx]liveTxInfo),

		syncerStop: make(chan struct{}),

		leakDetector: dbg.NewLeakDetector("db."+string(opts.label), dbg.SlowTx()),

		MaxBatchSize:  DefaultMaxBatchSize,
		MaxBatchDelay: DefaultMaxBatchDelay,
	}

	if opts.pollerSyncPeriod > 0 && opts.HasFlag(mdbx.SafeNoSync) && !opts.utterlyNoSync() {
		db.syncerDone = make(chan struct{})
		go db.syncPoller(opts.pollerSyncPeriod)
	}

	// Open can fail after a read txn has been pooled; Close aborts those. The outer env.Close
	// defer then no-ops, because mdbx Env.Close is idempotent.
	defer func() {
		if err != nil {
			db.Close()
		}
	}()

	customBuckets := opts.bucketsCfg(kv.TablesCfgByLabel(opts.label))
	// copy map to avoid changing global variable
	maps.Copy(db.buckets, customBuckets)

	buckets := bucketSlice(db.buckets)
	if err := db.openDBIs(buckets); err != nil {
		return nil, err
	}

	// Configure buckets and open deprecated buckets
	if err := env.View(func(tx *mdbx.Txn) error {
		for _, name := range buckets {
			// Open deprecated buckets if they exist, don't create
			if !db.buckets[name].IsDeprecated {
				continue
			}
			cnfCopy := db.buckets[name]
			dbi, createErr := tx.OpenDBISimple(name, mdbx.DBAccede)
			if createErr != nil {
				if mdbx.IsNotFound(createErr) {
					cnfCopy.DBI = NonExistingDBI
					db.buckets[name] = cnfCopy
					continue // if deprecated bucket couldn't be open - then it's deleted and it's fine
				} else {
					return fmt.Errorf("bucket: %s, %w", name, createErr)
				}
			}
			cnfCopy.DBI = kv.DBI(dbi)
			db.buckets[name] = cnfCopy
		}
		return nil
	}); err != nil {
		return nil, err
	}

	if !opts.inMem {
		if staleReaders, err := db.env.ReaderCheck(); err != nil {
			db.log.Error("failed ReaderCheck", "err", err)
		} else if staleReaders > 0 {
			db.log.Info("cleared reader slots from dead processes", "amount", staleReaders)
		}
	}
	db.path = opts.path
	if dbg.MdbxLockInRam && opts.label == dbcfg.ChainDB {
		log.Info("[dbg] locking db in mem", "label", opts.label)
		if err := db.View(ctx, func(tx kv.Tx) error { return tx.(*MdbxTx).LockDBInRam() }); err != nil {
			return nil, err
		}
	}
	return db, nil
}

func (opts MdbxOpts) MustOpen() kv.RwDB {
	db, err := opts.Open(context.Background())
	if err != nil {
		panic(fmt.Errorf("fail to open mdbx: %w", err))
	}
	return db
}

// roTxPoolSize bounds the pooled read txns; ERIGON_MDBX_RO_TX_POOL=0 disables pooling.
// Growing it is not free: a pooled txn holds its reader slot, and libmdbx never shrinks
// the reader-table length, so every later slot scan and oldest-reader walk stays longer.
var roTxPoolSize = max(0, dbg.EnvInt("MDBX_RO_TX_POOL", 256))

type MdbxKV struct {
	log          log.Logger
	env          *mdbx.Env
	buckets      kv.TableCfg
	roTxsLimiter *semaphore.Weighted // does limit amount of concurrent Ro transactions - in most casess runtime.NumCPU() is good value for this channel capacity - this channel can be shared with other components (like Decompressor)
	// roTxPool holds reset read txns: Renew reuses their bound reader slot, BeginTxn locks the reader table to bind one.
	roTxPool chan *mdbx.Txn
	opts     MdbxOpts
	txSize   uint64
	closed   atomic.Bool
	path     string

	syncerStop chan struct{}
	syncerDone chan struct{} // nil when no background sync runs; closed when it has returned

	txsCount              uint
	txsCountMutex         *sync.Mutex
	txsAllDoneOnCloseCond *sync.Cond

	// liveTxs tracks all currently-open chaindata txs so we can dump the
	// stacks of concurrent txs when a commit observes openTxs > 1 — answering
	// "who held a tx alive while I was committing?" for diagnostic purposes.
	// Keyed by the *MdbxTx pointer. Protected by txsCountMutex.
	liveTxs       map[*MdbxTx]liveTxInfo
	liveTxCounter uint64

	leakDetector *dbg.LeakDetector

	// MaxBatchSize is the maximum size of a batch. Default value is
	// copied from DefaultMaxBatchSize in Open.
	//
	// If <=0, disables batching.
	//
	// Do not change concurrently with calls to Batch.
	MaxBatchSize int

	// MaxBatchDelay is the maximum delay before a batch starts.
	// Default value is copied from DefaultMaxBatchDelay in Open.
	//
	// If <=0, effectively disables batching.
	//
	// Do not change concurrently with calls to Batch.
	MaxBatchDelay time.Duration

	batchMu sync.Mutex
	batch   *batch
}

func (db *MdbxKV) Path() string                { return db.opts.path }
func (db *MdbxKV) PageSize() datasize.ByteSize { return db.opts.pageSize }
func (db *MdbxKV) ReadOnly() bool              { return db.opts.HasFlag(mdbx.Readonly) }
func (db *MdbxKV) Accede() bool                { return db.opts.HasFlag(mdbx.Accede) }

func (db *MdbxKV) CHandle() unsafe.Pointer {
	return db.env.CHandle()
}

// openDBIs - first trying to open existing DBI's in RO transaction
// otherwise re-try by RW transaction
// it allow open DB from another process - even if main process holding long RW transaction
func (db *MdbxKV) openDBIs(buckets []string) error {
	if db.ReadOnly() || db.Accede() {
		return db.View(context.Background(), func(tx kv.Tx) error {
			for _, name := range buckets {
				if db.buckets[name].IsDeprecated {
					continue
				}
				if err := tx.(kv.BucketMigrator).CreateTable(name); err != nil {
					return err
				}
			}
			return tx.(*MdbxTx).Commit() // when open db as read-only, commit of this RO transaction is required
		})
	}

	return db.Update(context.Background(), func(tx kv.RwTx) error {
		for _, name := range buckets {
			if db.buckets[name].IsDeprecated {
				continue
			}
			if err := tx.(kv.BucketMigrator).CreateTable(name); err != nil {
				return err
			}
		}
		return nil
	})
}

// mdbxTraceTx enables per-tx lifecycle logging and concurrent-tx stack dumps on
// ChainDB. Read once at startup so enabling/disabling requires a restart.
// When false, all tracer code paths early-return — zero overhead in production.
var mdbxTraceTx = os.Getenv("MDBX_TRACE_TX") == "true"

// liveTxInfo is a diagnostic record for a currently-open chaindata tx.
// Lets us dump the stacks of concurrent txs when a commit observes openTxs>1.
type liveTxInfo struct {
	id       uint64
	kind     string // "ro" or "rw"
	openedAt time.Time
	stack    string
}

func (db *MdbxKV) trackTxBegin() bool {
	db.txsCountMutex.Lock()
	defer db.txsCountMutex.Unlock()

	isOpen := !db.closed.Load()
	if isOpen {
		db.txsCount++
	}
	return isOpen
}

// registerLiveTx records an open chaindata tx with its stack so concurrent-tx
// dumps at commit time can identify it. No-op unless MDBX_TRACE_TX=true and
// the DB is ChainDB (avoids per-alloc overhead on every ancillary DB tx).
func (db *MdbxKV) registerLiveTx(tx *MdbxTx, readOnly bool) {
	if !mdbxTraceTx || db.opts.label != dbcfg.ChainDB {
		return
	}
	kind := "rw"
	if readOnly {
		kind = "ro"
	}
	stack := dbg.Stack()
	openedAt := time.Now()

	db.txsCountMutex.Lock()
	db.liveTxCounter++
	id := db.liveTxCounter
	db.liveTxs[tx] = liveTxInfo{
		id:       id,
		kind:     kind,
		openedAt: openedAt,
		stack:    stack,
	}
	count := db.txsCount
	db.txsCountMutex.Unlock()

	db.log.Trace("MDBX_TX_OPEN", "id", id, "kind", kind, "count", count, "stack", stack)
}

// unregisterLiveTx removes a tx from the live set and logs a close event.
// No-op unless MDBX_TRACE_TX=true and the DB is ChainDB.
func (db *MdbxKV) unregisterLiveTx(tx *MdbxTx, event string) {
	if !mdbxTraceTx || db.opts.label != dbcfg.ChainDB {
		return
	}
	db.txsCountMutex.Lock()
	info, ok := db.liveTxs[tx]
	if ok {
		delete(db.liveTxs, tx)
	}
	count := db.txsCount
	db.txsCountMutex.Unlock()

	if !ok {
		return
	}
	db.log.Trace("MDBX_TX_"+event, "id", info.id, "kind", info.kind, "count", count, "stack", dbg.Stack())
}

// dumpConcurrentTxs prints the stacks of all live chaindata txs EXCEPT the
// one currently committing. Called only when a commit observes openTxs>1,
// to pinpoint which other tx was held alive during the commit window.
func (db *MdbxKV) dumpConcurrentTxs(committer *MdbxTx) {
	if !mdbxTraceTx || db.opts.label != dbcfg.ChainDB {
		return
	}
	db.txsCountMutex.Lock()
	snapshot := make([]liveTxInfo, 0, len(db.liveTxs))
	committerID := uint64(0)
	if info, ok := db.liveTxs[committer]; ok {
		committerID = info.id
	}
	for tx, info := range db.liveTxs {
		if tx == committer {
			continue
		}
		snapshot = append(snapshot, info)
	}
	db.txsCountMutex.Unlock()

	now := time.Now()
	for _, info := range snapshot {
		db.log.Trace("CONCURRENT_TX", "committer_id", committerID, "id", info.id, "kind", info.kind, "alive", now.Sub(info.openedAt), "stack", info.stack)
	}
}

func (db *MdbxKV) hasTxsAllDoneAndClosed() bool {
	return (db.txsCount == 0) && db.closed.Load()
}

func (db *MdbxKV) trackTxEnd() {
	db.txsCountMutex.Lock()
	defer db.txsCountMutex.Unlock()

	if db.txsCount > 0 {
		db.txsCount--
	} else {
		panic("MdbxKV: unmatched trackTxEnd")
	}

	if db.hasTxsAllDoneAndClosed() {
		db.txsAllDoneOnCloseCond.Signal()
	}
}

func (db *MdbxKV) waitTxsAllDoneOnClose() {
	db.txsCountMutex.Lock()
	defer db.txsCountMutex.Unlock()

	for !db.hasTxsAllDoneAndClosed() {
		db.txsAllDoneOnCloseCond.Wait()
	}
}

func (db *MdbxKV) syncPoller(interval time.Duration) {
	defer close(db.syncerDone)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-db.syncerStop:
			return
		case <-t.C:
			if err := db.env.Sync(true, true); err != nil && !mdbx.IsErrno(err, mdbxBusy) {
				dbDeferredSyncFailed.Inc()
				db.log.Error("[db] deferred sync failed, unsynced data is growing", "label", db.opts.label, "err", err)
			}
		}
	}
}

// Close closes db
// All transactions must be closed before closing the database.
func (db *MdbxKV) Close() {
	if ok := db.closed.CompareAndSwap(false, true); !ok {
		return
	}
	db.waitTxsAllDoneOnClose()
	// Only now is there nothing left to sync: stop the background sync, then take the one
	// it may have skipped while a writer held the lock.
	if db.syncerDone != nil {
		close(db.syncerStop)
		<-db.syncerDone
		if err := db.env.Sync(true, false); err != nil {
			db.log.Warn("[db] final sync", "label", db.opts.label, "err", err)
		}
	}
	db.drainRoTxPool()

	if db.env != nil {
		db.env.Close()
		db.env = nil
	}

	if db.opts.autoRemove {
		if err := dir.RemoveAll(db.opts.path); err != nil {
			db.log.Warn("failed to remove in-mem db file", "err", err)
		}
	}
}

func (db *MdbxKV) BeginRo(ctx context.Context) (txn kv.Tx, err error) {
	// don't try to acquire if the context is already done
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
		// otherwise carry on
	}

	if !db.trackTxBegin() {
		return nil, errors.New("db closed")
	}

	if kv.IsNonBlockingAcquire(ctx) {
		if !db.roTxsLimiter.TryAcquire(1) {
			db.trackTxEnd()
			dbRoTxOverloaded.Inc()
			return nil, kv.ErrReadTxLimitExceeded
		}
	} else if semErr := db.roTxsLimiter.Acquire(ctx, 1); semErr != nil {
		db.trackTxEnd()
		return nil, fmt.Errorf("mdbx.MdbxKV.BeginRo: roTxsLimiter error %w", semErr)
	}

	defer func() {
		if txn == nil {
			// on error, or if there is whatever reason that we don't return a tx,
			// we need to free up the limiter slot, otherwise it could lead to deadlocks
			db.roTxsLimiter.Release(1)
			db.trackTxEnd()
		}
	}()

	tx, err := db.beginRoTxn()
	if err != nil {
		return nil, fmt.Errorf("%w, label: %s, trace: %s", err, db.opts.label, stack2.Trace().String())
	}

	mt := &MdbxTx{
		ctx:      ctx,
		db:       db,
		tx:       tx,
		readOnly: true,
		traceID:  db.leakDetector.Add(),
	}
	db.registerLiveTx(mt, true)
	return mt, nil
}

func (db *MdbxKV) beginRoTxn() (*mdbx.Txn, error) {
	select {
	case tx := <-db.roTxPool:
		if err := tx.Renew(); err == nil {
			return tx, nil
		}
		tx.Abort()
	default:
	}
	return db.env.BeginTxn(nil, mdbx.Readonly)
}

func (db *MdbxKV) drainRoTxPool() {
	for {
		select {
		case tx := <-db.roTxPool:
			tx.Abort()
		default:
			return
		}
	}
}

func (db *MdbxKV) releaseRoTxn(tx *mdbx.Txn) {
	if cap(db.roTxPool) > 0 && tx.Reset() == nil {
		select {
		case db.roTxPool <- tx:
			return
		default:
		}
	}
	tx.Abort()
}

func (db *MdbxKV) BeginRw(ctx context.Context) (kv.RwTx, error) {
	return db.beginRw(ctx, 0)
}

func (db *MdbxKV) BeginRwNosync(ctx context.Context) (kv.RwTx, error) {
	return db.beginRw(ctx, mdbx.TxNoSync)
}

// BeginRwTry opens a write transaction without blocking. Returns syscall.EBUSY
// if another write transaction is already open.
func (db *MdbxKV) BeginRwTry(ctx context.Context) (kv.RwTx, error) {
	return db.beginRw(ctx, mdbx.TxTry)
}

func (db *MdbxKV) beginRw(ctx context.Context, flags uint) (txn kv.RwTx, err error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	if !db.trackTxBegin() {
		return nil, errors.New("db closed")
	}

	runtime.LockOSThread()
	tx, err := db.env.BeginTxn(nil, flags)
	if err != nil {
		runtime.UnlockOSThread() // unlock only in case of error. normal flow is "defer .Rollback()"
		db.trackTxEnd()
		return nil, fmt.Errorf("%w, lable: %s, trace: %s", err, db.opts.label, stack2.Trace().String())
	}

	mt := &MdbxTx{
		db:      db,
		tx:      tx,
		ctx:     ctx,
		traceID: db.leakDetector.Add(),
	}
	db.registerLiveTx(mt, false)
	return mt, nil
}

type MdbxTx struct {
	tx               *mdbx.Txn
	traceID          uint64 // set only if TRACE_TX=true
	db               *MdbxKV
	statelessCursors map[string]kv.RwCursor
	readOnly         bool
	ctx              context.Context

	toCloseMap map[uint64]kv.Closer
	cursorID   uint64
}

type MdbxCursor struct {
	toCloseMap map[uint64]kv.Closer
	c          mdbx.Cursor
	bucketName string
	isDupSort  bool
	id         uint64
	label      kv.Label // marker to distinct db instances - one process may open many databases. for example to collect metrics of only 1 database
}

func (db *MdbxKV) Env() *mdbx.Env { return db.env }
func (db *MdbxKV) AllTables() kv.TableCfg {
	return db.buckets
}
func (tx *MdbxTx) IsRo() bool                    { return tx.readOnly }
func (tx *MdbxTx) ViewID() uint64                { return tx.tx.ID() }
func (tx *MdbxTx) ListTables() ([]string, error) { return tx.tx.ListDBI() }

func (db *MdbxKV) AllDBI() map[string]kv.DBI {
	res := map[string]kv.DBI{}
	for name, cfg := range db.buckets {
		res[name] = cfg.DBI
	}
	return res
}

func (tx *MdbxTx) Count(bucket string) (uint64, error) {
	st, err := tx.tx.StatDBI(mdbx.DBI(tx.db.buckets[bucket].DBI))
	if err != nil {
		return 0, err
	}
	return st.Entries, nil
}

func (db *MdbxKV) collectEnvMetrics() {
	info, err := db.env.Info(nil)
	if err != nil {
		return
	}
	if info.SinceReaderCheck.Hours() > 1 {
		if staleReaders, err := db.env.ReaderCheck(); err != nil {
			db.log.Error("failed ReaderCheck", "err", err)
		} else if staleReaders > 0 {
			db.log.Info("cleared reader slots from dead processes", "amount", staleReaders)
		}
	}

	dbLabel := string(db.opts.label)
	kv.MDBXGauges.DbSize.WithLabelValues(dbLabel).SetUint64(info.Geo.Current)
	kv.MDBXGauges.DbPgopsNewly.WithLabelValues(dbLabel).SetUint64(info.PageOps.Newly)
	kv.MDBXGauges.DbPgopsCow.WithLabelValues(dbLabel).SetUint64(info.PageOps.Cow)
	kv.MDBXGauges.DbPgopsClone.WithLabelValues(dbLabel).SetUint64(info.PageOps.Clone)
	kv.MDBXGauges.DbPgopsSplit.WithLabelValues(dbLabel).SetUint64(info.PageOps.Split)
	kv.MDBXGauges.DbPgopsMerge.WithLabelValues(dbLabel).SetUint64(info.PageOps.Merge)
	kv.MDBXGauges.DbPgopsSpill.WithLabelValues(dbLabel).SetUint64(info.PageOps.Spill)
	kv.MDBXGauges.DbPgopsUnspill.WithLabelValues(dbLabel).SetUint64(info.PageOps.Unspill)
	kv.MDBXGauges.DbPgopsWops.WithLabelValues(dbLabel).SetUint64(info.PageOps.Wops)
	kv.MDBXGauges.UnsyncedBytes.WithLabelValues(dbLabel).SetUint64(uint64(info.UnsyncedBytes))
}

func (tx *MdbxTx) CollectMetrics() {
	if !tx.db.opts.metrics || tx.readOnly {
		return
	}

	dbLabel := string(tx.db.opts.label)
	txInfo, err := tx.tx.Info(false)
	if err != nil {
		return
	}

	kv.MDBXGauges.TxDirty.WithLabelValues(dbLabel).SetUint64(txInfo.SpaceDirty)
	kv.MDBXGauges.TxRetired.WithLabelValues(dbLabel).SetUint64(txInfo.SpaceRetired)
	kv.MDBXGauges.TxLimit.WithLabelValues(dbLabel).SetUint64(tx.db.txSize)
	kv.MDBXGauges.TxSpill.WithLabelValues(dbLabel).SetUint64(txInfo.Spill)
	kv.MDBXGauges.TxUnspill.WithLabelValues(dbLabel).SetUint64(txInfo.Unspill)

	gc, err := tx.BucketStat("gc")
	if err != nil {
		return
	}
	kv.MDBXGauges.GcLeafMetric.WithLabelValues(dbLabel).SetUint64(gc.LeafPages)
	kv.MDBXGauges.GcOverflowMetric.WithLabelValues(dbLabel).SetUint64(gc.OverflowPages)
	kv.MDBXGauges.GcPagesMetric.WithLabelValues(dbLabel).SetUint64((gc.LeafPages + gc.OverflowPages) * tx.db.opts.pageSize.Bytes() / 8)
}

func (tx *MdbxTx) WarmupDB(force bool) error {
	if force {
		return tx.tx.EnvWarmup(mdbx.WarmupForce|mdbx.WarmupOomSafe, time.Hour)
	}
	return tx.tx.EnvWarmup(mdbx.WarmupDefault, time.Hour)
}

// prefetchSampleEvery picks the pairs that PrefetchKeys probes first: when none of them is cold, the batch is skipped.
const prefetchSampleEvery = 32

// prefetchMaxRounds bounds the rounds of PrefetchKeys: a round reads one more level of every cold path, and the
// deepest path (the main tree plus the first leaf and the value of a nested DupSort tree) is far shorter.
const prefetchMaxRounds = 16

// PrefetchKeys implements kv.KeyPrefetcher with io_uring batch reads, so it does nothing without mmap.BatchPrefetch.
// Each round reads the first cold page of every path that is still cold, one tree level deeper than the round before.
// It does not change keys or vals.
func (tx *MdbxTx) PrefetchKeys(ctx context.Context, table string, keys, vals [][]byte) error {
	if !mmap.BatchPrefetch || len(keys) == 0 {
		return nil
	}
	cfg, ok := tx.db.buckets[table]
	if !ok {
		return fmt.Errorf("table %s not found", table)
	}
	fd, err := tx.db.env.FD()
	if err != nil {
		return err
	}
	var c mdbx.Cursor
	if err := c.Open(tx.tx, mdbx.DBI(cfg.DBI)); err != nil {
		return err
	}
	defer c.Close()

	var sampleKeys, sampleVals [][]byte
	for i := 0; i < len(keys); i += prefetchSampleEvery {
		sampleKeys = append(sampleKeys, keys[i])
		if vals != nil {
			sampleVals = append(sampleVals, vals[i])
		}
	}
	pgnos, items, err := c.ColdPages(sampleKeys, sampleVals, nil, nil)
	if err != nil || len(pgnos) == 0 {
		return err
	}

	pageSize := int64(tx.db.opts.pageSize.Bytes())
	var offsets []int64
	for range prefetchMaxRounds {
		if pgnos, items, err = c.ColdPages(keys, vals, pgnos[:0], items[:0]); err != nil || len(pgnos) == 0 {
			return err
		}
		slices.Sort(pgnos)
		offsets = offsets[:0]
		for _, p := range slices.Compact(pgnos) {
			offsets = append(offsets, int64(p)*pageSize)
		}
		if err := mmap.ReadFilePages(ctx, int(fd), offsets); err != nil {
			return err
		}
		var coldKeys, coldVals [][]byte
		for _, item := range slices.Compact(items) {
			coldKeys = append(coldKeys, keys[item])
			if vals != nil {
				coldVals = append(coldVals, vals[item])
			}
		}
		keys, vals = coldKeys, coldVals
	}
	return nil
}

func (tx *MdbxTx) LockDBInRam() error     { return tx.tx.EnvWarmup(mdbx.WarmupLock, time.Hour) }
func (tx *MdbxTx) UnlockDBFromRam() error { return tx.tx.EnvWarmup(mdbx.WarmupRelease, time.Hour) }

func (db *MdbxKV) View(ctx context.Context, f func(tx kv.Tx) error) (err error) {
	// can't use db.env.View method - because it calls commit for read transactions - it conflicts with write transactions.
	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	return f(tx)
}

func rawCursor(c kv.Cursor) *mdbx.Cursor {
	if dc, ok := c.(*MdbxDupSortCursor); ok {
		return &dc.c
	}
	return &c.(*MdbxCursor).c
}

const maxDistributeCursors = 4096

// DistributeCursors partitions bucket into n approximately equal-count key
// ranges using mdbx's b-tree distribution. Fast on db >> RAM: it touches only
// the b-tree branch nodes. Interior boundaries point into tx-owned pages — clone
// them before any same-tx write (a range-delete invalidates them).
func (tx *MdbxTx) DistributeCursors(table string, from []byte, n int) ([][]byte, error) {
	if n <= 1 {
		return [][]byte{from, nil}, nil
	}
	n = min(n, maxDistributeCursors) // n is derived from table size; cap it so a multi-TB table doesn't open tens of thousands of cursors

	firstC, err := tx.Cursor(table)
	if err != nil {
		return nil, err
	}
	defer firstC.Close()
	var fk []byte
	if from == nil {
		fk, _, err = firstC.First()
	} else {
		fk, _, err = firstC.Seek(from)
	}
	if err != nil {
		return nil, err
	}
	if fk == nil { // empty table, or `from` is past the last key
		return [][]byte{from, nil}, nil
	}

	// Read positions through kv.Cursor.Current: it normalizes the not-found/EOF
	// signal, sparing us platform-specific mdbx error codes.
	wrappers := make([]kv.Cursor, n)
	cursors := make([]*mdbx.Cursor, n)
	for i := range wrappers {
		cw, err := tx.Cursor(table)
		if err != nil {
			return nil, err
		}
		defer cw.Close() //nolint:gocritic
		wrappers[i], cursors[i] = cw, rawCursor(cw)
	}

	// Distribute at the lowest branch level (Depth-2), not the leaves: keeps the
	// count-traversal in branch pages (cheap, cacheable) instead of faulting cold
	// leaves on a >>RAM table. Balance stays within ~1%; 42 only for shallow trees.
	deepness := uint(42)
	if st, err := tx.BucketStat(table); err == nil && st.Depth > 2 {
		deepness = st.Depth - 2
	}
	// allSet is false when the range had fewer positions than n: the surplus
	// cursors are left hollow, and Current() normalizes them to a nil key below.
	allSet, err := mdbx.DistributeCursors(rawCursor(firstC), nil, cursors, deepness)
	if err != nil {
		return nil, err
	}

	keys := make([][]byte, 0, n)
	for _, cw := range wrappers {
		k, _, err := cw.Current()
		if err != nil {
			return nil, err
		}
		if k == nil { // hollow surplus cursor: Current normalizes ENODATA to nil
			break
		}
		keys = append(keys, k)
	}
	if allSet && len(keys) > 0 {
		keys = keys[:len(keys)-1] // last cursor pins the table's last key; nil closes the final range
	}

	bounds := make([][]byte, 0, len(keys)+2)
	bounds = append(bounds, from)
	var prev []byte
	for _, k := range keys {
		if prev != nil && bytes.Equal(k, prev) {
			continue // clustered keys collapsed to one boundary
		}
		bounds = append(bounds, k)
		prev = k
	}
	bounds = append(bounds, nil)
	return bounds, nil
}

func (tx *MdbxTx) Apply(_ context.Context, f func(tx kv.Tx) error) (err error) {
	return f(tx)
}

func (tx *MdbxTx) ApplyRw(_ context.Context, f func(tx kv.RwTx) error) (err error) {
	return f(tx)
}

type TxApplySource interface {
	ApplyChan() TxApplyChan
}

type TxApplyChan chan apply

type apply interface {
	Apply()
}

type applyTx struct {
	err chan error
	tx  kv.Tx
	f   func(kv.Tx) error
}

func (a *applyTx) Apply() {
	defer func() { // Would prefer this not to crash but rather log the error
		r := recover()
		if r != nil {
			a.err <- fmt.Errorf("apply paniced: %s", r)
		}
	}()
	a.err <- a.f(a.tx)
}

type applyRwTx struct {
	err chan error
	tx  kv.RwTx
	f   func(kv.RwTx) error
}

func (a *applyRwTx) Apply() {
	defer func() { // Would prefer this not to crash but rather log the error
		r := recover()
		if r != nil {
			a.err <- fmt.Errorf("apply paniced: %s", r)
		}
	}()
	a.err <- a.f(a.tx)
}

type asyncTx struct {
	kv.Tx
	requests chan apply
}

func NewAsyncTx(tx kv.Tx, queueSize int) *asyncTx {
	return &asyncTx{tx, make(chan apply, queueSize)}
}

func (a *asyncTx) Apply(ctx context.Context, f func(kv.Tx) error) error {
	rc := make(chan error, 1)
	a.requests <- &applyTx{rc, a.Tx, f}
	select {
	case err := <-rc:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *asyncTx) ApplyChan() TxApplyChan {
	return a.requests
}

type asyncRwTx struct {
	kv.RwTx
	requests chan apply
}

func NewAsyncRwTx(tx kv.RwTx, queueSize int) *asyncRwTx {
	return &asyncRwTx{tx, make(chan apply, queueSize)}
}

func (a *asyncRwTx) Apply(ctx context.Context, f func(kv.Tx) error) error {
	rc := make(chan error, 1)
	a.requests <- &applyTx{rc, a.RwTx, f}
	select {
	case err := <-rc:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *asyncRwTx) ApplyRw(ctx context.Context, f func(kv.RwTx) error) error {
	rc := make(chan error, 1)
	a.requests <- &applyRwTx{rc, a.RwTx, f}
	select {
	case err := <-rc:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *asyncRwTx) ApplyChan() TxApplyChan {
	return a.requests
}

func (db *MdbxKV) UpdateNosync(ctx context.Context, f func(tx kv.RwTx) error) (err error) {
	tx, err := db.BeginRwNosync(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	err = f(tx)
	if err != nil {
		return err
	}
	err = tx.(*MdbxTx).Commit()
	if err != nil {
		return err
	}
	return nil
}

func (db *MdbxKV) Update(ctx context.Context, f func(tx kv.RwTx) error) (err error) {
	tx, err := db.BeginRw(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	err = f(tx)
	if err != nil {
		return err
	}
	err = tx.(*MdbxTx).Commit()
	if err != nil {
		return err
	}
	return nil
}

func (tx *MdbxTx) CreateTable(name string) error {
	cnfCopy := tx.db.buckets[name]
	dbi, err := tx.tx.OpenDBISimple(name, mdbx.DBAccede)
	if err != nil && !mdbx.IsNotFound(err) {
		return fmt.Errorf("create table: %s, %w", name, err)
	}
	if err == nil {
		cnfCopy.DBI = kv.DBI(dbi)
		var flags uint
		flags, err = tx.tx.Flags(dbi)
		if err != nil {
			return err
		}
		cnfCopy.Flags = kv.TableFlags(flags)

		tx.db.buckets[name] = cnfCopy
		return nil
	}

	// if bucket doesn't exists - create it

	flags := tx.db.buckets[name].Flags
	var nativeFlags uint
	if !(tx.db.ReadOnly() || tx.db.Accede()) {
		nativeFlags |= mdbx.Create
	}

	if flags&kv.DupSort != 0 {
		nativeFlags |= mdbx.DupSort
		flags ^= kv.DupSort
	}
	if flags != 0 {
		return errors.New("some not supported flag provided for bucket")
	}

	dbi, err = tx.tx.OpenDBISimple(name, nativeFlags)
	if err != nil {
		return fmt.Errorf("db-table doesn't exists: %s, label: %s, %w. Tip: try run `integration run_migrations` to create non-existing tables", name, tx.db.opts.label, err)
	}
	cnfCopy.DBI = kv.DBI(dbi)

	tx.db.buckets[name] = cnfCopy
	return nil
}

func (tx *MdbxTx) dropEvenIfBucketIsNotDeprecated(name string) error {
	dbi := tx.db.buckets[name].DBI
	// if bucket was not open on db start, then it's may be deprecated
	// try to open it now without `Create` flag, and if fail then nothing to drop
	if dbi == NonExistingDBI {
		nativeDBI, err := tx.tx.OpenDBISimple(name, 0)
		if err != nil {
			if mdbx.IsNotFound(err) {
				return nil // DBI doesn't exists means no drop needed
			}
			return fmt.Errorf("bucket: %s, %w", name, err)
		}
		dbi = kv.DBI(nativeDBI)
	}

	if err := tx.tx.Drop(mdbx.DBI(dbi), true); err != nil {
		return err
	}
	cnfCopy := tx.db.buckets[name]
	cnfCopy.DBI = NonExistingDBI
	tx.db.buckets[name] = cnfCopy
	return nil
}

func (tx *MdbxTx) ClearTable(bucket string) error {
	cfg, ok := tx.db.buckets[bucket]
	if !ok {
		return fmt.Errorf("table %s not found", bucket)
	}
	dbi := cfg.DBI
	if dbi == NonExistingDBI {
		return nil
	}
	return tx.tx.Drop(mdbx.DBI(dbi), false)
}

// RecreateTable removes all rows and flags of the table. After a rollback the DB must be re-opened.
func (tx *MdbxTx) RecreateTable(name string) error {
	if err := tx.ClearTable(name); err != nil {
		return err
	}
	dbi, err := tx.tx.OpenDBISimple(name, mdbx.Create) // mdbx changes the flags of an empty table
	if err != nil {
		return fmt.Errorf("recreate table: %s, %w", name, err)
	}
	cfg := tx.db.buckets[name]
	cfg.DBI, cfg.Flags = kv.DBI(dbi), 0
	tx.db.buckets[name] = cfg
	return nil
}

// DeleteRange removes keys in [from, to) using mdbx's native bulk range-delete,
// which cuts whole pages and branches out of the B-tree at once. to==nil deletes
// through the last key. A non-zero limit deletes at most that many keys, the first
// ones of the range, with all their values. Returns the number of key-value pairs removed.
func (tx *MdbxTx) DeleteRange(table string, from, to []byte, limit int) (uint64, error) {
	beginC, err := tx.RwCursor(table)
	if err != nil {
		return 0, err
	}
	defer beginC.Close()
	bk, _, err := beginC.Seek(from)
	if err != nil {
		return 0, err
	}
	if bk == nil {
		return 0, nil
	}

	if limit > 0 {
		k, err := tx.keyAfter(table, bk, limit)
		if err != nil {
			return 0, err
		}
		if k != nil && (to == nil || bytes.Compare(k, to) < 0) {
			to = k
		}
	}

	begin := rawCursor(beginC)
	var end *mdbx.Cursor
	endIncluding := true // nil end => delete through the last key
	if to != nil {
		endC, err := tx.RwCursor(table)
		if err != nil {
			return 0, err
		}
		defer endC.Close()
		ek, _, err := endC.Seek(to)
		if err != nil {
			return 0, err
		}
		if ek != nil {
			if bytes.Compare(bk, ek) >= 0 {
				return 0, nil // empty range
			}
			end, endIncluding = rawCursor(endC), false
		}
	}
	return begin.DeleteRange(end, endIncluding)
}

// keyAfter returns the key n keys after k, nil if the table ends before it.
func (tx *MdbxTx) keyAfter(table string, k []byte, n int) ([]byte, error) {
	st, err := tx.BucketStat(table)
	if err != nil {
		return nil, err
	}
	c, err := tx.Cursor(table)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	if _, _, err := c.Seek(k); err != nil {
		return nil, err
	}
	if err := rawCursor(c).Scroll(n, st.Depth-1); err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	k, _, err = c.Current()
	return k, err
}

func (tx *MdbxTx) DropTable(bucket string) error {
	if cfg, ok := tx.db.buckets[bucket]; !(ok && cfg.IsDeprecated) {
		return fmt.Errorf("%w, bucket: %s", kv.ErrAttemptToDeleteNonDeprecatedBucket, bucket)
	}

	return tx.dropEvenIfBucketIsNotDeprecated(bucket)
}

func (tx *MdbxTx) ExistsTable(bucket string) (bool, error) {
	if cfg, ok := tx.db.buckets[bucket]; ok {
		return cfg.DBI != NonExistingDBI, nil
	}
	return false, nil
}

func (tx *MdbxTx) Commit() error {
	if tx.tx == nil {
		return nil
	}
	defer func() {
		tx.db.unregisterLiveTx(tx, "COMMIT")
		tx.tx = nil
		tx.db.trackTxEnd()
		if tx.readOnly {
			tx.db.roTxsLimiter.Release(1)
		} else {
			runtime.UnlockOSThread()
		}
		tx.db.leakDetector.Del(tx.traceID)
	}()
	tx.closeCursors()

	tx.CollectMetrics()

	latency, err := tx.tx.Commit()
	if err != nil {
		return fmt.Errorf("label: %s, %w", tx.db.opts.label, err)
	}

	if tx.db.opts.metrics {
		dbLabel := tx.db.opts.label
		err = RecordSummaries(dbLabel, latency)
		if err != nil {
			tx.db.opts.log.Error("failed to record mdbx summaries", "err", err)
		}
		if !tx.readOnly {
			// mdbx_env_info always scans the reader table, so it runs after the write lock is released.
			tx.db.collectEnvMetrics()
		}
	}
	// Per-commit diagnostic log. Pairs with the MDBX_TX_OPEN/COMMIT/ROLLBACK
	// tracer and the CONCURRENT_TX dumper — only useful when actively
	// investigating GC / openTxs behavior. Gated behind the same env var so
	// production runs don't get a log line per chaindata commit.
	if mdbxTraceTx && tx.db.opts.label == dbcfg.ChainDB {
		openTxs := tx.db.txsCount
		tx.db.opts.log.Info(
			"[mdbx] commit",
			"whole", latency.Whole,
			"gc", latency.GCWallClock,
			"write", latency.Write,
			"sync", latency.Sync,
			"openTxs", openTxs,
			"gcLoops", latency.GCDetails.Wloops,
			"gcCoalesce", latency.GCDetails.Coalescences,
			"gcWorkRsteps", latency.GCDetails.WorkRsteps,
			"gcWorkRxpages", latency.GCDetails.WorkRxpages,
			"gcWorkCounter", latency.GCDetails.WorkCounter,
			"gcSelfRsteps", latency.GCDetails.SelfRsteps,
			"gcSelfXpages", latency.GCDetails.SelfXpages,
			"gcSelfCounter", latency.GCDetails.SelfCounter,
			"gcWipes", latency.GCDetails.Wipes,
			"gcFlushes", latency.GCDetails.Flushes,
			"gcKicks", latency.GCDetails.Kicks,
		)
		// openTxs includes the committer itself — >1 means at least one other
		// tx was held alive during this commit. Dump its stack so we can
		// identify the callsite.
		if openTxs > 1 {
			tx.db.dumpConcurrentTxs(tx)
		}
	}

	return nil
}

func (tx *MdbxTx) Rollback() {
	if tx.tx == nil {
		return
	}
	tx.closeCursors()
	t := tx.tx
	tx.tx = nil
	// The pool send stays ahead of trackTxEnd: Close waits on that count before closing
	// the env, and mdbx Reset has no close guard of its own.
	if tx.readOnly {
		tx.db.releaseRoTxn(t)
	} else {
		t.Abort()
	}
	tx.db.unregisterLiveTx(tx, "ROLLBACK")
	tx.db.trackTxEnd()
	if tx.readOnly {
		tx.db.roTxsLimiter.Release(1)
	} else {
		runtime.UnlockOSThread()
	}
	tx.db.leakDetector.Del(tx.traceID)
}

func (tx *MdbxTx) SpaceDirty() (uint64, uint64, error) {
	txInfo, err := tx.tx.Info(tx.readOnly)
	if err != nil {
		return 0, 0, err
	}

	return txInfo.SpaceDirty, tx.db.txSize, nil
}

func (tx *MdbxTx) closeCursors() {
	for _, c := range tx.toCloseMap {
		if c != nil {
			c.Close()
		}
	}
	tx.toCloseMap = nil
	tx.statelessCursors = nil
}

func (tx *MdbxTx) statelessCursor(bucket string) (kv.RwCursor, error) {
	if tx.statelessCursors == nil {
		tx.statelessCursors = make(map[string]kv.RwCursor)
	}
	c, ok := tx.statelessCursors[bucket]
	if !ok {
		var err error
		c, err = tx.RwCursor(bucket) //nolint:gocritic
		if err != nil {
			return nil, err
		}
		tx.statelessCursors[bucket] = c
	}
	return c, nil
}

func (tx *MdbxTx) Put(table string, k, v []byte) error {
	return tx.tx.Put(mdbx.DBI(tx.db.buckets[table].DBI), k, v, 0)
}

func (tx *MdbxTx) Delete(table string, k []byte) error {
	err := tx.tx.Del(mdbx.DBI(tx.db.buckets[table].DBI), k, nil)
	if mdbx.IsNotFound(err) {
		return nil
	}
	return err
}

func (tx *MdbxTx) GetOne(bucket string, k []byte) ([]byte, error) {
	v, err := tx.tx.Get(mdbx.DBI(tx.db.buckets[bucket].DBI), k)
	if mdbx.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("label: %s, table: %s, %w", tx.db.opts.label, bucket, err)
	}
	return v, err
}

func (tx *MdbxTx) Has(bucket string, key []byte) (bool, error) {
	c, err := tx.statelessCursor(bucket)
	if err != nil {
		return false, err
	}
	k, _, err := c.Seek(key)
	if err != nil {
		return false, err
	}
	return bytes.Equal(key, k), nil
}

func (tx *MdbxTx) Append(bucket string, k, v []byte) error {
	c, err := tx.statelessCursor(bucket)
	if err != nil {
		return err
	}
	return c.Append(k, v)
}

func (tx *MdbxTx) AppendDup(bucket string, k, v []byte) error {
	c, err := tx.statelessCursor(bucket)
	if err != nil {
		return err
	}
	return c.(*MdbxDupSortCursor).AppendDup(k, v)
}

func (tx *MdbxTx) IncrementSequence(bucket string, amount uint64) (uint64, error) {
	c, err := tx.statelessCursor(kv.Sequence)
	if err != nil {
		return 0, err
	}
	_, v, err := c.SeekExact([]byte(bucket))
	if err != nil {
		return 0, err
	}

	var currentV uint64 = 0
	if len(v) > 0 {
		currentV = binary.BigEndian.Uint64(v)
	}

	newVBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(newVBytes, currentV+amount)
	err = c.Put([]byte(bucket), newVBytes)
	if err != nil {
		return 0, err
	}
	return currentV, nil
}

func (tx *MdbxTx) ResetSequence(bucket string, newValue uint64) error {
	c, err := tx.statelessCursor(kv.Sequence)
	if err != nil {
		return err
	}
	newVBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(newVBytes, newValue)

	return c.Put([]byte(bucket), newVBytes)
}

func (tx *MdbxTx) ReadSequence(bucket string) (uint64, error) {
	v, err := tx.GetOne(kv.Sequence, []byte(bucket))
	if err != nil {
		return 0, err
	}

	var currentV uint64
	if len(v) > 0 {
		currentV = binary.BigEndian.Uint64(v)
	}

	return currentV, nil
}

func (tx *MdbxTx) BucketSize(name string) (uint64, error) {
	st, err := tx.BucketStat(name)
	if err != nil {
		return 0, err
	}
	return (st.LeafPages + st.BranchPages + st.OverflowPages) * tx.db.opts.pageSize.Bytes(), nil
}

func (tx *MdbxTx) BucketStat(name string) (*mdbx.Stat, error) {
	if name == "freelist" || name == "gc" || name == "free_list" {
		return tx.tx.StatDBI(mdbx.DBI(0))
	}
	if name == "root" {
		return tx.tx.StatDBI(mdbx.DBI(1))
	}
	st, err := tx.tx.StatDBI(mdbx.DBI(tx.db.buckets[name].DBI))
	if err != nil {
		return nil, fmt.Errorf("bucket: %s, %w", name, err)
	}
	return st, nil
}

func (tx *MdbxTx) DBSize() (uint64, error) {
	info, err := tx.db.env.Info(tx.tx)
	if err != nil {
		return 0, err
	}
	return info.Geo.Current, err
}

func (db *MdbxKV) DBSize() (uint64, error) {
	info, err := db.env.Info(nil)
	if err != nil {
		return 0, err
	}
	return info.Geo.Current, nil
}

func (tx *MdbxTx) RwCursor(bucket string) (kv.RwCursor, error) {
	b := tx.db.buckets[bucket]
	if b.Flags&kv.DupSort != 0 {
		return tx.RwCursorDupSort(bucket)
	}
	return tx.stdCursor(bucket)
}

func (tx *MdbxTx) Cursor(bucket string) (kv.Cursor, error) {
	return tx.RwCursor(bucket)
}

func (tx *MdbxTx) stdCursor(bucket string) (kv.RwCursor, error) {
	cfg, ok := tx.db.buckets[bucket]
	if !ok {
		return nil, fmt.Errorf("table %s not found", bucket)
	}
	c := &MdbxCursor{bucketName: bucket, toCloseMap: tx.toCloseMap, label: tx.db.opts.label, isDupSort: cfg.Flags&mdbx.DupSort != 0, id: tx.cursorID}
	tx.cursorID++

	if tx.tx == nil {
		panic("assert: tx.tx nil. seems this `tx` was Rollback'ed")
	}
	if err := c.c.Open(tx.tx, mdbx.DBI(cfg.DBI)); err != nil {
		return nil, fmt.Errorf("table: %s, %w, stack: %s", c.bucketName, err, dbg.Stack())
	}

	// add to auto-cleanup on end of transactions
	if tx.toCloseMap == nil {
		tx.toCloseMap = make(map[uint64]kv.Closer)
	}
	tx.toCloseMap[c.id] = c
	return c, nil
}

func (tx *MdbxTx) RwCursorDupSort(bucket string) (kv.RwCursorDupSort, error) {
	basicCursor, err := tx.stdCursor(bucket)
	if err != nil {
		return nil, err
	}
	return &MdbxDupSortCursor{MdbxCursor: basicCursor.(*MdbxCursor)}, nil
}

func (tx *MdbxTx) CursorDupSort(bucket string) (kv.CursorDupSort, error) {
	return tx.RwCursorDupSort(bucket)
}

func (c *MdbxCursor) First() ([]byte, []byte, error) {
	return c.Seek(nil)
}

func (c *MdbxCursor) Last() ([]byte, []byte, error) {
	k, v, err := c.c.Get(nil, nil, mdbx.Last)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil, nil
		}
		err = fmt.Errorf("failed MdbxKV cursor.Last(): %w, bucket: %s", err, c.bucketName)
		return []byte{}, nil, err
	}

	return k, v, nil
}

func (c *MdbxCursor) Seek(seek []byte) (k, v []byte, err error) {
	if len(seek) == 0 {
		k, v, err = c.c.Get(nil, nil, mdbx.First)
		if err != nil {
			if mdbx.IsNotFound(err) {
				return nil, nil, nil
			}
			return []byte{}, nil, fmt.Errorf("cursor.First: %w, bucket: %s, key: %x", err, c.bucketName, seek)
		}
		return k, v, nil
	}

	k, v, err = c.c.Get(seek, nil, mdbx.SetRange)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil, nil
		}
		return []byte{}, nil, fmt.Errorf("cursor.SetRange: %w, bucket: %s, key: %x", err, c.bucketName, seek)
	}
	return k, v, nil
}

func (c *MdbxCursor) Next() (k, v []byte, err error) {
	k, v, err = c.c.Get(nil, nil, mdbx.Next)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil, nil
		}
		return []byte{}, nil, fmt.Errorf("failed MdbxKV cursor.Next(): %w", err)
	}
	return k, v, nil
}

func (c *MdbxCursor) Prev() (k, v []byte, err error) {
	k, v, err = c.c.Get(nil, nil, mdbx.Prev)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil, nil
		}
		return []byte{}, nil, fmt.Errorf("failed MdbxKV cursor.Prev(): %w", err)
	}
	return k, v, nil
}

// Current - return key/data at current cursor position
func (c *MdbxCursor) Current() ([]byte, []byte, error) {
	k, v, err := c.c.Get(nil, nil, mdbx.GetCurrent)
	if err != nil {
		if mdbx.IsNotFound(err) || mdbx.IsNoData(err) {
			return nil, nil, nil
		}
		return []byte{}, nil, err
	}
	return k, v, nil
}

func (c *MdbxCursor) Delete(k []byte) error {
	_, _, err := c.c.Get(k, nil, mdbx.Set)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil
		}
		return err
	}

	if c.isDupSort {
		return c.c.Del(mdbx.AllDups)
	}

	return c.c.Del(mdbx.Current)
}

// DeleteCurrent This function deletes the key/data pair to which the cursor refers.
// This does not invalidate the cursor, so operations such as MDB_NEXT
// can still be used on it.
// Both MDB_NEXT and MDB_GET_CURRENT will return the same record after
// this operation.
func (c *MdbxCursor) DeleteCurrent() error             { return c.c.Del(mdbx.Current) }
func (c *MdbxCursor) PutNoOverwrite(k, v []byte) error { return c.c.Put(k, v, mdbx.NoOverwrite) }

func (c *MdbxCursor) Put(key []byte, value []byte) error {
	if err := c.c.Put(key, value, 0); err != nil {
		return fmt.Errorf("label: %s, table: %s, err: %w", c.label, c.bucketName, err)
	}
	return nil
}

func (c *MdbxCursor) SeekExact(key []byte) ([]byte, []byte, error) {
	k, v, err := c.c.Get(key, nil, mdbx.Set)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil, nil
		}
		return []byte{}, nil, err
	}
	return k, v, nil
}

// Append - speedy feature of mdbx which is not part of KV interface.
// Cast your cursor to *MdbxCursor to use this method.
// Return error - if provided data will not sorted (or bucket have old records which mess with new in sorting manner).
func (c *MdbxCursor) Append(k []byte, v []byte) error {
	if err := c.c.Put(k, v, mdbx.Append); err != nil {
		return fmt.Errorf("label: %s, bucket: %s, %w", c.label, c.bucketName, err)
	}
	return nil
}

func (c *MdbxCursor) Close() {
	if !c.c.IsClosed() {
		c.c.Close()
		delete(c.toCloseMap, c.id)
	}
}

func (c *MdbxCursor) IsClosed() bool { return c.c.IsClosed() }

type MdbxCursorPseudoDupSort struct {
	*MdbxCursor
}

func (c *MdbxCursorPseudoDupSort) DeleteExact(k1, k2 []byte) error {
	return c.Delete(k1)
}

// NextNoDup - iterate with skipping all duplicates
func (c *MdbxCursorPseudoDupSort) NextNoDup() ([]byte, []byte, error) {
	k, v, err := c.Next()
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil, nil
		}
		return []byte{}, nil, fmt.Errorf("in NextNoDup: %w", err)
	}
	return k, v, nil
}

// NextDup - iterate only over duplicates of current key
func (c *MdbxCursorPseudoDupSort) NextDup() ([]byte, []byte, error) {
	return nil, nil, nil
}

func (c *MdbxCursorPseudoDupSort) FirstDup() ([]byte, error) {
	_, v, err := c.Current()
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("in FirstDup: tbl=%s, %w", c.bucketName, err)
	}
	return v, nil
}

func (c *MdbxCursorPseudoDupSort) LastDup() ([]byte, error) {
	_, v, err := c.Current()
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("in LastDup: tbl=%s, %w", c.bucketName, err)
	}
	return v, nil
}

// DeleteCurrentDuplicates - delete all of the data items for the current key.
func (c *MdbxCursorPseudoDupSort) DeleteCurrentDuplicates() error {
	if err := c.DeleteCurrent(); err != nil {
		return fmt.Errorf("label: %s,in DeleteCurrentDuplicates: %w", c.label, err)
	}
	return nil
}

// CountDuplicates returns the number of duplicates for the current key. See mdb_cursor_count
func (c *MdbxCursorPseudoDupSort) CountDuplicates() (uint64, error) {
	return 1, nil
}

type MdbxDupSortCursor struct {
	*MdbxCursor
}

// DeleteExact - does delete
func (c *MdbxDupSortCursor) DeleteExact(k1, k2 []byte) error {
	_, _, err := c.c.Get(k1, k2, mdbx.GetBoth)
	if err != nil { // if key not found, or found another one - then nothing to delete
		if mdbx.IsNotFound(err) {
			return nil
		}
		return err
	}
	return c.c.Del(mdbx.Current)
}

func (c *MdbxDupSortCursor) SeekBothExact(key, value []byte) ([]byte, []byte, error) {
	_, v, err := c.c.Get(key, value, mdbx.GetBoth)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil, nil
		}
		return []byte{}, nil, fmt.Errorf("in SeekBothExact: %w", err)
	}
	return key, v, nil
}

func (c *MdbxDupSortCursor) SeekBothRange(key, value []byte) ([]byte, error) {
	_, v, err := c.c.Get(key, value, mdbx.GetBothRange)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("in SeekBothRange, table=%s: %w", c.bucketName, err)
	}
	return v, nil
}

func (c *MdbxDupSortCursor) DeleteBothRange(key, value []byte) error {
	_, _, err := c.c.Get(key, value, mdbx.GetBothRange)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("in SeekBothRange, table=%s: %w", c.bucketName, err)
	}
	return c.c.Del(mdbx.Current)
}

func (c *MdbxDupSortCursor) FirstDup() ([]byte, error) {
	_, v, err := c.c.Get(nil, nil, mdbx.FirstDup)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("in FirstDup: tbl=%s, %w", c.bucketName, err)
	}
	return v, nil
}

// NextDup - iterate only over duplicates of current key
func (c *MdbxDupSortCursor) NextDup() ([]byte, []byte, error) {
	k, v, err := c.c.Get(nil, nil, mdbx.NextDup)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil, nil
		}
		return []byte{}, nil, fmt.Errorf("in NextDup: %w", err)
	}
	return k, v, nil
}

// NextNoDup - iterate with skipping all duplicates
func (c *MdbxDupSortCursor) NextNoDup() ([]byte, []byte, error) {
	k, v, err := c.c.Get(nil, nil, mdbx.NextNoDup)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil, nil
		}
		return []byte{}, nil, fmt.Errorf("in NextNoDup: %w", err)
	}
	return k, v, nil
}

func (c *MdbxDupSortCursor) PrevDup() ([]byte, []byte, error) {
	k, v, err := c.c.Get(nil, nil, mdbx.PrevDup)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil, nil
		}
		return []byte{}, nil, fmt.Errorf("in PrevDup: %w", err)
	}
	return k, v, nil
}

func (c *MdbxDupSortCursor) PrevNoDup() ([]byte, []byte, error) {
	k, v, err := c.c.Get(nil, nil, mdbx.PrevNoDup)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil, nil
		}
		return []byte{}, nil, fmt.Errorf("in PrevNoDup: %w", err)
	}
	return k, v, nil
}

func (c *MdbxDupSortCursor) LastDup() ([]byte, error) {
	_, v, err := c.c.Get(nil, nil, mdbx.LastDup)
	if err != nil {
		if mdbx.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("in LastDup: %w", err)
	}
	return v, nil
}

func (c *MdbxDupSortCursor) Append(k []byte, v []byte) error {
	if err := c.c.Put(k, v, mdbx.Append|mdbx.AppendDup); err != nil {
		return fmt.Errorf("label: %s, in Append: bucket=%s, %w", c.label, c.bucketName, err)
	}
	return nil
}

func (c *MdbxDupSortCursor) AppendDup(k []byte, v []byte) error {
	if err := c.c.Put(k, v, mdbx.AppendDup); err != nil {
		return fmt.Errorf("label: %s, in AppendDup: bucket=%s, %w", c.label, c.bucketName, err)
	}
	return nil
}

func (c *MdbxDupSortCursor) PutNoDupData(k, v []byte) error {
	if err := c.c.Put(k, v, mdbx.NoDupData); err != nil {
		return fmt.Errorf("label: %s, in PutNoDupData: %w", c.label, err)
	}
	return nil
}

// PutCurrent replaces the current dup entry in-place. The cursor must be
// positioned (e.g. via SeekBothRange) on the entry to replace.
// Saves one CGo call vs DeleteCurrent()+Put() for the update path.
func (c *MdbxDupSortCursor) PutCurrent(k, v []byte) error {
	if err := c.c.PutCurrent(k, v); err != nil {
		return fmt.Errorf("label: %s, in PutCurrent: %w", c.label, err)
	}
	return nil
}

// DeleteCurrentDuplicates - delete all of the data items for the current key.
func (c *MdbxDupSortCursor) DeleteCurrentDuplicates() error {
	if err := c.c.Del(mdbx.AllDups); err != nil {
		return fmt.Errorf("label: %s,in DeleteCurrentDuplicates: %w", c.label, err)
	}
	return nil
}

// CountDuplicates returns the number of duplicates for the current key. See mdb_cursor_count
func (c *MdbxDupSortCursor) CountDuplicates() (uint64, error) {
	res, err := c.c.Count()
	if err != nil {
		return 0, fmt.Errorf("in CountDuplicates: %w", err)
	}
	return res, nil
}

func bucketSlice(b kv.TableCfg) []string {
	buckets := make([]string, 0, len(b))
	for name := range b {
		buckets = append(buckets, name)
	}
	slices.Sort(buckets)
	return buckets
}

func (tx *MdbxTx) ForEach(bucket string, fromPrefix []byte, walker func(k, v []byte) error) error {
	c, err := tx.Cursor(bucket)
	if err != nil {
		return err
	}
	defer c.Close()

	for k, v, err := c.Seek(fromPrefix); k != nil; k, v, err = c.Next() {
		if err != nil {
			return err
		}
		if err := walker(k, v); err != nil {
			return err
		}
	}
	return nil
}

func (tx *MdbxTx) Prefix(table string, prefix []byte) (stream.KV, error) {
	nextPrefix, ok := kv.NextSubtree(prefix)
	if !ok {
		return tx.Range(table, prefix, nil, order.Asc, -1)
	}
	return tx.Range(table, prefix, nextPrefix, order.Asc, -1)
}

func (tx *MdbxTx) Range(table string, fromPrefix, toPrefix []byte, asc order.By, limit int) (stream.KV, error) {
	s := &cursor2iter{ctx: tx.ctx, tx: tx, fromPrefix: fromPrefix, toPrefix: toPrefix, orderAscend: asc, limit: int64(limit), id: tx.cursorID}
	tx.cursorID++
	if tx.toCloseMap == nil {
		tx.toCloseMap = make(map[uint64]kv.Closer)
	}
	tx.toCloseMap[s.id] = s
	if err := s.init(table, tx); err != nil {
		s.Close() // it's responsibility of constructor (our) to close resource on error
		return nil, err
	}
	return s, nil
}

type cursor2iter struct {
	c  kv.Cursor
	id uint64
	tx *MdbxTx

	fromPrefix, toPrefix []byte
	orderAscend          order.By
	limit                int64
	ctx                  context.Context
	done                 bool
}

func (s *cursor2iter) init(table string, tx kv.Tx) error {
	if s.orderAscend && s.fromPrefix != nil && s.toPrefix != nil && bytes.Compare(s.fromPrefix, s.toPrefix) >= 0 {
		return fmt.Errorf("tx.Dual: %x must be lexicographicaly before %x", s.fromPrefix, s.toPrefix)
	}
	if !s.orderAscend && s.fromPrefix != nil && s.toPrefix != nil && bytes.Compare(s.fromPrefix, s.toPrefix) <= 0 {
		return fmt.Errorf("tx.Dual: %x must be lexicographicaly before %x", s.toPrefix, s.fromPrefix)
	}
	c, err := tx.Cursor(table) //nolint:gocritic
	if err != nil {
		return err
	}
	s.c = c

	var firstK []byte
	if s.fromPrefix == nil { // no initial position
		if s.orderAscend {
			firstK, _, err = s.c.First()
		} else {
			firstK, _, err = s.c.Last()
		}
		if err != nil {
			return err
		}
		s.done = firstK == nil
		return nil
	}

	if s.orderAscend {
		firstK, _, err = s.c.Seek(s.fromPrefix)
		if err != nil {
			return err
		}
		s.done = firstK == nil
		return nil
	}

	// `Seek(s.fromPrefix)` find first key with prefix `s.fromPrefix`, but we need LAST one.
	// `Seek(nextPrefix)+Prev()` will do the job.
	nextPrefix, ok := kv.NextSubtree(s.fromPrefix)
	if !ok { // end of table
		firstK, _, err = s.c.Last()
		if err != nil {
			return err
		}
		if firstK == nil {
			s.done = true
			return nil
		}

		// go to last value of this key
		if casted, ok := s.c.(kv.CursorDupSort); ok {
			_, err = casted.LastDup()
			if err != nil {
				return err
			}
		}
		return nil
	}

	firstK, _, err = s.c.Seek(nextPrefix)
	if err != nil {
		return err
	}
	if firstK == nil {
		firstK, _, err = s.c.Last()
	} else {
		firstK, _, err = s.c.Prev()
	}
	if err != nil {
		return err
	}
	if firstK == nil {
		s.done = true
		return nil
	}

	// go to last value of this key
	if casted, ok := s.c.(kv.CursorDupSort); ok {
		_, err = casted.LastDup()
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *cursor2iter) advance() (err error) {
	var k []byte
	if s.orderAscend {
		k, _, err = s.c.Next()
	} else {
		k, _, err = s.c.Prev()
	}
	if err != nil {
		return err
	}
	s.done = k == nil
	return nil
}

func (s *cursor2iter) Close() {
	if s == nil {
		return
	}
	if s.c != nil {
		s.c.Close()
		delete(s.tx.toCloseMap, s.id)
		s.c = nil
	}
}

func (s *cursor2iter) HasNext() bool {
	if s.limit == 0 { // limit reached
		return false
	}
	if s.done { // EndOfTable
		return false
	}
	if s.toPrefix == nil {
		return true
	}

	// Asc:  [from, to) AND from < to
	// Desc: [from, to) AND from > to
	k, _, err := s.c.Current()
	if err != nil || k == nil {
		return false
	}
	cmp := bytes.Compare(k, s.toPrefix)
	return (bool(s.orderAscend) && cmp < 0) || (!bool(s.orderAscend) && cmp > 0)
}

func (s *cursor2iter) Next() (k, v []byte, err error) {
	select {
	case <-s.ctx.Done():
		return nil, nil, s.ctx.Err()
	default:
	}
	s.limit--
	k, v, err = s.c.Current()
	if err != nil {
		return nil, nil, err
	}
	if err := s.advance(); err != nil {
		return nil, nil, err
	}
	return k, v, nil
}

func (tx *MdbxTx) RangeDupSort(table string, key []byte, fromPrefix, toPrefix []byte, asc order.By, limit int) (stream.KV, error) {
	s := &cursorDup2iter{ctx: tx.ctx, tx: tx, key: key, fromPrefix: fromPrefix, toPrefix: toPrefix, orderAscend: bool(asc), limit: int64(limit), id: tx.cursorID}
	tx.cursorID++
	if tx.toCloseMap == nil {
		tx.toCloseMap = make(map[uint64]kv.Closer)
	}
	tx.toCloseMap[s.id] = s
	if err := s.init(table, tx); err != nil {
		s.Close() // it's responsibility of constructor (our) to close resource on error
		return nil, err
	}
	if !s.done {
		var err error
		if _, s.v, err = s.c.Current(); err != nil {
			s.Close()
			return nil, err
		}
		s.done = s.v == nil
	}
	return s, nil
}

type cursorDup2iter struct {
	c  kv.CursorDupSort
	id uint64
	tx *MdbxTx

	key                  []byte
	fromPrefix, toPrefix []byte
	orderAscend          bool
	limit                int64
	ctx                  context.Context
	done                 bool
	v                    []byte // value under the cursor, the next one to return: read once per move, not on every HasNext and Next
}

func (s *cursorDup2iter) init(table string, tx kv.Tx) error {
	if s.orderAscend && s.fromPrefix != nil && s.toPrefix != nil && bytes.Compare(s.fromPrefix, s.toPrefix) >= 0 {
		return fmt.Errorf("tx.Dual: %x must be lexicographicaly before %x", s.fromPrefix, s.toPrefix)
	}
	if !s.orderAscend && s.fromPrefix != nil && s.toPrefix != nil && bytes.Compare(s.fromPrefix, s.toPrefix) <= 0 {
		return fmt.Errorf("tx.Dual: %x must be lexicographicaly before %x", s.toPrefix, s.fromPrefix)
	}
	c, err := tx.CursorDupSort(table) //nolint:gocritic
	if err != nil {
		return err
	}
	s.c = c
	k, _, err := c.SeekExact(s.key)
	if err != nil {
		return err
	}
	if k == nil {
		s.done = true
		return nil
	}

	var firstV []byte
	if s.fromPrefix == nil { // no initial position
		if s.orderAscend {
			firstV, err = s.c.FirstDup()
		} else {
			firstV, err = s.c.LastDup()
		}
		if err != nil {
			return err
		}
		s.done = firstV == nil
		return nil
	}

	if s.orderAscend {
		firstV, err = s.c.SeekBothRange(s.key, s.fromPrefix)
		if err != nil {
			return err
		}
		s.done = firstV == nil
		return nil
	}

	// to find LAST dup with given prefix (descending):
	nextSubtree, ok := kv.NextSubtree(s.fromPrefix)
	if !ok {
		firstV, err = s.c.LastDup()
		if err != nil {
			return err
		}
		s.done = firstV == nil
		return nil
	}

	firstV, err = s.c.SeekBothRange(s.key, nextSubtree)
	if err != nil {
		return err
	}
	if firstV != nil {
		_, firstV, err = s.c.PrevDup()
		if err != nil {
			return err
		}
		s.done = firstV == nil
		return nil
	}

	k, _, err = s.c.SeekExact(s.key)
	if err != nil {
		return err
	}
	if k == nil {
		s.done = true
		return nil
	}
	firstV, err = s.c.LastDup()
	if err != nil {
		return err
	}
	s.done = firstV == nil
	return nil
}

func (s *cursorDup2iter) advance() (err error) {
	var k []byte
	if s.orderAscend {
		k, s.v, err = s.c.NextDup()
	} else {
		k, s.v, err = s.c.PrevDup()
	}
	if err != nil {
		return err
	}
	s.done = k == nil
	return nil
}

func (s *cursorDup2iter) CanSeekValue() bool { return s.limit < 0 }

// SeekValue moves to the first value >= v (asc) or <= v (desc) with a B-tree search; it never moves backwards.
func (s *cursorDup2iter) SeekValue(v []byte) (err error) {
	if s.done {
		return nil
	}
	if err := s.refresh(); err != nil {
		return err
	}
	if c := bytes.Compare(s.v, v); (s.orderAscend && c >= 0) || (!s.orderAscend && c <= 0) {
		return nil
	}
	nv, err := s.c.SeekBothRange(s.key, v)
	if err != nil {
		return err
	}
	// desc: the last value <= v is before the first value >= v, which exists because s.v > v
	if !s.orderAscend && nv != nil && !bytes.Equal(nv, v) {
		if _, nv, err = s.c.PrevDup(); err != nil {
			return err
		}
	}
	s.v, s.done = nv, nv == nil
	return nil
}

// refresh re-reads the cached value on a RwTx: a write can move the page it points into.
func (s *cursorDup2iter) refresh() (err error) {
	if s.tx.readOnly {
		return nil
	}
	_, s.v, err = s.c.Current()
	return err
}

func (s *cursorDup2iter) Close() {
	if s == nil {
		return
	}
	if s.c != nil {
		s.c.Close()
		delete(s.tx.toCloseMap, s.id)
		s.c = nil
	}
}

func (s *cursorDup2iter) HasNext() bool {
	if s.limit == 0 { // limit reached
		return false
	}
	if s.done { // EndOfTable
		return false
	}
	if s.toPrefix == nil {
		return true
	}

	// Asc:  [from, to) AND from < to
	// Desc: [from, to) AND from > to
	if s.refresh() != nil || s.v == nil {
		return false
	}
	cmp := bytes.Compare(s.v, s.toPrefix)
	return (s.orderAscend && cmp < 0) || (!s.orderAscend && cmp > 0)
}

func (s *cursorDup2iter) Next() (k, v []byte, err error) {
	select {
	case <-s.ctx.Done():
		return nil, nil, s.ctx.Err()
	default:
	}
	s.limit--
	if err := s.refresh(); err != nil {
		return nil, nil, err
	}
	v = s.v
	if err := s.advance(); err != nil {
		return nil, nil, err
	}
	return s.key, v, nil
}

func (tx *MdbxTx) ForAmount(bucket string, fromPrefix []byte, amount uint32, walker func(k, v []byte) error) error {
	if amount == 0 {
		return nil
	}
	c, err := tx.Cursor(bucket)
	if err != nil {
		return err
	}
	defer c.Close()

	for k, v, err := c.Seek(fromPrefix); k != nil && amount > 0; k, v, err = c.Next() {
		if err != nil {
			return err
		}
		if err := walker(k, v); err != nil {
			return err
		}
		amount--
	}
	return nil
}

func (tx *MdbxTx) CHandle() unsafe.Pointer {
	return tx.tx.CHandle()
}
