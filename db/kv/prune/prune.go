package prune

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"time"

	"github.com/erigontech/mdbx-go/mdbx"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
)

type Stat struct {
	MinTxNum         uint64
	MaxTxNum         uint64
	PruneCountTx     uint64
	PruneCountValues uint64
	ScanCountKeys    uint64
	DupsDeleted      uint64
	LastPrunedValue  []byte
	LastPrunedKey    []byte
	KeyProgress      Progress
	ValueProgress    Progress
	TxFrom           uint64
	TxTo             uint64
}

type Progress int

const (
	First Progress = iota
	InProgress
	Done
)

func (p Progress) String() string {
	switch p {
	case First:
		return "First"
	case InProgress:
		return "InProgress"
	case Done:
		return "Done"
	default:
		return "Unknown"
	}
}

type StorageMode int

const (
	DefaultStorageMode StorageMode = iota
	KeyStorageMode
	PrefixValStorageMode // TODO: change name
	StepValueStorageMode
	StepKeyStorageMode
	ValueOffset8StorageMode // txNum at val[8:16], used by TxLookup
)

const logPollEvery = 1024

func HashSeekingPrune(
	ctx context.Context,
	name, filenameBase, tmp string,
	txFrom, txTo, limit, stepSize uint64,
	logEvery *time.Ticker,
	logger log.Logger,
	keysCursor kv.RwCursorDupSort, valDelCursor kv.PseudoDupSortRwCursor,
	asserts bool,
	mode StorageMode,
) (*Stat, error) {
	stat := &Stat{MinTxNum: math.MaxUint64}
	start := time.Now()

	if limit == 0 { // limits amount of txn to be pruned
		limit = math.MaxUint64
	}

	collector := etl.NewCollectorWithAllocator(filenameBase+".prune.ii", tmp, etl.SmallSortableBuffers, logger)
	defer collector.Close()
	collector.LogLvl(log.LvlTrace)
	collector.SortAndFlushInBackground(true)

	var txKey [8]byte
	binary.BigEndian.PutUint64(txKey[:], txFrom)

	// Invariant: if some `txNum=N` pruned - it's pruned Fully
	// Means: can use DeleteCurrentDuplicates all values of given `txNum`
	for k, v, err := keysCursor.Seek(txKey[:]); k != nil; k, v, err = keysCursor.NextNoDup() {
		if err != nil {
			return nil, fmt.Errorf("iterate over %s index keys: %w", filenameBase, err)
		}
		txNum := binary.BigEndian.Uint64(k)
		if txNum >= txTo || limit == 0 {
			break
		}
		if asserts && txNum < txFrom {
			panic(fmt.Errorf("assert: index pruning txn=%d [%d-%d)", txNum, txFrom, txTo))
		}

		limit--
		stat.MinTxNum = min(stat.MinTxNum, txNum)
		stat.MaxTxNum = max(stat.MaxTxNum, txNum)

		for ; v != nil; _, v, err = keysCursor.NextDup() {
			if err != nil {
				return nil, fmt.Errorf("iterate over %s index keys: %w", filenameBase, err)
			}
			if err := collector.Collect(v, k); err != nil {
				return nil, err
			}
		}

		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}

	loadErr := collector.Load(nil, "", func(key, txnm []byte, table etl.CurrentTableReader, next etl.LoadNextFunc) error {
		switch mode {
		case KeyStorageMode:
			//seek := make([]byte, 8, 256)
			seek := append(bytes.Clone(key), txnm...)
			if err := valDelCursor.Delete(seek); err != nil {
				return err
			}
		case PrefixValStorageMode:
			vv, err := valDelCursor.(kv.RwCursorDupSort).SeekBothRange(key, txnm)
			if err != nil {
				return err
			}
			if len(vv) < 8 {
				return fmt.Errorf("prune history %s got invalid value length: %d < 8", filenameBase, len(vv))
			}
			if vtx := binary.BigEndian.Uint64(vv); vtx != binary.BigEndian.Uint64(txnm) {
				return fmt.Errorf("prune history %s got invalid txNum: found %d != %d wanted", filenameBase, vtx, binary.BigEndian.Uint64(txnm))
			}
			if err := valDelCursor.DeleteCurrent(); err != nil {
				return err
			}
		case DefaultStorageMode:
			if err := valDelCursor.DeleteExact(key, txnm); err != nil {
				return err
			}
		}
		stat.PruneCountValues++

		if stat.PruneCountValues%logPollEvery == 0 {
			select {
			case <-logEvery.C:
				txNum := binary.BigEndian.Uint64(txnm)
				logger.Info("[snapshots] prune index", "name", filenameBase, "prunedTx", stat.PruneCountTx,
					"prunedValues", stat.PruneCountValues,
					"steps", fmt.Sprintf("%.2f-%.2f", float64(txFrom)/float64(stepSize), float64(txNum)/float64(stepSize)))
			default:
			}
		}
		return nil
	}, etl.TransformArgs{Quit: ctx.Done()})

	if stat.MinTxNum != math.MaxUint64 {
		binary.BigEndian.PutUint64(txKey[:], stat.MinTxNum)
		// This deletion iterator goes last to preserve invariant: if some `txNum=N` pruned - it's pruned Fully
		for txnb, _, err := keysCursor.Seek(txKey[:]); txnb != nil; txnb, _, err = keysCursor.NextNoDup() {
			if err != nil {
				return nil, fmt.Errorf("iterate over %s index keys: %w", filenameBase, err)
			}
			if binary.BigEndian.Uint64(txnb) > stat.MaxTxNum {
				break
			}
			stat.PruneCountTx++
			if err := keysCursor.Delete(txnb); err != nil {
				return nil, err
			}
		}
	}

	logger.Debug("hash prune res", "name", name, "txFrom", txFrom, "txTo", txTo, "limit", limit, "keys", stat.PruneCountTx, "vals", stat.PruneCountValues, "spent ms", time.Since(start).Milliseconds())

	return stat, loadErr
}

type StartPos struct {
	StartKey []byte
	StartVal []byte
}

// nativeDupsPruner and nativeKeysPruner are cursors that run a prune loop in
// native code. One call handles many keys, where the Go loops cost several cgo
// calls per key.
type nativeDupsPruner interface {
	PruneDups(numOffset uint, invert bool, lo, hi, maxKeys uint64) (mdbx.PruneDupsResult, error)
}

type nativeKeysPruner interface {
	PruneKeysBelow(hi, maxKeys uint64) (deleted uint64, done bool, err error)
}

// nativePruneBatch is the number of keys per native call. It bounds the time
// between two cancellation checks.
const nativePruneBatch = 4096

// valueNum tells where the values of a table keep the number that decides pruning.
type valueNum struct {
	offset uint   // position of the big-endian uint64 inside the value
	invert bool   // the number is stored bit-inverted
	scale  uint64 // txNum = number * scale
}

// valueNumOf returns false for the modes that keep the number in the key.
func valueNumOf(mode StorageMode, stepSize uint64) (valueNum, bool) {
	switch mode {
	case PrefixValStorageMode, DefaultStorageMode:
		return valueNum{scale: 1}, true
	case ValueOffset8StorageMode:
		return valueNum{offset: 8, scale: 1}, true
	case StepValueStorageMode:
		return valueNum{invert: true, scale: stepSize}, stepSize > 0
	default:
		return valueNum{}, false
	}
}

func ceilDiv(a, b uint64) uint64 {
	if a == 0 {
		return 0
	}
	return (a-1)/b + 1
}

// pruneKeysNative deletes the keys below txTo, starting at the key the cursor
// rests on. It returns the key to resume from when ctx stops it, and nil when
// it finished.
func pruneKeysNative(ctx context.Context, native nativeKeysPruner, keysCursor kv.RwCursorDupSort, txTo uint64, stat *Stat) (resumeKey []byte, err error) {
	for {
		if ctx.Err() != nil {
			k, _, err := keysCursor.Current()
			if err != nil {
				return nil, err
			}
			return bytes.Clone(k), nil
		}
		deleted, done, err := native.PruneKeysBelow(txTo, nativePruneBatch)
		if err != nil {
			return nil, err
		}
		stat.PruneCountTx += deleted
		if done {
			return nil, nil
		}
	}
}

// pruneDupsNative deletes the values in [txFrom, txTo), starting at the key the
// cursor rests on. It returns the key to resume from when ctx stops it, and nil
// when it finished.
func pruneDupsNative(ctx context.Context, native nativeDupsPruner, valDelCursor kv.PseudoDupSortRwCursor, num valueNum, txFrom, txTo uint64, stat *Stat, logProgress func()) (resumeKey []byte, err error) {
	lo, hi := ceilDiv(txFrom, num.scale), ceilDiv(txTo, num.scale)
	for {
		if ctx.Err() != nil {
			k, _, err := valDelCursor.Current()
			if err != nil {
				return nil, err
			}
			return bytes.Clone(k), nil
		}
		r, err := native.PruneDups(num.offset, num.invert, lo, hi, nativePruneBatch)
		if err != nil {
			return nil, err
		}
		stat.ScanCountKeys += r.ScannedKeys
		stat.PruneCountValues += r.DeletedVals
		stat.DupsDeleted += r.DeletedDups
		if r.DeletedVals > 0 {
			stat.MinTxNum = min(stat.MinTxNum, r.MinNum*num.scale)
			stat.MaxTxNum = max(stat.MaxTxNum, r.MaxNum*num.scale)
		}
		if r.Done {
			return nil, nil
		}
		logProgress()
	}
}

func TableScanningPrune(
	ctx context.Context,
	name, filenameBase string,
	txFrom, txTo, stepSize uint64,
	logEvery *time.Ticker,
	logger log.Logger,
	keysCursor kv.RwCursorDupSort, valDelCursor kv.PseudoDupSortRwCursor,
	prevStat *Stat,
	mode StorageMode,
) (stat *Stat, err error) {
	stat = &Stat{MinTxNum: math.MaxUint64}
	start := time.Now()
	defer func() {
		logger.Trace("scan prune res", "name", name, "txFrom", txFrom, "txTo", txTo, "keys",
			stat.PruneCountTx, "vals", stat.PruneCountValues, "dups", stat.DupsDeleted,
			"spent ms", time.Since(start).Milliseconds(),
			"key prune status", stat.KeyProgress.String(),
			"val prune status", stat.ValueProgress.String())
	}()

	var throttling *time.Duration
	if v := ctx.Value("throttle"); v != nil {
		throttling = v.(*time.Duration)
	}

	// invalidate progress if new params here
	if !(prevStat.TxFrom == txFrom && prevStat.TxTo == txTo) {
		prevStat.ValueProgress = First
		if keysCursor != nil {
			prevStat.KeyProgress = First
		}
	}

	keyCursorPosition := &StartPos{}
	if keysCursor != nil {
		if prevStat.KeyProgress == InProgress {
			keyCursorPosition.StartKey, keyCursorPosition.StartVal, err = keysCursor.Seek(prevStat.LastPrunedKey) //nolint:govet
		} else if prevStat.KeyProgress == First {
			var txKey [8]byte
			binary.BigEndian.PutUint64(txKey[:], txFrom)
			keyCursorPosition.StartKey, _, err = keysCursor.Seek(txKey[:])
		}
	}

	if native, ok := keysCursor.(nativeKeysPruner); ok && throttling == nil && prevStat.KeyProgress != Done && keyCursorPosition.StartKey != nil {
		if err != nil {
			return nil, fmt.Errorf("iterate over %s index keys: %w", filenameBase, err)
		}
		resumeKey, err := pruneKeysNative(ctx, native, keysCursor, txTo, stat)
		if err != nil {
			return nil, fmt.Errorf("iterate over %s index keys: %w", filenameBase, err)
		}
		if resumeKey != nil {
			stat.LastPrunedKey = resumeKey
			stat.KeyProgress = InProgress
			return stat, nil
		}
	} else if prevStat.KeyProgress != Done {
		txnb := bytes.Clone(keyCursorPosition.StartKey)
		// This deletion iterator goes last to preserve invariant: if some `txNum=N` pruned - it's pruned Fully
		for ; txnb != nil; txnb, _, err = keysCursor.NextNoDup() {
			if err != nil {
				return nil, fmt.Errorf("iterate over %s index keys: %w", filenameBase, err)
			}
			select {
			case <-ctx.Done():
				stat.LastPrunedKey = bytes.Clone(txnb)
				stat.KeyProgress = InProgress
				return stat, nil
			default:
			}
			txNum := binary.BigEndian.Uint64(txnb)
			if txNum >= txTo {
				break
			}
			stat.PruneCountTx++
			if throttling != nil {
				time.Sleep(*throttling)
			}
			//println("key", hex.EncodeToString(txnb), "value", hex.EncodeToString(val))
			if err := keysCursor.DeleteCurrentDuplicates(); err != nil {
				return nil, err
			}
		}
	}

	stat.KeyProgress = Done
	stat.LastPrunedKey = nil

	if valDelCursor == nil { // the caller prunes values and owns their progress
		stat.ValueProgress, stat.LastPrunedValue = prevStat.ValueProgress, prevStat.LastPrunedValue
		return stat, nil
	}

	// Invariant: if some `txNum=N` pruned - it's pruned Fully
	// Means: can use DeleteCurrentDuplicates all values of given `txNum`
	txNumGetter := func(key, val []byte) uint64 { // key == valCursor key, val – usually txnum
		switch mode {
		case KeyStorageMode:
			return binary.BigEndian.Uint64(key[len(key)-8:])
		case PrefixValStorageMode:
			return binary.BigEndian.Uint64(val)
		case StepValueStorageMode:
			return kv.Step(^binary.BigEndian.Uint64(val)).ToTxNum(stepSize)
		case StepKeyStorageMode:
			return kv.Step(^binary.BigEndian.Uint64(key[len(key)-8:])).ToTxNum(stepSize)
		case DefaultStorageMode:
			return binary.BigEndian.Uint64(val)
		case ValueOffset8StorageMode:
			return binary.BigEndian.Uint64(val[8:])
		default:
			return 0
		}
	}

	lastVal, err := tableScanningPrune(ctx, stat, filenameBase, txFrom, txTo, stepSize, mode, txNumGetter, valDelCursor, keysCursor, throttling, logEvery, logger, prevStat.ValueProgress, prevStat.LastPrunedValue)
	if err != nil {
		return nil, err
	}
	if lastVal != nil {
		stat.LastPrunedValue = lastVal
		stat.ValueProgress = InProgress
	} else {
		stat.LastPrunedValue = nil
		stat.ValueProgress = Done
	}
	return stat, nil
}

// tableScanningPrune scans values and deletes those in [txFrom, txTo).
// Returns the last cursor position (non-nil) if interrupted by ctx, or nil if completed.
func tableScanningPrune(
	ctx context.Context,
	stat *Stat,
	filenameBase string,
	txFrom, txTo, stepSize uint64,
	mode StorageMode,
	txNumGetter func(key, val []byte) uint64,
	valDelCursor kv.PseudoDupSortRwCursor,
	keysCursor kv.RwCursorDupSort,
	throttling *time.Duration,
	logEvery *time.Ticker,
	logger log.Logger,
	valueProgress Progress,
	lastPrunedValue []byte,
) (interrupted []byte, err error) {
	var val, txNumBytes []byte
	switch valueProgress {
	case InProgress:
		val, txNumBytes, err = valDelCursor.Seek(lastPrunedValue)
	case First:
		val, txNumBytes, err = valDelCursor.First()
	default: // Done or unknown — nothing to scan
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("cursor position %s: %w", filenameBase, err)
	}
	logProgress := func() {
		select {
		case <-logEvery.C:
			args := []any{"name", filenameBase, "scanned keys", stat.ScanCountKeys, "pruned values", stat.PruneCountValues}
			if keysCursor != nil {
				args = append(args, "pruned tx", stat.PruneCountTx)
			}
			args = append(args, "val status", stat.ValueProgress.String())
			logger.Info("[snapshots] prune index", args...)
		default:
		}
	}

	if native, ok := valDelCursor.(nativeDupsPruner); ok && throttling == nil && val != nil {
		if num, ok := valueNumOf(mode, stepSize); ok {
			resumeKey, err := pruneDupsNative(ctx, native, valDelCursor, num, txFrom, txTo, stat, logProgress)
			if err != nil {
				return nil, fmt.Errorf("iterate over %s index keys: %w", filenameBase, err)
			}
			return resumeKey, nil
		}
	}

	var polls int
	var walkKey []byte
	for ; val != nil; val, txNumBytes, err = valDelCursor.NextNoDup() {
		if err != nil {
			return nil, fmt.Errorf("iterate over %s index keys: %w", filenameBase, err)
		}

		if ctx.Err() != nil {
			return bytes.Clone(val), nil
		}
		stat.ScanCountKeys++

		// Different storage modes have different dup-iteration orders:
		//   - StepValueStorageMode (^step||val): FirstDup = newest, LastDup = oldest
		//   - PrefixValStorageMode (txNum||val): FirstDup = oldest, LastDup = newest
		// Be encoding-agnostic: read both endpoints, derive min/max, and infer
		// iteration direction (firstIsOldest) for the selective branch's break.
		txNumAtFirst := txNumGetter(val, txNumBytes)

		lastDupTxNumB, err := valDelCursor.LastDup()
		if err != nil {
			return nil, fmt.Errorf("LastDup iterate over %s index keys: %w", filenameBase, err)
		}
		txNumAtLast := txNumGetter(val, lastDupTxNumB)

		minTxNum, maxTxNum := txNumAtFirst, txNumAtLast
		firstIsOldest := txNumAtFirst <= txNumAtLast
		if !firstIsOldest {
			minTxNum, maxTxNum = maxTxNum, minTxNum
		}

		// All dups outside [txFrom, txTo): nothing to prune for this key.
		if maxTxNum < txFrom || minTxNum >= txTo {
			continue
		}

		// All dups in prune range [txFrom, txTo): safe bulk delete.
		// Stats reflect what is actually deleted: the full [minTxNum, maxTxNum] span.
		if minTxNum >= txFrom && maxTxNum < txTo {
			if throttling != nil {
				time.Sleep(*throttling)
			}
			dups, err := valDelCursor.CountDuplicates()
			if err != nil {
				return nil, fmt.Errorf("count dups %s: %w", filenameBase, err)
			}
			err = valDelCursor.DeleteCurrentDuplicates()
			if err != nil {
				return nil, fmt.Errorf("iterate over %s index keys: %w", filenameBase, err)
			}
			if dups > 1 {
				stat.DupsDeleted += dups
			}
			stat.PruneCountValues += dups
			stat.MinTxNum = min(stat.MinTxNum, minTxNum)
			stat.MaxTxNum = max(stat.MaxTxNum, maxTxNum)
			goto nextKey
		}

		// Partial overlap: iterate dups and delete those in range.
		// Stats are updated only for actually-deleted dups (per-dup below) so
		// out-of-range survivors don't inflate Min/MaxTxNum.
		// Order-aware early-break preserves the optimization from before the fix:
		//   - firstIsOldest (PrefixVal): once we cross txTo, all remaining are newer.
		//   - !firstIsOldest (StepValue): once we cross under txFrom, all are older.
		{
			walkKey = append(walkKey[:0], val...)
			_, err = valDelCursor.FirstDup()
			if err != nil {
				return nil, fmt.Errorf("FirstDup iterate over %s index keys: %w", filenameBase, err)
			}
			for ; txNumBytes != nil; _, txNumBytes, err = valDelCursor.NextDup() {
				if err != nil {
					return nil, fmt.Errorf("iterate over %s index keys: %w", filenameBase, err)
				}
				txNumDup := txNumGetter(walkKey, txNumBytes)
				if firstIsOldest {
					if txNumDup < txFrom {
						continue
					}
					if txNumDup >= txTo {
						break
					}
				} else {
					if txNumDup >= txTo {
						continue
					}
					if txNumDup < txFrom {
						break
					}
				}
				stat.MinTxNum = min(stat.MinTxNum, txNumDup)
				stat.MaxTxNum = max(stat.MaxTxNum, txNumDup)
				if err := valDelCursor.DeleteCurrent(); err != nil {
					return nil, err
				}
				stat.PruneCountValues++
			}
			// Check throttle/ctx only AFTER all in-range dups for this key are deleted,
			// to keep per-key deletions atomic (no interrupt between newer/older dup).
			if throttling != nil {
				time.Sleep(*throttling)
			}
			if ctx.Err() != nil {
				stat.LastPrunedValue = bytes.Clone(walkKey)
				stat.ValueProgress = InProgress
				return bytes.Clone(walkKey), nil
			}
		}
	nextKey:

		polls++
		if polls%logPollEvery == 0 {
			logProgress()
		}
	}

	return nil, nil
}
