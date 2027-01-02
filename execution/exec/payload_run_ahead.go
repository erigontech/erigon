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

package exec

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
)

const (
	runAheadMinGas       = 4_000_000
	runAheadWorkers      = 4
	runAheadLoaders      = 8
	runAheadRounds       = 4
	runAheadAccountReads = 8
	runAheadQueue        = 1024
	runAheadHints        = 1024
)

type runAheadConfig struct {
	reader dbservices.CanonicalReader
	config *chain.Config
	engine rules.EngineReader
}

func (bra *BlockReadAheader) SetRunAhead(reader dbservices.CanonicalReader, config *chain.Config, engine rules.EngineReader) {
	bra.runAhead = &runAheadConfig{reader: reader, config: config, engine: engine}
}

type runAheadKey struct {
	domain kv.Domain
	key    []byte
	loads  *sync.WaitGroup
}

func nextRunAheadKey(queue, hints <-chan runAheadKey) (k runAheadKey, ok bool) {
	select {
	case k, ok = <-queue:
		return k, ok
	default:
	}
	select {
	case k, ok = <-queue:
	case k, ok = <-hints:
	}
	return k, ok
}

func hintCalldataAddresses(data []byte, hints chan<- runAheadKey) {
	seen := map[common.Address]struct{}{}
	for i := 0; i+32 <= len(data); i += 4 {
		padding, addr := data[i:i+12], data[i+12:i+32]
		padded := binary.BigEndian.Uint64(padding) == 0 && binary.BigEndian.Uint32(padding[8:]) == 0
		if !padded || binary.BigEndian.Uint32(addr) == 0 || binary.BigEndian.Uint64(addr[8:]) == 0 {
			continue
		}
		if _, ok := seen[common.Address(addr)]; ok {
			continue
		}
		if len(seen) == runAheadHints {
			return
		}
		seen[common.Address(addr)] = struct{}{}
		select {
		case hints <- runAheadKey{domain: kv.AccountsDomain, key: addr}:
		default:
			return
		}
	}
}

type runAheadGetter struct {
	*cachePopulatingGetter
	ctx   context.Context
	queue chan<- runAheadKey
	loads sync.WaitGroup
	asked map[string]struct{}

	pc           uint64
	slots        map[uint64][]byte
	lastAddr     common.Address
	lastAccount  []byte
	accountReads int
	guessing     bool
	guessed      map[common.Address]common.Address
}

func (g *runAheadGetter) startRound() {
	g.slots = map[uint64][]byte{}
	g.guessed = map[common.Address]common.Address{}
	g.accountReads = 0
	g.guessing = false
}

func (g *runAheadGetter) guess(domain kv.Domain, key []byte) ([]byte, bool) {
	if domain == kv.StorageDomain {
		value, ok := g.slots[g.pc]
		return value, ok
	}
	if g.accountReads < runAheadAccountReads {
		g.accountReads++
		return nil, false
	}
	g.guessed[common.Address(key)] = g.lastAddr
	return g.lastAccount, true
}

func (g *runAheadGetter) ask(domain kv.Domain, key []byte) {
	if _, ok := g.asked[string(key)]; ok {
		return
	}
	g.asked[string(key)] = struct{}{}
	g.loads.Add(1)
	g.queue <- runAheadKey{domain: domain, key: bytes.Clone(key), loads: &g.loads}
}

func (g *runAheadGetter) GetLatest(domain kv.Domain, key []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if err := g.ctx.Err(); err != nil {
		return nil, 0, err
	}
	if domain != kv.StorageDomain && domain != kv.AccountsDomain {
		return g.cachePopulatingGetter.GetLatest(domain, key, opts)
	}
	if _, _, ok := g.view.GetVisible(domain, key); !ok {
		if value, ok := g.guess(domain, key); ok {
			g.guessing = true
			g.ask(domain, key)
			return value, 0, nil
		}
	}
	value, step, err := g.cachePopulatingGetter.GetLatest(domain, key, opts)
	if err != nil {
		return nil, 0, err
	}
	if domain == kv.StorageDomain {
		g.slots[g.pc] = bytes.Clone(value)
	} else {
		g.lastAddr, g.lastAccount = common.Address(key), bytes.Clone(value)
	}
	return value, step, nil
}

func (g *runAheadGetter) GetCode(addr []byte, txNum uint64) ([]byte, bool, error) {
	if source, ok := g.guessed[common.Address(addr)]; ok {
		return g.cachePopulatingGetter.GetCode(source[:], txNum)
	}
	return g.cachePopulatingGetter.GetCode(addr, txNum)
}

func (g *runAheadGetter) GetCodeSize(addr []byte, txNum uint64) (int, bool, error) {
	code, found, err := g.GetCode(addr, txNum)
	return len(code), found, err
}

func heavyTxns(txns types.Transactions) types.Transactions {
	var heavy types.Transactions
	for _, txn := range txns {
		if gas := txn.GetGasLimit(); txn.GetTo() != nil && gas >= runAheadMinGas && gas <= params.MaxTxnGasLimit {
			heavy = append(heavy, txn)
		}
	}
	slices.SortStableFunc(heavy, func(a, b types.Transaction) int { return cmp.Compare(b.GetGasLimit(), a.GetGasLimit()) })
	return heavy
}

func (bra *BlockReadAheader) runHeavyTxns(ctx context.Context, db kv.TemporalRoDB, header *types.Header, txns types.Transactions, workers int) error {
	if bra.runAhead == nil || bra.stateCache == nil {
		return nil
	}
	heavy := heavyTxns(txns)
	if len(heavy) == 0 {
		return nil
	}
	if header.ExcessBlobGas != nil {
		if _, err := misc.GetBlobGasPrice(bra.runAhead.config, *header.ExcessBlobGas, header.Time); err != nil {
			return nil
		}
	}
	start := time.Now()
	queue := make(chan runAheadKey, runAheadQueue)
	hints := make(chan runAheadKey, runAheadHints)
	var next, rounds, loaded atomic.Int64
	ctx = kv.WithNonBlockingAcquire(ctx)
	runners, runCtx := errgroup.WithContext(ctx)
	for range min(runAheadWorkers, workers, len(heavy)) {
		runners.Go(func() error {
			err := db.ViewTemporal(runCtx, func(tx kv.TemporalTx) error {
				for i := int(next.Add(1) - 1); i < len(heavy); i = int(next.Add(1) - 1) {
					if err := runCtx.Err(); err != nil {
						return err
					}
					n, err := bra.runHeavyTxn(runCtx, tx, header, heavy[i], queue, hints)
					rounds.Add(int64(n))
					if err != nil {
						return err
					}
				}
				return nil
			})
			if errors.Is(err, kv.ErrReadTxLimitExceeded) {
				return nil
			}
			return err
		})
	}
	errs := make([]error, min(runAheadLoaders, workers))
	var loaders sync.WaitGroup
	var alive atomic.Int64
	alive.Store(int64(len(errs)))
	for i := range errs {
		loaders.Go(func() {
			errs[i] = bra.loadRunAheadKeys(ctx, db, queue, hints, &loaded)
			if alive.Add(-1) == 0 {
				for k := range queue {
					k.loads.Done()
				}
			}
		})
	}
	err := runners.Wait()
	close(queue)
	loaders.Wait()
	err = firstFailure(err, firstFailure(errs...))
	log.Debug("[run ahead] payload", "blockNum", header.Number.Uint64(), "txs", len(heavy), "rounds", rounds.Load(), "loaded", loaded.Load(), "elapsed", time.Since(start), "err", err)
	return err
}

func (bra *BlockReadAheader) loadRunAheadKeys(ctx context.Context, db kv.TemporalRoDB, queue chan runAheadKey, hints <-chan runAheadKey, loaded *atomic.Int64) error {
	k, ok := nextRunAheadKey(queue, hints)
	if !ok {
		return nil
	}
	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		if k.loads != nil {
			select {
			case queue <- k:
			default:
				k.loads.Done()
			}
		}
		return err
	}
	defer tx.Rollback()
	getter := readAheadGetter(tx, bra.stateCache, true)
	for ; ok; k, ok = nextRunAheadKey(queue, hints) {
		err := loadRunAheadKey(ctx, getter, k)
		if k.loads != nil {
			k.loads.Done()
		}
		if err != nil {
			return err
		}
		loaded.Add(1)
	}
	return nil
}

func loadRunAheadKey(ctx context.Context, getter execctxapi.StateGetter, k runAheadKey) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, _, err := getter.GetLatest(k.domain, k.key, kv.GetLatestOptions{}); err != nil || k.domain != kv.AccountsDomain {
		return err
	}
	_, _, err := getter.GetCode(k.key, 0)
	return err
}

func copyTxn(txn types.Transaction) (types.Transaction, error) {
	var encoded bytes.Buffer
	if err := txn.MarshalBinary(&encoded); err != nil {
		return nil, err
	}
	return types.DecodeTransaction(encoded.Bytes())
}

func (bra *BlockReadAheader) runHeavyTxn(ctx context.Context, tx kv.TemporalTx, header *types.Header, txn types.Transaction, queue, hints chan<- runAheadKey) (rounds int, err error) {
	txn, err = copyTxn(txn)
	if err != nil {
		return 0, nil
	}
	populating, ok := readAheadGetter(tx, bra.stateCache, true).(*cachePopulatingGetter)
	if !ok {
		return 0, nil
	}
	config := bra.runAhead.config
	getter := &runAheadGetter{cachePopulatingGetter: populating, ctx: ctx, queue: queue, asked: map[string]struct{}{}}
	defer getter.loads.Wait()
	ts := state.New(state.NewReaderV3(getter))
	defer ts.Close()
	ts.WithTxContext(header.Number.Uint64(), 0)
	evm := newWarmupEVM(ctx, tx, bra.runAhead.reader, config, bra.runAhead.engine, header, ts)
	evm.ObserveSloads(func(pc uint64) { getter.pc = pc })
	evm.ForgiveReverts(func() bool { return getter.guessing })
	msg, err := txn.AsMessage(*types.MakeSigner(config, header.Number.Uint64(), header.Time), header.BaseFee, evm.ChainRules())
	if err != nil {
		return 0, nil
	}
	msg.SetCheckNonce(false)
	gp := protocol.NewGasPool(0, 0)
	hintCalldataAddresses(txn.GetData(), hints)
	for rounds < runAheadRounds {
		rounds++
		asked := len(getter.asked)
		getter.startRound()
		ts.Reset()
		gp.Reset(header.GasLimit, txn.GetBlobGas())
		if err := applyWarmupMessage(ctx, evm, ts, msg, gp); err != nil {
			return rounds, err
		}
		if len(getter.asked) == asked {
			break
		}
		getter.loads.Wait()
	}
	return rounds, nil
}
