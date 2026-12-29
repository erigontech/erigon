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

package jsonrpc

import (
	"bytes"
	"context"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/holiman/uint256"
	jsoniter "github.com/json-iterator/go"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	protocolrules "github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/ethutils"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonrpc/receipts"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/jsonstream/ethjson"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
)

const (
	defaultQueryScanBudget   = 10 * time.Second
	defaultQueryIndexWindow  = 50_000
	minQueryIndexWindow      = 10_000
	maxQueryIndexWindow      = 1_000_000
	fastIndexWindowThreshold = 100 * time.Millisecond
	slowIndexWindowThreshold = time.Second
)

// QueryAPIImpl serves the MIP-16 eth_query* methods: block-aligned, paginated history queries.
type QueryAPIImpl struct {
	*BaseAPI
	db          kv.TemporalRoDB
	maxObjects  int
	scanBudget  time.Duration
	indexWindow uint64
}

func NewQueryAPI(base *BaseAPI, db kv.TemporalRoDB, maxObjects int) *QueryAPIImpl {
	return &QueryAPIImpl{BaseAPI: base, db: db, maxObjects: maxObjects, scanBudget: defaultQueryScanBudget}
}

type QueryBlockRef struct {
	Number     hexutil.Uint64 `json:"number"`
	Hash       common.Hash    `json:"hash"`
	ParentHash common.Hash    `json:"parentHash"`
}

type QueryResponse struct {
	Data        map[string]queryList
	FromBlock   QueryBlockRef
	ToBlock     QueryBlockRef
	CursorBlock QueryBlockRef
}

// MarshalFastJSONTo writes the response in one pass, every object with its own RPC marshaler.
func (r *QueryResponse) MarshalFastJSONTo(s *jsonstream.Stream) error {
	s.WriteObjectStart()
	s.Field("data")
	s.WriteObjectStart()
	for _, name := range slices.Sorted(maps.Keys(r.Data)) {
		if err := r.Data[name].MarshalFastJSONTo(s.Field(name)); err != nil {
			return err
		}
	}
	s.WriteObjectEnd()
	for _, f := range []struct {
		name string
		ref  QueryBlockRef
	}{{"fromBlock", r.FromBlock}, {"toBlock", r.ToBlock}, {"cursorBlock", r.CursorBlock}} {
		name, ref := f.name, f.ref
		s.Field(name)
		s.WriteObjectStart()
		ethjson.Quantity(s, "number", ref.Number)
		ethjson.Data(s, "hash", ref.Hash[:])
		ethjson.Data(s, "parentHash", ref.ParentHash[:])
		s.WriteObjectEnd()
	}
	s.WriteObjectEnd()
	return nil
}

// queryList is the objects of one type of a response, each with only the members in names, each once.
// Without names every object is its single RPC object, whole.
type queryList struct {
	names map[string]bool
	objs  []queryObject
}

func newQueryList(typ string, selected map[string]bool, objs []queryObject) queryList {
	if selected == nil && typ == "transactions" {
		selected = queryFieldNames[typ]
	}
	return queryList{names: selected, objs: objs}
}

// queryBlockObj marshals a block header with an optional size field (omitting transactions, uncles,
// and withdrawals) so eth_queryBlocks can stream without scratch re-parsing.
type queryBlockObj struct {
	head *ethapi.RPCHeader
	size *hexutil.Uint64
}

func (b queryBlockObj) MarshalFastJSONTo(s *jsonstream.Stream) error {
	if b.size == nil {
		return b.head.MarshalFastJSONTo(s)
	}
	scratch := jsonstream.Get(nil)
	defer jsonstream.Put(scratch)
	if err := b.head.MarshalFastJSONTo(scratch); err != nil {
		return err
	}
	buf := scratch.Buffer()
	if len(buf) == 0 || buf[len(buf)-1] != '}' {
		return errors.New("unexpected header JSON")
	}
	s.WriteObjectStart()
	s.RawFields(buf[1 : len(buf)-1])
	ethjson.Quantity(s, "size", *b.size)
	s.WriteObjectEnd()
	return nil
}

func marshalSelectedLog(s *jsonstream.Stream, l *types.Log, names map[string]bool) error {
	s.WriteObjectStart()
	if names["address"] {
		ethjson.Data(s, "address", l.Address[:])
	}
	if names["topics"] {
		ethjson.DataList(s, "topics", l.Topics)
	}
	if names["data"] {
		ethjson.Data(s, "data", l.Data)
	}
	if names["blockNumber"] {
		ethjson.Quantity(s, "blockNumber", l.BlockNumber)
	}
	if names["transactionHash"] {
		ethjson.Data(s, "transactionHash", l.TxHash[:])
	}
	if names["transactionIndex"] {
		ethjson.Quantity(s, "transactionIndex", l.TxIndex)
	}
	if names["blockHash"] {
		ethjson.Data(s, "blockHash", l.BlockHash[:])
	}
	if names["logIndex"] {
		ethjson.Quantity(s, "logIndex", l.Index)
	}
	if names["removed"] {
		s.Field("removed").WriteBool(l.Removed)
	}
	if names["blockTimestamp"] && l.BlockTimestamp != nil {
		ethjson.Quantity(s, "blockTimestamp", *l.BlockTimestamp)
	}
	s.WriteObjectEnd()
	return nil
}

func (l queryList) MarshalFastJSONTo(s *jsonstream.Stream) error {
	var scratch *jsonstream.Stream
	defer func() {
		if scratch != nil {
			jsonstream.Put(scratch)
		}
	}()
	var written map[string]bool
	var iter *jsoniter.Iterator
	value := []byte{}
	s.WriteArrayStart()
	for _, o := range l.objs {
		if l.names == nil {
			if err := o.parts[0].MarshalFastJSONTo(s); err != nil {
				return err
			}
			continue
		}
		if o.parts[1] == nil {
			if frame, ok := o.parts[0].(*queryFrame); ok {
				if err := frame.MarshalSelectedJSONTo(s, l.names); err != nil {
					return err
				}
				continue
			}
			if logObj, ok := o.parts[0].(*types.Log); ok {
				if err := marshalSelectedLog(s, logObj, l.names); err != nil {
					return err
				}
				continue
			}
		}
		if scratch == nil {
			scratch = jsonstream.Get(nil)
			iter = jsoniter.NewIterator(jsoniter.ConfigDefault)
			written = make(map[string]bool, len(l.names))
		}
		clear(written)
		s.WriteObjectStart()
		for _, part := range o.parts {
			if part == nil {
				continue
			}
			scratch.Reset(nil)
			if err := part.MarshalFastJSONTo(scratch); err != nil {
				return err
			}
			iter.ResetBytes(scratch.Buffer())
			iter.ReadObjectCB(func(it *jsoniter.Iterator, name string) bool {
				if l.names[name] && !written[name] {
					written[name] = true
					value = it.SkipAndAppendBytes(value[:0])
					s.Field(name).WriteRawBytes(value)
				} else {
					it.Skip()
				}
				return true
			})
			if iter.Error != nil {
				return iter.Error
			}
		}
		s.WriteObjectEnd()
	}
	s.WriteArrayEnd()
	return nil
}

type queryKind struct {
	primary   string
	relations []string
	filters   []string
}

// queryObject is one object of a page. Its parts are the client's RPC objects it is written from, merged
// in order: a transaction and its receipt, or one object.
type queryObject struct {
	block   uint64
	txIndex int
	txNum   uint64
	parts   [2]jsonstream.Marshaler
}

type queryRequest struct {
	from, to       rpc.BlockNumber
	fromSet, toSet bool
	desc           bool
	target         uint64
	filter         map[string]json.RawMessage
	fields         map[string]map[string]bool
}

// visitFunc ends a block of the scan; page is every object found so far, the block's objects last.
type visitFunc func(block uint64, page []queryObject) (bool, error)

type scanFunc func(ctx context.Context, tx kv.TemporalTx, r *queryRequest, from, to uint64, deadline time.Time, visit visitFunc) error

var queryFieldNames = map[string]map[string]bool{
	"blocks": func() map[string]bool {
		names := queryJSONFieldNames(reflect.TypeFor[ethapi.RPCHeader](), "transactions", "uncles", "withdrawals")
		names["size"] = true
		return names
	}(),
	"logs": queryJSONFieldNames(reflect.TypeFor[types.Log]()),
	"transactions": func() map[string]bool {
		names := queryJSONFieldNames(reflect.TypeFor[ethutils.RPCReceipt](), "logs", "transactionHash")
		maps.Copy(names, queryJSONFieldNames(reflect.TypeFor[ethapi.RPCTransaction]()))
		return names
	}(),
	"traces":    traceFieldNames,
	"transfers": traceFieldNames,
}

var traceFieldNames = map[string]bool{
	"type": true, "from": true, "to": true, "value": true, "gas": true, "gasUsed": true, "input": true,
	"output": true, "error": true, "reverted": true, "blockHash": true, "blockNumber": true, "transactionHash": true,
	"transactionIndex": true, "traceAddress": true,
}

func queryJSONFieldNames(t reflect.Type, exclude ...string) map[string]bool {
	names := map[string]bool{}
	for f := range t.Fields() {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name != "" && name != "-" && !slices.Contains(exclude, name) {
			names[name] = true
		}
	}
	return names
}

func invalidQuery(format string, args ...any) error {
	return &rpc.InvalidParamsError{Message: fmt.Sprintf(format, args...)}
}

func parseQueryRequest(raw json.RawMessage, k queryKind) (*queryRequest, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, invalidQuery("request must be an object")
	}
	r := &queryRequest{fields: map[string]map[string]bool{k.primary: nil}}
	for key, v := range obj {
		switch key {
		case "fromBlock", "toBlock", "target":
			var value string
			if err := json.Unmarshal(v, &value); err != nil {
				return nil, invalidQuery("invalid %s", key)
			}
			bn, tag := queryTags[value]
			if !tag || key == "target" {
				n, err := hexutil.DecodeUint64(value)
				if err != nil || !strings.HasPrefix(value, "0x") || (key == "target" && n == 0) {
					return nil, invalidQuery("invalid %s", key)
				}
				if key == "target" {
					r.target = n
					continue
				}
				bn = rpc.BlockNumber(n)
				if bn < 0 {
					return nil, &rpc.ResourceNotFoundError{Message: fmt.Sprintf("block %d exceeds supported height", n)}
				}
			}
			if key == "fromBlock" {
				r.from, r.fromSet = bn, true
			} else {
				r.to, r.toSet = bn, true
			}
		case "order":
			var o string
			if err := json.Unmarshal(v, &o); err != nil || (o != "asc" && o != "desc") {
				return nil, invalidQuery("order must be asc or desc")
			}
			r.desc = o == "desc"
		case "filter":
			if err := json.Unmarshal(v, &r.filter); err != nil || r.filter == nil {
				return nil, invalidQuery("filter must be an object")
			}
			for name, value := range r.filter {
				if !slices.Contains(k.filters, name) {
					return nil, invalidQuery("unknown filter %q", name)
				}
				if name != "topics" && !nonEmptyValue(value) {
					return nil, invalidQuery("filter %q must be a value or a non-empty array without null", name)
				}
			}
		case "fields":
			fields, err := parseQueryFields(v, k)
			if err != nil {
				return nil, err
			}
			r.fields = fields
		default:
			return nil, invalidQuery("unknown request key %q", key)
		}
	}
	return r, nil
}

var queryTags = map[string]rpc.BlockNumber{
	"earliest": rpc.EarliestBlockNumber, "latest": rpc.LatestBlockNumber,
	"safe": rpc.SafeBlockNumber, "finalized": rpc.FinalizedBlockNumber,
}

func nonEmptyValue(v json.RawMessage) bool {
	if string(v) == "null" {
		return false
	}
	var list []json.RawMessage
	if json.Unmarshal(v, &list) != nil {
		return true
	}
	return len(list) > 0 && !slices.ContainsFunc(list, func(e json.RawMessage) bool { return string(e) == "null" })
}

func parseQueryFields(v json.RawMessage, k queryKind) (map[string]map[string]bool, error) {
	var sel map[string]json.RawMessage
	if err := json.Unmarshal(v, &sel); err != nil || sel == nil {
		return nil, invalidQuery("fields must be an object")
	}
	if _, ok := sel[k.primary]; !ok {
		return nil, invalidQuery("fields must select %s", k.primary)
	}
	out := map[string]map[string]bool{}
	for typ, names := range sel {
		if typ != k.primary && !slices.Contains(k.relations, typ) {
			return nil, invalidQuery("unsupported relation %q", typ)
		}
		var all string
		if json.Unmarshal(names, &all) == nil && all == "all" {
			out[typ] = nil
			continue
		}
		var list []string
		if err := json.Unmarshal(names, &list); err != nil || len(list) == 0 {
			return nil, invalidQuery("fields.%s must be \"all\" or a non-empty array", typ)
		}
		out[typ] = map[string]bool{}
		for _, name := range list {
			if !queryFieldNames[typ][name] {
				return nil, invalidQuery("unsupported %s field %q", typ, name)
			}
			out[typ][name] = true
		}
	}
	return out, nil
}

// oneOrMany decodes a filter value given as a single item or an array of items.
func oneOrMany[T any, P interface {
	*T
	encoding.TextUnmarshaler
}](v json.RawMessage) ([]T, error) {
	var values []string
	if len(v) > 0 && v[0] == '"' {
		var value string
		if err := json.Unmarshal(v, &value); err != nil {
			return nil, invalidQuery("invalid filter value %s", v)
		}
		values = []string{value}
	} else if err := json.Unmarshal(v, &values); err != nil || len(values) == 0 {
		return nil, invalidQuery("invalid filter value %s", v)
	}
	out := make([]T, len(values))
	for i, value := range values {
		if !strings.HasPrefix(value, "0x") || P(&out[i]).UnmarshalText([]byte(value)) != nil {
			return nil, invalidQuery("invalid filter value %q", value)
		}
	}
	return out, nil
}

func (api *QueryAPIImpl) resolveQueryRange(ctx context.Context, tx kv.TemporalTx, r *queryRequest) (from, to uint64, err error) {
	latest, err := rpchelper.GetLatestExecutedBlockNumber(tx)
	if err != nil {
		return 0, 0, err
	}
	resolve := func(bn rpc.BlockNumber, set bool, def rpc.BlockNumber) (uint64, error) {
		if !set {
			bn = def
		}
		if bn >= 0 && uint64(bn) > latest {
			return 0, &rpc.ResourceNotFoundError{Message: fmt.Sprintf("block %d is beyond the latest executed block %d", bn, latest)}
		}
		n, _, _, err := rpchelper.GetCanonicalBlockNumber(ctx, rpc.BlockNumberOrHashWithNumber(bn), tx, api.viewReader())
		if err != nil {
			return 0, unknownBlockAsResourceNotFound(err)
		}
		if n > latest {
			return 0, &rpc.ResourceNotFoundError{Message: fmt.Sprintf("block %d is beyond the latest executed block %d", n, latest)}
		}
		return n, nil
	}
	first, last := rpc.EarliestBlockNumber, rpc.LatestExecutedBlockNumber
	if r.desc {
		first, last = last, first
	}
	if from, err = resolve(r.from, r.fromSet, first); err != nil {
		return 0, 0, err
	}
	if to, err = resolve(r.to, r.toSet, last); err != nil {
		return 0, 0, err
	}
	if (!r.desc && from > to) || (r.desc && from < to) {
		return 0, 0, invalidQuery("%s: fromBlock %d, toBlock %d", errInvalidBlockRange, from, to)
	}
	return from, to, nil
}

func (api *QueryAPIImpl) queryHeaderAndBlock(ctx context.Context, tx kv.Tx, n uint64) (*types.Header, *types.Block, error) {
	if !api.remoteBlocks {
		h, err := api._blockReader.HeaderByNumber(ctx, tx, n)
		if err == nil && h == nil {
			err = &rpc.ResourceNotFoundError{Message: fmt.Sprintf("header %d not found", n)}
		}
		return h, nil, err
	}
	block, err := api.queryBlock(ctx, tx, n)
	if err != nil {
		return nil, nil, err
	}
	header := block.HeaderNoCopy()
	return header, block, nil
}

func (api *QueryAPIImpl) header(ctx context.Context, tx kv.Tx, n uint64) (*types.Header, error) {
	h, _, err := api.queryHeaderAndBlock(ctx, tx, n)
	return h, err
}

func (api *QueryAPIImpl) queryTxn(ctx context.Context, tx kv.Tx, n uint64, txIndex int, block *types.Block) (types.Transaction, error) {
	if block == nil && api.remoteBlocks {
		var err error
		if block, err = api.queryBlock(ctx, tx, n); err != nil {
			return nil, err
		}
	}
	if block != nil {
		txns := block.Transactions()
		if txIndex < 0 || txIndex >= len(txns) {
			return nil, fmt.Errorf("transaction not found at block %d, index %d", n, txIndex)
		}
		return txns[txIndex], nil
	}
	txn, found, err := api._txnReader.TxnByIdxInBlock(ctx, tx, n, txIndex)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("transaction not found at block %d, index %d", n, txIndex)
	}
	return txn, nil
}

func (api *QueryAPIImpl) blockRef(ctx context.Context, tx kv.Tx, n uint64) (QueryBlockRef, error) {
	h, err := api.header(ctx, tx, n)
	if err != nil {
		return QueryBlockRef{}, err
	}
	return QueryBlockRef{Number: hexutil.Uint64(n), Hash: h.Hash(), ParentHash: h.ParentHash}, nil
}

// run validates the request, resolves its range and pages over the blocks that scan visits: a page
// always ends on a block boundary, at target, at the range end, or before the block that exceeds
// the budget.
func (api *QueryAPIImpl) run(ctx context.Context, raw json.RawMessage, k queryKind, scan scanFunc) (_ *QueryResponse, err error) {
	defer func() {
		if errors.Is(err, state.ErrPruned) {
			err = &rpc.ResourceNotFoundError{Message: err.Error()}
		}
	}()
	r, err := parseQueryRequest(raw, k)
	if err != nil {
		return nil, err
	}
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	// Committed view only: receipt reads must not wrap this tx in a newer execution overlay.
	tx = rpchelper.PinToOverlay(tx, nil)
	from, to, err := api.resolveQueryRange(ctx, tx, r)
	if err != nil {
		return nil, err
	}
	low, high := min(from, to), max(from, to)
	switch k.primary {
	case "traces", "transfers":
		err = api.checkBlockHistoryRangeAvailable(ctx, tx, low, high)
	case "logs":
		// The receipt and index requirements depend on the parsed topics.
	default:
		err = api.checkPruneBlocksRange(ctx, tx, low, high)
	}
	if err != nil {
		return nil, err
	}
	if fields, ok := r.fields["transactions"]; ok && needsReceiptFields(fields) {
		if err := api.checkReceiptsAvailable(ctx, tx, low); err != nil {
			return nil, err
		}
	}
	start := time.Now()
	budget := api.scanBudget
	if budget <= 0 {
		budget = defaultQueryScanBudget
	}
	if api.evmCallTimeout > 0 && api.evmCallTimeout < budget {
		budget = api.evmCallTimeout
	}
	if d, ok := ctx.Deadline(); ok {
		if half := d.Sub(start) / 2; half < budget {
			budget = half
		}
	}
	deadline := start.Add(budget)
	var page []queryObject
	cursor, done := to, false
	err = scan(ctx, tx, r, from, to, deadline, func(block uint64, objs []queryObject) (bool, error) {
		if api.maxObjects > 0 && len(objs) > api.maxObjects {
			if block == from {
				return true, &rpc.CustomError{Code: -32005, Message: "query exceeds the server budget within its first block"}
			}
			cursor, done = block+1, true
			if !r.desc {
				cursor = block - 1
			}
			return true, nil
		}
		page = objs
		if (r.target > 0 && uint64(len(page)) >= r.target) || !time.Now().Before(deadline) {
			cursor, done = block, true
		}
		return done, nil
	})
	if err != nil {
		return nil, err
	}
	res := &QueryResponse{Data: map[string]queryList{k.primary: newQueryList(k.primary, r.fields[k.primary], page)}}
	if res.FromBlock, err = api.blockRef(ctx, tx, from); err != nil {
		return nil, err
	}
	res.ToBlock = res.FromBlock
	if to != from {
		if res.ToBlock, err = api.blockRef(ctx, tx, to); err != nil {
			return nil, err
		}
	}
	switch cursor {
	case from:
		res.CursorBlock = res.FromBlock
	case to:
		res.CursorBlock = res.ToBlock
	default:
		if res.CursorBlock, err = api.blockRef(ctx, tx, cursor); err != nil {
			return nil, err
		}
	}
	if sel, ok := r.fields["transactions"]; ok && k.primary != "transactions" {
		cfg, err := api.chainConfig(ctx, tx)
		if err != nil {
			return nil, err
		}
		needReceipt := needsReceiptFields(sel)
		needGasPrice := sel == nil || sel["gasPrice"]
		var commitmentHistory bool
		if needReceipt {
			if commitmentHistory, err = api.commitmentHistoryEnabled(tx); err != nil {
				return nil, err
			}
		}
		var txs []queryObject
		for i := 0; i < len(page); {
			blkNum := page[i].block
			j := i
			unique := 0
			for ; j < len(page) && page[j].block == blkNum; j++ {
				if j == i || page[j-1].txIndex != page[j].txIndex {
					unique++
				}
			}
			needPostState := needReceipt && receipts.PostStateCalculated(cfg, blkNum, commitmentHistory, api._blockReader)
			var header *types.Header
			var block *types.Block
			var blockHash common.Hash
			if unique > 4 || api.remoteBlocks || needPostState {
				if block, err = api.queryBlock(ctx, tx, blkNum); err != nil {
					return nil, err
				}
				header, blockHash = block.HeaderNoCopy(), block.Hash()
			} else {
				if header, err = api.header(ctx, tx, blkNum); err != nil {
					return nil, err
				}
				blockHash = header.Hash()
			}
			var cacheable bool
			var blockReceipts types.Receipts
			if needPostState {
				opts, err := api.receiptsOpts(tx)
				if err != nil {
					return nil, err
				}
				if blockReceipts, err = api.receiptsGenerator.GetReceipts(ctx, cfg, tx, block, opts); err != nil {
					return nil, err
				}
			} else if needReceipt {
				cacheable = api.receiptsGenerator.ReceiptCacheable(ctx, tx, header)
			}
			for m := i; m < j; m++ {
				if m > i && page[m-1].txIndex == page[m].txIndex {
					continue
				}
				o := page[m]
				txn, err := api.queryTxn(ctx, tx, blkNum, o.txIndex, block)
				if err != nil {
					return nil, err
				}
				var preloaded *types.Receipt
				if o.txIndex < len(blockReceipts) {
					preloaded = blockReceipts[o.txIndex]
				}
				rpcTx, receipt, err := api.txObjectsFromHeader(ctx, tx, cfg, header, blockHash, txn, o.txIndex, o.txNum, needReceipt, needGasPrice, cacheable, preloaded)
				if err != nil {
					return nil, err
				}
				txs = append(txs, queryObject{parts: [2]jsonstream.Marshaler{rpcTx, receipt}})
			}
			i = j
		}
		res.Data["transactions"] = newQueryList("transactions", sel, txs)
	}
	if sel, ok := r.fields["blocks"]; ok && k.primary != "blocks" {
		needSize := sel == nil || sel["size"]
		var blocks []queryObject
		for i, o := range page {
			if i > 0 && page[i-1].block == o.block {
				continue
			}
			obj, err := api.blockObject(ctx, tx, o.block, needSize)
			if err != nil {
				return nil, err
			}
			blocks = append(blocks, queryObject{parts: [2]jsonstream.Marshaler{obj}})
		}
		res.Data["blocks"] = newQueryList("blocks", sel, blocks)
	}
	return res, nil
}

func (api *QueryAPIImpl) blockObject(ctx context.Context, tx kv.TemporalTx, n uint64, needSize bool) (queryBlockObj, error) {
	h, err := api.header(ctx, tx, n)
	if err != nil {
		return queryBlockObj{}, err
	}
	return api.blockObjectFromHeader(ctx, tx, h, needSize)
}

func (api *QueryAPIImpl) blockObjectFromHeader(ctx context.Context, tx kv.TemporalTx, h *types.Header, needSize bool) (queryBlockObj, error) {
	hash := h.Hash()
	head := ethapi.RPCMarshalHeader(h, hash)
	if !needSize {
		return queryBlockObj{head: head}, nil
	}
	block, err := api.queryBlockByHash(ctx, tx, hash, h.Number.Uint64())
	if err != nil {
		return queryBlockObj{}, err
	}
	sz := hexutil.Uint64(block.Size())
	return queryBlockObj{head: head, size: &sz}, nil
}

func scanBlockRange(ctx context.Context, from, to uint64, desc bool, visit func(uint64) (bool, error)) error {
	for b := from; ; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if done, err := visit(b); err != nil || done || b == to {
			return err
		}
		if desc {
			b--
		} else {
			b++
		}
	}
}

func (r *queryRequest) by() order.By {
	if r.desc {
		return order.Desc
	}
	return order.Asc
}

// scanIndexWindows runs fn over [from, to] in adaptive block windows when windowed is true
// (multi-clause IndexJoin, where stream.Intersect scans eagerly), doubling fast windows up to
// maxQueryIndexWindow and shrinking slow ones so disjoint indexes stay within the scan budget.
func (api *QueryAPIImpl) scanIndexWindows(ctx context.Context, from, to uint64, desc, windowed bool, fn func(winFrom, winTo uint64) (bool, error)) error {
	if !windowed {
		_, err := fn(from, to)
		return err
	}
	win := api.indexWindow
	if win == 0 {
		win = defaultQueryIndexWindow
	}
	minWin := min(win, uint64(minQueryIndexWindow))
	maxWin := max(win, uint64(maxQueryIndexWindow))
	for cur := from; ; {
		if err := ctx.Err(); err != nil {
			return err
		}
		var end uint64
		if desc {
			if cur-to < win {
				end = to
			} else {
				end = cur - win + 1
			}
		} else {
			if to-cur < win {
				end = to
			} else {
				end = cur + win - 1
			}
		}
		started := time.Now()
		done, err := fn(cur, end)
		if err != nil || done || end == to {
			return err
		}
		elapsed := time.Since(started)
		if elapsed < fastIndexWindowThreshold {
			win = min(win*2, maxWin)
		} else if elapsed >= slowIndexWindowThreshold {
			win = max(win/2, minWin)
		}
		if desc {
			cur = end - 1
		} else {
			cur = end + 1
		}
	}
}

// QueryBlocks implements eth_queryBlocks.
func (api *QueryAPIImpl) QueryBlocks(ctx context.Context, req json.RawMessage) (*QueryResponse, error) {
	return api.run(ctx, req, queryKind{primary: "blocks", filters: []string{"miner"}}, func(ctx context.Context, tx kv.TemporalTx, r *queryRequest, from, to uint64, _ time.Time, visit visitFunc) error {
		minerOK, err := r.addressFilter("miner")
		if err != nil {
			return err
		}
		sel := r.fields["blocks"]
		needSize := sel == nil || sel["size"]
		var page []queryObject
		return scanBlockRange(ctx, from, to, r.desc, func(b uint64) (bool, error) {
			h, err := api.header(ctx, tx, b)
			if err != nil {
				return true, err
			}
			if minerOK(h.Coinbase) {
				obj, err := api.blockObjectFromHeader(ctx, tx, h, needSize)
				if err != nil {
					return true, err
				}
				page = append(page, queryObject{block: b, parts: [2]jsonstream.Marshaler{obj}})
			}
			return visit(b, page)
		})
	})
}

func parseTopicsFilter(v json.RawMessage) ([][]common.Hash, error) {
	var entries []json.RawMessage
	if err := json.Unmarshal(v, &entries); err != nil || len(entries) == 0 || len(entries) > 4 {
		return nil, invalidQuery("topics must be a non-empty array of at most 4 entries")
	}
	topics := make([][]common.Hash, len(entries))
	for i, e := range entries {
		if string(e) == "null" {
			continue
		}
		if !nonEmptyValue(e) {
			return nil, invalidQuery("topics entry %d must be null, a hash or a non-empty array of hashes", i)
		}
		alternatives, err := oneOrMany[common.Hash](e)
		if err != nil {
			return nil, err
		}
		topics[i] = alternatives
	}
	return topics, nil
}

// QueryLogs implements eth_queryLogs. Candidate blocks come from the address and topic indexes; the
// logs of each candidate block are matched exactly as eth_getLogs matches them.
func (api *QueryAPIImpl) QueryLogs(ctx context.Context, req json.RawMessage) (*QueryResponse, error) {
	k := queryKind{primary: "logs", relations: []string{"transactions", "blocks"}, filters: []string{"address", "topics"}}
	return api.run(ctx, req, k, func(ctx context.Context, tx kv.TemporalTx, r *queryRequest, from, to uint64, _ time.Time, visit visitFunc) error {
		var crit filters.FilterCriteria
		var err error
		if v, ok := r.filter["address"]; ok {
			if crit.Addresses, err = oneOrMany[common.Address](v); err != nil {
				return err
			}
		}
		if v, ok := r.filter["topics"]; ok {
			if crit.Topics, err = parseTopicsFilter(v); err != nil {
				return err
			}
		}
		if err := checkLogQueryLimit(crit, api.logQueryLimit); err != nil {
			return err
		}
		if err := api.checkLogsAvailable(ctx, tx, min(from, to), max(from, to), crit); err != nil {
			return err
		}
		cfg, err := api.chainConfig(ctx, tx)
		if err != nil {
			return err
		}
		match := types.NewLogFilter(crit.Addresses, crit.Topics)
		windowed := len(logIndexClauses(crit)) > 1
		var page []queryObject
		var logs types.Logs
		return api.scanIndexWindows(ctx, from, to, r.desc, windowed, func(winFrom, winTo uint64) (bool, error) {
			txNums, err := applyFiltersV3(api._txNumReader, tx, min(winFrom, winTo), max(winFrom, winTo), crit, r.by())
			if err != nil {
				return true, err
			}
			it := rawdbv3.TxNums2BlockNumsFrom(ctx, tx, api._txNumReader, txNums, r.by(), winFrom)
			defer it.Close()
			var header *types.Header
			var block *types.Block
			var txnHashes []common.Hash
			var cacheable bool
			for it.HasNext() {
				if err := ctx.Err(); err != nil {
					return true, err
				}
				txNum, blockNum, txIndex, _, isSystemTxn, blockChanged, err := it.Next()
				if err != nil {
					return true, err
				}
				if blockChanged && header != nil {
					if done, err := visit(header.Number.Uint64(), page); err != nil || done {
						return true, err
					}
				}
				if blockChanged {
					if header, block, err = api.queryHeaderAndBlock(ctx, tx, blockNum); err != nil {
						return true, err
					}
					txnHashes = nil
					if b, ok := api.blockTxnHashesLRU.Get(header.Hash()); ok {
						txnHashes = b.txnHashes
					}
					cacheable = api.receiptsGenerator.ReceiptCacheable(ctx, tx, header)
				}
				if isSystemTxn {
					continue
				}
				receipt, err := api.queryLogReceipt(ctx, tx, cfg, header, block, txnHashes, cacheable, txIndex, txNum)
				if err != nil {
					return true, err
				}
				logs = receipt.Logs.AppendFilteredLogs(logs[:0], match, header.Time, 0)
				if r.desc {
					slices.Reverse(logs)
				}
				for _, l := range logs {
					page = append(page, queryObject{block: blockNum, txIndex: txIndex, txNum: txNum, parts: [2]jsonstream.Marshaler{l}})
				}
			}
			if header != nil {
				if done, err := visit(header.Number.Uint64(), page); err != nil || done {
					return true, err
				}
			}
			if windowed && (header == nil || header.Number.Uint64() != winTo) {
				return visit(winTo, page)
			}
			return false, nil
		})
	})
}

func (api *QueryAPIImpl) queryBlockByHash(ctx context.Context, tx kv.Tx, hash common.Hash, n uint64) (*types.Block, error) {
	if api.blocksLRU != nil {
		if block, ok := api.blocksLRU.Get(hash); ok && block != nil {
			return block, nil
		}
	}
	block, _, err := api._blockReader.BlockWithSenders(ctx, tx, hash, n)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, &rpc.ResourceNotFoundError{Message: fmt.Sprintf("block %d not found", n)}
	}
	if block.Hash() != hash {
		return nil, fmt.Errorf("block hash mismatch at height %d", n)
	}
	if api.blocksLRU != nil && block.Transactions().Len() > 0 {
		api.blocksLRU.Add(hash, block)
	}
	return block, nil
}

func (api *QueryAPIImpl) queryBlock(ctx context.Context, tx kv.Tx, n uint64) (*types.Block, error) {
	hash, ok, err := api.viewReader().CanonicalHash(ctx, tx, n)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, &rpc.ResourceNotFoundError{Message: fmt.Sprintf("block %d not found", n)}
	}
	return api.queryBlockByHash(ctx, tx, hash, n)
}

// queryLogReceipt returns the receipt of one transaction as eth_getLogs reads it: from the receipt
// cache, the persisted receipts, or by re-executing only that transaction without post-state.
func (api *QueryAPIImpl) queryLogReceipt(ctx context.Context, tx kv.TemporalTx, cfg *chain.Config, header *types.Header, block *types.Block, txnHashes []common.Hash, cacheable bool, txIndex int, txNum uint64) (*types.Receipt, error) {
	if r, ok := api.receiptsGenerator.TryGetCachedReceipt(header.Hash(), txNum, txIndex); ok {
		return r, nil
	}
	var txn types.Transaction
	var txnHash common.Hash
	var err error
	if txIndex >= 0 && txIndex < len(txnHashes) {
		txnHash = txnHashes[txIndex]
	} else if block != nil {
		if txn, err = api.queryTxn(ctx, tx, header.Number.Uint64(), txIndex, block); err != nil {
			return nil, err
		}
		txnHash = txn.Hash()
	}
	r, ok, err := api.receiptsGenerator.PersistedReceipt(ctx, tx, header, txIndex, txNum, txnHash, cacheable)
	if err != nil || ok {
		return r, err
	}
	if txn == nil {
		if txn, err = api.queryTxn(ctx, tx, header.Number.Uint64(), txIndex, block); err != nil {
			return nil, err
		}
	}
	return api.receiptsGenerator.GetReceipt(ctx, cfg, tx, header, txn, txIndex, txNum, nil)
}

func (api *QueryAPIImpl) queryTxReceipt(ctx context.Context, tx kv.TemporalTx, cfg *chain.Config, header *types.Header, txn types.Transaction, txIndex int, txNum uint64, cacheable bool) (*types.Receipt, error) {
	if r, ok := api.receiptsGenerator.TryGetCachedReceipt(header.Hash(), txNum, txIndex); ok {
		return r, nil
	}
	r, ok, err := api.receiptsGenerator.PersistedReceipt(ctx, tx, header, txIndex, txNum, txn.Hash(), cacheable)
	if err != nil || ok {
		return r, err
	}
	return api.receiptsGenerator.GetReceipt(ctx, cfg, tx, header, txn, txIndex, txNum, nil)
}

// callTreeTxNums returns the txNums of blocks [begin, end] that the call-tree index clauses select, in
// the given order, the way applyFiltersV3 queries the log indexes.
func callTreeTxNums(ctx context.Context, txNumsReader rawdbv3.TxNumsReader, tx kv.TemporalTx, begin, end uint64, clauses [][]kv.IndexKey, by order.By) (stream.U64, error) {
	var from uint64
	if begin > 0 {
		var err error
		if from, err = txNumsReader.Min(ctx, tx, begin); err != nil {
			return nil, err
		}
	}
	to, err := txNumsReader.Max(ctx, tx, end)
	if err != nil {
		return nil, err
	}
	q := kv.IndexQuery{Clauses: clauses, FromTs: int(from), ToTs: int(to + 1), Asc: by}
	if by == order.Desc {
		q.FromTs, q.ToTs = int(to), int(from)-1
	}
	return tx.IndexJoin(q)
}

var queryReceiptFields = queryJSONFieldNames(reflect.TypeFor[ethutils.RPCReceipt](), "logs", "transactionHash", "blockHash", "blockNumber", "transactionIndex", "from", "to", "type")

func needsReceiptFields(sel map[string]bool) bool {
	if sel == nil {
		return true
	}
	for name := range sel {
		if queryReceiptFields[name] {
			return true
		}
	}
	return false
}

// txObjectsFromHeader returns a transaction and its receipt as eth_getBlockByNumber and
// eth_getBlockReceipts give them, without copying or marshaling receipt logs.
func (api *QueryAPIImpl) txObjectsFromHeader(ctx context.Context, tx kv.TemporalTx, cfg *chain.Config, header *types.Header, blockHash common.Hash, txn types.Transaction, i int, txNum uint64, needReceipt, needGasPrice, cacheable bool, preloaded *types.Receipt) (*ethapi.RPCTransaction, jsonstream.Marshaler, error) {
	var blobFee *uint256.Int
	var gasUsed uint64
	var r *types.Receipt
	var err error
	if needReceipt {
		if blobFee, err = api.frameBlobBaseFee(ctx, tx, header, txn); err != nil {
			return nil, nil, err
		}
		if preloaded != nil {
			r = preloaded
		} else if r, err = api.queryTxReceipt(ctx, tx, cfg, header, txn, i, txNum, cacheable); err != nil {
			return nil, nil, err
		}
		gasUsed = r.GasUsed
	} else if needGasPrice {
		if blobFee, gasUsed, err = api.canonicalFrameGasPriceInputs(ctx, tx, header, txn, i); err != nil {
			return nil, nil, err
		}
	}
	rpcTx := ethapi.NewRPCTransaction(txn, blockHash, header.Time, header.Number.Uint64(), uint64(i), header.BaseFee, blobFee, gasUsed)
	if r == nil {
		return rpcTx, nil, nil
	}
	rpcReceipt := ethutils.MarshalReceiptWithoutLogs(r, txn, cfg, header)
	rpcReceipt.LogsBloom = r.LogsBloom()
	return rpcTx, rpcReceipt, nil
}

func callTreeClauses(r *queryRequest) ([][]kv.IndexKey, error) {
	var clauses [][]kv.IndexKey
	for _, pair := range []struct {
		name string
		idx  kv.InvertedIdx
	}{{"from", kv.TracesFromIdx}, {"to", kv.TracesToIdx}} {
		v, ok := r.filter[pair.name]
		if !ok {
			continue
		}
		addrs, err := oneOrMany[common.Address](v)
		if err != nil {
			return nil, err
		}
		clause := make([]kv.IndexKey, len(addrs))
		for i, a := range addrs {
			clause[i] = kv.IndexKey{Idx: pair.idx, Key: a[:]}
		}
		clauses = append(clauses, clause)
	}
	return clauses, nil
}

// QueryTransactions implements eth_queryTransactions.
func (api *QueryAPIImpl) QueryTransactions(ctx context.Context, req json.RawMessage) (*QueryResponse, error) {
	k := queryKind{primary: "transactions", relations: []string{"blocks"}, filters: []string{"from", "to", "selector"}}
	return api.run(ctx, req, k, func(ctx context.Context, tx kv.TemporalTx, r *queryRequest, from, to uint64, _ time.Time, visit visitFunc) error {
		fromOK, toOK, selectorOK, err := callFilters(r)
		if err != nil {
			return err
		}
		clauses, err := callTreeClauses(r)
		if err != nil {
			return err
		}
		cfg, err := api.chainConfig(ctx, tx)
		if err != nil {
			return err
		}
		_, fromFiltered := r.filter["from"]
		if len(clauses) > 0 {
			// A pruned trace index cannot exclude a transaction in a retained body.
			if err := api.checkPruneTransactionHistory(ctx, tx, min(from, to)); errors.Is(err, state.ErrPruned) {
				clauses = nil
			} else if err != nil {
				return err
			}
		}
		sel := r.fields["transactions"]
		needReceipt := needsReceiptFields(sel)
		needGasPrice := sel == nil || sel["gasPrice"]
		var commitmentHistory bool
		if needReceipt {
			if commitmentHistory, err = api.commitmentHistoryEnabled(tx); err != nil {
				return err
			}
		}
		type blockReceiptState struct {
			cacheable     bool
			needPostState bool
			preloaded     types.Receipts
		}
		receiptCtx := func(block *types.Block) *blockReceiptState {
			if !needReceipt {
				return &blockReceiptState{}
			}
			if receipts.PostStateCalculated(cfg, block.NumberU64(), commitmentHistory, api._blockReader) {
				return &blockReceiptState{needPostState: true}
			}
			return &blockReceiptState{cacheable: api.receiptsGenerator.ReceiptCacheable(ctx, tx, block.HeaderNoCopy())}
		}
		var page []queryObject
		add := func(block *types.Block, i int, txNum uint64, rs *blockReceiptState) error {
			txn := block.Transactions()[i]
			if !toOK(txn.GetTo()) || !selectorOK(txn.GetData()) {
				return nil
			}
			if fromFiltered {
				if sender, ok := txn.GetSender(); ok && !sender.IsZero() && !fromOK(sender.Value()) {
					return nil
				}
			}
			var preloaded *types.Receipt
			if rs.needPostState {
				if rs.preloaded == nil {
					opts, err := api.receiptsOpts(tx)
					if err != nil {
						return err
					}
					if rs.preloaded, err = api.receiptsGenerator.GetReceipts(ctx, cfg, tx, block, opts); err != nil {
						return err
					}
				}
				if i < len(rs.preloaded) {
					preloaded = rs.preloaded[i]
				}
			}
			rpcTx, receipt, err := api.txObjectsFromHeader(ctx, tx, cfg, block.HeaderNoCopy(), block.Hash(), txn, i, txNum, needReceipt, needGasPrice, rs.cacheable, preloaded)
			if err != nil {
				return err
			}
			if fromOK(rpcTx.From) {
				page = append(page, queryObject{block: block.NumberU64(), txIndex: i, txNum: txNum, parts: [2]jsonstream.Marshaler{rpcTx, receipt}})
			}
			return nil
		}
		if len(clauses) == 0 {
			return scanBlockRange(ctx, from, to, r.desc, func(n uint64) (bool, error) {
				block, err := api.queryBlock(ctx, tx, n)
				if err != nil {
					return true, err
				}
				first, err := api._txNumReader.Min(ctx, tx, n)
				if err != nil {
					return true, err
				}
				rs := receiptCtx(block)
				txns := block.Transactions()
				for k := range txns {
					i := k
					if r.desc {
						i = len(txns) - 1 - k
					}
					if err := add(block, i, first+1+uint64(i), rs); err != nil {
						return true, err
					}
				}
				return visit(n, page)
			})
		}
		windowed := len(clauses) > 1
		return api.scanIndexWindows(ctx, from, to, r.desc, windowed, func(winFrom, winTo uint64) (bool, error) {
			txNums, err := callTreeTxNums(ctx, api._txNumReader, tx, min(winFrom, winTo), max(winFrom, winTo), clauses, r.by())
			if err != nil {
				return true, err
			}
			it := rawdbv3.TxNums2BlockNumsFrom(ctx, tx, api._txNumReader, txNums, r.by(), winFrom)
			defer it.Close()
			var block *types.Block
			var rs *blockReceiptState
			for it.HasNext() {
				if err := ctx.Err(); err != nil {
					return true, err
				}
				txNum, blockNum, txIndex, _, isSystemTxn, blockChanged, err := it.Next()
				if err != nil {
					return true, err
				}
				if blockChanged && block != nil {
					if done, err := visit(block.NumberU64(), page); err != nil || done {
						return true, err
					}
				}
				if blockChanged {
					if block, err = api.queryBlock(ctx, tx, blockNum); err != nil {
						return true, err
					}
					rs = receiptCtx(block)
				}
				if isSystemTxn {
					continue
				}
				if err := add(block, txIndex, txNum, rs); err != nil {
					return true, err
				}
			}
			if block != nil {
				if done, err := visit(block.NumberU64(), page); err != nil || done {
					return true, err
				}
			}
			if windowed && (block == nil || block.NumberU64() != winTo) {
				return visit(winTo, page)
			}
			return false, nil
		})
	})
}

func selectorFilter(r *queryRequest) (func([]byte) bool, error) {
	v, set := r.filter["selector"]
	if !set {
		return func([]byte) bool { return true }, nil
	}
	selectors, err := oneOrMany[hexutil.Bytes](v)
	if err != nil {
		return nil, err
	}
	for _, sel := range selectors {
		if len(sel) != 4 {
			return nil, invalidQuery("selector must be 4 bytes")
		}
	}
	return func(input []byte) bool {
		return len(input) >= 4 && slices.ContainsFunc(selectors, func(s hexutil.Bytes) bool { return bytes.Equal(s, input[:4]) })
	}, nil
}

// queryFrame is one call frame of eth_queryTraces and eth_queryTransfers.
type queryFrame struct {
	typ                  string
	from                 common.Address
	to                   *common.Address
	value, gas, gasUsed  hexutil.U256
	input, output        []byte
	err                  string
	reverted             bool
	blockHash, txHash    common.Hash
	blockNumber, txIndex uint64
	traceAddress         []int
}

func callFilters(r *queryRequest) (func(common.Address) bool, func(*common.Address) bool, func([]byte) bool, error) {
	fromOK, err := r.addressFilter("from")
	if err != nil {
		return nil, nil, nil, err
	}
	toOK, err := r.addressFilter("to")
	if err != nil {
		return nil, nil, nil, err
	}
	selectorOK, err := selectorFilter(r)
	_, toSet := r.filter["to"]
	return fromOK, func(a *common.Address) bool { return a == nil && !toSet || a != nil && toOK(*a) }, selectorOK, err
}

func (r *queryRequest) addressFilter(name string) (func(common.Address) bool, error) {
	v, ok := r.filter[name]
	if !ok {
		return func(common.Address) bool { return true }, nil
	}
	set, err := oneOrMany[common.Address](v)
	return func(x common.Address) bool { return slices.Contains(set, x) }, err
}

func (f *queryFrame) MarshalFastJSONTo(s *jsonstream.Stream) error {
	return f.MarshalSelectedJSONTo(s, nil)
}

func (f *queryFrame) MarshalSelectedJSONTo(s *jsonstream.Stream, names map[string]bool) error {
	s.WriteObjectStart()
	if names == nil || names["type"] {
		ethjson.String(s, "type", f.typ)
	}
	if names == nil || names["from"] {
		ethjson.Data(s, "from", f.from[:])
	}
	if names == nil || names["to"] {
		if f.to == nil {
			s.Field("to").WriteNil()
		} else {
			ethjson.Data(s, "to", f.to[:])
		}
	}
	if names == nil || names["value"] {
		ethjson.Quantity256(s, "value", (*uint256.Int)(&f.value))
	}
	if names == nil || names["gas"] {
		ethjson.Quantity256(s, "gas", (*uint256.Int)(&f.gas))
	}
	if names == nil || names["gasUsed"] {
		ethjson.Quantity256(s, "gasUsed", (*uint256.Int)(&f.gasUsed))
	}
	if names == nil || names["input"] {
		ethjson.Data(s, "input", f.input)
	}
	if names == nil || names["output"] {
		ethjson.Data(s, "output", f.output)
	}
	if names == nil || names["error"] {
		if f.err == "" {
			s.Field("error").WriteNil()
		} else {
			ethjson.String(s, "error", f.err)
		}
	}
	if names == nil || names["reverted"] {
		s.Field("reverted").WriteBool(f.reverted)
	}
	if names == nil || names["blockHash"] {
		ethjson.Data(s, "blockHash", f.blockHash[:])
	}
	if names == nil || names["blockNumber"] {
		ethjson.Quantity(s, "blockNumber", f.blockNumber)
	}
	if names == nil || names["transactionHash"] {
		ethjson.Data(s, "transactionHash", f.txHash[:])
	}
	if names == nil || names["transactionIndex"] {
		ethjson.Quantity(s, "transactionIndex", f.txIndex)
	}
	if names == nil || names["traceAddress"] {
		s.Field("traceAddress")
		s.WriteArrayStart()
		for _, position := range f.traceAddress {
			s.Int(int64(position))
		}
		s.WriteArrayEnd()
	}
	s.WriteObjectEnd()
	return nil
}

// revertedFrameIndexes returns, for each frame of a frame transaction, whether that frame's
// state changes were rolled back—either by its own error or by a failure in its atomic batch.
func revertedFrameIndexes(frameTx *types.FrameTransaction, traces []*ParityTrace) []bool {
	n := len(frameTx.Frames)
	failed := make([]bool, n)
	for _, t := range traces {
		if len(t.TraceAddress) == 1 && t.Error != "" {
			if i := t.TraceAddress[0]; i >= 0 && i < n {
				failed[i] = true
			}
		}
	}
	for i := 0; i < n; i++ {
		if frameTx.Frames[i].Flags&types.FrameAtomicBatch == 0 {
			continue
		}
		end := i
		for end+1 < n && frameTx.Frames[end].Flags&types.FrameAtomicBatch != 0 {
			end++
		}
		if slices.Contains(failed[i:end+1], true) {
			for j := i; j <= end; j++ {
				failed[j] = true
			}
		}
		i = end
	}
	return failed
}

// filterTraceFrames converts the DFS pre-order Parity traces of one transaction into matching MIP-16
// frames, tracking ancestor reverts with a single depth cursor instead of string keys.
func filterTraceFrames(
	blockHash common.Hash, blockNum uint64, txHash common.Hash, txIndex int,
	traces []*ParityTrace, frameTx *types.FrameTransaction, desc, includeReverted bool,
	fromOK func(common.Address) bool, toOK func(*common.Address) bool, selectorOK func([]byte) bool, keep func(*queryFrame) bool,
) []queryFrame {
	var out []queryFrame
	var frameReverted []bool
	if frameTx != nil {
		frameReverted = revertedFrameIndexes(frameTx, traces)
	}
	revertedDepth := -1
	for _, t := range traces {
		if revertedDepth >= 0 && len(t.TraceAddress) <= revertedDepth {
			revertedDepth = -1
		}
		reverted := revertedDepth >= 0 || t.Error != ""
		if frameTx != nil && len(t.TraceAddress) == 1 {
			if i := t.TraceAddress[0]; i >= 0 && i < len(frameReverted) && frameReverted[i] {
				reverted = true
			}
		}
		if revertedDepth < 0 && reverted && !(frameTx != nil && len(t.TraceAddress) == 0) {
			revertedDepth = len(t.TraceAddress)
		}
		if reverted && !includeReverted {
			continue
		}
		f := queryFrame{
			err: t.Error, reverted: reverted, blockHash: blockHash, blockNumber: blockNum,
			txHash: txHash, txIndex: uint64(txIndex), traceAddress: t.TraceAddress,
		}
		switch a := t.Action.(type) {
		case *CallTraceAction:
			f.typ, f.from, f.to, f.value, f.gas, f.input = strings.ToUpper(a.CallType), a.From, &a.To, a.Value, a.Gas, a.Input
		case *CreateTraceAction:
			f.typ, f.from, f.value, f.gas, f.input = "CREATE", a.From, a.Value, a.Gas, a.Init
			if a.CreationMethod != "" {
				f.typ = strings.ToUpper(a.CreationMethod)
			}
		case *SuicideTraceAction:
			f.typ, f.from, f.to, f.value = "SELFDESTRUCT", a.Address, &a.RefundAddress, a.Balance
		default:
			continue
		}
		// Reverted creations carry a call result with revert data and no deployed address.
		switch r := t.Result.(type) {
		case *TraceResult:
			if r != nil {
				f.output = r.Output
				if r.GasUsed != nil {
					f.gasUsed = *r.GasUsed
				}
			}
		case *CreateTraceResult:
			if r != nil {
				f.to, f.output = r.Address, r.Code
				if r.GasUsed != nil {
					f.gasUsed = *r.GasUsed
				}
			}
		}
		if !fromOK(f.from) || !toOK(f.to) || !selectorOK(f.input) || !keep(&f) {
			continue
		}
		out = append(out, f)
	}
	if desc {
		slices.Reverse(out)
	}
	return out
}

// maxQueryTraceWorkers caps per-request parallel replay workers; total workers across all
// concurrent eth_queryTraces/eth_queryTransfers calls are bounded by GOMAXPROCS/2 so
// multi-tenant throughput and other RPCs are not starved.
const maxQueryTraceWorkers = 4

var queryTraceWorkersInUse atomic.Int64

func acquireQueryTraceWorkers(want, maxTotal int) int {
	if want <= 1 || maxTotal <= 1 {
		return 0
	}
	for {
		cur := queryTraceWorkersInUse.Load()
		free := int64(maxTotal) - cur
		if free <= 1 {
			return 0
		}
		claim := min(int64(want), free)
		if queryTraceWorkersInUse.CompareAndSwap(cur, cur+claim) {
			return int(claim)
		}
	}
}

func releaseQueryTraceWorkers(n int) {
	if n > 0 {
		queryTraceWorkersInUse.Add(-int64(n))
	}
}

// traceTxAt traces one transaction against the history state just before txNum, the way trace_filter
// traces each transaction it selects, without per-opcode hooks since VmTrace is not collected.
func (api *QueryAPIImpl) traceTxAt(ctx context.Context, tx kv.TemporalTx, engine protocolrules.EngineReader, blockCtx evmtypes.BlockContext, cfg *chain.Config, txNum uint64, txIndex int, txn types.Transaction, msg *types.Message) (*TraceCallResult, error) {
	result := &TraceCallResult{Trace: []*ParityTrace{}}
	var ot OeTracer
	ot.config.IncludePrecompiles = true
	ot.gasOnFailure = true
	ot.r = result
	ot.traceAddr = []int{}
	tracer := ot.Tracer()
	hooks := *tracer.Hooks
	hooks.OnOpcodeV2 = nil
	hooks.OnFaultV2 = nil
	ibs := state.NewVersionedCall(state.NewHistoryReaderV3(tx, txNum)).WithTxContext(blockCtx.BlockNumber, txIndex)
	defer ibs.Close()
	evm := vm.NewEVM(blockCtx, protocol.NewEVMTxContext(msg), ibs, cfg, vm.Config{Tracer: &hooks})
	gp := new(protocol.GasPool).AddGas(msg.Gas()).AddBlobGas(msg.BlobGas())
	ibs.SetHooks(&hooks)
	if hooks.OnTxStart != nil {
		ot.OnTxStart(evm.GetVMContext(), txn, msg.From())
	}
	stop := context.AfterFunc(ctx, evm.Cancel)
	var timer *time.Timer
	if api.evmCallTimeout > 0 {
		timer = time.AfterFunc(api.evmCallTimeout, evm.Cancel)
	}
	execResult, execErr := protocol.ApplyMessage(evm, msg, gp, true /* refunds */, false /* gasBailout */, engine)
	stop()
	if timer != nil {
		timer.Stop()
	}
	if evm.Cancelled() {
		execErr = ctx.Err()
		if execErr == nil {
			execErr = fmt.Errorf("execution aborted (timeout = %v)", api.evmCallTimeout)
		}
	}
	if execErr != nil {
		if hooks.OnTxEndV2 != nil {
			hooks.OnTxEndV2(nil, mdgas.TxnGasUsage{}, execErr)
		}
		return nil, execErr
	}
	if hooks.OnTxEndV2 != nil {
		hooks.OnTxEndV2(execResult.ReceiptForTracing(), execResult.TxnGasUsage, nil)
	}
	return result, ethapi.FinalizeCallTx(ibs, evm.ChainRules())
}

type traceJob struct {
	blockNum uint64
	index    int
	txNum    uint64
	header   *types.Header
	txn      types.Transaction
}

type jobBlock struct {
	blockNum   uint64
	start, end int
}

func groupJobBlocks(jobs []traceJob) []jobBlock {
	var blocks []jobBlock
	for i := 0; i < len(jobs); {
		j := i + 1
		for j < len(jobs) && jobs[j].blockNum == jobs[i].blockNum {
			j++
		}
		blocks = append(blocks, jobBlock{blockNum: jobs[i].blockNum, start: i, end: j})
		i = j
	}
	return blocks
}

type traceWorkerState struct {
	api        *QueryAPIImpl
	engine     protocolrules.EngineReader
	cfg        *chain.Config
	lastNum    uint64
	lastHeader *types.Header
	lastBlock  *types.Block
	lastHash   common.Hash
	blockCtx   evmtypes.BlockContext
	signer     *types.Signer
	rules      *chain.Rules
	desc       bool
	includeRev bool
	fromOK     func(common.Address) bool
	toOK       func(*common.Address) bool
	selectorOK func([]byte) bool
	keep       func(*queryFrame) bool
}

func (w *traceWorkerState) traceOne(wctx context.Context, wtx kv.TemporalTx, j traceJob) ([]queryFrame, error) {
	if w.lastHeader == nil || w.lastNum != j.blockNum {
		h := j.header
		var b *types.Block
		if h == nil {
			var err error
			h, b, err = w.api.queryHeaderAndBlock(wctx, wtx, j.blockNum)
			if err != nil {
				return nil, err
			}
		}
		w.lastNum, w.lastHeader, w.lastBlock, w.lastHash = j.blockNum, h, b, h.Hash()
		w.blockCtx = transactions.NewEVMBlockContext(wctx, w.engine, h, wtx, w.api.viewReader(), w.cfg)
		w.signer = types.MakeSigner(w.cfg, w.blockCtx.BlockNumber, w.blockCtx.Time)
		w.rules = w.blockCtx.Rules(w.cfg)
	}
	txn := j.txn
	if txn == nil {
		var err error
		txn, err = w.api.queryTxn(wctx, wtx, j.blockNum, j.index, w.lastBlock)
		if err != nil {
			return nil, err
		}
	}
	msg, err := txn.AsMessage(*w.signer, &w.blockCtx.BaseFee, w.rules)
	if err != nil {
		return nil, err
	}
	tr, err := w.api.traceTxAt(wctx, wtx, w.engine, w.blockCtx, w.cfg, j.txNum, j.index, txn, msg)
	if err != nil {
		return nil, err
	}
	var frameTx *types.FrameTransaction
	if txn.Type() == types.FrameTxType {
		frameTx, _ = txn.Unwrap().(*types.FrameTransaction)
	}
	return filterTraceFrames(w.lastHash, j.blockNum, txn.Hash(), j.index, tr.Trace, frameTx, w.desc, w.includeRev, w.fromOK, w.toOK, w.selectorOK, w.keep), nil
}

func (api *QueryAPIImpl) traceBatch(
	ctx context.Context, callerTx kv.TemporalTx, cfg *chain.Config, jobs []traceJob, deadline time.Time,
	prevCheckpoint uint64, hasCheckpoint bool,
	desc, includeReverted bool,
	fromOK func(common.Address) bool, toOK func(*common.Address) bool, selectorOK func([]byte) bool, keep func(*queryFrame) bool,
	onBlock func(blockNum uint64, blockJobs []traceJob, blockResults [][]queryFrame) (bool, error),
) (bool, error) {
	blocks := groupJobBlocks(jobs)
	out := make([][]queryFrame, len(jobs))
	engine := api.engine()
	newWorker := func() *traceWorkerState {
		return &traceWorkerState{
			api: api, engine: engine, cfg: cfg, desc: desc, includeRev: includeReverted,
			fromOK: fromOK, toOK: toOK, selectorOK: selectorOK, keep: keep,
		}
	}

	procs := runtime.GOMAXPROCS(0)
	var claimed int
	if !api.remoteBlocks {
		claimed = acquireQueryTraceWorkers(min(maxQueryTraceWorkers, procs/4, len(jobs)), procs/2)
	}
	defer func() { releaseQueryTraceWorkers(claimed) }()
	var wtxs []kv.TemporalTx
	if claimed > 1 {
		minJob := jobs[0]
		if last := jobs[len(jobs)-1]; last.txNum < minJob.txNum {
			minJob = last
		}
		anchorNum := max(jobs[0].blockNum, jobs[len(jobs)-1].blockNum)
		anchorHash, err := canonicalHashAt(callerTx, anchorNum)
		if err != nil {
			return false, err
		}
		opened, err := beginReplayReadTxs(ctx, api.db, claimed)
		if err == nil {
			canonical := true
			for _, wtx := range opened {
				if _, herr := rpchelper.CreateHistoryStateReaderAtTxNum(ctx, wtx, minJob.blockNum, minJob.txNum, api._txNumReader); herr != nil {
					for _, o := range opened {
						o.Rollback()
					}
					return false, herr
				}
				ok, cerr := stillCanonical(wtx, anchorNum, anchorHash)
				if cerr != nil {
					for _, o := range opened {
						o.Rollback()
					}
					return false, cerr
				}
				if !ok {
					canonical = false
					break
				}
			}
			if canonical {
				wtxs = opened
			} else {
				for _, o := range opened {
					o.Rollback()
				}
			}
		} else if !errors.Is(err, errNoReplayReadTx) {
			return false, err
		}
		if len(wtxs) == 0 {
			releaseQueryTraceWorkers(claimed)
			claimed = 0
		}
	}

	if len(wtxs) > 0 {
		jobErr := make([]error, len(jobs))
		completed := make([]atomic.Bool, len(jobs))
		progress := make(chan struct{}, 1)
		var next atomic.Int64
		var stop atomic.Bool
		var firstErrIdx atomic.Int64
		firstErrIdx.Store(int64(len(jobs)))
		batchCtx, cancelBatch := context.WithCancel(ctx)
		var wg sync.WaitGroup
		for _, wtx := range wtxs {
			wg.Add(1)
			go func(wtx kv.TemporalTx) {
				defer wg.Done()
				defer wtx.Rollback()
				w := newWorker()
				for {
					if stop.Load() || batchCtx.Err() != nil {
						return
					}
					idx := int(next.Add(1)) - 1
					if idx >= len(jobs) || int64(idx) >= firstErrIdx.Load() {
						return
					}
					frames, err := w.traceOne(batchCtx, wtx, jobs[idx])
					if err != nil {
						jobErr[idx] = err
						for cur := firstErrIdx.Load(); int64(idx) < cur; cur = firstErrIdx.Load() {
							if firstErrIdx.CompareAndSwap(cur, int64(idx)) {
								break
							}
						}
					} else {
						out[idx] = frames
					}
					completed[idx].Store(true)
					select {
					case progress <- struct{}{}:
					default:
					}
				}
			}(wtx)
		}
		workersDone := make(chan struct{})
		go func() {
			wg.Wait()
			close(workersDone)
		}()
		defer func() {
			stop.Store(true)
			cancelBatch()
			<-workersDone
		}()

		var timer *time.Timer
		var timerC <-chan time.Time
		defer func() {
			if timer != nil {
				timer.Stop()
			}
		}()
		for consumed := 0; consumed < len(blocks); {
			blk := blocks[consumed]
			ready := true
			for idx := blk.start; idx < blk.end; idx++ {
				if !completed[idx].Load() {
					ready = false
					break
				}
			}
			if !ready {
				if (consumed > 0 || hasCheckpoint) && timer == nil {
					timer = time.NewTimer(time.Until(deadline))
					timerC = timer.C
				}
				select {
				case <-progress:
					continue
				case <-timerC:
					stop.Store(true)
					cancelBatch()
					if consumed > 0 {
						return onBlock(blocks[consumed-1].blockNum, nil, nil)
					}
					return onBlock(prevCheckpoint, nil, nil)
				case <-workersDone:
					for idx := blk.start; idx < blk.end; idx++ {
						if jobErr[idx] != nil {
							return true, jobErr[idx]
						}
					}
					for idx := blk.start; idx < blk.end; idx++ {
						if !completed[idx].Load() {
							if err := ctx.Err(); err != nil {
								return true, err
							}
							return true, errors.New("trace worker stopped unexpectedly")
						}
					}
				}
			}
			for idx := blk.start; idx < blk.end; idx++ {
				if jobErr[idx] != nil {
					return true, jobErr[idx]
				}
			}
			done, err := onBlock(blk.blockNum, jobs[blk.start:blk.end], out[blk.start:blk.end])
			consumed++
			if err != nil || done {
				return done, err
			}
		}
		return false, nil
	}

	w := newWorker()
	for bIdx, blk := range blocks {
		blkCtx := ctx
		var blkCancel context.CancelFunc
		if bIdx > 0 || hasCheckpoint {
			blkCtx, blkCancel = context.WithDeadline(ctx, deadline)
		}
		var blkErr error
		for idx := blk.start; idx < blk.end; idx++ {
			if err := blkCtx.Err(); err != nil {
				blkErr = err
				break
			}
			frames, err := w.traceOne(blkCtx, callerTx, jobs[idx])
			if err != nil {
				blkErr = err
				break
			}
			out[idx] = frames
		}
		if blkCancel != nil {
			blkCancel()
		}
		if blkErr != nil {
			if (bIdx > 0 || hasCheckpoint) && ctx.Err() == nil && errors.Is(blkErr, context.DeadlineExceeded) {
				if bIdx > 0 {
					return onBlock(blocks[bIdx-1].blockNum, nil, nil)
				}
				return onBlock(prevCheckpoint, nil, nil)
			}
			return true, blkErr
		}
		if done, err := onBlock(blk.blockNum, jobs[blk.start:blk.end], out[blk.start:blk.end]); err != nil || done {
			return done, err
		}
	}
	return false, nil
}

func (api *QueryAPIImpl) queryFrames(ctx context.Context, req json.RawMessage, primary string, keep func(*queryFrame) bool) (*QueryResponse, error) {
	k := queryKind{primary: primary, relations: []string{"transactions", "blocks"}, filters: []string{"from", "to", "selector", "includeReverted"}}
	if primary == "transfers" {
		k.filters = []string{"from", "to", "includeReverted"}
	}
	return api.run(ctx, req, k, func(ctx context.Context, tx kv.TemporalTx, r *queryRequest, from, to uint64, deadline time.Time, visit visitFunc) error {
		fromOK, toOK, selectorOK, err := callFilters(r)
		if err != nil {
			return err
		}
		var includeReverted bool
		if v, ok := r.filter["includeReverted"]; ok && json.Unmarshal(v, &includeReverted) != nil {
			return invalidQuery("includeReverted must be a boolean")
		}
		clauses, err := callTreeClauses(r)
		if err != nil {
			return err
		}
		cfg, err := api.chainConfig(ctx, tx)
		if err != nil {
			return err
		}
		var page []queryObject
		if len(clauses) == 0 {
			var jobs []traceJob
			var lastVisited uint64
			var hasVisited bool
			visitBlock := func(b uint64) (bool, error) {
				lastVisited, hasVisited = b, true
				return visit(b, page)
			}
			return scanBlockRange(ctx, from, to, r.desc, func(n uint64) (bool, error) {
				block, err := api.queryBlock(ctx, tx, n)
				if err != nil {
					return true, err
				}
				txns := block.Transactions()
				if len(txns) == 0 {
					return visitBlock(n)
				}
				first, err := api._txNumReader.Min(ctx, tx, n)
				if err != nil {
					return true, err
				}
				header := block.HeaderNoCopy()
				_ = block.Hash()
				jobs = jobs[:0]
				for k := range txns {
					i := k
					if r.desc {
						i = len(txns) - 1 - k
					}
					jobs = append(jobs, traceJob{blockNum: n, index: i, txNum: first + 1 + uint64(i), header: header, txn: txns[i]})
				}
				return api.traceBatch(ctx, tx, cfg, jobs, deadline, lastVisited, hasVisited, r.desc, includeReverted, fromOK, toOK, selectorOK, keep, func(blockNum uint64, blockJobs []traceJob, blockResults [][]queryFrame) (bool, error) {
					if blockJobs == nil {
						_, err := visitBlock(blockNum)
						return true, err
					}
					for idx, job := range blockJobs {
						for j := range blockResults[idx] {
							page = append(page, queryObject{block: blockNum, txIndex: job.index, txNum: job.txNum, parts: [2]jsonstream.Marshaler{&blockResults[idx][j]}})
						}
					}
					return visitBlock(blockNum)
				})
			})
		}
		txCap := 128
		if r.target > 0 && r.target < 128 {
			txCap = max(int(r.target), 16)
		}
		var jobs []traceJob
		windowed := len(clauses) > 1
		return api.scanIndexWindows(ctx, from, to, r.desc, windowed, func(winFrom, winTo uint64) (bool, error) {
			txNums, err := callTreeTxNums(ctx, api._txNumReader, tx, min(winFrom, winTo), max(winFrom, winTo), clauses, r.by())
			if err != nil {
				return true, err
			}
			it := rawdbv3.TxNums2BlockNumsFrom(ctx, tx, api._txNumReader, txNums, r.by(), winFrom)
			defer it.Close()
			var lastVisited uint64
			var hasVisited bool
			visitBlock := func(b uint64) (bool, error) {
				lastVisited, hasVisited = b, true
				return visit(b, page)
			}
			flush := func() (bool, error) {
				if len(jobs) == 0 {
					return false, nil
				}
				done, err := api.traceBatch(ctx, tx, cfg, jobs, deadline, lastVisited, hasVisited, r.desc, includeReverted, fromOK, toOK, selectorOK, keep, func(blockNum uint64, blockJobs []traceJob, blockResults [][]queryFrame) (bool, error) {
					if blockJobs == nil {
						_, err := visitBlock(blockNum)
						return true, err
					}
					for idx, job := range blockJobs {
						for j := range blockResults[idx] {
							page = append(page, queryObject{block: blockNum, txIndex: job.index, txNum: job.txNum, parts: [2]jsonstream.Marshaler{&blockResults[idx][j]}})
						}
					}
					return visitBlock(blockNum)
				})
				jobs = jobs[:0]
				if err != nil || done {
					return true, err
				}
				txCap = min(txCap*2, 256)
				return false, nil
			}
			var lastBlock uint64
			var hasBlock bool
			for it.HasNext() {
				if err := ctx.Err(); err != nil {
					return true, err
				}
				txNum, blockNum, txIndex, _, isSystemTxn, blockChanged, err := it.Next()
				if err != nil {
					return true, err
				}
				if blockChanged && hasBlock {
					if len(jobs) >= txCap || (len(jobs) > 0 && !time.Now().Before(deadline)) {
						if done, err := flush(); err != nil || done {
							return true, err
						}
					} else if len(jobs) == 0 {
						if done, err := visitBlock(lastBlock); err != nil || done {
							return true, err
						}
					}
				}
				lastBlock, hasBlock = blockNum, true
				if !isSystemTxn {
					jobs = append(jobs, traceJob{blockNum: blockNum, index: txIndex, txNum: txNum})
				}
			}
			if len(jobs) > 0 {
				if done, err := flush(); err != nil || done {
					return true, err
				}
			}
			if hasBlock && (!hasVisited || lastVisited != lastBlock) {
				if done, err := visitBlock(lastBlock); err != nil || done {
					return true, err
				}
			}
			if windowed && (!hasVisited || lastVisited != winTo) {
				return visitBlock(winTo)
			}
			return false, nil
		})
	})
}

// QueryTraces implements eth_queryTraces.
func (api *QueryAPIImpl) QueryTraces(ctx context.Context, req json.RawMessage) (*QueryResponse, error) {
	return api.queryFrames(ctx, req, "traces", func(*queryFrame) bool { return true })
}

// QueryTransfers implements eth_queryTransfers: frames that move value, which DELEGATECALL and
// CALLCODE never do.
func (api *QueryAPIImpl) QueryTransfers(ctx context.Context, req json.RawMessage) (*QueryResponse, error) {
	return api.queryFrames(ctx, req, "transfers", func(f *queryFrame) bool {
		return !(*uint256.Int)(&f.value).IsZero() && f.typ != "DELEGATECALL" && f.typ != "CALLCODE"
	})
}
