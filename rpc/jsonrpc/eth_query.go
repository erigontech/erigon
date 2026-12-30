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
	"time"

	"github.com/holiman/uint256"
	jsoniter "github.com/json-iterator/go"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/execution/chain"
	protocolrules "github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/ethutils"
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
	defaultQueryScanBudget       = 10 * time.Second
	defaultQueryMaxResponseBytes = 32 << 20 // 32 MiB
	defaultQueryIndexWindow      = 50_000
	minQueryIndexWindow          = 10_000
	maxQueryIndexWindow          = 1_000_000
	fastIndexWindowThreshold     = 100 * time.Millisecond
	slowIndexWindowThreshold     = time.Second
)

// QueryAPIImpl serves the MIP-16 eth_query* methods: block-aligned, paginated history queries.
type QueryAPIImpl struct {
	*BaseAPI
	db               kv.TemporalRoDB
	tracesEnabled    bool
	scanBudget       time.Duration
	maxResponseBytes int
	indexWindow      uint64
}

func NewQueryAPI(base *BaseAPI, db kv.TemporalRoDB, tracesEnabled bool) *QueryAPIImpl {
	return &QueryAPIImpl{
		BaseAPI:          base,
		db:               db,
		tracesEnabled:    tracesEnabled,
		scanBudget:       defaultQueryScanBudget,
		maxResponseBytes: defaultQueryMaxResponseBytes,
	}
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

// estimateQueryObjectBytes approximates the serialized JSON byte size of o with field selection
// names (nil = all fields) so response size budgeting covers both primary and joined objects
// without double-marshaling.
func estimateQueryObjectBytes(o queryObject, names map[string]bool) int {
	size := 0
	for _, part := range o.parts {
		if part == nil {
			continue
		}
		switch v := part.(type) {
		case queryBlockObj:
			if names == nil {
				size += 1024 + 2*len(v.head.ExtraData)
			} else {
				size += len(names) * 44
				if names["logsBloom"] {
					size += 516
				}
				if names["extraData"] {
					size += 2 * len(v.head.ExtraData)
				}
			}
		case *types.Log:
			if names == nil {
				size += 320 + len(v.Topics)*69 + 2*len(v.Data)
			} else {
				size += len(names) * 40
				if names["topics"] {
					size += len(v.Topics) * 69
				}
				if names["data"] {
					size += 2 * len(v.Data)
				}
			}
		case *ethapi.RPCTransaction:
			if names == nil {
				size += 560
			} else {
				size += len(names) * 40
			}
			if names == nil || names["input"] {
				size += 2 * len(v.Input)
			}
			if names == nil || names["accessList"] {
				for _, entry := range v.Accesses {
					size += 50 + len(entry.StorageKeys)*69
				}
			}
			if names == nil || names["authorizationList"] {
				size += len(v.Authorizations) * 220
			}
			if names == nil || names["frames"] {
				for _, frame := range v.Frames {
					size += 120 + 2*len(frame.Data)
				}
			}
			if names == nil || names["blobVersionedHashes"] {
				size += len(v.BlobVersionedHashes) * 69
			}
		case *ethutils.RPCReceipt:
			if names == nil {
				size += 300
			}
			if names == nil || names["logsBloom"] {
				size += 516
			}
			if names == nil || names["frameReceipts"] {
				for _, fr := range v.FrameReceipts {
					size += 120
					for _, lg := range fr.Logs {
						size += 320 + len(lg.Topics)*69 + 2*len(lg.Data)
					}
				}
			}
		case *queryFrame:
			if names == nil {
				size += 360
			} else {
				size += len(names) * 36
			}
			if names == nil || names["input"] {
				size += 2 * len(v.input)
			}
			if names == nil || names["output"] {
				size += 2 * len(v.output)
			}
			if names == nil || names["error"] {
				size += len(v.err)
			}
			if names == nil || names["traceAddress"] {
				size += len(v.traceAddress) * 4
			}
		}
	}
	return size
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

// visitFunc commits one completed block's matching primary objects (in traversal order) to the
// page. Returning done=true stops the scan.
type visitFunc func(block uint64, blockObjs []queryObject) (bool, error)

// stopAtFunc ends the page at block (discarding any in-progress later block) after the scan
// budget expires mid-block.
type stopAtFunc func(block uint64)

type scanFunc func(ctx context.Context, tx kv.TemporalTx, r *queryRequest, from, to uint64, deadline time.Time, visit visitFunc, stopAt stopAtFunc) error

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

func checkQueryFilterLimit(count, limit int) error {
	if limit > 0 && count > limit {
		return &rpc.CustomError{
			Message: fmt.Sprintf("query exceeds the maximum of %d filter values per field", limit),
			Code:    rpc.ErrCodeInvalidParams,
		}
	}
	return nil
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

func (api *QueryAPIImpl) transactionHistoryAvailableFrom(ctx context.Context, tx kv.TemporalTx, head uint64) (uint64, error) {
	p, err := api.pruneMode(tx)
	if err != nil || p == nil {
		return 0, err
	}
	floor := p.History.PruneTo(head)
	if floor < head {
		floors, err := api.historyStartBlocks(ctx, tx, head)
		if err != nil {
			return 0, err
		}
		floor = max(floor, floors.replay)
	}
	return floor, nil
}

func (api *QueryAPIImpl) receiptSourceAvailableFrom(ctx context.Context, tx kv.TemporalTx, head uint64) (uint64, error) {
	persisted, err := kvcfg.PersistReceipts.Enabled(tx)
	if err != nil {
		return 0, err
	}
	if persisted && receipts.PersistedReceiptsServed() {
		p, err := api.pruneMode(tx)
		if err != nil || p == nil {
			return 0, err
		}
		amount := p.ReceiptsAmount()
		if amount == prune.KeepAllReceiptsPruneMode {
			return 0, nil
		}
		if amount.Enabled() {
			historyFloor, err := api.transactionHistoryAvailableFrom(ctx, tx, head)
			if err != nil {
				return 0, err
			}
			return min(amount.PruneTo(head), historyFloor), nil
		}
	}
	return api.transactionHistoryAvailableFrom(ctx, tx, head)
}

func (api *QueryAPIImpl) receiptsAvailableFrom(ctx context.Context, tx kv.TemporalTx, head, baseFloor uint64) (uint64, error) {
	sourceFloor, err := api.receiptSourceAvailableFrom(ctx, tx, head)
	if err != nil {
		return 0, err
	}
	floor := max(baseFloor, sourceFloor)
	cfg, err := api.chainConfig(ctx, tx)
	if err != nil {
		return 0, err
	}
	commitmentHistory, err := api.commitmentHistoryEnabled(tx)
	if err != nil {
		return 0, err
	}
	if !receipts.PostStateCalculated(cfg, floor, commitmentHistory, api._blockReader) {
		return floor, nil
	}
	p, err := api.pruneMode(tx)
	if err != nil || p == nil {
		return floor, err
	}
	postFloor := p.History.PruneTo(head)
	if postFloor < head {
		floors, commitmentFloors, err := api.historyAndCommitmentStartBlocks(ctx, tx, head, commitmentHistory)
		if err != nil {
			return 0, err
		}
		postFloor = max(postFloor, floors.wholeBlock, commitmentFloors.wholeBlock)
	}
	if cfg.ByzantiumBlock != nil && postFloor > *cfg.ByzantiumBlock {
		postFloor = *cfg.ByzantiumBlock
	}
	return max(floor, postFloor), nil
}

// queryAvailableFrom returns the lowest block in this query's availability window so that
// "earliest" and omitted lower bounds work on pruned nodes while explicit block numbers below
// the window still fail with -32001.
func (api *QueryAPIImpl) queryAvailableFrom(ctx context.Context, tx kv.TemporalTx, k queryKind, r *queryRequest, logUsesIndex bool) (uint64, error) {
	head, err := rpchelper.GetLatestBlockNumber(tx)
	if err != nil {
		return 0, err
	}
	floor, err := api.blocksAvailableFrom(ctx, tx, head)
	if err != nil {
		return 0, err
	}
	switch k.primary {
	case "traces", "transfers":
		histFloor, err := api.transactionHistoryAvailableFrom(ctx, tx, head)
		if err != nil {
			return 0, err
		}
		floor = max(floor, histFloor)
	case "logs":
		var logFloor uint64
		if logUsesIndex {
			logFloor, err = api.transactionHistoryAvailableFrom(ctx, tx, head)
		} else {
			logFloor, err = api.receiptSourceAvailableFrom(ctx, tx, head)
		}
		if err != nil {
			return 0, err
		}
		floor = max(floor, logFloor)
	}
	if sel, ok := r.fields["transactions"]; ok && needsReceiptFields(sel) {
		floor, err = api.receiptsAvailableFrom(ctx, tx, head, floor)
		if err != nil {
			return 0, err
		}
	}
	return floor, nil
}

func (api *QueryAPIImpl) resolveQueryRange(ctx context.Context, tx kv.TemporalTx, r *queryRequest, earliestFn func() (uint64, error)) (from, to uint64, err error) {
	latest, err := rpchelper.GetLatestExecutedBlockNumber(tx)
	if err != nil {
		return 0, 0, err
	}
	var earliest uint64
	var earliestResolved bool
	resolve := func(bn rpc.BlockNumber, set bool, def rpc.BlockNumber) (uint64, error) {
		if !set {
			bn = def
		}
		if bn == rpc.EarliestBlockNumber {
			if !earliestResolved {
				earliest, err = earliestFn()
				if err != nil {
					return 0, err
				}
				earliestResolved = true
			}
			if earliest > latest {
				return 0, &rpc.ResourceNotFoundError{Message: fmt.Sprintf("block %d is beyond the latest executed block %d", earliest, latest)}
			}
			return earliest, nil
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

func (api *QueryAPIImpl) header(ctx context.Context, tx kv.TemporalTx, n uint64) (*types.Header, error) {
	h, _, err := api.logHeader(ctx, tx, n)
	return h, err
}

func (api *QueryAPIImpl) blockRef(ctx context.Context, tx kv.TemporalTx, n uint64) (QueryBlockRef, error) {
	h, err := api.header(ctx, tx, n)
	if err != nil {
		return QueryBlockRef{}, err
	}
	return QueryBlockRef{Number: hexutil.Uint64(n), Hash: h.Hash(), ParentHash: h.ParentHash}, nil
}

func prevBlock(block uint64, desc bool) uint64 {
	if desc {
		return block + 1
	}
	return block - 1
}

// run validates the range and pages over the blocks that scan visits: a page always ends on a
// block boundary, at target, at the range end, or before the block that exceeds the per-page
// time, object-count, or response-byte budget. Joined relations are built per block inside the
// scan so their I/O and byte size are accounted for by the same budget.
//
// Unlike eth_getLogs and trace_filter, eth_query* does not reject ranges wider than
// --rpc.blockrange.limit: MIP-16 supports open-ended paginated scans (such as omitted bounds or
// "earliest" to "latest"), bounded per page by scanBudget, getLogsMaxResults, and maxResponseBytes.
func (api *QueryAPIImpl) run(ctx context.Context, r *queryRequest, k queryKind, logUsesIndex bool, scan scanFunc) (_ *QueryResponse, err error) {
	// MIP-16 mandates -32001 (Resource not found) rather than EIP-4444's 4444 when any block
	// in the resolved range falls outside the method's availability window (pruned, unindexed,
	// or beyond the chain tip).
	defer func() {
		if errors.Is(err, state.ErrPruned) {
			err = &rpc.ResourceNotFoundError{Message: err.Error()}
		}
	}()
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	// Committed view only: receipt reads must not wrap this tx in a newer execution overlay.
	tx = rpchelper.PinToOverlay(tx, nil)
	from, to, err := api.resolveQueryRange(ctx, tx, r, func() (uint64, error) {
		return api.queryAvailableFrom(ctx, tx, k, r, logUsesIndex)
	})
	if err != nil {
		return nil, err
	}
	low, high := min(from, to), max(from, to)
	switch k.primary {
	case "traces", "transfers":
		err = api.checkBlockHistoryRangeAvailable(ctx, tx, low, high)
	case "logs":
		// The receipt and index requirements depend on the parsed filter criteria.
	default:
		err = api.checkPruneBlocksRange(ctx, tx, low, high)
	}
	if err != nil {
		return nil, err
	}
	txSel, joinTxs := r.fields["transactions"]
	joinTxs = joinTxs && k.primary != "transactions"
	blkSel, joinBlocks := r.fields["blocks"]
	joinBlocks = joinBlocks && k.primary != "blocks"

	if sel, ok := r.fields["transactions"]; ok && needsReceiptFields(sel) {
		if err := api.checkReceiptsAvailable(ctx, tx, low); err != nil {
			return nil, err
		}
	}

	var cfg *chain.Config
	var commitmentHistory bool
	needJoinTxReceipt := joinTxs && needsReceiptFields(txSel)
	needJoinTxGasPrice := joinTxs && (txSel == nil || txSel["gasPrice"])
	needJoinBlockSize := joinBlocks && (blkSel == nil || blkSel["size"])
	if joinTxs {
		if cfg, err = api.chainConfig(ctx, tx); err != nil {
			return nil, err
		}
		if needJoinTxReceipt {
			if commitmentHistory, err = api.commitmentHistoryEnabled(tx); err != nil {
				return nil, err
			}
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

	primarySel := r.fields[k.primary]
	var page []queryObject
	var joinedTxs []queryObject
	var joinedBlocks []queryObject
	var pageBytes int
	cursor, done := to, false

	stopAt := func(block uint64) {
		cursor, done = block, true
	}

	err = scan(ctx, tx, r, from, to, deadline, func(block uint64, blockObjs []queryObject) (bool, error) {
		// MIP-16 mandates -32005 (EIP-1474 Limit exceeded) when a single block exceeds the server's
		// budget and cannot be returned whole; once at least one block has completed, return the
		// page ending at the previous block instead.
		if api.getLogsMaxResults > 0 && len(page)+len(blockObjs) > api.getLogsMaxResults {
			if block == from {
				return true, &rpc.CustomError{
					Code:    rpc.ErrCodeServerOverloaded,
					Message: fmt.Sprintf("block %d matched %d %s, exceeding server limit of %d; narrow your filter", block, len(blockObjs), k.primary, api.getLogsMaxResults),
				}
			}
			cursor, done = prevBlock(block, r.desc), true
			return true, nil
		}

		blockBytes := 0
		if api.maxResponseBytes > 0 {
			for _, o := range blockObjs {
				blockBytes += estimateQueryObjectBytes(o, primarySel)
			}
			if pageBytes+blockBytes > api.maxResponseBytes {
				if block == from {
					return true, &rpc.CustomError{
						Code:    rpc.ErrCodeServerOverloaded,
						Message: fmt.Sprintf("block %d response size exceeds server limit of %d bytes; narrow your filter or select fewer fields", block, api.maxResponseBytes),
					}
				}
				cursor, done = prevBlock(block, r.desc), true
				return true, nil
			}
		}

		var blkJoinedTxs []queryObject
		var blkJoinedBlock *queryObject
		if len(blockObjs) > 0 && (joinTxs || joinBlocks) {
			var header *types.Header
			var fullBlock *types.Block
			if joinTxs {
				unique := 0
				for i := range blockObjs {
					if i == 0 || blockObjs[i-1].txIndex != blockObjs[i].txIndex {
						unique++
					}
				}
				needPostState := needJoinTxReceipt && receipts.PostStateCalculated(cfg, block, commitmentHistory, api._blockReader)
				var blockHash common.Hash
				if unique > 4 || api.remoteBlocks || needPostState {
					if fullBlock, err = api.queryBlock(ctx, tx, block); err != nil {
						return true, err
					}
					header, blockHash = fullBlock.HeaderNoCopy(), fullBlock.Hash()
				} else {
					if header, fullBlock, err = api.logHeader(ctx, tx, block); err != nil {
						return true, err
					}
					blockHash = header.Hash()
				}
				var cacheable bool
				var blockReceipts types.Receipts
				if needPostState {
					opts, err := api.receiptsOpts(tx)
					if err != nil {
						return true, err
					}
					if blockReceipts, err = api.receiptsGenerator.GetReceipts(ctx, cfg, tx, fullBlock, opts); err != nil {
						return true, err
					}
				} else if needJoinTxReceipt {
					cacheable = api.receiptsGenerator.ReceiptCacheable(ctx, tx, header)
				}
				blkJoinedTxs = make([]queryObject, 0, unique)
				for i, o := range blockObjs {
					if i > 0 && blockObjs[i-1].txIndex == o.txIndex {
						continue
					}
					if err := ctx.Err(); err != nil {
						return true, err
					}
					if block != from && !time.Now().Before(deadline) {
						cursor, done = prevBlock(block, r.desc), true
						return true, nil
					}
					txn, err := api.logTxn(ctx, tx, block, o.txIndex, fullBlock)
					if err != nil {
						return true, err
					}
					var preloaded *types.Receipt
					if o.txIndex < len(blockReceipts) {
						preloaded = blockReceipts[o.txIndex]
					}
					rpcTx, receipt, err := api.txObjectsFromHeader(ctx, tx, cfg, header, blockHash, txn, o.txIndex, o.txNum, needJoinTxReceipt, needJoinTxGasPrice, cacheable, preloaded)
					if err != nil {
						return true, err
					}
					txObj := queryObject{parts: [2]jsonstream.Marshaler{rpcTx, receipt}}
					if api.maxResponseBytes > 0 {
						blockBytes += estimateQueryObjectBytes(txObj, txSel)
						if pageBytes+blockBytes > api.maxResponseBytes {
							if block == from {
								return true, &rpc.CustomError{
									Code:    rpc.ErrCodeServerOverloaded,
									Message: fmt.Sprintf("block %d response size exceeds server limit of %d bytes; narrow your filter or select fewer fields", block, api.maxResponseBytes),
								}
							}
							cursor, done = prevBlock(block, r.desc), true
							return true, nil
						}
					}
					blkJoinedTxs = append(blkJoinedTxs, txObj)
				}
			}
			if joinBlocks {
				if err := ctx.Err(); err != nil {
					return true, err
				}
				if block != from && !time.Now().Before(deadline) {
					cursor, done = prevBlock(block, r.desc), true
					return true, nil
				}
				if header == nil {
					if header, fullBlock, err = api.logHeader(ctx, tx, block); err != nil {
						return true, err
					}
				}
				bObj, err := api.blockObjectFromHeader(ctx, tx, header, fullBlock, needJoinBlockSize)
				if err != nil {
					return true, err
				}
				qo := queryObject{parts: [2]jsonstream.Marshaler{bObj}}
				if api.maxResponseBytes > 0 {
					blockBytes += estimateQueryObjectBytes(qo, blkSel)
					if pageBytes+blockBytes > api.maxResponseBytes {
						if block == from {
							return true, &rpc.CustomError{
								Code:    rpc.ErrCodeServerOverloaded,
								Message: fmt.Sprintf("block %d response size exceeds server limit of %d bytes; narrow your filter or select fewer fields", block, api.maxResponseBytes),
							}
						}
						cursor, done = prevBlock(block, r.desc), true
						return true, nil
					}
				}
				blkJoinedBlock = &qo
			}
		}

		page = append(page, blockObjs...)
		joinedTxs = append(joinedTxs, blkJoinedTxs...)
		if blkJoinedBlock != nil {
			joinedBlocks = append(joinedBlocks, *blkJoinedBlock)
		}
		pageBytes += blockBytes

		if (r.target > 0 && uint64(len(page)) >= r.target) || !time.Now().Before(deadline) {
			cursor, done = block, true
		}
		return done, nil
	}, stopAt)
	if err != nil {
		return nil, err
	}
	res := &QueryResponse{Data: map[string]queryList{k.primary: newQueryList(k.primary, primarySel, page)}}
	if joinTxs {
		res.Data["transactions"] = newQueryList("transactions", txSel, joinedTxs)
	}
	if joinBlocks {
		res.Data["blocks"] = newQueryList("blocks", blkSel, joinedBlocks)
	}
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
	return res, nil
}

func (api *QueryAPIImpl) blockObjectFromHeader(ctx context.Context, tx kv.TemporalTx, h *types.Header, block *types.Block, needSize bool) (queryBlockObj, error) {
	hash := h.Hash()
	head := ethapi.RPCMarshalHeader(h, hash)
	if !needSize {
		return queryBlockObj{head: head}, nil
	}
	if block != nil {
		sz := hexutil.Uint64(block.Size())
		return queryBlockObj{head: head, size: &sz}, nil
	}
	b, err := api.readBlockTxnHashes(ctx, tx, hash, h.Number.Uint64())
	if err != nil {
		return queryBlockObj{}, err
	}
	if b == nil {
		return queryBlockObj{}, &rpc.ResourceNotFoundError{Message: fmt.Sprintf("block %d not found", h.Number.Uint64())}
	}
	sz := hexutil.Uint64(b.size)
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
	k := queryKind{primary: "blocks", filters: []string{"miner"}}
	r, err := parseQueryRequest(req, k)
	if err != nil {
		return nil, err
	}
	minerOK, _, err := r.addressFilter("miner", api.logQueryLimit)
	if err != nil {
		return nil, err
	}
	return api.run(ctx, r, k, false, func(ctx context.Context, tx kv.TemporalTx, r *queryRequest, from, to uint64, _ time.Time, visit visitFunc, _ stopAtFunc) error {
		sel := r.fields["blocks"]
		needSize := sel == nil || sel["size"]
		return scanBlockRange(ctx, from, to, r.desc, func(b uint64) (bool, error) {
			h, fullBlock, err := api.logHeader(ctx, tx, b)
			if err != nil {
				return true, err
			}
			if minerOK(h.Coinbase) {
				obj, err := api.blockObjectFromHeader(ctx, tx, h, fullBlock, needSize)
				if err != nil {
					return true, err
				}
				return visit(b, []queryObject{{block: b, parts: [2]jsonstream.Marshaler{obj}}})
			}
			return visit(b, nil)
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
	r, err := parseQueryRequest(req, k)
	if err != nil {
		return nil, err
	}
	var crit filters.FilterCriteria
	if v, ok := r.filter["address"]; ok {
		if crit.Addresses, err = oneOrMany[common.Address](v); err != nil {
			return nil, err
		}
	}
	if v, ok := r.filter["topics"]; ok {
		if crit.Topics, err = parseTopicsFilter(v); err != nil {
			return nil, err
		}
	}
	if err := checkLogQueryLimit(crit, api.logQueryLimit); err != nil {
		return nil, err
	}
	return api.run(ctx, r, k, usesLogIndex(crit), func(ctx context.Context, tx kv.TemporalTx, r *queryRequest, from, to uint64, deadline time.Time, visit visitFunc, stopAt stopAtFunc) error {
		if err := api.checkLogsAvailable(ctx, tx, min(from, to), max(from, to), crit); err != nil {
			return err
		}
		cfg, err := api.chainConfig(ctx, tx)
		if err != nil {
			return err
		}
		match := types.NewLogFilter(crit.Addresses, crit.Topics)
		windowed := len(logIndexClauses(crit)) > 1
		var blockObjs []queryObject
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
			blockObjs = blockObjs[:0]
			for it.HasNext() {
				if err := ctx.Err(); err != nil {
					return true, err
				}
				txNum, blockNum, txIndex, _, isSystemTxn, blockChanged, err := it.Next()
				if err != nil {
					return true, err
				}
				if blockChanged && header != nil {
					if done, err := visit(header.Number.Uint64(), blockObjs); err != nil || done {
						return true, err
					}
					blockObjs = blockObjs[:0]
				}
				if blockChanged {
					if blockNum != from && !time.Now().Before(deadline) {
						stopAt(prevBlock(blockNum, r.desc))
						return true, nil
					}
					if header, block, err = api.logHeader(ctx, tx, blockNum); err != nil {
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
				if blockNum != from && !time.Now().Before(deadline) {
					stopAt(prevBlock(blockNum, r.desc))
					return true, nil
				}
				receipt, err := api.logReceipt(ctx, tx, cfg, header, block, nil, txnHashes, cacheable, txIndex, txNum)
				if err != nil {
					return true, err
				}
				logs = receipt.Logs.AppendFilteredLogs(logs[:0], match, header.Time, 0)
				if r.desc {
					slices.Reverse(logs)
				}
				for _, l := range logs {
					blockObjs = append(blockObjs, queryObject{block: blockNum, txIndex: txIndex, txNum: txNum, parts: [2]jsonstream.Marshaler{l}})
				}
			}
			if header != nil {
				if done, err := visit(header.Number.Uint64(), blockObjs); err != nil || done {
					return true, err
				}
				blockObjs = blockObjs[:0]
			}
			if windowed && (header == nil || header.Number.Uint64() != winTo) {
				return visit(winTo, nil)
			}
			return false, nil
		})
	})
}

func (api *QueryAPIImpl) queryBlock(ctx context.Context, tx kv.Tx, n uint64) (*types.Block, error) {
	hash, ok, err := api.viewReader().CanonicalHash(ctx, tx, n)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, &rpc.ResourceNotFoundError{Message: fmt.Sprintf("block %d not found", n)}
	}
	block, err := api.readBlock(ctx, tx, hash, n, false)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, &rpc.ResourceNotFoundError{Message: fmt.Sprintf("block %d not found", n)}
	}
	return block, nil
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
		} else if r, err = api.logReceipt(ctx, tx, cfg, header, nil, txn, nil, cacheable, i, txNum); err != nil {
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

type callFilterSet struct {
	fromOK       func(common.Address) bool
	toOK         func(*common.Address) bool
	selectorOK   func([]byte) bool
	fromFiltered bool
	clauses      [][]kv.IndexKey
}

func parseCallFilters(r *queryRequest, limit int) (*callFilterSet, error) {
	fromOK, fromAddrs, err := r.addressFilter("from", limit)
	if err != nil {
		return nil, err
	}
	toOK, toAddrs, err := r.addressFilter("to", limit)
	if err != nil {
		return nil, err
	}
	selectorOK, err := selectorFilter(r, limit)
	if err != nil {
		return nil, err
	}
	clauses := callTreeClauses(fromAddrs, toAddrs)
	_, fromSet := r.filter["from"]
	_, toSet := r.filter["to"]
	return &callFilterSet{
		fromOK:       fromOK,
		toOK:         func(a *common.Address) bool { return (a == nil && !toSet) || (a != nil && toOK(*a)) },
		selectorOK:   selectorOK,
		fromFiltered: fromSet,
		clauses:      clauses,
	}, nil
}

func callTreeClauses(fromAddrs, toAddrs []common.Address) [][]kv.IndexKey {
	var clauses [][]kv.IndexKey
	for _, pair := range []struct {
		addrs []common.Address
		idx   kv.InvertedIdx
	}{{fromAddrs, kv.TracesFromIdx}, {toAddrs, kv.TracesToIdx}} {
		if len(pair.addrs) == 0 {
			continue
		}
		clause := make([]kv.IndexKey, len(pair.addrs))
		for i, a := range pair.addrs {
			clause[i] = kv.IndexKey{Idx: pair.idx, Key: a[:]}
		}
		clauses = append(clauses, clause)
	}
	return clauses
}

// QueryTransactions implements eth_queryTransactions.
func (api *QueryAPIImpl) QueryTransactions(ctx context.Context, req json.RawMessage) (*QueryResponse, error) {
	k := queryKind{primary: "transactions", relations: []string{"blocks"}, filters: []string{"from", "to", "selector"}}
	r, err := parseQueryRequest(req, k)
	if err != nil {
		return nil, err
	}
	cf, err := parseCallFilters(r, api.logQueryLimit)
	if err != nil {
		return nil, err
	}
	return api.run(ctx, r, k, false, func(ctx context.Context, tx kv.TemporalTx, r *queryRequest, from, to uint64, deadline time.Time, visit visitFunc, stopAt stopAtFunc) error {
		cfg, err := api.chainConfig(ctx, tx)
		if err != nil {
			return err
		}
		clauses := cf.clauses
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
		var blockObjs []queryObject
		add := func(block *types.Block, i int, txNum uint64, rs *blockReceiptState) error {
			txn := block.Transactions()[i]
			if !cf.toOK(txn.GetTo()) || !cf.selectorOK(txn.GetData()) {
				return nil
			}
			if cf.fromFiltered {
				if sender, ok := txn.GetSender(); ok && !sender.IsZero() && !cf.fromOK(sender.Value()) {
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
			if cf.fromOK(rpcTx.From) {
				blockObjs = append(blockObjs, queryObject{block: block.NumberU64(), txIndex: i, txNum: txNum, parts: [2]jsonstream.Marshaler{rpcTx, receipt}})
			}
			return nil
		}
		if len(clauses) == 0 {
			return scanBlockRange(ctx, from, to, r.desc, func(n uint64) (bool, error) {
				blockObjs = blockObjs[:0]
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
					if n != from && !time.Now().Before(deadline) {
						stopAt(prevBlock(n, r.desc))
						return true, nil
					}
					i := k
					if r.desc {
						i = len(txns) - 1 - k
					}
					if err := add(block, i, first+1+uint64(i), rs); err != nil {
						return true, err
					}
				}
				return visit(n, blockObjs)
			})
		}
		windowed := len(clauses) > 1
		return api.scanIndexWindows(ctx, from, to, r.desc, windowed, func(winFrom, winTo uint64) (bool, error) {
			txNums, err := applyIndexClausesV3(api._txNumReader, tx, min(winFrom, winTo), max(winFrom, winTo), clauses, r.by())
			if err != nil {
				return true, err
			}
			it := rawdbv3.TxNums2BlockNumsFrom(ctx, tx, api._txNumReader, txNums, r.by(), winFrom)
			defer it.Close()
			var block *types.Block
			var rs *blockReceiptState
			blockObjs = blockObjs[:0]
			for it.HasNext() {
				if err := ctx.Err(); err != nil {
					return true, err
				}
				txNum, blockNum, txIndex, _, isSystemTxn, blockChanged, err := it.Next()
				if err != nil {
					return true, err
				}
				if blockChanged && block != nil {
					if done, err := visit(block.NumberU64(), blockObjs); err != nil || done {
						return true, err
					}
					blockObjs = blockObjs[:0]
				}
				if blockChanged {
					if blockNum != from && !time.Now().Before(deadline) {
						stopAt(prevBlock(blockNum, r.desc))
						return true, nil
					}
					if block, err = api.queryBlock(ctx, tx, blockNum); err != nil {
						return true, err
					}
					rs = receiptCtx(block)
				}
				if isSystemTxn {
					continue
				}
				if blockNum != from && !time.Now().Before(deadline) {
					stopAt(prevBlock(blockNum, r.desc))
					return true, nil
				}
				if err := add(block, txIndex, txNum, rs); err != nil {
					return true, err
				}
			}
			if block != nil {
				if done, err := visit(block.NumberU64(), blockObjs); err != nil || done {
					return true, err
				}
				blockObjs = blockObjs[:0]
			}
			if windowed && (block == nil || block.NumberU64() != winTo) {
				return visit(winTo, nil)
			}
			return false, nil
		})
	})
}

func selectorFilter(r *queryRequest, limit int) (func([]byte) bool, error) {
	v, set := r.filter["selector"]
	if !set {
		return func([]byte) bool { return true }, nil
	}
	selectors, err := oneOrMany[hexutil.Bytes](v)
	if err != nil {
		return nil, err
	}
	if err := checkQueryFilterLimit(len(selectors), limit); err != nil {
		return nil, err
	}
	for _, sel := range selectors {
		if len(sel) != 4 {
			return nil, invalidQuery("selector must be 4 bytes")
		}
	}
	if len(selectors) == 1 {
		target := [4]byte(selectors[0])
		return func(input []byte) bool {
			return len(input) >= 4 && [4]byte(input[:4]) == target
		}, nil
	}
	allowed := make(map[[4]byte]struct{}, len(selectors))
	for _, sel := range selectors {
		allowed[[4]byte(sel)] = struct{}{}
	}
	return func(input []byte) bool {
		if len(input) < 4 {
			return false
		}
		_, ok := allowed[[4]byte(input[:4])]
		return ok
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

func (r *queryRequest) addressFilter(name string, limit int) (func(common.Address) bool, []common.Address, error) {
	v, ok := r.filter[name]
	if !ok {
		return func(common.Address) bool { return true }, nil, nil
	}
	addrs, err := oneOrMany[common.Address](v)
	if err != nil {
		return nil, nil, err
	}
	if err := checkQueryFilterLimit(len(addrs), limit); err != nil {
		return nil, nil, err
	}
	if len(addrs) == 1 {
		target := addrs[0]
		return func(x common.Address) bool { return x == target }, addrs, nil
	}
	allowed := make(map[common.Address]struct{}, len(addrs))
	for _, a := range addrs {
		allowed[a] = struct{}{}
	}
	return func(x common.Address) bool {
		_, ok := allowed[x]
		return ok
	}, addrs, nil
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
		if frameTx != nil && len(t.TraceAddress) == 0 && slices.Contains(frameReverted, false) {
			// A frame transaction's synthetic root carries lastErr even when the transaction was
			// accepted and other independent frames committed.
			reverted = false
		}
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

type traceJob struct {
	index int
	txNum uint64
	txn   types.Transaction
}

// traceBlockJobs replays the selected transactions of one block using replayTxnsParallel (which
// enforces read-tx limits, canonical/prune checks, and worker panic recovery) and falls back to
// sequential replay on callerTx when parallel workers are unavailable or only one tx is selected.
func (api *QueryAPIImpl) traceBlockJobs(
	ctx context.Context,
	callerTx kv.TemporalTx,
	cfg *chain.Config,
	engine protocolrules.EngineReader,
	blockNum uint64,
	header *types.Header,
	block *types.Block,
	jobs []traceJob,
	desc, includeReverted bool,
	cf *callFilterSet,
	keep func(*queryFrame) bool,
) ([][]queryFrame, error) {
	if len(jobs) == 0 {
		return nil, nil
	}
	if header == nil {
		var err error
		header, block, err = api.logHeader(ctx, callerTx, blockNum)
		if err != nil {
			return nil, err
		}
	}
	blockHash := header.Hash()
	opts := oeTraceOpts{
		config:       OeTracerConfig{IncludePrecompiles: true},
		gasOnFailure: true,
		timeout:      api.evmCallTimeout,
	}

	traceOne := func(wctx context.Context, wtx kv.TemporalTx, blockCtx evmtypes.BlockContext, signer *types.Signer, rules *chain.Rules, j traceJob) ([]queryFrame, error) {
		txn := j.txn
		if txn == nil {
			var err error
			txn, err = api.logTxn(wctx, wtx, blockNum, j.index, block)
			if err != nil {
				return nil, err
			}
		}
		msg, err := txn.AsMessage(*signer, &blockCtx.BaseFee, rules)
		if err != nil {
			return nil, err
		}
		tr, err := api.traceHistoryTx(wctx, wtx, engine, blockCtx, cfg, j.txNum, j.index, txn, msg, opts)
		if err != nil {
			return nil, err
		}
		var frameTx *types.FrameTransaction
		if txn.Type() == types.FrameTxType {
			frameTx, _ = txn.Unwrap().(*types.FrameTransaction)
		}
		return filterTraceFrames(blockHash, blockNum, txn.Hash(), j.index, tr.Trace, frameTx, desc, includeReverted, cf.fromOK, cf.toOK, cf.selectorOK, keep), nil
	}

	results := make([][]queryFrame, len(jobs))
	if len(jobs) > 1 && !api.remoteBlocks {
		baseTxNum := min(jobs[0].txNum, jobs[len(jobs)-1].txNum)
		workers := replayWorkerCount(runtime.GOMAXPROCS(0), len(jobs))
		replay, err := replayTxnsParallel(ctx, api.db, callerTx, blockNum, baseTxNum, len(jobs), workers, len(jobs), func(wctx context.Context, wtx kv.TemporalTx) (func(int) error, error) {
			blockCtx := transactions.NewEVMBlockContext(wctx, engine, header, wtx, api.viewReader(), cfg)
			signer := types.MakeSigner(cfg, blockCtx.BlockNumber, blockCtx.Time)
			rules := blockCtx.Rules(cfg)
			return func(idx int) error {
				frames, err := traceOne(wctx, wtx, blockCtx, signer, rules, jobs[idx])
				if err != nil {
					return err
				}
				results[idx] = frames
				return nil
			}, nil
		})
		if err == nil {
			err = replay.Wait()
		}
		if err == nil {
			return results, nil
		}
		if !errors.Is(err, errNoReplayReadTx) && !errors.Is(err, errBlockNotCanonical) {
			return nil, err
		}
	}

	blockCtx := transactions.NewEVMBlockContext(ctx, engine, header, callerTx, api.viewReader(), cfg)
	signer := types.MakeSigner(cfg, blockCtx.BlockNumber, blockCtx.Time)
	rules := blockCtx.Rules(cfg)
	for i, j := range jobs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		frames, err := traceOne(ctx, callerTx, blockCtx, signer, rules, j)
		if err != nil {
			return nil, err
		}
		results[i] = frames
	}
	return results, nil
}

func (api *QueryAPIImpl) queryFrames(ctx context.Context, req json.RawMessage, primary string, keep func(*queryFrame) bool) (*QueryResponse, error) {
	if !api.tracesEnabled {
		return nil, &rpc.CustomError{
			Code:    rpc.ErrCodeMethodNotSupported,
			Message: fmt.Sprintf("eth_query%s%s requires the trace API to be enabled", strings.ToUpper(primary[:1]), primary[1:]),
		}
	}
	k := queryKind{primary: primary, relations: []string{"transactions", "blocks"}, filters: []string{"from", "to", "selector", "includeReverted"}}
	if primary == "transfers" {
		k.filters = []string{"from", "to", "includeReverted"}
	}
	r, err := parseQueryRequest(req, k)
	if err != nil {
		return nil, err
	}
	cf, err := parseCallFilters(r, api.logQueryLimit)
	if err != nil {
		return nil, err
	}
	var includeReverted bool
	if v, ok := r.filter["includeReverted"]; ok && json.Unmarshal(v, &includeReverted) != nil {
		return nil, invalidQuery("includeReverted must be a boolean")
	}
	return api.run(ctx, r, k, false, func(ctx context.Context, tx kv.TemporalTx, r *queryRequest, from, to uint64, deadline time.Time, visit visitFunc, stopAt stopAtFunc) error {
		cfg, err := api.chainConfig(ctx, tx)
		if err != nil {
			return err
		}
		engine := api.engine()
		var blockObjs []queryObject
		flushBlock := func(blockNum uint64, header *types.Header, block *types.Block, jobs []traceJob) (bool, error) {
			if len(jobs) == 0 {
				return visit(blockNum, nil)
			}
			blkCtx := ctx
			var blkCancel context.CancelFunc
			if blockNum != from {
				if !time.Now().Before(deadline) {
					stopAt(prevBlock(blockNum, r.desc))
					return true, nil
				}
				blkCtx, blkCancel = context.WithDeadline(ctx, deadline)
			}
			results, err := api.traceBlockJobs(blkCtx, tx, cfg, engine, blockNum, header, block, jobs, r.desc, includeReverted, cf, keep)
			if blkCancel != nil {
				blkCancel()
			}
			if err != nil {
				if blockNum != from && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
					stopAt(prevBlock(blockNum, r.desc))
					return true, nil
				}
				return true, err
			}
			blockObjs = blockObjs[:0]
			for idx, job := range jobs {
				for j := range results[idx] {
					blockObjs = append(blockObjs, queryObject{
						block:   blockNum,
						txIndex: job.index,
						txNum:   job.txNum,
						parts:   [2]jsonstream.Marshaler{&results[idx][j]},
					})
				}
			}
			return visit(blockNum, blockObjs)
		}

		if len(cf.clauses) == 0 {
			var jobs []traceJob
			return scanBlockRange(ctx, from, to, r.desc, func(n uint64) (bool, error) {
				block, err := api.queryBlock(ctx, tx, n)
				if err != nil {
					return true, err
				}
				txns := block.Transactions()
				if len(txns) == 0 {
					return visit(n, nil)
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
					jobs = append(jobs, traceJob{index: i, txNum: first + 1 + uint64(i), txn: txns[i]})
				}
				return flushBlock(n, header, block, jobs)
			})
		}

		var jobs []traceJob
		windowed := len(cf.clauses) > 1
		return api.scanIndexWindows(ctx, from, to, r.desc, windowed, func(winFrom, winTo uint64) (bool, error) {
			txNums, err := applyIndexClausesV3(api._txNumReader, tx, min(winFrom, winTo), max(winFrom, winTo), cf.clauses, r.by())
			if err != nil {
				return true, err
			}
			it := rawdbv3.TxNums2BlockNumsFrom(ctx, tx, api._txNumReader, txNums, r.by(), winFrom)
			defer it.Close()
			var lastBlock uint64
			var hasBlock bool
			jobs = jobs[:0]
			for it.HasNext() {
				if err := ctx.Err(); err != nil {
					return true, err
				}
				txNum, blockNum, txIndex, _, isSystemTxn, blockChanged, err := it.Next()
				if err != nil {
					return true, err
				}
				if blockChanged && hasBlock {
					if done, err := flushBlock(lastBlock, nil, nil, jobs); err != nil || done {
						return true, err
					}
					jobs = jobs[:0]
				}
				lastBlock, hasBlock = blockNum, true
				if !isSystemTxn {
					jobs = append(jobs, traceJob{index: txIndex, txNum: txNum})
				}
			}
			if hasBlock {
				if done, err := flushBlock(lastBlock, nil, nil, jobs); err != nil || done {
					return true, err
				}
				jobs = jobs[:0]
			}
			if windowed && (!hasBlock || lastBlock != winTo) {
				return visit(winTo, nil)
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
