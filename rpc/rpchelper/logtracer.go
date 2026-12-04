package rpchelper

import (
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

var (
	// keccak256("Transfer(address,address,uint256)")
	transferTopic = common.HexToHash("ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef")
	// ERC-7528
	transferAddress = common.HexToAddress("0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE")
)

// LogTracer is a simple tracing utility that records all the logs and ether transfers. Transfers are recorded as if they
// were logs. Transfer events include:
// - tx value
// - call value
// - self-destructs
//
// The log format for a transfer is:
// - address: transferAddress
// - data: Value
// - topics:
//   - Transfer(address,address,uint256)
//   - Sender address
//   - Recipient address
type LogTracer struct {
	// logs keeps logs for all open call frames.
	// This lets us clear logs for failed calls.
	logs           [][]*types.Log
	count          int
	traceTransfers bool
	blockNumber    uint64
	blockHash      common.Hash
	txHash         common.Hash
	txIdx          uint
}

func NewLogTracer(traceTransfers bool, blockNumber uint64, blockHash, txHash common.Hash, txIndex uint) *LogTracer {
	return &LogTracer{
		traceTransfers: traceTransfers,
		blockNumber:    blockNumber,
		blockHash:      blockHash,
		txHash:         txHash,
		txIdx:          txIndex,
	}
}

func (t *LogTracer) Hooks() *tracing.Hooks {
	return &tracing.Hooks{
		OnEnterV2: t.onEnterV2,
		OnExitV2:  t.onExitV2,
		OnLog:     t.onLog,
	}
}

func (t *LogTracer) onEnterV2(depth int, typ byte, from accounts.Address, to accounts.Address, precompile bool, input []byte, gas mdgas.MdGas, value uint256.Int, code []byte) {
	t.logs = append(t.logs, make([]*types.Log, 0))
	op := vm.OpCode(typ)
	if op != vm.DELEGATECALL && op != vm.CALLCODE && !value.IsZero() {
		t.captureTransfer(from, to, &value)
	}
}

func (t *LogTracer) onExitV2(depth int, output []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool) {
	if depth == 0 {
		t.onEnd(reverted)
		return
	}
	size := len(t.logs)
	if size <= 1 {
		return
	}
	// pop call
	call := t.logs[size-1]
	t.logs = t.logs[:size-1]
	size--

	// Clear logs if call failed. They are the latest logs, so their indices are free again.
	if reverted {
		t.count -= len(call)
	} else {
		t.logs[size-1] = append(t.logs[size-1], call...)
	}
}

func (t *LogTracer) onEnd(reverted bool) {
	if reverted {
		t.count -= len(t.logs[0])
		t.logs[0] = nil
	}
}

func (t *LogTracer) onLog(log *types.Log) {
	// System calls run without the EVM hooks, so their logs reach the state hook outside any frame.
	if len(t.logs) == 0 {
		return
	}
	t.captureLog(log.Address, log.Topics, log.Data)
}

func (t *LogTracer) captureLog(address common.Address, topics []common.Hash, data []byte) {
	t.logs[len(t.logs)-1] = append(t.logs[len(t.logs)-1], &types.Log{
		Address:     address,
		Topics:      topics,
		Data:        data,
		BlockNumber: hexutil.Uint64(t.blockNumber),
		BlockHash:   t.blockHash,
		TxHash:      t.txHash,
		TxIndex:     hexutil.Uint(t.txIdx),
		Index:       hexutil.Uint(t.count),
	})
	t.count++
}

func (t *LogTracer) captureTransfer(from, to accounts.Address, value *uint256.Int) {
	if !t.traceTransfers {
		return
	}
	fromValue := from.Value()
	toValue := to.Value()
	topics := []common.Hash{
		transferTopic,
		common.BytesToHash(fromValue[:]),
		common.BytesToHash(toValue[:]),
	}
	valueHash := common.BigToHash(value.ToBig())
	t.captureLog(transferAddress, topics, valueHash[:])
}

// Reset prepares the LogTracer for the next transaction.
func (t *LogTracer) Reset(txHash common.Hash, txIdx uint) {
	t.logs = nil
	t.txHash = txHash
	t.txIdx = txIdx
}

func (t *LogTracer) Logs() []*types.Log {
	if len(t.logs) == 0 {
		return []*types.Log{}
	}
	return t.logs[0]
}
