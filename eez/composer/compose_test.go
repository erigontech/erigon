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

package composer

import (
	"bytes"
	"cmp"
	"context"
	"crypto/ecdsa"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/erigontech/erigon/eez/prove"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/follower"
	"github.com/erigontech/erigon/eez/internal/stateless"
	"github.com/erigontech/erigon/eez/internal/testfixtures"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/post"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/seqsig"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// memL1 is an L1 whose every block has state m, and gas limit gasLimit,
// 30,000,000 when zero.
type memL1 struct {
	m *memState
	// failed fails every read, unviewed those of a whole state.
	failed, unviewed error
	gasLimit         uint64
	// gasUsed is every block's gas used.
	gasUsed uint64
	// views counts the views of a block's state.
	views int
}

func (l *memL1) ViewState(_ context.Context, hash common.Hash, read func(*types.Header, state.StateReader) error) error {
	l.views++
	if err := cmp.Or(l.failed, l.unviewed); err != nil {
		return err
	}
	gas := l.gasLimit
	if gas == 0 {
		gas = 30_000_000
	}
	h := &types.Header{Number: *uint256.NewInt(100), Time: 1_800_000_000, GasLimit: gas, GasUsed: l.gasUsed, BaseFee: uint256.NewInt(1), Extra: []byte{}}
	return read(h, l.m)
}

func (l *memL1) Nonces(_ context.Context, _ common.Hash, addrs []common.Address) (map[common.Address]uint64, error) {
	if l.failed != nil {
		return nil, l.failed
	}
	return memNonces(l.m, addrs)
}

// memNonces returns the nonces of addrs in m.
func memNonces(m state.StateReader, addrs []common.Address) (map[common.Address]uint64, error) {
	nonces := map[common.Address]uint64{}
	for _, addr := range addrs {
		a, err := m.ReadAccountData(accounts.InternAddress(addr))
		if err != nil {
			return nil, err
		}
		nonces[addr] = 0
		if a != nil {
			nonces[addr] = a.Nonce
		}
	}
	return nonces, nil
}

var (
	crossProxy = common.HexToAddress("0xaaaa0000000000000000000000000000000000ff")
	// The window's outbound calls go through the rollup's proxies of
	// outboundTargets, and arrive through senderProxy, l2Sender's on L1.
	outboundProxies = []common.Address{common.HexToAddress("0x1Fc99E43B3DBECFe7dFe20Ae0ACbD58dEea30cf7"), common.HexToAddress("0x7A9dc1EC60AcB39eEb90A470Ab014C5998998582")}
	outboundTargets = []common.Address{common.HexToAddress("0x2E983A1Ba5e8b38AAAeC4B440B9dDcFBf72E15d1"), common.HexToAddress("0x8438Ad1C834623CfF278AB6829a248E37C2D7E3f")}
	senderProxy     = common.HexToAddress("0x7ed95b38a527a21e90176b4b441b15f1725872b7")
)

// targetTime is the time of block 101, the one after every memL1 block.
const targetTime = 1_800_000_012

// crossFixture composes on window 210's Sync block parent, with an L1 on
// which the window's recorded calls are held transactions away: its manager
// runs EEZL2's code at EEZL2's address, where the rollup's proxies, copied,
// take its calls; the outbound sender's proxy is registered, and the
// outbound targets answer as recorded.
type crossFixture struct {
	w      *syncWindow
	call   *Call
	output []byte
	l1     *memL1
	key    *ecdsa.PrivateKey
	pool   *HeldPool
	c      *Composer
	// chain is the rollup's canonical chain, which poster sets.
	chain windowChain
	// maxTxs and maxGas bound the held transactions a Sync block takes and
	// the gas of its posting.
	maxTxs int
	maxGas uint64
	// witnesses, when set, replaces the window's store; rewound records
	// the heads the composer moves back to.
	witnesses Witnesses
	rewound   []common.Hash
	// gas is the gas limit of the transactions held, 1,000,000 when zero.
	gas uint64
	// l2 overlays the rollup's state; l2Key and l2Key2 are rollup accounts
	// in it.
	l2            *memState
	l2Key, l2Key2 *ecdsa.PrivateKey
	escrow        *uint256.Int
	// escrowAt records the L1 block the escrow was read at.
	escrowAt common.Hash
	// assembleErr, when set, fails the Sync block's assembly.
	assembleErr error
	// failAt, when set, fails the assembled Sync block's receipt at it.
	failAt *int
	// onAssemble, when set, runs as the Sync block is assembled.
	onAssemble func()
	// importErr, when set, fails the import of a rich Sync block.
	importErr error
}

// l1Parent is the L1 block window 210's bundle is built on: the fixture's
// block 100 with the recorded parent's hash, which its native transactions
// name.
var l1Parent = sequencer.L1Ref{Number: 100, Hash: common.HexToHash("0x3d24ba809c7c76fcc64fea3ac8c3082519b106bc866e58304b3077a7bbe2e56a")}

func newCrossFixture(t *testing.T) *crossFixture {
	t.Helper()
	w := loadSyncWindow(t)
	_, call, output := recordedDelivery(t, w)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	m := newMemState()
	m.fund(crypto.PubkeyToAddress(key.PublicKey), 1e18)
	// The L1 manager and its proxies run the contracts of an L1 #235 left
	// unchanged: those of window 468's chain.
	l1Code := preStateOf(t, "captured-devnet-window-468")
	eezl2, err := l1Code.ReadAccountCode(accounts.InternAddress(protocol.EEZL2Address))
	require.NoError(t, err)
	proxyCode, err := l1Code.ReadAccountCode(accounts.InternAddress(outboundProxies[0]))
	require.NoError(t, err)
	m.deploy(protocol.EEZL2Address, eezl2)
	m.set(protocol.EEZL2Address, protocol.ProxyKey(crossProxy), proxyWord(call.Target, 1))
	m.deploy(senderProxy, proxyCode)
	m.set(protocol.EEZL2Address, protocol.ProxyKey(senderProxy), proxyWord(l2Sender, 1))
	m.deploy(outboundTargets[0], []byte{0x60, 0x01, 0x60, 0x00, 0x52, 0x60, 0x04, 0x35, 0x60, 0x20, 0x52, 0x60, 0x40, 0x60, 0x00, 0xf3})
	m.deploy(outboundTargets[1], []byte{0x00})
	m.deploy(call.Source, forward(crossProxy, false))
	m.deploy(unproxied, append(callTo(nobody), 0x00))
	m.deploy(revertTarget, []byte{0x61, 0xde, 0xad, 0x60, 0x00, 0x52, 0x60, 0x02, 0x60, 0x1e, 0xfd})
	m.deploy(aaTarget, slices.Concat([]byte{0x7f}, bytes.Repeat([]byte{0xaa}, 32), []byte{0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3}))
	m.deploy(bbTarget, slices.Concat([]byte{0x7f}, bytes.Repeat([]byte{0xbb}, 32), []byte{0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3}))
	m.deploy(counter, []byte{0x5f, 0x54, 0x60, 0x01, 0x01, 0x80, 0x5f, 0x55, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3})
	m.deploy(tcounter, tcounterCode)
	m.deploy(originTarget, originCode)
	l2Key, err := crypto.GenerateKey()
	require.NoError(t, err)
	f := &crossFixture{w: w, call: call, output: output, l1: &memL1{m: m}, key: key, l2: newMemState(), l2Key: l2Key}
	f.pool = NewHeldPool(func(n uint64) (common.Hash, bool, error) {
		if b := f.chain[n]; b != nil {
			return b.Hash(), true, nil
		}
		return common.Hash{}, false, nil
	}, log.New())
	f.l2.fund(crypto.PubkeyToAddress(l2Key.PublicKey), 1e18)
	f.l2.deploy(l2Twice, slices.Concat(callTo(outboundProxies[1]), callTo(outboundProxies[1]), []byte{0x00}))
	for p, target := range map[common.Address]common.Address{otherProxy: outboundTargets[1], revertProxy: revertTarget} {
		f.l2.deploy(p, proxyCode)
		rollup := uint64(0)
		if p == otherProxy {
			rollup = 2
		}
		f.l2.set(protocol.EEZL2Address, protocol.ProxyKey(p), proxyWord(target, rollup))
	}
	f.registerL1Proxy(t, crypto.PubkeyToAddress(l2Key.PublicKey))
	f.registerL1Proxy(t, l2Twice)
	// The window's outbound calls leave from the contracts their user
	// transactions call.
	for i := range w.batch.Entries {
		for _, c := range w.batch.Entries[i].L2ToL1Calls {
			f.registerL1Proxy(t, c.SourceAddress)
		}
	}
	for _, c := range []struct{ proxy, target common.Address }{{aaProxy, aaTarget}, {bbProxy, bbTarget}, {counterProxy, counter}, {tcounterProxy, tcounter}, {originProxy, originTarget}} {
		f.l2.deploy(c.proxy, proxyCode)
		f.l2.set(protocol.EEZL2Address, protocol.ProxyKey(c.proxy), proxyWord(c.target, 0))
	}
	f.l2.deploy(l2CounterTwice, slices.Concat(callTo(counterProxy), callTo(counterProxy), []byte{0x00}))
	f.registerL1Proxy(t, l2CounterTwice)
	f.l2Key2, err = crypto.GenerateKey()
	require.NoError(t, err)
	f.l2.fund(crypto.PubkeyToAddress(f.l2Key2.PublicKey), 1e18)
	f.registerL1Proxy(t, crypto.PubkeyToAddress(f.l2Key2.PublicKey))
	f.l2.deploy(l2Stingy, slices.Concat([]byte{0x5f, 0x5f, 0x5f, 0x5f, 0x5f}, push20(outboundProxies[1]), []byte{0x61, 0x75, 0x30, 0xf1, 0x50, 0x00}))
	f.registerL1Proxy(t, l2Stingy)
	pre := w.pre
	pre.Reader = &overlay{StateReader: w.pre.Reader, m: f.l2}
	f.maxTxs, f.maxGas = defaultMaxTxs, MaxPostBatchGas
	f.c = NewComposer(devnetBatcher(w.batch.ProofSystems[0]), nil, &CrossChain{
		Pool: f.pool, L1: f.l1, L1Config: chain.TestChainOsakaConfig, Manager: protocol.EEZL2Address,
		L1Hash: func(_ context.Context, n uint64) (common.Hash, error) {
			if n == l1Parent.Number {
				return l1Parent.Hash, nil
			}
			return common.Hash{0x1, byte(n)}, nil
		},
		L2: func(_ context.Context, _ *types.Header, read func(PreState) error) error { return read(pre) },
		L2Nonces: func(_ context.Context, _ uint64, addrs []common.Address) (map[common.Address]uint64, error) {
			return memNonces(pre.Reader, addrs)
		},
		Header: func(*types.Header, rules.ChainHeaderReader) (*types.Header, error) {
			return types.CopyHeader(w.sync.Header()), nil
		},
		L1Head: func(context.Context) (*l1.Header, error) {
			return &l1.Header{Number: l1Parent.Number, Hash: l1Parent.Hash}, nil
		},
		Assemble: func(_ context.Context, _ *types.Header, txs []types.Transaction) (*types.BlockWithReceipts, error) {
			if f.assembleErr != nil {
				return nil, f.assembleErr
			}
			if f.onAssemble != nil {
				f.onAssemble()
			}
			block, receipts := f.assembled(t, txs)
			if f.failAt != nil {
				receipts[*f.failAt].Status = types.ReceiptStatusFailed
			}
			return &types.BlockWithReceipts{Block: block, Receipts: receipts}, nil
		},
		L2Config: w.config, Engine: w.engine, Sync: w.ctx(),
		Escrow: func(_ context.Context, block common.Hash) (*uint256.Int, error) {
			f.escrowAt = block
			if f.escrow == nil {
				return nil, errDown
			}
			return f.escrow, nil
		},
	}, log.New())
	return f
}

// compose composes window 210's Sync block on a cursor at its parent: the
// window holds the Sync block alone.
func (f *crossFixture) compose(t *testing.T) *effects {
	t.Helper()
	sync := f.w.sync.Header()
	return f.composeOn(t, sync.Number.Uint64(), sync)
}

// composeOn composes a Sync block on parent, the window settled from cursor.
func (f *crossFixture) composeOn(t *testing.T, cursor uint64, parent *types.Header) *effects {
	t.Helper()
	fx, err := f.c.compose(t.Context(), 1, cursor, parent, l1Parent, targetTime, f.budget())
	require.NoError(t, err)
	return fx
}

// left returns the held transactions fx does not carry, in admission order.
func (f *crossFixture) left(fx *effects) []*Held {
	return slices.DeleteFunc(all(f.pool), func(tx *Held) bool { return slices.Contains(hashesOf(fx.held), tx.Hash) })
}

// deferred returns how many compositions tx, held, has waited out.
func (f *crossFixture) deferred(tx *Held) uint32 {
	f.pool.mu.Lock()
	defer f.pool.mu.Unlock()
	return f.pool.byHash[tx.Hash].Deferred
}

// count sets tx's counts, as earlier compositions left them.
func (f *crossFixture) count(tx *Held) { f.pool.KeepCounts([]*Held{tx}) }

// budget is the batch budget of window 210's rich Sync ticket.
func (f *crossFixture) budget() *composepb.BatchBudget {
	return syncBudget(f.maxTxs, f.maxGas, len(f.c.batcher.ProofSystems))
}

// windowGas is the posting's projection at the standard rate of window 210's
// anchor-only batch over blocks, the cursor's child to an empty Sync block.
func (f *crossFixture) windowGas(t *testing.T, blocks ...*types.Block) uint64 {
	t.Helper()
	b, err := windowBudget(f.c.batcher, len(f.c.batcher.ProofSystems), MaxPostBatchGas, 0, append(blocks, types.NewBlockWithHeader(f.w.sync.Header(), nil)))
	require.NoError(t, err)
	return b.projected
}

// deliveryCost is what window 210's inbound delivery adds to a posting: an
// entry, its deferred form and its sidecar.
func (f *crossFixture) deliveryCost(t *testing.T) uint64 {
	t.Helper()
	sidecar, err := protocol.NewInboundSidecar(&protocol.IncomingCall{
		SourceAddress: f.call.Source, SourceRollupID: f.call.SourceRollup, TargetAddress: f.call.Target, RollupID: f.call.RollupID,
		Value: f.call.Value.ToBig(), Data: f.call.Data, ReturnData: f.output,
	})
	require.NoError(t, err)
	encSidecar, err := protocol.EncodeExecutionEntry(sidecar)
	require.NoError(t, err)
	encDeferred, err := protocol.EncodeExecutionEntry(&protocol.ExecutionEntry{
		ProxyEntryHash: sidecar.ProxyEntryHash, DestinationRollupID: f.call.RollupID, ReturnData: f.output, Success: true,
	})
	require.NoError(t, err)
	return postBatchEntryGas + calldataGas(encSidecar) + calldataGas(encDeferred)
}

var (
	// l2Twice calls the second outbound proxy twice.
	l2Twice = common.HexToAddress("0xb000000000000000000000000000000000000001")
	// aaProxy, bbProxy and counterProxy stand for L1's aaTarget and
	// bbTarget, which return a word of 0xaa and 0xbb, and counter, which
	// returns its count after one more.
	aaProxy      = common.HexToAddress("0xb0000000000000000000000000000000000000f3")
	bbProxy      = common.HexToAddress("0xb0000000000000000000000000000000000000f4")
	counterProxy = common.HexToAddress("0xb0000000000000000000000000000000000000f5")
	// tcounterProxy and originProxy stand for L1's tcounter and
	// originTarget.
	tcounterProxy  = common.HexToAddress("0xb0000000000000000000000000000000000000f6")
	originProxy    = common.HexToAddress("0xb0000000000000000000000000000000000000f7")
	aaTarget       = common.HexToAddress("0xd0000000000000000000000000000000000000aa")
	bbTarget       = common.HexToAddress("0xd0000000000000000000000000000000000000bb")
	counter        = common.HexToAddress("0xd0000000000000000000000000000000000000cc")
	l2CounterTwice = common.HexToAddress("0xb000000000000000000000000000000000000003")
	// l2Stingy calls the second outbound proxy with 30,000 gas, too little
	// for EEZL2 to serve the call, and ignores the failure.
	l2Stingy = common.HexToAddress("0xb000000000000000000000000000000000000002")
	// otherProxy stands on the rollup for a contract of rollup 2;
	// revertProxy for revertTarget on L1.
	otherProxy  = common.HexToAddress("0xb0000000000000000000000000000000000000f1")
	revertProxy = common.HexToAddress("0xb0000000000000000000000000000000000000f2")
)

// registerL1Proxy deploys and registers on L1 the proxy of a, a rollup
// account: EEZL2's code, the manager's here, refuses to create it.
func (f *crossFixture) registerL1Proxy(t *testing.T, a common.Address) common.Address {
	t.Helper()
	header := &types.Header{Number: *uint256.NewInt(100), GasLimit: 30_000_000, BaseFee: uint256.NewInt(1), Extra: []byte{}}
	src := NewSource(chain.TestChainOsakaConfig, header, f.l1.m, func(uint64) (common.Hash, error) { return common.Hash{}, nil }, protocol.EEZL2Address, 0)
	out, err := src.view(protocol.EncodeComputeCrossChainProxyAddress(a, 1))
	require.NoError(t, err)
	p, err := protocol.DecodeAddressReturn(out)
	require.NoError(t, err)
	f.l1.m.deploy(p, f.l1.m.code[senderProxy])
	f.l1.m.set(protocol.EEZL2Address, protocol.ProxyKey(p), proxyWord(a, 1))
	return p
}

// holdOut holds a rollup transaction of l2Key's, of nonce, calling to.
func (f *crossFixture) holdOut(t *testing.T, nonce uint64, to common.Address, value uint64, data []byte) *Held {
	t.Helper()
	return f.holdOutGas(t, nonce, to, value, data, 600_000)
}

func (f *crossFixture) holdOutGas(t *testing.T, nonce uint64, to common.Address, value uint64, data []byte, gas uint64) *Held {
	t.Helper()
	return f.holdOutOf(t, f.l2Key, nonce, to, value, data, gas)
}

func (f *crossFixture) holdOutOf(t *testing.T, key *ecdsa.PrivateKey, nonce uint64, to common.Address, value uint64, data []byte, gas uint64) *Held {
	t.Helper()
	sender := crypto.PubkeyToAddress(key.PublicKey)
	tx := &types.DynamicFeeTransaction{CommonTx: types.CommonTx{Nonce: nonce, GasLimit: gas, To: &to, Data: data}, ChainID: *uint256.MustFromBig(f.w.config.ChainID.ToBig())}
	tx.Value.SetUint64(value)
	tx.FeeCap.Mul(f.w.sync.BaseFee(), uint256.NewInt(2))
	tx.TipCap.SetUint64(1)
	signed, err := types.SignTx(tx, *types.LatestSignerForChainID(&tx.ChainID), key)
	require.NoError(t, err)
	return f.pushHeld(t, signed, sender, Outbound, f.l2.accounts[sender].Nonce)
}

// pushHeld holds tx, sender's, crossing direction, admitted on sender's
// nonce onChain.
func (f *crossFixture) pushHeld(t *testing.T, tx types.Transaction, sender common.Address, direction Direction, onChain uint64) *Held {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, tx.MarshalBinary(&buf))
	h := &Held{Raw: buf.Bytes(), Hash: tx.Hash(), Sender: sender, Nonce: tx.GetNonce(), Direction: direction}
	h.MaxFee.Set(tx.GetFeeCap())
	h.Tip.Set(tx.GetTipCap())
	require.NoError(t, f.pool.Push(h, onChain))
	return h
}

// hold holds the L1 transaction of nonce calling to with data.
func (f *crossFixture) hold(t *testing.T, nonce uint64, to common.Address, data []byte) *Held {
	t.Helper()
	return f.holdOn(t, nonce, 0, to, data)
}

// holdOn holds the L1 transaction of nonce calling to with data, admitted on
// a pending L1 nonce onChain.
func (f *crossFixture) holdOn(t *testing.T, nonce, onChain uint64, to common.Address, data []byte) *Held {
	t.Helper()
	gas := f.gas
	if gas == 0 {
		gas = 1_000_000
	}
	tx := &types.DynamicFeeTransaction{CommonTx: types.CommonTx{Nonce: nonce, GasLimit: gas, To: &to, Data: data}, ChainID: *uint256.MustFromBig(chain.TestChainOsakaConfig.ChainID.ToBig())}
	tx.FeeCap.SetUint64(10)
	tx.TipCap.SetUint64(1)
	signed, err := types.SignTx(tx, *types.LatestSignerForChainID(&tx.ChainID), f.key)
	require.NoError(t, err)
	return f.pushHeld(t, signed, crypto.PubkeyToAddress(f.key.PublicKey), Inbound, onChain)
}

func TestComposeDeliversAHeldCall(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	built := logged(f.c, "eez.composer.sync_slot.built")
	fx := f.compose(t)
	require.NotNil(t, fx)
	require.Equal(t, []*Held{trigger}, fx.held)
	require.Equal(t, uint64(1), (*built)["ticket"])
	require.Equal(t, []common.Hash{trigger.Hash}, (*built)["heldTxs"])
	require.Equal(t, l1Parent.Hash, fx.anchor)
	require.Len(t, fx.deliveries, 1)
	require.Len(t, fx.txs, 1)
	d := fx.deliveries[0]
	require.Equal(t, f.output, d.Sidecar.ReturnData)
	require.Equal(t, d.Tx.Hash(), fx.txs[0].Hash())
	require.Equal(t, f.call.Source, d.Call.SourceAddress)
	require.Equal(t, f.call.Target, d.Call.TargetAddress)
	require.Equal(t, []*Held{trigger}, all(f.pool), "held still")
}

func TestComposeRefuses(t *testing.T) {
	t.Run("a call to no proxy is evicted with its chain", func(t *testing.T) {
		f := newCrossFixture(t)
		f.hold(t, 0, unproxied, nil)
		f.hold(t, 1, f.call.Source, f.call.Data)
		require.Nil(t, f.compose(t))
		require.Zero(t, f.pool.Len())
	})
	t.Run("a spent nonce waits, not its chain", func(t *testing.T) {
		f := newCrossFixture(t)
		spent := f.hold(t, 0, f.call.Source, f.call.Data)
		next := f.hold(t, 1, f.call.Source, f.call.Data)
		f.l1.m.accounts[crypto.PubkeyToAddress(f.key.PublicKey)].Nonce = 1
		fx := f.compose(t)
		require.NotNil(t, fx)
		require.Equal(t, []*Held{next}, fx.held)
		require.Equal(t, []*Held{spent}, f.left(fx), "held until its nonce is final")
	})
	t.Run("an L1 failure waits for the next slot", func(t *testing.T) {
		f := newCrossFixture(t)
		trigger := f.hold(t, 0, f.call.Source, f.call.Data)
		down := errors.New("L1 node down")
		sync := f.w.sync.Header()
		for name, fail := range map[string]*error{"its nonces": &f.l1.failed, "its state": &f.l1.unviewed} {
			*fail = down
			fx, err := f.c.compose(t.Context(), 1, sync.Number.Uint64(), sync, l1Parent, targetTime, f.budget())
			require.ErrorIs(t, err, down, name)
			require.Nil(t, fx, name)
			require.Equal(t, []*Held{trigger}, all(f.pool), name)
			*fail = nil
		}
	})
}

// TestComposeWithNothingUsable: transactions that wait for finality alone
// cost a slot their senders' nonces, no state of L1.
func TestComposeWithNothingUsable(t *testing.T) {
	f := newCrossFixture(t)
	f.hold(t, 0, f.call.Source, f.call.Data)
	f.l1.m.accounts[crypto.PubkeyToAddress(f.key.PublicKey)].Nonce = 1
	require.Nil(t, f.compose(t))
	require.Equal(t, 1, f.pool.Len())
	require.Zero(t, f.l1.views)
}

// TestComposeWaitsOnANonceGap: a held transaction whose nonce is ahead of
// its sender's on L1, admitted on a pending nonce, waits with the rest of
// its chain for the predecessor sent elsewhere, without taking the slot's
// drain from others; a gap that does not close evicts the chain.
func TestComposeWaitsOnANonceGap(t *testing.T) {
	sender := func(f *crossFixture) common.Address { return crypto.PubkeyToAddress(f.key.PublicKey) }
	t.Run("waits, then composes", func(t *testing.T) {
		f := newCrossFixture(t)
		first := f.holdOn(t, 1, 1, f.call.Source, f.call.Data)
		second := f.hold(t, 2, f.call.Source, f.call.Data)
		require.Nil(t, f.compose(t))
		require.Equal(t, 2, f.pool.Len(), "not evicted")
		require.Equal(t, uint32(1), f.deferred(first))
		f.l1.m.accounts[sender(f)].Nonce = 1
		fx := f.compose(t)
		require.NotNil(t, fx)
		require.Equal(t, []*Held{first, second}, fx.held)
		require.Zero(t, f.deferred(first), "composed, its wait is over")
	})
	t.Run("others compose behind a full drain of it", func(t *testing.T) {
		f := newCrossFixture(t)
		f.maxTxs = 2
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		f.l1.m.fund(crypto.PubkeyToAddress(key.PublicKey), 1e18)
		gapped := []*Held{f.holdOn(t, 1, 1, f.call.Source, f.call.Data), f.hold(t, 2, f.call.Source, f.call.Data)}
		other := *f
		other.key = key
		ready := other.hold(t, 0, f.call.Source, f.call.Data)
		fx := f.compose(t)
		require.NotNil(t, fx)
		require.Equal(t, []*Held{ready}, fx.held)
		require.Equal(t, hashesOf(gapped), hashesOf(f.left(fx)), "waiting, in order")
	})
	t.Run("a gap that does not close", func(t *testing.T) {
		f := newCrossFixture(t)
		first := f.holdOn(t, 1, 1, f.call.Source, f.call.Data)
		f.hold(t, 2, f.call.Source, f.call.Data)
		first.Deferred = maxDeferrals - 1
		f.count(first)
		require.Nil(t, f.compose(t))
		require.Zero(t, f.pool.Len())
	})
}

// TestComposeStopsAtItsDeadline: a composition whose context has ended
// takes nothing and leaves the pool as it was.
func TestComposeStopsAtItsDeadline(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	sync := f.w.sync.Header()
	fx, err := f.c.compose(ctx, 1, sync.Number.Uint64(), sync, l1Parent, targetTime, f.budget())
	require.NoError(t, err)
	require.Nil(t, fx)
	require.Equal(t, []*Held{trigger}, all(f.pool))
}

// TestComposeDropsALateComposition: a deadline that passes after a
// transaction composed leaves nothing composed: a Sync block committed then
// could not be proven in time.
func TestComposeDropsALateComposition(t *testing.T) {
	f := newCrossFixture(t)
	first := f.hold(t, 0, f.call.Source, f.call.Data)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	f.l1.m.fund(crypto.PubkeyToAddress(key.PublicKey), 1e18)
	poison := *f
	poison.key = key
	poison.hold(t, 0, unproxied, nil)
	next := f.hold(t, 1, f.call.Source, f.call.Data)
	c, _, _, chain := f.poster(t, nil)
	ts := f.w.sync.Time()
	left := 300 * time.Millisecond
	tk := c.syncTicket(&emission{cursor: 204, target: post.Target{Block: 101, Time: ts}}, chain.syncParent(f), ts, l1Parent, left)
	// The deadline passes as the poison one is evicted, after the first
	// composed.
	var late map[string]any
	l := log.New()
	l.SetHandler(onLog(func(r *log.Record) {
		if strings.Contains(r.Msg, "cannot compose, evicted") {
			time.Sleep(left + 200*time.Millisecond)
		}
		if ctx := recordContext(r); ctx["event"] == "eez.composer.compose.late" {
			late = ctx
		}
	}))
	f.c.logger = l
	require.NotNil(t, f.c.Ticket(t.Context(), tk).GetNothing())
	require.Equal(t, SlotLate, f.c.Status().SyncSlot.Outcome)
	require.Equal(t, tk.GetId(), late["ticket"])
	require.Equal(t, 1, late["composed"])
	require.Equal(t, []*Held{first, next}, all(f.pool))
}

// TestComposeRunsInTheTargetBlock: a held transaction runs on the anchor's
// state in the context of the block its bundle aims at: that block's number,
// time and base fee, not the anchor's, and the writes it starts with.
func TestComposeRunsInTheTargetBlock(t *testing.T) {
	f := newCrossFixture(t)
	// A full anchor at base fee 1 has its child at base fee 2.
	f.l1.gasUsed = 30_000_000
	f.l1.m.deploy(params.BeaconRootsAddress.Value(), beaconRootsCode)
	// Calls the proxy only at block 101, time targetTime and base fee 2, when
	// that time has a beacon root.
	guard := []byte{
		byte(vm.NUMBER), byte(vm.PUSH1), 101, byte(vm.EQ), byte(vm.PUSH1), 8, byte(vm.JUMPI), byte(vm.STOP),
		byte(vm.JUMPDEST), byte(vm.TIMESTAMP), byte(vm.PUSH4), 0, 0, 0, 0, byte(vm.EQ), byte(vm.PUSH1), 20, byte(vm.JUMPI), byte(vm.STOP),
		byte(vm.JUMPDEST), byte(vm.BASEFEE), byte(vm.PUSH1), 2, byte(vm.EQ), byte(vm.PUSH1), 29, byte(vm.JUMPI), byte(vm.STOP),
		byte(vm.JUMPDEST), byte(vm.TIMESTAMP), byte(vm.PUSH0), byte(vm.MSTORE), byte(vm.PUSH1), 32, byte(vm.PUSH0), byte(vm.PUSH1), 32, byte(vm.PUSH0),
	}
	guard = append(guard, push20(params.BeaconRootsAddress.Value())...)
	guard = append(guard, byte(vm.GAS), byte(vm.STATICCALL), byte(vm.PUSH1), 66, byte(vm.JUMPI), byte(vm.STOP), byte(vm.JUMPDEST))
	binary.BigEndian.PutUint32(guard[11:15], targetTime)
	f.l1.m.deploy(f.call.Source, append(guard, forward(crossProxy, false)...))
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	fx := f.compose(t)
	require.NotNil(t, fx)
	require.Equal(t, []*Held{trigger}, fx.held)
}

// TestComposeBoundsThePostingGas: held transactions compose while the
// posting's projected gas, from the anchor-only batch of the window, stays
// within the ceiling less the drain margin; the rest waits, and one over it
// in a window of the Sync block alone is evicted with its chain.
func TestComposeBoundsThePostingGas(t *testing.T) {
	t.Run("the rest waits", func(t *testing.T) {
		f := newCrossFixture(t)
		first := f.hold(t, 0, f.call.Source, f.call.Data)
		second := f.hold(t, 1, f.call.Source, f.call.Data)
		f.maxGas = drainMargin + f.windowGas(t) + f.deliveryCost(t)
		fx := f.compose(t)
		require.NotNil(t, fx)
		require.Equal(t, []*Held{first}, fx.held)
		require.Len(t, fx.txs, 1)
		require.Equal(t, []*Held{second}, f.left(fx), "behind a composed one, it only waits its turn")
	})
	t.Run("one over alone is evicted with its chain", func(t *testing.T) {
		f := newCrossFixture(t)
		f.hold(t, 0, f.call.Source, f.call.Data)
		f.hold(t, 1, f.call.Source, f.call.Data)
		f.maxGas = drainMargin + f.windowGas(t) + f.deliveryCost(t) - 1
		require.Nil(t, f.compose(t))
		require.Zero(t, f.pool.Len())
	})
}

// TestComposeWaitsForALighterWindow: a transaction the window leaves no room
// for, which a window of the Sync block alone would, waits uncharged for a
// lighter one, up to maxDeferrals compositions.
func TestComposeWaitsForALighterWindow(t *testing.T) {
	// heavy has f compose on eight blocks carrying a transaction each, and
	// returns the posting's standard projection of their window and of the
	// Sync block's alone.
	heavy := func(t *testing.T, f *crossFixture) (chain *testChain, window, alone uint64) {
		chain = newTestChain(t, 8, 1, 2, 3, 4, 5, 6, 7, 8)
		f.c.chain = chain
		f.c.batcher = &Batcher{RollupID: 1, ProofSystems: f.c.batcher.ProofSystems, Signer: testSigner}
		sync := types.CopyHeader(f.w.sync.Header())
		sync.ParentHash = chain.blocks[8].Hash()
		f.c.x.Header = func(*types.Header, rules.ChainHeaderReader) (*types.Header, error) {
			return types.CopyHeader(sync), nil
		}
		budget := func(blocks ...*types.Block) uint64 {
			b, err := windowBudget(f.c.batcher, len(f.c.batcher.ProofSystems), MaxPostBatchGas, 0, append(blocks, types.NewBlockWithHeader(sync, nil)))
			require.NoError(t, err)
			return b.projected
		}
		return chain, budget(chain.blocks[1:]...), budget()
	}
	setup := func(t *testing.T) (*crossFixture, *testChain, *Held) {
		f := newCrossFixture(t)
		trigger := f.hold(t, 0, f.call.Source, f.call.Data)
		chain, window, alone := heavy(t, f)
		f.maxGas = drainMargin + window + f.deliveryCost(t) - 1
		require.GreaterOrEqual(t, f.maxGas, drainMargin+alone+f.deliveryCost(t), "room behind the Sync block alone")
		return f, chain, trigger
	}
	t.Run("waits", func(t *testing.T) {
		f, chain, trigger := setup(t)
		require.Nil(t, f.composeOn(t, 0, chain.header(8)))
		require.Equal(t, []counted{{trigger.Hash, 0, 0}}, counts(f.pool))
		require.Equal(t, uint32(1), f.deferred(trigger))
	})
	t.Run("others compose behind it", func(t *testing.T) {
		f := newCrossFixture(t)
		// 10,000,000 of gas for the first sender's triggers, 1,000,000 for
		// the other's: the L1 block holds the larger behind the Sync block
		// alone, not behind the window.
		f.gas = 10_000_000
		first := f.hold(t, 0, f.call.Source, f.call.Data)
		next := f.hold(t, 1, f.call.Source, f.call.Data)
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		f.l1.m.fund(crypto.PubkeyToAddress(key.PublicKey), 1e18)
		other := *f
		other.key, other.gas = key, 0
		small := other.hold(t, 0, f.call.Source, f.call.Data)
		chain, window, alone := heavy(t, f)
		block := alone + f.deliveryCost(t) + drainMargin + f.gas + (window-alone)/2
		f.l1.gasLimit, f.maxGas = block*1024/1023, block-3
		fx := f.composeOn(t, 0, chain.header(8))
		require.NotNil(t, fx)
		require.Equal(t, []*Held{small}, fx.held)
		require.Equal(t, hashesOf([]*Held{first, next}), hashesOf(f.left(fx)))
		require.Equal(t, uint32(1), f.deferred(first))
		require.Zero(t, f.deferred(next), "it waits on the one ahead, not on L1")
	})
	t.Run("those set aside count against the drain", func(t *testing.T) {
		f := newCrossFixture(t)
		f.maxTxs = 2
		// Two senders' triggers of 10,000,000 gas the window has no room for,
		// then one of 1,000,000 it has.
		var big []*Held
		for range 2 {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			f.l1.m.fund(crypto.PubkeyToAddress(key.PublicKey), 1e18)
			sender := *f
			sender.key, sender.gas = key, 10_000_000
			big = append(big, sender.hold(t, 0, f.call.Source, f.call.Data))
		}
		small := f.hold(t, 0, f.call.Source, f.call.Data)
		chain, window, alone := heavy(t, f)
		block := alone + f.deliveryCost(t) + drainMargin + 10_000_000 + (window-alone)/2
		f.l1.gasLimit, f.maxGas = block*1024/1023, block-3
		require.Nil(t, f.composeOn(t, 0, chain.header(8)), "two simulations, the drain's")
		require.Equal(t, []uint32{1, 1, 0}, []uint32{f.deferred(big[0]), f.deferred(big[1]), f.deferred(small)})
	})
	t.Run("composes behind a lighter window", func(t *testing.T) {
		f, chain, trigger := setup(t)
		require.Nil(t, f.composeOn(t, 0, chain.header(8)))
		fx := f.composeOn(t, 8, chain.header(8))
		require.NotNil(t, fx)
		require.Equal(t, []*Held{trigger}, fx.held)
		require.Zero(t, f.deferred(trigger))
	})
	t.Run("a window that stays too heavy evicts it", func(t *testing.T) {
		f, chain, trigger := setup(t)
		trigger.Deferred = maxDeferrals - 1
		f.count(trigger)
		require.Nil(t, f.composeOn(t, 0, chain.header(8)))
		require.Zero(t, f.pool.Len())
	})
}

// TestComposeFitsTheL1Block: the bundle fits the L1 block it aims at, whose
// gas may be the anchor's less 1/1024: the posting's projection with the
// drain margin and its triggers' gas limits, 1,000,000 each. The rest waits,
// and a trigger a bundle of its own cannot fit is evicted. A block under the
// posting's gas limit, the ceiling, takes no posting: nothing composes.
func TestComposeFitsTheL1Block(t *testing.T) {
	// limit has the bundle's block take about want, within 2, and the
	// posting's gas limit fit it.
	limit := func(f *crossFixture, want uint64) {
		f.l1.gasLimit, f.maxGas = want*1024/1023, want-3
	}
	t.Run("the rest waits", func(t *testing.T) {
		f := newCrossFixture(t)
		first := f.hold(t, 0, f.call.Source, f.call.Data)
		second := f.hold(t, 1, f.call.Source, f.call.Data)
		limit(f, f.windowGas(t)+f.deliveryCost(t)+drainMargin+1_500_000)
		fx := f.compose(t)
		require.NotNil(t, fx)
		require.Equal(t, []*Held{first}, fx.held)
		require.Equal(t, []*Held{second}, f.left(fx))
	})
	t.Run("a block under the posting's gas limit composes nothing", func(t *testing.T) {
		// The least anchor gas limit whose block takes MaxPostBatchGas.
		least := uint64(MaxPostBatchGas)
		for least-least/1024 < MaxPostBatchGas {
			least++
		}
		f := newCrossFixture(t)
		trigger := f.hold(t, 0, f.call.Source, f.call.Data)
		f.l1.gasLimit = least - 1
		require.Nil(t, f.compose(t))
		require.Equal(t, []*Held{trigger}, all(f.pool), "left as it was")
		f.l1.gasLimit = least
		require.NotNil(t, f.compose(t), "a block of the posting's gas limit")
	})
	t.Run("one a bundle of its own cannot fit", func(t *testing.T) {
		f := newCrossFixture(t)
		f.hold(t, 0, f.call.Source, f.call.Data)
		limit(f, f.windowGas(t)+f.deliveryCost(t)+drainMargin+1_000_000-3)
		require.Nil(t, f.compose(t))
		require.Zero(t, f.pool.Len())
	})
}

// TestComposeFillsTheBlock: inbound deliveries compose while the Sync
// block has gas for them; the rest waits, and a transaction whose delivery
// an empty Sync block cannot hold is evicted.
func TestComposeFillsTheBlock(t *testing.T) {
	limit := func(f *crossFixture, gas uint64) {
		f.c.x.Header = func(*types.Header, rules.ChainHeaderReader) (*types.Header, error) {
			h := types.CopyHeader(f.w.sync.Header())
			h.GasLimit = gas
			return h, nil
		}
	}
	t.Run("two in one block", func(t *testing.T) {
		f := newCrossFixture(t)
		first := f.hold(t, 0, f.call.Source, f.call.Data)
		second := f.hold(t, 1, f.call.Source, f.call.Data)
		fx := f.compose(t)
		require.NotNil(t, fx)
		require.Equal(t, []*Held{first, second}, fx.held)
		require.Len(t, fx.deliveries, 2)
		require.Len(t, fx.txs, 2)
		require.Equal(t, fx.deliveries[1].Tx.Hash(), fx.txs[1].Hash())
	})
	t.Run("the rest waits", func(t *testing.T) {
		f := newCrossFixture(t)
		first := f.hold(t, 0, f.call.Source, f.call.Data)
		second := f.hold(t, 1, f.call.Source, f.call.Data)
		// Room for one delivery's declared gas, not two.
		limit(f, protocol.SystemTxGasLimit)
		fx := f.compose(t)
		require.NotNil(t, fx)
		require.Equal(t, []*Held{first}, fx.held)
		require.Equal(t, []*Held{second}, f.left(fx))
	})
	t.Run("one an empty block cannot hold", func(t *testing.T) {
		f := newCrossFixture(t)
		f.hold(t, 0, f.call.Source, f.call.Data)
		// A delivery takes the gas its block has; this one has too little.
		limit(f, 30_000)
		require.Nil(t, f.compose(t))
		require.Zero(t, f.pool.Len())
	})
}

// TestUncommittedCompositionComposesAgain: the held transactions of a composed
// Sync block that never committed compose again, in the next slot or when
// another block commits instead.
func TestUncommittedCompositionComposesAgain(t *testing.T) {
	t.Run("the next slot", func(t *testing.T) {
		f := newCrossFixture(t)
		trigger := f.hold(t, 0, f.call.Source, f.call.Data)
		c, _, _, chain := f.poster(t, nil)
		ts := f.w.sync.Time()
		require.Len(t, c.ComposeSyncSlot(t.Context(), chain.syncParent(f), ts, l1Parent, sequencer.ModeSteady).Block.Transactions(), 1)
		composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), ts, l1Parent, sequencer.ModeSteady)
		require.Len(t, composed.Block.Transactions(), 1, "composed again")
		require.Equal(t, asBatchTxs(trigger), batchTxs(c.pending.re.txs))
	})
	t.Run("another block", func(t *testing.T) {
		f := newCrossFixture(t)
		trigger := f.hold(t, 0, f.call.Source, f.call.Data)
		c, _, _, chain := f.poster(t, nil)
		require.Len(t, c.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady).Block.Transactions(), 1)
		c.SyncCommitted(t.Context(), chain.syncParent(f))
		require.Equal(t, []*Held{trigger}, all(f.pool))
		require.True(t, f.pool.Drainable())
	})
}

// TestUnassembledCompositionWaits: a composition whose Sync block fails to
// assemble waits uncharged; the composer's failure makes the slot's Sync
// block a plain one, and the slot posts nothing.
func TestUnassembledCompositionWaits(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	f.assembleErr = errors.New("assembly failed")
	c, _, _, chain := f.poster(t, nil)
	composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
	require.Equal(t, sequencer.Composed{}, composed)
	require.Equal(t, emitNone, c.pending.kind)
	require.Equal(t, []*Held{trigger}, all(f.pool))
}

// TestComposeLeavesTheEvictedChains: a composition stopped after an
// eviction leaves no later nonce of the evicted chain held.
func TestComposeLeavesTheEvictedChains(t *testing.T) {
	f := newCrossFixture(t)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	f.l1.m.fund(crypto.PubkeyToAddress(key.PublicKey), 1e18)
	f.hold(t, 0, unproxied, nil)
	other := *f
	other.key = key
	first := other.hold(t, 0, f.call.Source, f.call.Data)
	second := other.hold(t, 1, f.call.Source, f.call.Data)
	f.hold(t, 1, f.call.Source, f.call.Data)
	f.maxGas = drainMargin + 551_000 + 2*postBatchEntryGas - 1
	fx := f.compose(t)
	require.NotNil(t, fx)
	require.Equal(t, []*Held{first}, fx.held)
	require.Equal(t, []*Held{second}, f.left(fx))
}

// recordContext is the context of r by key.
func recordContext(r *log.Record) map[string]any {
	ctx := map[string]any{}
	for i := 0; i+1 < len(r.Ctx); i += 2 {
		if k, ok := r.Ctx[i].(string); ok {
			ctx[k] = r.Ctx[i+1]
		}
	}
	return ctx
}

// logged has c log to a logger keeping the context of the last event it
// names.
func logged(c *Composer, event string) *map[string]any {
	last := new(map[string]any)
	l := log.New()
	l.SetHandler(onLog(func(r *log.Record) {
		if ctx := recordContext(r); ctx["event"] == event {
			*last = ctx
		}
	}))
	c.logger = l
	return last
}

// onLog is a log handler calling f on each record.
type onLog func(r *log.Record)

func (f onLog) Log(r *log.Record) error { f(r); return nil }

func (onLog) Enabled(context.Context, log.Lvl) bool { return true }

// TestComposeLeavesAChainAdmittedDuringIt: a chain the front admits anew
// after its eviction, during the same composition, waits whole for the next.
func TestComposeLeavesAChainAdmittedDuringIt(t *testing.T) {
	f := newCrossFixture(t)
	f.hold(t, 0, unproxied, nil)
	var fresh []*Held
	l := log.New()
	l.SetHandler(onLog(func(r *log.Record) {
		if strings.Contains(r.Msg, "cannot compose, evicted") {
			fresh = []*Held{f.hold(t, 0, f.call.Source, f.call.Data), f.hold(t, 1, f.call.Source, f.call.Data)}
		}
	}))
	f.c.logger = l
	require.Nil(t, f.compose(t))
	require.Len(t, fresh, 2)
	require.Equal(t, fresh, all(f.pool))
	fx := f.compose(t)
	require.NotNil(t, fx)
	require.Equal(t, fresh, fx.held)
}

// rewinding is a chain whose block at is then after its first read.
type rewinding struct {
	windowChain
	at    uint64
	then  *types.Block
	reads int
}

func (c *rewinding) BlockByNumber(ctx context.Context, n uint64) (*types.Block, error) {
	if n == c.at {
		if c.reads++; c.reads > 1 {
			return c.then, nil
		}
	}
	return c.windowChain.BlockByNumber(ctx, n)
}

// emptyWitness is a witness store whose every witness is empty.
type emptyWitness struct{}

func (emptyWitness) Get(context.Context, uint64, common.Hash) (json.RawMessage, error) {
	return json.RawMessage(`{"state":[],"codes":[],"keys":[],"headers":[]}`), nil
}

// missingAt is a witness store without the witness of block at.
type missingAt struct {
	syncWitness
	at uint64
}

func (m missingAt) Get(ctx context.Context, n uint64, hash common.Hash) (json.RawMessage, error) {
	if n == m.at {
		return nil, nil
	}
	return m.syncWitness.Get(ctx, n, hash)
}

// TestComposedSyncBlockWithoutAWitness: a rich Sync block whose import
// recorded no witness is not posted, unproven and uncharged.
func TestComposedSyncBlockWithoutAWitness(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	f.witnesses = missingAt{syncWitness{f.w.witness}, 210}
	c, prover, _, chain := f.poster(t, nil)
	composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
	require.Equal(t, sequencer.Composed{Empty: true}, composed)
	require.Empty(t, prover.proven)
	require.Equal(t, []*Held{trigger}, all(f.pool))
}

// TestComposedSyncBlockFailureCharges: a composition the prover refuses,
// or cannot prove within its retries, fails charged; one whose batch cannot
// be built, whose proof the node stops or whose attestation the node cannot
// check fails uncharged.
func TestComposedSyncBlockFailureCharges(t *testing.T) {
	for _, c := range []struct {
		name   string
		err    error
		maxGas uint64 // of the posting, once composed
		rollup uint64 // of the batcher, once composed
		// unread has the window's anchor header unreadable once composed.
		unread bool
		// witnesses, when set, is the witness store.
		witnesses Witnesses
		skipped   bool
	}{
		{name: "a refused proof", err: status.Error(codes.InvalidArgument, "window refused")},
		{name: "a batch the batcher refuses", rollup: 2, skipped: true},
		{name: "a posting over its gas", maxGas: 900_000, skipped: true},
		{name: "an unreachable prover", err: status.Error(codes.Unavailable, "down"), skipped: true},
		{name: "a proof past its deadline", err: status.Error(codes.DeadlineExceeded, "too late")},
		{name: "a proof too late to start", err: prove.ErrTooLate, skipped: true},
		{name: "a cancelled proof", err: status.Error(codes.Canceled, "stopping"), skipped: true},
		{name: "an UNKNOWN the prover sent", err: &prove.SentError{Status: status.New(codes.Unknown, "prover failed")}},
		{name: "a CANCELLED the prover sent", err: &prove.SentError{Status: status.New(codes.Canceled, "prover stopping")}},
		{name: "a malformed attestation", err: prove.ErrAttestation, skipped: true},
		{name: "an anchor header unread", unread: true, skipped: true},
		{name: "a witness that does not execute", witnesses: emptyWitness{}, skipped: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newCrossFixture(t)
			trigger := f.hold(t, 0, f.call.Source, f.call.Data)
			f.witnesses = c.witnesses
			comp, prover, _, chain := f.poster(t, nil)
			prover.err = c.err
			// Once composed, before the settlement stages it.
			f.onAssemble = func() {
				if c.maxGas != 0 {
					comp.cfg.MaxGas = c.maxGas
				}
				if c.rollup != 0 {
					b := *comp.cfg.Batcher
					b.RollupID = c.rollup
					comp.cfg.Batcher = &b
				}
				if c.unread {
					delete(chain, 204)
				}
			}
			composed := comp.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
			require.Equal(t, sequencer.Composed{Empty: true}, composed, "never committed")
			attempts := uint32(1)
			if c.skipped {
				attempts = 0
			}
			require.Equal(t, []counted{{trigger.Hash, attempts, 0}}, counts(f.pool))
		})
	}
}

// TestComposedSyncBlockRefusedForOne: a refusal naming one effect fails the
// batch on that held transaction once the name matches the request: an
// outbound transaction by its index and hash in the Sync block, an inbound
// one by its batch entry's. Any other name, or a member's the quorum does
// not agree on, fails it on all.
func TestComposedSyncBlockRefusedForOne(t *testing.T) {
	f := newCrossFixture(t)
	entryHash := func(i int) common.Hash {
		h, err := protocol.ExecutionEntryHash(&f.w.batch.Entries[i])
		require.NoError(t, err)
		return h
	}
	refused := func(r prove.Refused) error {
		return &prove.RefusedError{Refused: r, Status: status.New(codes.FailedPrecondition, "effect refused")}
	}
	load := f.w.sync.Transactions()[0].Hash()
	for _, c := range []struct {
		name string
		err  func(first, second, trigger *Held) error
		want func(first, second, trigger *Held) *Held
		// event is logged for a name that does not match the request.
		event string
	}{
		{
			name: "an outbound transaction",
			err: func(first, _, _ *Held) error {
				return refused(prove.Refused{Outbound: true, Index: 1, Hash: first.Hash})
			},
			want: func(first, _, _ *Held) *Held { return first },
		},
		{
			name: "a later outbound transaction",
			err: func(_, second, _ *Held) error {
				return refused(prove.Refused{Outbound: true, Index: 3, Hash: second.Hash})
			},
			want: func(_, second, _ *Held) *Held { return second },
		},
		{
			name: "an inbound transaction",
			err:  func(_, _, _ *Held) error { return refused(prove.Refused{Index: 3, Hash: entryHash(3)}) },
			want: func(_, _, trigger *Held) *Held { return trigger },
		},
		{
			name: "a quorum's refusal",
			err: func(first, _, _ *Held) error {
				return &prove.QuorumError{Threshold: 2, Usable: 2, Refused: &prove.Refused{Outbound: true, Index: 1, Hash: first.Hash}}
			},
			want: func(first, _, _ *Held) *Held { return first },
		},
		{
			name: "a member's refusal the quorum does not agree on",
			err: func(first, _, _ *Held) error {
				return &prove.QuorumError{Threshold: 2, Usable: 3, Failures: []prove.MemberFailure{
					{ProofSystem: common.Address{1}, Err: refused(prove.Refused{Outbound: true, Index: 1, Hash: first.Hash})},
					{ProofSystem: common.Address{2}, Err: status.Error(codes.InvalidArgument, "window refused")},
				}}
			},
		},
		{
			name: "a hash not at the index", event: "actionable_invalid",
			err: func(_, second, _ *Held) error {
				return refused(prove.Refused{Outbound: true, Index: 1, Hash: second.Hash})
			},
		},
		{
			name: "an index past the block", event: "actionable_invalid",
			err: func(first, _, _ *Held) error {
				return refused(prove.Refused{Outbound: true, Index: 9, Hash: first.Hash})
			},
		},
		{
			name: "a load transaction", event: "actionable_unresolved",
			err: func(_, _, _ *Held) error { return refused(prove.Refused{Outbound: true, Index: 0, Hash: load}) },
		},
		{
			name: "an outbound entry", event: "actionable_unresolved",
			err: func(_, _, _ *Held) error { return refused(prove.Refused{Index: 1, Hash: entryHash(1)}) },
		},
		{
			name: "the anchor entry", event: "actionable_unresolved",
			err: func(_, _, _ *Held) error { return refused(prove.Refused{Index: 0, Hash: entryHash(0)}) },
		},
		{
			name: "an entry hash not at the index", event: "actionable_invalid",
			err: func(_, _, _ *Held) error { return refused(prove.Refused{Index: 3, Hash: entryHash(2)}) },
		},
		{
			name: "an entry past the batch", event: "actionable_invalid",
			err: func(_, _, _ *Held) error { return refused(prove.Refused{Index: 4, Hash: entryHash(3)}) },
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newCrossFixture(t)
			trigger := f.hold(t, 0, f.call.Source, f.call.Data)
			first, second := f.holdOutbound(t, 0), f.holdOutbound(t, 1)
			comp, prover, _, chain := f.poster(t, nil)
			lines := captureLogs(&comp.logger)
			prover.err = c.err(first, second, trigger)
			composed := comp.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
			require.Equal(t, sequencer.Composed{Empty: true}, composed, "never committed")
			require.Equal(t, emitAnchor, comp.pending.kind)
			var want *Held
			if c.want != nil {
				want = c.want(first, second, trigger)
			}
			var left []counted
			for _, tx := range []*Held{trigger, first, second} {
				switch {
				case want == nil:
					left = append(left, counted{tx.Hash, 1, 0})
				case tx.chain() != want.chain() || tx.Nonce < want.Nonce:
					left = append(left, counted{tx.Hash, 0, 0})
				}
			}
			require.Equal(t, left, counts(f.pool), "charged only when none is named")
			if c.event != "" {
				require.Regexp(t, `EROR.*event=eez.composer.prover.`+c.event, lines.String())
			} else {
				require.NotContains(t, lines.String(), "eez.composer.prover.actionable")
			}
		})
	}
}

// TestComposedSyncBlockRefusedEvictsItsCulprit: a refusal naming a culprit
// evicts it with the rest of its nonce chain before any commit, the others
// uncharged.
func TestComposedSyncBlockRefusedEvictsItsCulprit(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	first := f.holdOutbound(t, 0)
	f.holdOutbound(t, 1)
	comp, prover, _, chain := f.poster(t, nil)
	prover.err = &prove.RefusedError{Refused: prove.Refused{Outbound: true, Index: 1, Hash: first.Hash}, Status: status.New(codes.FailedPrecondition, "effect refused")}
	composed := comp.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
	require.Equal(t, sequencer.Composed{Empty: true}, composed)
	require.Equal(t, []*Held{trigger}, all(f.pool))
}

// TestEffectsCulprit: a refused inbound entry resolves to the held
// transaction its delivery was made for, however many deliveries each made.
func TestEffectsCulprit(t *testing.T) {
	first, second := held(addr(0xb), 0, Inbound, 2), held(addr(0xc), 0, Inbound, 3)
	re := &richEffects{fx: Effects{Outbound: make([][]protocol.ExecutionEntry, 1)}, inboundOf: []common.Hash{first.Hash, first.Hash, second.Hash}}
	batch := &protocol.ProofSystemBatch{}
	for i := range 5 {
		batch.Entries = append(batch.Entries, protocol.ExecutionEntry{
			RollupUpdates: []protocol.RollupUpdate{}, L2ToL1Calls: []protocol.CrossChainCall{}, ExpectedL1ToL2Calls: []protocol.ExpectedCall{},
			DestinationRollupID: 1, ReturnData: []byte{byte(i)},
		})
	}
	hash := func(i int) common.Hash {
		h, err := protocol.ExecutionEntryHash(&batch.Entries[i])
		require.NoError(t, err)
		return h
	}
	for _, c := range []struct {
		index uint32
		hash  common.Hash
		want  *Held
		err   error
	}{
		{index: 2, hash: hash(2), want: first},
		{index: 3, hash: hash(3), want: first},
		{index: 4, hash: hash(4), want: second},
		{index: 1, hash: hash(1), err: errUnresolved},
		{index: 0, hash: hash(0), err: errUnresolved},
		{index: 3, hash: hash(4)},
		{index: 5, hash: hash(4)},
	} {
		got, err := re.culprit(prove.Refused{Index: c.index, Hash: c.hash}, batch)
		switch {
		case c.want != nil:
			require.NoError(t, err, "entry %d", c.index)
			require.Equal(t, c.want.Hash, got, "entry %d", c.index)
		case c.err != nil:
			require.ErrorIs(t, err, c.err, "entry %d", c.index)
		default:
			require.Error(t, err, "entry %d", c.index)
			require.NotErrorIs(t, err, errUnresolved, "entry %d", c.index)
		}
	}
}

// TestComposedEntriesNameTheirTrigger: a trigger making two deliveries owns
// both of their entries in the batch, in one composition, the next trigger
// the entry after them; each resolves by its index and hash.
func TestComposedEntriesNameTheirTrigger(t *testing.T) {
	f := newCrossFixture(t)
	f.l2.deploy(l2Sink, []byte{0x60, 0x20, 0x5f, 0xf3})
	sink := f.registerL1Proxy(t, l2Sink)
	// The recorded source, given calldata, forwards it as recorded and then
	// calls the sink; given none, it calls the sink alone.
	forwarded := slices.Concat([]byte{0x36, 0x5f, 0x5f, 0x37, 0x60, 0x20, 0x5f, 0x36, 0x5f, 0x34}, push20(crossProxy), []byte{0x5a, 0xf1, 0x50})
	skip := byte(5 + len(forwarded))
	f.l1.m.deploy(f.call.Source, slices.Concat([]byte{0x36, 0x15, 0x60, skip, 0x57}, forwarded, []byte{0x5b}, callTo(sink), []byte{0x60, 0x20, 0x5f, 0xf3}))
	first := f.hold(t, 0, f.call.Source, f.call.Data)
	second := f.hold(t, 1, f.call.Source, nil)
	lines := captureLogs(&f.c.logger)
	fx := f.compose(t)
	require.NotNil(t, fx, lines.String())
	owners := []*Held{first, first, second}
	require.Len(t, fx.deliveries, len(owners), lines.String())
	require.Equal(t, owners, fx.owners)
	batch := &protocol.ProofSystemBatch{Entries: []protocol.ExecutionEntry{{ReturnData: []byte{}}}}
	for _, group := range fx.outbound {
		batch.Entries = append(batch.Entries, group...)
	}
	for _, d := range fx.deliveries {
		batch.Entries = append(batch.Entries, inboundEntry(d.Sidecar))
	}
	rich, err := fx.richBlock(f.sealed(t, fx.txs), 1)
	require.NoError(t, err)
	require.Len(t, rich.Compositions, 2)
	re, err := readRich(rich, 1)
	require.NoError(t, err)
	for i, want := range owners {
		index := 1 + len(fx.outbound) + i
		h, err := protocol.ExecutionEntryHash(&batch.Entries[index])
		require.NoError(t, err)
		got, err := re.culprit(prove.Refused{Index: uint32(index), Hash: h}, batch)
		require.NoError(t, err, "entry %d", index)
		require.Equal(t, want.Hash, got, "entry %d", index)
	}
}

// l2Sink returns a zero word to any call.
var l2Sink = common.HexToAddress("0xb000000000000000000000000000000000000004")

// holdOutbound holds the window's recorded outbound transaction i.
func (f *crossFixture) holdOutbound(t *testing.T, i int) *Held {
	t.Helper()
	txs := f.w.sync.Transactions()
	sender, err := txs[1+2*i].Sender(*types.LatestSignerForChainID(f.w.config.ChainID))
	require.NoError(t, err)
	return f.pushHeld(t, txs[1+2*i], sender.Value(), Outbound, txs[1].GetNonce())
}

// TestComposeTheWindow: the window's held transactions, inbound first in
// the pool, compose into the Sync block the reference composed: each
// outbound call loaded ahead of its transaction, then the inbound delivery.
func TestComposeTheWindow(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	first, second := f.holdOutbound(t, 0), f.holdOutbound(t, 1)
	fx := f.compose(t)
	require.NotNil(t, fx)
	require.Equal(t, []*Held{first, second, trigger}, fx.held)
	want := f.w.sync.Transactions()
	require.Len(t, fx.txs, len(want))
	for i := range want {
		require.Equal(t, want[i].Hash(), fx.txs[i].Hash(), "transaction %d", i)
	}
	require.Len(t, fx.outbound, 2)
	for i, group := range fx.outbound {
		require.Len(t, group, 1)
		mined := f.w.batch.Entries[1+i].L2ToL1Calls[0]
		got := group[0].L2ToL1Calls[0]
		require.Equal(t, mined.SourceAddress, got.SourceAddress)
		require.Equal(t, mined.SourceRollupID, got.SourceRollupID)
		require.Equal(t, mined.TargetAddress, got.TargetAddress)
		require.Zero(t, mined.Value.Cmp(got.Value))
		require.Equal(t, mined.Data, got.Data)
	}
	require.Len(t, fx.deliveries, 1)
	// The window's anchor-only batch, every entry, its calldata, and the
	// outbound calls' gas on L1.
	base := f.windowGas(t) + 3*postBatchEntryGas
	for i, group := range fx.outbound {
		enc, err := protocol.EncodeExecutionEntry(&group[0])
		require.NoError(t, err)
		base += 2*calldataGas(enc) + calldataGas(fx.held[i].Raw)
	}
	sidecar := fx.deliveries[0].Sidecar
	for _, e := range []*protocol.ExecutionEntry{
		sidecar,
		{ProxyEntryHash: sidecar.ProxyEntryHash, DestinationRollupID: 1, ReturnData: sidecar.ReturnData, Success: true},
	} {
		enc, err := protocol.EncodeExecutionEntry(e)
		require.NoError(t, err)
		base += calldataGas(enc)
	}
	require.NotZero(t, fx.targetGas)
	require.Equal(t, base+fx.targetGas, fx.projected)
}

// TestComposedWindowPosts: the composed window settles as the mined batch,
// live, in a bundle whose only trigger is the inbound transaction.
func TestComposedWindowPosts(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	first, second := f.holdOutbound(t, 0), f.holdOutbound(t, 1)
	c, prover, poster, chain := f.poster(t, nil)
	lines := captureLogs(&c.logger)
	composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
	require.Len(t, composed.Block.Transactions(), 5)
	sync := composed.Block
	require.Equal(t, f.w.sync.Hash(), sync.Hash())
	chain[sync.NumberU64()] = sync
	c.SyncCommitted(t.Context(), sync.Header())

	require.Len(t, prover.proven, 1)
	got := *prover.proven[0].batch
	require.Equal(t, uint64(3), got.ImmediateEntryCount.Uint64())
	mined := *f.w.batch
	mined.BlockNumber, mined.Proofs = protocol.LiveBlockNumber, nil
	got.Proofs = nil
	wantEnc, err := protocol.EncodePostAndVerifyBatch(&mined)
	require.NoError(t, err)
	gotEnc, err := protocol.EncodePostAndVerifyBatch(&got)
	require.NoError(t, err)
	require.Equal(t, wantEnc, gotEnc)

	bundles := func() [][]common.Hash {
		poster.mu.Lock()
		defer poster.mu.Unlock()
		return poster.bundles
	}
	require.Eventually(t, func() bool { return len(bundles()) == 1 }, 5*time.Second, time.Millisecond)
	require.Equal(t, []common.Hash{poster.txs[0].Hash(), trigger.Hash}, bundles()[0])
	dispatched := regexp.MustCompile(`event=eez.composer.bundle.dispatched .*triggers=(\d+)`)
	require.Eventually(t, func() bool { return dispatched.MatchString(lines.String()) }, 5*time.Second, time.Millisecond)
	require.Equal(t, "1", dispatched.FindStringSubmatch(lines.String())[1], "the outbound transactions are no triggers")
	c.ledger.mu.Lock()
	e := c.ledger.entries[sync.NumberU64()]
	c.ledger.mu.Unlock()
	require.NotNil(t, e)
	require.Equal(t, asBatchTxs(first, second, trigger), e.Txs)
}

// TestComposeOutboundRefuses: an outbound transaction that cannot compose
// is evicted with its chain, its L1 frames undone; one whose nonce is spent
// waits alone.
func TestComposeOutboundRefuses(t *testing.T) {
	for _, c := range []struct {
		name string
		to   common.Address
		err  string
	}{
		{"a call to another rollup", otherProxy, "call to rollup 2"},
		{"a failing L1 call", revertProxy, ErrCallFailed.Error()},
		{"a transaction failing with its call loaded", outboundProxies[1], "the transaction fails with its L1 calls loaded"},
		{"a transaction not consuming its call", l2Stingy, "outbound entry without a matching L2 call"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newCrossFixture(t)
			gas := uint64(600_000)
			if c.to == outboundProxies[1] {
				// Enough for the simulation, where the proxy runs no code.
				gas = 30_000
			}
			f.holdOutGas(t, 0, c.to, 0, nil, gas)
			f.holdOut(t, 1, outboundProxies[1], 0, nil)
			var buf bytes.Buffer
			f.c.logger = log.New()
			f.c.logger.SetHandler(log.StreamHandler(&buf, log.TerminalFormatNoColor()))
			before := exits("cannot_compose", "behind_evicted")
			require.Nil(t, f.compose(t))
			require.Contains(t, buf.String(), c.err)
			require.Equal(t, []uint64{before[0] + 1, before[1] + 1}, exits("cannot_compose", "behind_evicted"))
			require.Equal(t, 1, strings.Count(buf.String(), "event=eez.composer.cc_compose.poison_eviction_completed"), "evicted once, with its chain")
			require.Zero(t, f.pool.Len())
		})
	}
	t.Run("a spent nonce", func(t *testing.T) {
		f := newCrossFixture(t)
		stale := f.holdOut(t, 0, outboundProxies[1], 0, nil)
		next := f.holdOut(t, 1, outboundProxies[1], 0, nil)
		f.l2.accounts[crypto.PubkeyToAddress(f.l2Key.PublicKey)].Nonce = 1
		fx := f.compose(t)
		require.NotNil(t, fx)
		require.Equal(t, []*Held{next}, fx.held)
		require.Len(t, fx.txs, 2)
		require.Equal(t, []*Held{stale}, f.left(fx), "held until its nonce is final")
	})
}

// TestComposeOutboundBoundsThePostingGas: an outbound entry is charged to
// the posting's gas; one over it alone is evicted.
func TestComposeOutboundBoundsThePostingGas(t *testing.T) {
	f := newCrossFixture(t)
	f.holdOutbound(t, 0)
	f.maxGas = drainMargin + 551_000 + postBatchEntryGas
	require.Nil(t, f.compose(t))
	require.Zero(t, f.pool.Len())
}

// TestComposeOutboundPastTheDeadlineWaits: an outbound transaction whose
// load the deadline cuts short waits with its chain, not evicted.
func TestComposeOutboundPastTheDeadlineWaits(t *testing.T) {
	f := newCrossFixture(t)
	f.l1.m.accounts[protocol.EEZL2Address].Balance.SetUint64(100)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// The deadline passes between the simulation and the load.
	f.c.x.Escrow = func(context.Context, common.Hash) (*uint256.Int, error) {
		cancel()
		return uint256.NewInt(10), nil
	}
	h := f.holdOut(t, 0, outboundProxies[1], 7, nil)
	sync := f.w.sync.Header()
	fx, err := f.c.compose(ctx, 1, sync.Number.Uint64(), sync, l1Parent, targetTime, f.budget())
	require.NoError(t, err)
	require.Nil(t, fx)
	require.Equal(t, []*Held{h}, all(f.pool), "not evicted")
}

// TestComposeOutboundValue: an outbound call's value comes out of the
// rollup's escrow, read once at the anchor, and the manager's balance; a
// call they cannot pay waits with its chain, uncomposed, until its third
// attempt evicts it.
func TestComposeOutboundValue(t *testing.T) {
	t.Run("the escrow pays one", func(t *testing.T) {
		f := newCrossFixture(t)
		f.escrow = uint256.NewInt(10)
		f.l1.m.accounts[protocol.EEZL2Address].Balance.SetUint64(100)
		first := f.holdOut(t, 0, outboundProxies[1], 7, nil)
		second := f.holdOut(t, 1, outboundProxies[1], 7, nil)
		fx := f.compose(t)
		require.NotNil(t, fx)
		require.Equal(t, []*Held{first}, fx.held)
		require.Len(t, fx.outbound, 1)
		require.Equal(t, uint64(7), fx.outbound[0][0].L2ToL1Calls[0].Value.Uint64())
		require.Equal(t, uint64(10), f.escrow.Uint64(), "the escrow read is not spent")
		require.Equal(t, l1Parent.Hash, f.escrowAt, "read at the anchor")
		require.Equal(t, []counted{{first.Hash, 0, 0}, {second.Hash, 1, 0}}, counts(f.pool))
	})
	t.Run("all of the escrow", func(t *testing.T) {
		f := newCrossFixture(t)
		f.escrow = uint256.NewInt(7)
		f.l1.m.accounts[protocol.EEZL2Address].Balance.SetUint64(100)
		h := f.holdOut(t, 0, outboundProxies[1], 7, nil)
		fx := f.compose(t)
		require.NotNil(t, fx)
		require.Equal(t, []*Held{h}, fx.held)
	})
	t.Run("the manager's balance pays none", func(t *testing.T) {
		f := newCrossFixture(t)
		f.escrow = uint256.NewInt(100)
		h := f.holdOut(t, 0, outboundProxies[1], 7, nil)
		require.Nil(t, f.compose(t))
		require.Equal(t, []counted{{h.Hash, 1, 0}}, counts(f.pool))
	})
	t.Run("a third attempt evicts", func(t *testing.T) {
		f := newCrossFixture(t)
		f.escrow = uint256.NewInt(5)
		f.l1.m.accounts[protocol.EEZL2Address].Balance.SetUint64(100)
		f.holdOut(t, 0, outboundProxies[1], 7, nil)
		f.holdOut(t, 1, outboundProxies[1], 0, nil)
		for range 2 {
			require.Nil(t, f.compose(t))
			require.Equal(t, 2, f.pool.Len())
		}
		require.Nil(t, f.compose(t))
		require.Zero(t, f.pool.Len())
	})
	t.Run("an unread escrow waits uncharged", func(t *testing.T) {
		f := newCrossFixture(t)
		f.l1.m.accounts[protocol.EEZL2Address].Balance.SetUint64(100)
		h := f.holdOut(t, 0, outboundProxies[1], 7, nil)
		require.Nil(t, f.compose(t))
		require.Equal(t, []*Held{h}, all(f.pool))
	})
}

// TestComposeKeepsEachReturn: outbound calls in one Sync block keep their
// own targets' outputs, in their entries and in their loads.
func TestComposeKeepsEachReturn(t *testing.T) {
	f := newCrossFixture(t)
	f.holdOut(t, 0, aaProxy, 0, nil)
	f.holdOut(t, 1, bbProxy, 0, nil)
	fx := f.compose(t)
	require.NotNil(t, fx)
	require.Len(t, fx.outbound, 2)
	for i, b := range []byte{0xaa, 0xbb} {
		want := bytes.Repeat([]byte{b}, 32)
		require.Equal(t, want, fx.outbound[i][0].ReturnData, "entry %d", i)
		var buf bytes.Buffer
		require.NoError(t, fx.txs[2*i].MarshalBinary(&buf))
		load, err := protocol.DecodeNativeTx(buf.Bytes())
		require.NoError(t, err)
		table, err := protocol.DecodeLoadExecutionTable(load.Input)
		require.NoError(t, err)
		require.Equal(t, want, table.Entries[0].ReturnData, "load %d", i)
	}
}

// TestComposeOutboundSharesThePosting: a slot's outbound calls run on L1 as
// the posting runs them, in one transaction: transient storage carries from
// one call to the next. Each is a fee-free call from the manager.
func TestComposeOutboundSharesThePosting(t *testing.T) {
	f := newCrossFixture(t)
	f.holdOut(t, 0, tcounterProxy, 0, nil)
	f.holdOut(t, 1, tcounterProxy, 0, nil)
	f.holdOut(t, 2, originProxy, 0, nil)
	fx := f.compose(t)
	require.NotNil(t, fx)
	require.Len(t, fx.outbound, 3)
	for i := range 2 {
		require.Equal(t, num(uint64(i)), fx.outbound[i][0].ReturnData, "count %d", i)
	}
	require.Equal(t, slices.Concat(word(protocol.EEZL2Address), num(0)), fx.outbound[2][0].ReturnData)
}

// TestComposeUndoesARefusedTransactionOnL1: what a refused outbound
// transaction's calls did on L1 is undone before the next composes.
func TestComposeUndoesARefusedTransactionOnL1(t *testing.T) {
	f := newCrossFixture(t)
	// Its calls run on L1 in the simulation; with them loaded it runs out
	// of gas.
	f.holdOutGas(t, 0, l2CounterTwice, 0, nil, 40_000)
	h := f.holdOutOf(t, f.l2Key2, 0, counterProxy, 0, nil, 600_000)
	fx := f.compose(t)
	require.NotNil(t, fx)
	require.Equal(t, []*Held{h}, fx.held)
	one := common.BigToHash(big.NewInt(1))
	require.Equal(t, one[:], fx.outbound[0][0].ReturnData, "the first count")
}

// TestComposeEvictsAnUndecodableTransaction: a held transaction that does
// not decode is evicted.
func TestComposeEvictsAnUndecodableTransaction(t *testing.T) {
	f := newCrossFixture(t)
	h := &Held{Raw: []byte{0x02, 0xc0}, Hash: common.Hash{9}, Sender: crypto.PubkeyToAddress(f.l2Key.PublicKey), Direction: Outbound}
	require.NoError(t, f.pool.Push(h, 0))
	require.Nil(t, f.compose(t))
	require.Zero(t, f.pool.Len())
	require.False(t, f.pool.Holds(h.Hash), "never in a Sync block")
}

// TestComposedWindowCountsTargetGas: a posting whose outbound calls take it
// over its gas limit on L1 is not posted, uncharged.
func TestComposedWindowCountsTargetGas(t *testing.T) {
	mined := *loadSyncWindow(t).batch
	mined.BlockNumber = protocol.LiveBlockNumber
	hold := func(f *crossFixture) []*Held {
		return []*Held{f.hold(t, 0, f.call.Source, f.call.Data), f.holdOutbound(t, 0), f.holdOutbound(t, 1)}
	}
	twin := newCrossFixture(t)
	hold(twin)
	fx := twin.compose(t)
	require.NotZero(t, fx.targetGas)
	posting, err := postingGas(&mined, fx.targetGas)
	require.NoError(t, err)
	for _, over := range []bool{false, true} {
		f := newCrossFixture(t)
		txs := hold(f)
		c, prover, _, chain := f.poster(t, nil)
		f.onAssemble = func() {
			c.cfg.MaxGas = posting
			if over {
				c.cfg.MaxGas--
			}
		}
		composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
		require.Equal(t, over, composed.Block == nil)
		require.Equal(t, over, len(prover.proven) == 0)
		for i, tx := range all(f.pool) {
			require.Equal(t, txs[i].Hash, tx.Hash)
			require.Zero(t, tx.Attempts)
		}
	}
}

// TestComposedOutboundRecovered: the outbound transaction of a committed Sync
// block whose bundle failed composes again once the block is replaced, and
// stays the composer's, never a plain one, throughout.
func TestComposedOutboundRecovered(t *testing.T) {
	f := newCrossFixture(t)
	out := f.holdOutbound(t, 0)
	comp, _, poster, chain := f.poster(t, nil)
	comp.Recover(func(context.Context, *types.Header) (*types.Header, error) {
		chain[210] = f.sealed(t, nil)
		return chain[210].Header(), nil
	})
	poster.fail(fmt.Errorf("%w: simulation reverted", post.ErrBundleRefused))
	composed := comp.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
	require.Len(t, composed.Block.Transactions(), 2)
	sync := composed.Block
	chain[sync.NumberU64()] = sync
	comp.SyncCommitted(t.Context(), sync.Header())
	require.False(t, f.pool.Drainable(), "its block stands")
	require.Eventually(t, func() bool {
		comp.RecoverFailed(t.Context())
		return f.pool.Drainable()
	}, 5*time.Second, time.Millisecond, "its block replaced")
	require.Equal(t, []counted{{out.Hash, 1, 0}}, counts(f.pool))
}

// TestComposeOutboundFillsTheBlock: an outbound pair the Sync block cannot
// hold stops the composition; the rest, inbound included, waits.
func TestComposeOutboundFillsTheBlock(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	first, second := f.holdOutbound(t, 0), f.holdOutbound(t, 1)
	// After the first pair uses its gas, no room for the second's load.
	f.c.x.Header = func(*types.Header, rules.ChainHeaderReader) (*types.Header, error) {
		h := types.CopyHeader(f.w.sync.Header())
		h.GasLimit = 127_241 + 82_521 + protocol.SystemTxGasLimit - 1
		return h, nil
	}
	fx := f.compose(t)
	require.NotNil(t, fx)
	require.Equal(t, []*Held{first}, fx.held)
	require.Equal(t, []*Held{trigger, second}, f.left(fx))
}

// windowChain serves recorded blocks by number.
type windowChain map[uint64]*types.Block

// syncParent is the header of the parent of f's Sync block.
func (c windowChain) syncParent(f *crossFixture) *types.Header {
	return c[f.w.sync.NumberU64()-1].Header()
}

func (c windowChain) BlockByNumber(_ context.Context, n uint64) (*types.Block, error) {
	if b := c[n]; b != nil {
		return b, nil
	}
	return nil, errors.New("no such block")
}

func (c windowChain) HeaderByNumber(ctx context.Context, n uint64) (*types.Header, error) {
	b, err := c.BlockByNumber(ctx, n)
	if err != nil {
		return nil, err
	}
	return b.Header(), nil
}

// syncWitness serves the window's Sync block witness for every block.
type syncWitness struct{ w *stateless.Witness }

func (s syncWitness) Get(context.Context, uint64, common.Hash) (json.RawMessage, error) {
	hexes := func(in [][]byte) []hexutil.Bytes {
		out := make([]hexutil.Bytes, len(in))
		for i, b := range in {
			out[i] = b
		}
		return out
	}
	return json.Marshal(map[string][]hexutil.Bytes{"state": hexes(s.w.State), "codes": hexes(s.w.Codes), "keys": nil, "headers": hexes(s.w.Headers)})
}

// sealed returns the sibling of window 210's Sync block that carries txs.
func (f *crossFixture) sealed(t *testing.T, txs []types.Transaction) *types.Block {
	t.Helper()
	block, _ := f.assembled(t, txs)
	return block
}

// assembled is sealed with the block's receipts.
func (f *crossFixture) assembled(t *testing.T, txs []types.Transaction) (*types.Block, types.Receipts) {
	t.Helper()
	d, err := NewDraft(f.w.config, f.w.engine, f.w.sync.Header(), f.w.pre)
	require.NoError(t, err)
	for _, tx := range txs {
		_, err := d.Apply(tx, nil)
		require.NoError(t, err)
	}
	h := types.CopyHeader(f.w.sync.Header())
	h.TxHash = types.DeriveSha(types.Transactions(txs))
	h.ReceiptHash = types.DeriveSha(d.Receipts())
	h.Bloom = types.CreateBloom(d.Receipts())
	h.GasUsed = d.GasUsed()
	res, err := stateless.Execute(f.w.config, f.w.engine, types.NewBlockFromStorage(h.Hash(), h, txs, nil, f.w.sync.Withdrawals(), nil), f.w.witness)
	require.NoError(t, err)
	sealed := types.CopyHeader(h)
	sealed.Root = res.StateRoot
	receipts := make(types.Receipts, len(d.Receipts()))
	for i, r := range d.Receipts() {
		receipts[i] = r.Copy()
	}
	return types.NewBlockFromStorage(sealed.Hash(), sealed, txs, nil, f.w.sync.Withdrawals(), nil), receipts
}

// direct hands a settlement's tickets, outcomes and dispositions to a
// composer, as the link does to the one composer connected.
type direct struct {
	*Composer
	// answered is the block of the last rich answer.
	answered seqsig.BlockID
}

func (d *direct) Ticket(ctx context.Context, t *composepb.Ticket) *composepb.Answer {
	a := d.Composer.Ticket(ctx, t)
	d.answered = blockOf(a.GetRich())
	return a
}

// Outcome passes o on when it charges transactions; no other block takes its
// place.
func (d *direct) Outcome(o compose.SyncOutcome) *composepb.RichSyncBlock {
	if f := o.Frame(0, d.answered); f != nil {
		d.Composer.Outcome(f)
	}
	return nil
}

func (d *direct) Dispose(b *composepb.BatchDisposition) {
	d.Composer.Dispose(&composepb.Dispose{Dispositions: []*composepb.BatchDisposition{b}})
}

// blockOf names the block of rich, zero when there is none.
func blockOf(rich *composepb.RichSyncBlock) seqsig.BlockID {
	b := new(types.Block)
	if err := rlp.DecodeBytes(rich.GetBlock(), b); err != nil {
		return seqsig.BlockID{}
	}
	return seqsig.BlockID{Number: b.NumberU64(), Hash: b.Hash()}
}

// poster returns a settlement of the window's chain, cursor at its first
// block's parent, with sync as its Sync block when set.
func (f *crossFixture) poster(t *testing.T, sync *types.Block) (*Settlement, *testProver, *testPoster, windowChain) {
	t.Helper()
	fw, err := testfixtures.LoadWindow("native-devnet-mixed-210")
	require.NoError(t, err)
	chain := windowChain{}
	for _, b := range fw.Blocks[:len(fw.Blocks)-1] {
		block := new(types.Block)
		require.NoError(t, rlp.DecodeBytes(b.RLP, block))
		chain[block.NumberU64()] = block
	}
	// The cursor's header is in the first block's witness.
	for _, enc := range fw.Blocks[0].Witness.Headers {
		h := new(types.Header)
		require.NoError(t, rlp.DecodeBytes(enc, h))
		if first := chain[fw.Blocks[0].Number]; h.Hash() == first.ParentHash() {
			chain[h.Number.Uint64()] = types.NewBlockWithHeader(h, nil)
		}
	}
	require.Contains(t, chain, fw.Blocks[0].Number-1)
	if sync != nil {
		chain[sync.NumberU64()] = sync
	}
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	prover, poster := &testProver{}, &testPoster{key: key}
	cfg := Config{
		Batcher: devnetBatcher(f.w.batch.ProofSystems[0]), K: 6, MaxBlocks: 300, MaxGas: MaxPostBatchGas, Proof: time.Second, Slack: 100 * time.Millisecond,
		MaxTxs: f.maxTxs, L2Config: f.w.config, Engine: f.w.engine,
	}
	obs := &Observer{Node: quiet{}, RollupID: 1, EEZ: eezL1, Every: time.Millisecond, Logger: log.New()}
	var witnesses Witnesses = syncWitness{f.w.witness}
	if f.witnesses != nil {
		witnesses = f.witnesses
	}
	headTo := func(_ context.Context, hash common.Hash) error {
		f.rewound = append(f.rewound, hash)
		return nil
	}
	c := NewSettlement(cfg, chain, witnesses, prover, poster, obs, func() uint64 { return 204 }, func() uint64 { return 0 }, headTo, log.New())
	t.Cleanup(c.Close)
	// The window's slot is a minute away.
	c.now = func() time.Time { return time.Unix(int64(f.w.sync.Time())-60, 0) }
	f.c.chain, f.chain = chain, chain
	c.ComposeWith(&direct{Composer: f.c})
	c.ImportWith(func(context.Context, *types.Block) error { return f.importErr })
	return c, prover, poster, chain
}

func TestComposedSyncBlockPosts(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	c, prover, poster, chain := f.poster(t, nil)
	ts := f.w.sync.Time()
	composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), ts, l1Parent, sequencer.ModeSteady)
	require.Len(t, composed.Block.Transactions(), 1)
	inbound := c.pending.re.fx.Inbound
	sync := composed.Block
	chain[sync.NumberU64()] = sync
	target := post.Target{Block: 101, Time: ts}
	c.SyncCommitted(t.Context(), sync.Header())

	require.Len(t, prover.proven, 1)
	p := prover.proven[0]
	require.Equal(t, [2]uint64{205, 210}, [2]uint64{p.from, p.to})
	require.Equal(t, uint64(protocol.LiveBlockNumber), p.batch.BlockNumber)
	require.Equal(t, l1Parent.Hash, p.l1Parent, "the anchor the triggers ran on")
	require.Equal(t, sync.Time(), p.time)
	require.Equal(t, time.Unix(int64(ts), 0).Add(-c.cfg.Slack-c.cfg.Proof), p.start, "proven in time for the slot")
	require.Equal(t, c.cfg.Proof, p.per)
	require.Len(t, p.batch.Entries, 2)
	require.Equal(t, sync.Hash(), p.batch.Entries[1].RollupUpdates[0].NewRoot)
	require.Equal(t, f.output, p.batch.Entries[1].ReturnData)
	require.Equal(t, inbound[0].ProxyEntryHash, p.batch.Entries[1].ProxyEntryHash)
	require.Equal(t, uint64(1), p.batch.ImmediateEntryCount.Uint64())

	bundles := func() [][]common.Hash {
		poster.mu.Lock()
		defer poster.mu.Unlock()
		return poster.bundles
	}
	require.Eventually(t, func() bool { return len(bundles()) == 1 }, 5*time.Second, time.Millisecond)
	require.Equal(t, []common.Hash{poster.txs[0].Hash(), trigger.Hash}, bundles()[0])
	require.Equal(t, target, poster.sent[0])
	c.ledger.mu.Lock()
	e := c.ledger.entries[sync.NumberU64()]
	c.ledger.mu.Unlock()
	require.NotNil(t, e)
	require.Equal(t, asBatchTxs(trigger), e.Txs)
}

// TestComposedSyncBlockWithinTheGasLimit: across gas limits around a window
// with one delivery, whatever the slot composes posts within the limit, and
// a trigger the window leaves no room for is never charged.
func TestComposedSyncBlockWithinTheGasLimit(t *testing.T) {
	probe := newCrossFixture(t)
	c, _, _, _ := probe.poster(t, nil)
	window, err := c.blocks(t.Context(), 204, 209)
	require.NoError(t, err)
	seed, alone, one := probe.windowGas(t, window...), probe.windowGas(t), probe.deliveryCost(t)
	composed := 0
	for extra := one - 20_000; extra <= one+20_000; extra += 5_000 {
		f := newCrossFixture(t)
		trigger := f.hold(t, 0, f.call.Source, f.call.Data)
		c, prover, _, chain := f.poster(t, nil)
		c.cfg.MaxGas = drainMargin + seed + extra
		got := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
		if got.Empty {
			require.Less(t, extra, one, "max gas %d", c.cfg.MaxGas)
			if seed+extra >= alone+one {
				require.Equal(t, []counted{{trigger.Hash, 0, 0}}, counts(f.pool), "max gas %d: waits for a lighter window", c.cfg.MaxGas)
			} else {
				require.Zero(t, f.pool.Len(), "max gas %d: no room behind the Sync block alone", c.cfg.MaxGas)
			}
			continue
		}
		composed++
		sync := got.Block
		chain[sync.NumberU64()] = sync
		c.SyncCommitted(t.Context(), sync.Header())
		require.Len(t, prover.proven, 1, "max gas %d: posted within it", c.cfg.MaxGas)
	}
	require.NotZero(t, composed)
}

// TestRichSyncBlockProvenBeforeCommit: a rich Sync block is proven and its
// posting signed and staged before the sequencer commits it; its bundle is
// sent once it commits.
func TestRichSyncBlockProvenBeforeCommit(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	c, prover, poster, chain := f.poster(t, nil)
	composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
	require.NotNil(t, composed.Block)
	require.Len(t, prover.proven, 1, "proven before its commit")
	poster.mu.Lock()
	require.Zero(t, poster.sends, "nothing sent before its commit")
	post := poster.txs[0].Hash()
	poster.mu.Unlock()
	require.Equal(t, &seqsig.BlockID{Number: 210, Hash: composed.Block.Hash()}, built(f.pool, trigger))
	chain[210] = composed.Block
	c.SyncCommitted(t.Context(), composed.Block.Header())
	require.Eventually(t, func() bool {
		poster.mu.Lock()
		defer poster.mu.Unlock()
		return poster.sends == 1
	}, 5*time.Second, time.Millisecond)
	require.True(t, c.ledger.Posts(210, post))
	require.True(t, c.AwaitsVerdict())
	c.cursor = func() uint64 { return 210 }
	require.False(t, c.AwaitsVerdict(), "derivation passed it")
}

// TestStagedBlockNotCommittedWithholdsBundle: a staged Sync block the next
// slot finds uncommitted never has its bundle sent: its batch is disposed of,
// its transactions uncharged.
func TestStagedBlockNotCommittedWithholdsBundle(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	c, _, poster, chain := f.poster(t, nil)
	require.NotNil(t, c.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady).Block)
	asked := &disposer{direct: direct{Composer: f.c}}
	c.ComposeWith(asked)
	staged := c.pending.bundle[0].Hash()
	c.abandon()
	require.Zero(t, poster.sends)
	require.Len(t, asked.disposed, 1)
	require.Equal(t, staged[:], asked.disposed[0].GetBatchId())
	require.Empty(t, asked.disposed[0].GetTxs())
	require.Equal(t, []*Held{trigger}, all(f.pool))
}

// TestRichSyncBlockImportRefused: a rich Sync block the node refuses to
// import is refused unproven, its transactions charged; one the node fails
// to import otherwise leaves them uncharged.
func TestRichSyncBlockImportRefused(t *testing.T) {
	for _, refused := range []bool{false, true} {
		f := newCrossFixture(t)
		trigger := f.hold(t, 0, f.call.Source, f.call.Data)
		f.importErr = errors.New("node busy")
		if refused {
			f.importErr = fmt.Errorf("%w: bad block", deriver.ErrRejected)
		}
		c, prover, _, chain := f.poster(t, nil)
		composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
		require.Equal(t, sequencer.Composed{Empty: true}, composed)
		require.Empty(t, prover.proven)
		attempts := uint32(0)
		if refused {
			attempts = 1
		}
		require.Equal(t, []counted{{trigger.Hash, attempts, 0}}, counts(f.pool))
	}
}

// offering is a composer that offers its first rich Sync block again, once,
// in place of a refused one, and records the outcomes it is sent.
type offering struct {
	compose.Composer
	first    *composepb.RichSyncBlock
	outcomes []compose.OutcomeKind
}

func (o *offering) Ticket(ctx context.Context, t *composepb.Ticket) *composepb.Answer {
	a := o.Composer.Ticket(ctx, t)
	o.first = a.GetRich()
	return a
}

func (o *offering) Outcome(out compose.SyncOutcome) *composepb.RichSyncBlock {
	o.outcomes = append(o.outcomes, out.Kind)
	o.Composer.Outcome(out)
	if len(o.outcomes) == 1 {
		return o.first
	}
	return nil
}

// TestRichSyncBlockOfferedInPlace: the rich Sync block a composer offers in
// place of a refused one is staged next, and answers the slot.
func TestRichSyncBlockOfferedInPlace(t *testing.T) {
	f := newCrossFixture(t)
	f.hold(t, 0, f.call.Source, f.call.Data)
	c, prover, _, chain := f.poster(t, nil)
	offer := &offering{Composer: &direct{Composer: f.c}}
	c.ComposeWith(offer)
	imports := 0
	c.ImportWith(func(context.Context, *types.Block) error {
		if imports++; imports == 1 {
			return fmt.Errorf("%w: bad block", deriver.ErrRejected)
		}
		return nil
	})
	composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
	require.NotNil(t, composed.Block)
	require.Equal(t, blockOf(offer.first).Hash, composed.Block.Hash())
	require.Equal(t, []compose.OutcomeKind{compose.BlockRefused, compose.Staged}, offer.outcomes)
	require.Len(t, prover.proven, 1)
	require.Equal(t, emitEffects, c.pending.kind)
}

// TestComposedSyncBlockMismatch: a staged Sync block another block took
// the place of is never posted: its batch is disposed of, its transactions
// uncharged.
func TestComposedSyncBlockMismatch(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	c, _, poster, chain := f.poster(t, nil)
	composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
	require.NotNil(t, composed.Block)
	asked := &disposer{direct: direct{Composer: f.c}}
	c.ComposeWith(asked)
	other := types.CopyHeader(composed.Block.Header())
	other.Extra = []byte{1}
	c.SyncCommitted(t.Context(), other)
	require.Zero(t, poster.sends)
	_, inFlight := c.ledger.Blocking(0)
	require.False(t, inFlight, "nothing posted")
	require.Len(t, asked.disposed, 1)
	require.Empty(t, asked.disposed[0].GetTxs())
	require.Equal(t, []*Held{trigger}, all(f.pool))
}

// TestComposeOnlySteadySlots: a catch-up slot carries no effects.
func TestComposeOnlySteadySlots(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	c, _, _, chain := f.poster(t, nil)
	composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeCatchup)
	require.Equal(t, sequencer.Composed{Empty: true}, composed)
	require.Equal(t, []*Held{trigger}, all(f.pool))
}

// ticketed records the tickets its composer is asked.
type ticketed struct {
	compose.Composer
	tickets []*composepb.Ticket
}

func (r *ticketed) Ticket(ctx context.Context, t *composepb.Ticket) *composepb.Answer {
	r.tickets = append(r.tickets, t)
	return r.Composer.Ticket(ctx, t)
}

// TestTicketCarriesTheSlot: a steady slot's rich Sync ticket names its
// parent and timestamp, the L1 parent, the exact target, the batch budget
// and the cursor, its time left reaching the Sync block's compose deadline,
// 200 ms before the proof start.
func TestTicketCarriesTheSlot(t *testing.T) {
	f := newCrossFixture(t)
	c, _, _, chain := f.poster(t, nil)
	asked := &ticketed{Composer: &direct{Composer: f.c}}
	c.ComposeWith(asked)
	ts := f.w.sync.Time()
	parent := chain.syncParent(f)
	c.ComposeSyncSlot(t.Context(), parent, ts, l1Parent, sequencer.ModeSteady)
	require.Len(t, asked.tickets, 1)
	tk := asked.tickets[0]
	require.Equal(t, uint64(1), tk.GetId())
	require.Equal(t, func() []byte { h := parent.Hash(); return h[:] }(), tk.GetParent().GetHash())
	require.Equal(t, uint64(209), tk.GetParent().GetNumber())
	require.Equal(t, ts, tk.GetTimestamp())
	s := tk.GetSync()
	require.Equal(t, l1Parent.Hash[:], s.GetL1Parent().GetHash())
	require.Equal(t, [2]uint64{101, ts}, [2]uint64{s.GetTarget().GetExact().GetBlock(), s.GetTarget().GetExact().GetTimestamp()})
	require.Equal(t, uint64(204), s.GetCursor())
	b := s.GetBudget()
	require.Equal(t, [3]uint64{uint64(c.cfg.MaxTxs), c.cfg.MaxGas, uint64(len(c.cfg.Batcher.ProofSystems))}, [3]uint64{b.GetMaxUserTxs(), b.GetMaxGas(), b.GetAttesters()})
	require.NotNil(t, b.GetCalldata())
	require.Equal(t, uint64(60_000-100-1_000-200), tk.GetTimeLeftMs())
}

// TestNoTicketUnderMinTicket: a slot with under 100 ms to its Sync block's
// compose deadline issues no rich Sync ticket, its held transactions left
// queued, and posts its anchor; with 100 ms it issues one.
func TestNoTicketUnderMinTicket(t *testing.T) {
	f := newCrossFixture(t)
	c, _, _, chain := f.poster(t, nil)
	asked := &ticketed{Composer: &direct{Composer: f.c}}
	c.ComposeWith(asked)
	lines := captureLogs(&c.logger)
	ts := f.w.sync.Time()
	deadline := time.Unix(int64(ts), 0).Add(-c.cfg.Slack - c.cfg.Proof - sequencer.SyncPrepareMargin)
	c.now = func() time.Time { return deadline.Add(-sequencer.MinTicket + time.Millisecond) }
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), ts, l1Parent, sequencer.ModeSteady)
	require.Equal(t, sequencer.Composed{Empty: true}, composed)
	require.Empty(t, asked.tickets)
	require.Equal(t, emitAnchor, c.pending.kind)
	require.Contains(t, lines.String(), "event=eez.sequencer.composer.unavailable")
	require.Equal(t, []*Held{trigger}, all(f.pool))

	c.now = func() time.Time { return deadline.Add(-sequencer.MinTicket) }
	c.ComposeSyncSlot(t.Context(), chain.syncParent(f), ts, l1Parent, sequencer.ModeSteady)
	require.Len(t, asked.tickets, 1)
	require.Equal(t, uint64(sequencer.MinTicket.Milliseconds()), asked.tickets[0].GetTimeLeftMs())
}

// TestTicketBudgetBoundsTheDrain: the drain takes at most the ticket's
// max_user_txs, the rest left queued.
func TestTicketBudgetBoundsTheDrain(t *testing.T) {
	f := newCrossFixture(t)
	first, second := f.holdOutbound(t, 0), f.holdOutbound(t, 1)
	c, _, _, chain := f.poster(t, nil)
	ts := f.w.sync.Time()
	tk := c.syncTicket(&emission{cursor: 204, target: post.Target{Block: 101, Time: ts}}, chain.syncParent(f), ts, l1Parent, time.Minute)
	one := uint64(1)
	tk.GetSync().GetBudget().MaxUserTxs = &one
	rich := f.c.Ticket(t.Context(), tk).GetRich()
	require.NotNil(t, rich)
	require.Len(t, rich.GetTxs(), 1)
	require.Equal(t, first.Hash[:], rich.GetTxs()[0].GetHash())
	slot := f.c.Status().SyncSlot
	require.Equal(t, SyncSlot{Number: chain.syncParent(f).Number.Uint64() + 1, Time: ts, Ticket: tk.GetId(), Outcome: SlotBuilt, Held: 1, Answered: slot.Answered}, *slot)
	require.NotNil(t, built(f.pool, first))
	require.Nil(t, built(f.pool, second))
}

// TestTicketAnswers: nothing when no held transaction lies outside the blocks
// that stand, without a read of L1, or none composes; not ready when the
// parent is not canonical here; failed for a ticket the composer does not
// compose, or when the rollup or L1 cannot be read.
func TestTicketAnswers(t *testing.T) {
	f := newCrossFixture(t)
	c, _, _, chain := f.poster(t, nil)
	lines := captureLogs(&f.c.logger)
	ts := f.w.sync.Time()
	parent := chain.syncParent(f)
	sync := func() *composepb.Ticket {
		return c.syncTicket(&emission{cursor: 204, target: post.Target{Block: 101, Time: ts}}, parent, ts, l1Parent, time.Minute)
	}
	best := f.c.x.L1Head
	down := func(context.Context) (*l1.Header, error) { return nil, errDown }
	f.c.x.L1Head = down
	require.Nil(t, f.c.Status().SyncSlot)
	outcomes := func() (n [5]uint64) {
		for i, o := range []SlotOutcome{SlotBuilt, SlotNothing, SlotLate, SlotFailed, SlotNotReady} {
			n[i] = counterValue(fmt.Sprintf(`eez_composer_sync_slots_total{outcome=%q}`, o))
		}
		return n
	}
	before := outcomes()
	require.NotNil(t, f.c.Ticket(t.Context(), sync()).GetNothing(), "an empty pool")
	require.Equal(t, SlotNothing, f.c.Status().SyncSlot.Outcome)
	short := sync()
	none := uint64(0)
	short.TimeLeftMs = &none
	require.NotNil(t, f.c.Ticket(t.Context(), short).GetNothing())
	require.Equal(t, SlotNothing, f.c.Status().SyncSlot.Outcome, "nothing composed to be late")
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	f.pool.RecordBlock([]*Held{trigger}, seqsig.BlockID{Number: 208, Hash: chain[208].Hash()})
	require.NotNil(t, f.c.Ticket(t.Context(), sync()).GetNothing(), "its block stands")
	require.Contains(t, lines.String(), "pool=1 drained=0 standing=1")
	f.pool.RecordBlock([]*Held{trigger}, seqsig.BlockID{Number: 208, Hash: common.Hash{0xe}})
	require.Contains(t, f.c.Ticket(t.Context(), sync()).GetFailed(), errDown.Error())
	f.c.x.L1Head = best

	live := sync()
	live.Kind = &composepb.Ticket_Live{Live: &composepb.Unit{}}
	require.NotEmpty(t, f.c.Ticket(t.Context(), live).GetFailed())
	require.Equal(t, SlotFailed, f.c.Status().SyncSlot.Outcome)
	other := sync()
	other.Parent.Hash = []byte{0xe}
	require.NotEmpty(t, f.c.Ticket(t.Context(), other).GetNotReady())
	require.Equal(t, SlotNotReady, f.c.Status().SyncSlot.Outcome)
	require.Contains(t, lines.String(), "event=eez.composer.drain.parent_not_canonical")
	unread := sync()
	above := uint64(300)
	unread.Parent.Number = &above
	require.NotEmpty(t, f.c.Ticket(t.Context(), unread).GetFailed())

	rich := f.c.Ticket(t.Context(), sync()).GetRich()
	require.NotNil(t, rich, "built into a block that does not stand")
	answered := blockOf(rich)
	require.Equal(t, &answered, built(f.pool, trigger))
	require.Equal(t, [5]uint64{before[0] + 1, before[1] + 3, before[2], before[3] + 3, before[4] + 1}, outcomes())
}

// TestDeclinedTicketRecorded: a rich Sync ticket the producer answered in
// the composer's place is the latest slot, with its outcome.
func TestDeclinedTicketRecorded(t *testing.T) {
	f := newCrossFixture(t)
	c, _, _, chain := f.poster(t, nil)
	ts := f.w.sync.Time()
	tk := c.syncTicket(&emission{cursor: 204, target: post.Target{Block: 101, Time: ts}}, chain.syncParent(f), ts, l1Parent, time.Minute)
	for outcome, a := range map[SlotOutcome]*composepb.Answer{
		SlotNotReady: {Kind: &composepb.Answer_NotReady{NotReady: "the parent was not adopted in time"}},
		SlotFailed:   {Kind: &composepb.Answer_Failed{Failed: errDown.Error()}},
	} {
		series := fmt.Sprintf(`eez_composer_sync_slots_total{outcome=%q}`, outcome)
		before := counterValue(series)
		f.c.Declined(tk, a)
		slot := f.c.Status().SyncSlot
		require.Equal(t, SyncSlot{Number: chain.syncParent(f).Number.Uint64() + 1, Time: ts, Ticket: tk.GetId(), Outcome: outcome, Answered: slot.Answered}, *slot)
		require.Equal(t, before+1, counterValue(series))
	}
}

// TestTicketPrefixes: with Prefixes an answer names its Sync block's prefixes,
// without them it leaves both fields empty and assembles once; a prefix that
// does not assemble fails the ticket, its transactions waiting uncharged.
func TestTicketPrefixes(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	c, _, _, chain := f.poster(t, nil)
	ts := f.w.sync.Time()
	ticket := func() *composepb.Answer {
		return f.c.Ticket(t.Context(), c.syncTicket(&emission{cursor: 204, target: post.Target{Block: 101, Time: ts}}, chain.syncParent(f), ts, l1Parent, time.Minute))
	}
	assemble, assembled := f.c.x.Assemble, 0
	f.onAssemble = func() { assembled++ }
	rich := ticket().GetRich()
	require.NotNil(t, rich)
	require.Empty(t, rich.GetAnchor())
	require.Empty(t, rich.GetPerEffect())
	require.Equal(t, 1, assembled)

	f.c.x.Prefixes = true
	prefixErr := errDown
	f.c.x.Assemble = func(ctx context.Context, parent *types.Header, txs []types.Transaction) (*types.BlockWithReceipts, error) {
		if len(txs) == 0 && prefixErr != nil {
			return nil, prefixErr
		}
		return assemble(ctx, parent, txs)
	}
	require.Contains(t, ticket().GetFailed(), errDown.Error())
	require.Equal(t, []*Held{trigger}, all(f.pool), "waits uncharged")

	prefixErr = nil
	rich = ticket().GetRich()
	require.NotNil(t, rich)
	var block types.Block
	require.NoError(t, rlp.DecodeBytes(rich.GetBlock(), &block))
	hash := func(n int) []byte {
		h := f.sealed(t, block.Transactions()[:n]).Hash()
		return h[:]
	}
	require.Equal(t, hash(0), rich.GetAnchor())
	ends := systemtx.GroupEnds(block.Transactions())
	require.NotEmpty(t, ends)
	require.Len(t, rich.GetPerEffect(), len(ends))
	for i, n := range ends {
		require.Equal(t, hash(n), rich.GetPerEffect()[i], "effect %d", i)
	}
}

// TestTicketBoundsTheAssembly: a ticket's assembly ends with its time left,
// failing the ticket, so that a busy chain does not hold the sequencer past
// it.
func TestTicketBoundsTheAssembly(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	c, _, _, chain := f.poster(t, nil)
	f.c.x.Assemble = func(ctx context.Context, _ *types.Header, _ []types.Transaction) (*types.BlockWithReceipts, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ts := f.w.sync.Time()
	tk := c.syncTicket(&emission{cursor: 204, target: post.Target{Block: 101, Time: ts}}, chain.syncParent(f), ts, l1Parent, 300*time.Millisecond)
	done := make(chan *composepb.Answer, 1)
	go func() { done <- f.c.Ticket(t.Context(), tk) }()
	select {
	case a := <-done:
		require.Contains(t, a.GetFailed(), context.DeadlineExceeded.Error())
	case <-time.After(3 * time.Second):
		t.Fatal("the assembly outlived the ticket")
	}
	require.Equal(t, []*Held{trigger}, all(f.pool), "waits uncharged")
}

// TestRichSyncBlockImportBoundedByTheProofStart: a rich Sync block's import
// ends at the slot's proof start, past which the block cannot be proven:
// the slot answers an empty Sync block, its transactions waiting uncharged.
func TestRichSyncBlockImportBoundedByTheProofStart(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	c, prover, _, chain := f.poster(t, nil)
	ts := f.w.sync.Time()
	start := time.Unix(int64(ts), 0).Add(-c.cfg.Slack - c.cfg.Proof)
	c.now = func() time.Time { return start.Add(-time.Second) }
	c.ImportWith(func(ctx context.Context, _ *types.Block) error {
		<-ctx.Done()
		return ctx.Err()
	})
	done := make(chan sequencer.Composed, 1)
	go func() {
		done <- c.ComposeSyncSlot(t.Context(), chain.syncParent(f), ts, l1Parent, sequencer.ModeSteady)
	}()
	select {
	case composed := <-done:
		require.Equal(t, sequencer.Composed{Empty: true}, composed)
	case <-time.After(5 * time.Second):
		t.Fatal("the import outlived the proof start")
	}
	require.Empty(t, prover.proven)
	require.Equal(t, []*Held{trigger}, all(f.pool))
}

// TestComposeDrainsNothingOffTheL1Parent: a slot whose L1 parent is not the
// L1 node's best block, another block at its height or its child, drains
// nothing: its bundle would not land on its target. The slot posts its
// anchor.
func TestComposeDrainsNothingOffTheL1Parent(t *testing.T) {
	for _, c := range []struct {
		name string
		head l1.Header
	}{
		{name: "another block at its height", head: l1.Header{Number: l1Parent.Number, Hash: common.Hash{0xf}}},
		{name: "its child", head: l1.Header{Number: l1Parent.Number + 1, Hash: common.Hash{0x1, 101}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newCrossFixture(t)
			trigger := f.hold(t, 0, f.call.Source, f.call.Data)
			comp, _, _, chain := f.poster(t, nil)
			f.c.x.L1Head = func(context.Context) (*l1.Header, error) { return &c.head, nil }
			composed := comp.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
			require.Equal(t, sequencer.Composed{Empty: true}, composed)
			require.Equal(t, []*Held{trigger}, all(f.pool))
			require.Equal(t, emitAnchor, comp.pending.kind)
		})
	}
}

// TestComposeOutlivesAHungL1: a composition whose L1 reads go unanswered
// fails when the slot's proof must start: the slot's Sync block is a plain
// one, which posts nothing.
func TestComposeOutlivesAHungL1(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	c, _, _, chain := f.poster(t, nil)
	ts := f.w.sync.Time()
	now := time.Unix(int64(ts), 0).Add(-c.cfg.Slack - c.cfg.Proof - sequencer.SyncPrepareMargin - 300*time.Millisecond)
	c.now = func() time.Time { return now }
	f.c.x.L1Head = func(ctx context.Context) (*l1.Header, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	done := make(chan sequencer.Composed, 1)
	go func() {
		done <- c.ComposeSyncSlot(t.Context(), chain.syncParent(f), ts, l1Parent, sequencer.ModeSteady)
	}()
	select {
	case composed := <-done:
		require.Equal(t, sequencer.Composed{}, composed)
	case <-time.After(5 * time.Second):
		t.Fatal("the Sync slot waits on L1")
	}
	require.Equal(t, []*Held{trigger}, all(f.pool))
}

// TestComposedSyncBlockDroppedIsExcluded: a proven bundle an on-time target
// block left out counts an exclusion against its transactions, not an
// attempt.
func TestComposedSyncBlockDroppedIsExcluded(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	c, _, _, chain := f.poster(t, nil)
	ts := f.w.sync.Time()
	c.observer.Node = slotted{times: map[uint64]uint64{101: ts}}
	c.substitute = func(context.Context, *types.Header) (*types.Header, error) { return nil, follower.ErrNotCanonical }
	for slot := range uint32(3) {
		composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), ts, l1Parent, sequencer.ModeSteady)
		require.NotNil(t, composed.Block, "slot %d composes the trigger", slot)
		chain[210] = composed.Block
		c.SyncCommitted(t.Context(), composed.Block.Header())
		require.Eventually(t, func() bool {
			c.ledger.mu.Lock()
			defer c.ledger.mu.Unlock()
			e := c.ledger.entries[210]
			return e != nil && e.resolution == Failed
		}, 5*time.Second, time.Millisecond)
		c.RecoverFailed(t.Context())
		require.Equal(t, []counted{{trigger.Hash, 0, slot + 1}}, counts(f.pool))
	}
}

// TestComposedSyncBlockWithThePostersTrigger: a trigger the poster sent
// never runs behind the posting, which takes the poster's nonce: the Sync
// block is refused before its commit, the trigger evicted, the rest
// uncharged, and the slot posts its anchor.
func TestComposedSyncBlockWithThePostersTrigger(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	first, second := f.holdOutbound(t, 0), f.holdOutbound(t, 1)
	c, prover, _, chain := f.poster(t, nil)
	c.cfg.Poster = trigger.Sender
	composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
	require.Equal(t, sequencer.Composed{Empty: true}, composed)
	require.Equal(t, []*Held{first, second}, all(f.pool), "the trigger evicted")
	require.Equal(t, emitAnchor, c.pending.kind)
	require.Empty(t, prover.proven)
}

// TestComposeRefusesALateSyncBlock: a Sync block assembled past the slot's
// proof start is refused before its commit, its transactions
// uncharged, and the slot posts its anchor.
func TestComposeRefusesALateSyncBlock(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	c, _, _, chain := f.poster(t, nil)
	ts := f.w.sync.Time()
	f.onAssemble = func() { c.now = func() time.Time { return time.Unix(int64(ts), 0) } }
	composed := c.ComposeSyncSlot(t.Context(), chain.syncParent(f), ts, l1Parent, sequencer.ModeSteady)
	require.Equal(t, sequencer.Composed{Empty: true}, composed)
	require.Equal(t, []*Held{trigger}, all(f.pool))
	require.Equal(t, emitAnchor, c.pending.kind)
}

// TestComposedSyncBlockWithAFailedDelivery: a rich Sync block whose
// delivery failed cannot be posted: it is not proven, its transactions
// uncharged.
func TestComposedSyncBlockWithAFailedDelivery(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	c, prover, _, chain := f.poster(t, nil)
	ts := f.w.sync.Time()
	fx, err := f.c.compose(t.Context(), 1, 204, chain.syncParent(f), l1Parent, ts, c.budget())
	require.NoError(t, err)
	require.NotNil(t, fx)
	// The same delivery claiming another output reverts.
	wrong := *fx.deliveries[0].Call
	wrong.ReturnData = []byte{1}
	ds, err := NewDeliveries(f.w.ctx(), common.Hash{}, 0, mustDraft(t, f))
	require.NoError(t, err)
	bad, err := ds.delivery(&wrong)
	require.NoError(t, err)
	sync := f.sealed(t, []types.Transaction{bad.Tx})
	rich, err := fx.richBlock(sync, c.cfg.Batcher.RollupID)
	require.NoError(t, err)
	re, err := readRich(rich, c.cfg.Batcher.RollupID)
	require.NoError(t, err)
	e := emission{kind: emitEffects, cursor: 204, sync: 210, target: post.Target{Block: 101, Time: ts}, re: re}
	f.pool.RecordBlock(fx.held, seqsig.BlockID{Number: 210, Hash: sync.Hash()})
	c.importing.Store(sync)
	err = c.stageEffects(t.Context(), &e)
	c.importing.Store(nil)
	require.ErrorIs(t, err, ErrFailedEffect)
	require.Empty(t, prover.proven)
	o := failed(err)
	require.Equal(t, compose.SyncOutcome{Kind: compose.NotPosted}, o)
	c.composer.Outcome(o)
	require.Equal(t, []counted{{trigger.Hash, 0, 0}}, counts(f.pool))
}

// TestComposeEvictsAFailedEffect: a Sync block assembled with a failed
// effect is not answered: the held transaction it carries is evicted, the
// others left uncharged; a failed transaction carrying none charges all.
func TestComposeEvictsAFailedEffect(t *testing.T) {
	for _, c := range []struct {
		name string
		at   int
		// kept are the transactions still held, by their place in the pool:
		// the trigger, then the outbound ones, one sender's chain.
		kept    []int
		charged bool
	}{
		{name: "an outbound transaction", at: 1, kept: []int{0}},
		{name: "a delivery", at: 4, kept: []int{1, 2}},
		{name: "a load", at: 0, kept: []int{0, 1, 2}, charged: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newCrossFixture(t)
			trigger := f.hold(t, 0, f.call.Source, f.call.Data)
			first, second := f.holdOutbound(t, 0), f.holdOutbound(t, 1)
			f.failAt = &c.at
			comp, _, _, chain := f.poster(t, nil)
			composed := comp.ComposeSyncSlot(t.Context(), chain.syncParent(f), f.w.sync.Time(), l1Parent, sequencer.ModeSteady)
			require.Equal(t, sequencer.Composed{Empty: true}, composed)
			attempts := uint32(0)
			if c.charged {
				attempts = 1
			}
			var want []counted
			for _, i := range c.kept {
				want = append(want, counted{[]*Held{trigger, first, second}[i].Hash, attempts, 0})
			}
			require.Equal(t, want, counts(f.pool), "charged only when none is named")
		})
	}
}

func mustDraft(t *testing.T, f *crossFixture) *Draft {
	t.Helper()
	d, err := NewDraft(f.w.config, f.w.engine, f.w.sync.Header(), f.w.pre)
	require.NoError(t, err)
	return d
}

// TestComposeOutboundBehindInboundWaits: an outbound transaction the drain
// pops after an inbound one ran, composed or evicted, waits for the next
// slot, uncharged: the posting, which runs a Sync block's outbound calls,
// precedes its triggers.
func TestComposeOutboundBehindInboundWaits(t *testing.T) {
	for name, composes := range map[string]bool{"composed": true, "evicted": false} {
		t.Run(name, func(t *testing.T) {
			f := newCrossFixture(t)
			f.maxTxs = 2
			to, data := f.call.Source, f.call.Data
			if !composes {
				// It makes no cross-chain call.
				to, data = unproxied, nil
			}
			trigger := f.hold(t, 0, to, data)
			// Waiting on a nonce gap, out of the drain's count, it has the
			// drain pop the outbound transaction once the trigger ran.
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			f.l1.m.fund(crypto.PubkeyToAddress(key.PublicKey), 1e18)
			other := *f
			other.key = key
			gapped := other.holdOn(t, 1, 1, f.call.Source, f.call.Data)
			out := f.holdOutbound(t, 0)
			fx := f.compose(t)
			if composes {
				require.NotNil(t, fx)
				require.Equal(t, []*Held{trigger}, fx.held)
			} else {
				require.Nil(t, fx)
				require.False(t, f.pool.Holds(trigger.Hash), "evicted")
				fx = &effects{}
			}
			left := f.left(fx)
			require.Equal(t, hashesOf([]*Held{gapped, out}), hashesOf(left))
			require.Equal(t, out, left[1], "uncharged")
		})
	}
}

// TestComposeOutboundBehindInboundCounts: an outbound transaction waiting
// behind a trigger counts against the drain, which pops no more for it.
func TestComposeOutboundBehindInboundCounts(t *testing.T) {
	f := newCrossFixture(t)
	f.maxTxs = 2
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	f.l1.m.fund(crypto.PubkeyToAddress(key.PublicKey), 1e18)
	other := *f
	other.key = key
	gapped := other.holdOn(t, 1, 1, f.call.Source, f.call.Data)
	out := f.holdOutbound(t, 0)
	next := f.hold(t, 1, f.call.Source, f.call.Data)
	fx := f.compose(t)
	require.NotNil(t, fx)
	require.Equal(t, []*Held{trigger}, fx.held, "the next trigger would compose")
	require.Equal(t, hashesOf([]*Held{gapped, out, next}), hashesOf(f.left(fx)))
}

// TestComposeOutboundWaitsOnANonceGap: an outbound transaction whose nonce
// is ahead of its sender's on the rollup waits, as an inbound one does.
func TestComposeOutboundWaitsOnANonceGap(t *testing.T) {
	f := newCrossFixture(t)
	sender := crypto.PubkeyToAddress(f.l2Key.PublicKey)
	// Admitted on a pending nonce.
	f.l2.accounts[sender].Nonce = 1
	h := f.holdOut(t, 1, outboundProxies[1], 0, nil)
	f.l2.accounts[sender].Nonce = 0
	require.Nil(t, f.compose(t))
	require.Equal(t, uint32(1), f.deferred(h), "not evicted")
}

// TestComposeDrainEvent: each composition logs the pool it drained and what
// it found usable, of which it takes at most MaxTxs.
func TestComposeDrainEvent(t *testing.T) {
	f := newCrossFixture(t)
	for n := range uint64(3) {
		f.hold(t, n, f.call.Source, f.call.Data)
	}
	f.maxTxs = 2
	lines := captureLogs(&f.c.logger)
	fx := f.compose(t)
	require.Regexp(t, `event=eez.composer.sync_slot.drain .*pool=3 drained=3 standing=0 waiting=0 skipped=0 max=2`, lines.String())
	require.Len(t, fx.held, 2)
}

// TestComposeSiblingCalls: an outbound transaction's two calls to L1 compose
// as one group, an entry each, loaded in one table of two rows ahead of it.
func TestComposeSiblingCalls(t *testing.T) {
	f := newCrossFixture(t)
	h := f.holdOut(t, 0, l2Twice, 0, nil)
	fx := f.compose(t)
	require.NotNil(t, fx)
	require.Equal(t, []*Held{h}, fx.held)
	require.Len(t, fx.outbound, 1)
	require.Len(t, fx.outbound[0], 2)
	for _, e := range fx.outbound[0] {
		require.Equal(t, outboundTargets[1], e.L2ToL1Calls[0].TargetAddress)
	}
	require.Len(t, fx.txs, 2)
	var buf bytes.Buffer
	require.NoError(t, fx.txs[0].MarshalBinary(&buf))
	load, err := protocol.DecodeNativeTx(buf.Bytes())
	require.NoError(t, err)
	table, err := protocol.DecodeLoadExecutionTable(load.Input)
	require.NoError(t, err)
	require.Len(t, table.Entries, 2)
	require.Equal(t, h.Hash, fx.txs[1].Hash())
}

// l2GasLog logs the gas it is given.
var l2GasLog = common.HexToAddress("0xb000000000000000000000000000000000000005")

// TestTriggerOfTwoDeliveries: an L1 transaction calling the rollup twice is
// composed whatever the block's gas limit, its second delivery kept with
// less than the full native budget where it runs as with the full budget.
// One whose target logs the gas it gets runs otherwise there: alone in its
// block, it is evicted.
func TestTriggerOfTwoDeliveries(t *testing.T) {
	withLimit := func(f *crossFixture, limit uint64) {
		f.c.x.Header = func(*types.Header, rules.ChainHeaderReader) (*types.Header, error) {
			h := types.CopyHeader(f.w.sync.Header())
			if limit != 0 {
				h.GasLimit = limit
			}
			return h, nil
		}
	}
	forward := slices.Concat([]byte{0x5f, 0x5f, 0x36, 0x5f, 0x34}, push20(crossProxy), []byte{0x5a, 0xf1, 0x50})
	twice := slices.Concat([]byte{0x36, 0x5f, 0x5f, 0x37}, forward, forward, []byte{0x00})
	for _, limit := range []uint64{0, protocol.NativeTxGasCap + 1_000_000, protocol.NativeTxGasCap + 1, 10_000_000} {
		t.Run(fmt.Sprintf("gas limit %d", limit), func(t *testing.T) {
			f := newCrossFixture(t)
			f.l1.m.deploy(f.call.Source, twice)
			withLimit(f, limit)
			h := f.hold(t, 0, f.call.Source, f.call.Data)
			lines := captureLogs(&f.c.logger)
			fx := f.compose(t)
			require.NotNil(t, fx, lines.String())
			require.Equal(t, []*Held{h}, fx.held)
			require.Len(t, fx.deliveries, 2)
			if limit != 0 && limit <= protocol.NativeTxGasCap+1 {
				require.Less(t, fx.deliveries[1].Tx.GetGasLimit(), protocol.NativeTxGasLimit(limit), "the second delivery runs on less")
			}
		})
	}
	for name, limit := range map[string]uint64{"with the full budget": 0, "with less": protocol.NativeTxGasCap + 1} {
		t.Run("gas-dependent target "+name, func(t *testing.T) {
			f := newCrossFixture(t)
			f.l2.deploy(l2GasLog, []byte{0x5a, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xa0, 0x00}) // GAS PUSH0 MSTORE PUSH1 32 PUSH0 LOG0 STOP
			proxy := f.registerL1Proxy(t, l2GasLog)
			f.l1.m.deploy(f.call.Source, slices.Concat(callTo(proxy), callTo(proxy), []byte{0x00}))
			withLimit(f, limit)
			h := f.hold(t, 0, f.call.Source, nil)
			lines := captureLogs(&f.c.logger)
			fx := f.compose(t)
			if limit == 0 {
				require.NotNil(t, fx, lines.String())
				require.Equal(t, []*Held{h}, fx.held)
				require.Len(t, fx.deliveries, 2)
				return
			}
			require.Nil(t, fx)
			require.False(t, f.pool.Holds(h.Hash), "evicted")
		})
	}
}
