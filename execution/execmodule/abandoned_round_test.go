package execmodule_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"math/big"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/types"
)

type roundHarness struct {
	t    *testing.T
	ctx  context.Context
	m    *execmoduletester.ExecModuleTester
	keys [2]*ecdsa.PrivateKey
	// amsterdam keeps the Amsterdam fork on, with its system contracts and a slot number in each block's attributes.
	amsterdam bool
}

func newRoundHarness(t *testing.T) *roundHarness {
	var keys [2]*ecdsa.PrivateKey
	for i := range keys {
		k, err := crypto.GenerateKey()
		require.NoError(t, err)
		keys[i] = k
	}
	return newRoundHarnessWithKeys(t, keys)
}

// newRoundHarnessWithKeys builds the harness on given sender keys. The trie's shape follows the senders'
// addresses, so a defect that depends on it reproduces only for particular keys.
func newRoundHarnessWithKeys(t *testing.T, keys [2]*ecdsa.PrivateKey) *roundHarness {
	return newRoundHarnessWithOptions(t, keys)
}

func newRoundHarnessWithOptions(t *testing.T, keys [2]*ecdsa.PrivateKey, opts ...execmoduletester.Option) *roundHarness {
	h := &roundHarness{t: t, ctx: t.Context(), keys: keys}
	h.m = execmoduletester.New(t, append([]execmoduletester.Option{execmoduletester.WithGenesisSpec(h.genesis()), execmoduletester.WithKey(h.keys[0]),
		execmoduletester.WithTxnIDsFollowParent()}, opts...)...)
	return h
}

func newAmsterdamRoundHarness(t *testing.T) *roundHarness {
	var keys [2]*ecdsa.PrivateKey
	for i := range keys {
		k, err := crypto.GenerateKey()
		require.NoError(t, err)
		keys[i] = k
	}
	h := &roundHarness{t: t, ctx: t.Context(), keys: keys, amsterdam: true}
	h.m = execmoduletester.New(t, execmoduletester.WithGenesisSpec(h.genesis()), execmoduletester.WithKey(h.keys[0]),
		execmoduletester.WithTxnIDsFollowParent())
	return h
}

// genesis funds both senders; an Amsterdam harness also carries the system contracts its blocks call.
func (h *roundHarness) genesis() *types.Genesis {
	funds := new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)
	cfg := *chain.AllProtocolChanges //nolint:govet // the tester wants a value, and this copy is never shared
	alloc := types.GenesisAlloc{
		crypto.PubkeyToAddress(h.keys[0].PublicKey): {Balance: funds},
		crypto.PubkeyToAddress(h.keys[1].PublicKey): {Balance: funds},
	}
	if h.amsterdam {
		for addr, acct := range chainspec.DeveloperGenesisBlock().Alloc {
			if len(acct.Code) > 0 {
				alloc[addr] = acct
			}
		}
	} else {
		cfg.AmsterdamTime = nil
	}
	return &types.Genesis{Config: &cfg, Alloc: alloc}
}

func (h *roundHarness) attrs(parent *types.Header) (*builder.Parameters, execmodule.FlashblockInputs) {
	var beaconRoot common.Hash
	params := &builder.Parameters{
		ParentHash:            parent.Hash(),
		Timestamp:             parent.Time + 1,
		Withdrawals:           []*types.Withdrawal{},
		ParentBeaconBlockRoot: &beaconRoot,
	}
	in := execmodule.FlashblockInputs{
		Parent:                parent.Hash(),
		Number:                parent.Number.Uint64() + 1,
		GasLimit:              parent.GasLimit,
		BaseFee:               *misc.CalcBaseFee(h.m.ChainConfig, parent),
		Timestamp:             params.Timestamp,
		ParentBeaconBlockRoot: beaconRoot,
		Withdrawals:           params.Withdrawals,
	}
	if h.amsterdam {
		slot := params.Timestamp
		params.SlotNumber, in.SlotNumber = &slot, &slot
	}
	return params, in
}

func (h *roundHarness) round(ctx context.Context, in execmodule.FlashblockInputs, key int, nonce uint64) error {
	k := h.keys[key]
	tx, err := types.SignTx(
		types.NewTransaction(nonce, crypto.PubkeyToAddress(k.PublicKey), uint256.NewInt(1), 50_000, uint256.NewInt(h.m.Genesis.BaseFee().Uint64()), nil),
		*types.LatestSignerForChainID(h.m.ChainConfig.ChainID), k)
	require.NoError(h.t, err)
	var buf bytes.Buffer
	require.NoError(h.t, tx.MarshalBinary(&buf))
	_, _, vr, err := h.m.ExecModule.PreExecuteFlashblock(ctx, in, [][]byte{buf.Bytes()})
	if err == nil && vr.ValidationStatus != execmodule.ExecutionStatusSuccess {
		h.t.Fatalf("round for block %d: %v %s", in.Number, vr.ValidationStatus, vr.ValidationError)
	}
	return err
}

func (h *roundHarness) sealAndAdopt(params *builder.Parameters, wantTxs int) *types.Header {
	h.t.Helper()
	br, err := h.m.ExecModule.SealBlock(h.ctx, params, false)
	require.NoError(h.t, err)
	require.NotNil(h.t, br)
	require.Len(h.t, br.Block.Transactions(), wantTxs)
	hdr := br.Block.Header()
	vr, err := validateChain(h.ctx, h.m.ExecModule, br.Block)
	require.NoError(h.t, err)
	require.Equal(h.t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, "newPayload: %s", vr.ValidationError)
	ur, err := forkChoiceTo(h.ctx, h.m.ExecModule, hdr)
	require.NoError(h.t, err)
	require.Equal(h.t, execmodule.ExecutionStatusSuccess, ur.Status)
	return hdr
}

// A round the caller ABANDONS gives the executor back at once, not when its workers have finished shutting down:
// its results are never used, so nothing has to wait for them — least of all the seal. live40: a round cut on
// time still held the executor through a 2.3s shutdown, the seal behind it missed its slot, and the same heavy
// heights were orphaned over and over.
//
// Abandoning is the HARDER of a round's two endings, and the only one that detaches. The ordinary ending is the
// STOP, which commits the prefix it executed and therefore has to shut down properly like any other block — see
// TestRoundStopsAtItsDeadline. A caller reaches for this one when a round did not stop in the time it allowed.
func TestAbandonedRoundReleasesTheExecutorAtItsDeadline(t *testing.T) {
	h := newRoundHarness(t)
	head, err := h.m.ExecModule.CurrentHeader(h.ctx)
	require.NoError(t, err)
	params, in := h.attrs(head)
	require.NoError(t, h.round(h.ctx, in, 0, 0))

	const stall = 2 * time.Second
	prevStall, prevEvery := dbg.ExecShutdownStall, dbg.ExecShutdownStallEvery
	dbg.ExecShutdownStall, dbg.ExecShutdownStallEvery = stall, 1
	restore := func() { dbg.ExecShutdownStall, dbg.ExecShutdownStallEvery = prevStall, prevEvery }
	defer restore()

	// As the driver runs it: on its own goroutine, under two nested cancels — the inner one stops the round,
	// the outer one abandons it — and a commit claim the caller takes when it gives up.
	var outcome atomic.Int32
	abandonCtx, abandon := context.WithCancelCause(h.ctx)
	defer abandon(nil)
	roundCtx, cancel := context.WithTimeout(abandonCtx, 200*time.Millisecond)
	defer cancel()
	claimed := execmodule.WithAbandon(roundCtx, abandonCtx)
	claimed = execmodule.WithRoundCommit(claimed, func() bool { return outcome.CompareAndSwap(0, 1) })
	result := make(chan error, 1)
	go func() { result <- h.round(claimed, in, 1, 0) }()
	<-roundCtx.Done()
	require.True(t, outcome.CompareAndSwap(0, 2), "the round committed before its deadline: the stall never held it")
	// It did not stop within the grace, so it is taken away from it.
	abandon(context.DeadlineExceeded)
	restore()

	start := time.Now()
	hdr := h.sealAndAdopt(params, 1)
	took := time.Since(start)
	require.Less(t, took, stall/2, "the seal waited %s behind an abandoned round", took)

	select {
	case err := <-result:
		require.ErrorIs(t, err, execmodule.ExecutionStopped{})
	case <-time.After(2 * stall):
		t.Fatal("the abandoned round never returned")
	}

	// Once its shutdown has run out, the chain goes on, and the abandoned transaction still applies.
	time.Sleep(stall + 500*time.Millisecond)
	params, in = h.attrs(hdr)
	require.NoError(t, h.round(h.ctx, in, 1, 0))
	h.sealAndAdopt(params, 1)
}
