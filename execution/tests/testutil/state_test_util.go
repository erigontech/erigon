// Copyright 2015 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package testutil

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/holiman/uint256"
	jsoniter "github.com/json-iterator/go"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/tests/testforks"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// StateTest checks transaction processing without block context.
// See https://github.com/ethereum/EIPs/issues/176 for the test format specification.
type StateTest struct {
	Json stJSON
}

// StateSubtest selects a specific configuration of a General State Test.
type StateSubtest struct {
	Fork  string
	Index int
}

func (t *StateTest) UnmarshalJSON(in []byte) error {
	// When every post has txbytes, those bytes are the input to transaction
	// validation. The JSON metadata may contain intentionally invalid values,
	// so decode it into stTransaction only when a post needs the fallback.
	dec := struct {
		*stJSON
		Tx jsoniter.RawMessage `json:"transaction"`
	}{stJSON: &t.Json}
	if err := jsoniter.ConfigFastest.Unmarshal(in, &dec); err != nil {
		return err
	}
	for _, posts := range t.Json.Post {
		for i := range posts {
			if len(posts[i].Tx) == 0 {
				return jsoniter.ConfigFastest.Unmarshal(dec.Tx, &t.Json.Tx)
			}
		}
	}
	return nil
}

type stJSON struct {
	Env  stEnv                    `json:"env"`
	Pre  types.GenesisAlloc       `json:"pre"`
	Tx   stTransaction            `json:"transaction"`
	Out  hexutil.Bytes            `json:"out"`
	Post map[string][]stPostState `json:"post"`
}

type stPostState struct {
	Root            common.UnprefixedHash `json:"hash"`
	Logs            common.UnprefixedHash `json:"logs"`
	Tx              hexutil.Bytes         `json:"txbytes"`
	ExpectException string                `json:"expectException"`
	Indexes         struct {
		Data  int `json:"data"`
		Gas   int `json:"gas"`
		Value int `json:"value"`
	}
}

type stTransaction struct {
	GasPrice             *math.HexOrDecimal256 `json:"gasPrice"`
	MaxFeePerGas         *math.HexOrDecimal256 `json:"maxFeePerGas"`
	MaxPriorityFeePerGas *math.HexOrDecimal256 `json:"maxPriorityFeePerGas"`
	Nonce                math.HexOrDecimal256  `json:"nonce"`
	GasLimit             []math.HexOrDecimal64 `json:"gasLimit"`
	PrivateKey           hexutil.Bytes         `json:"secretKey"`
	To                   string                `json:"to"`
	Data                 []string              `json:"data"`
	Value                []string              `json:"value"`
	AccessLists          []*types.AccessList   `json:"accessLists,omitempty"`
	BlobVersionedHashes  []common.Hash         `json:"blobVersionedHashes,omitempty"`
	BlobGasFeeCap        *math.HexOrDecimal256 `json:"maxFeePerBlobGas,omitempty"`
	Authorizations       []stAuthorization     `json:"authorizationList"`
	IsSetCodeTx          bool                  `json:"-"` // true when authorizationList present in JSON
}

func (tx *stTransaction) UnmarshalJSON(data []byte) error {
	// First check if authorizationList is present in the raw JSON
	var raw map[string]jsoniter.RawMessage
	if err := jsoniter.ConfigFastest.Unmarshal(data, &raw); err != nil {
		return err
	}
	if _, ok := raw["authorizationList"]; ok {
		tx.IsSetCodeTx = true
	}
	// Then unmarshal normally using an alias to avoid recursion
	type stTransactionAlias stTransaction
	alias := (*stTransactionAlias)(tx)
	return jsoniter.ConfigFastest.Unmarshal(data, alias)
}

// stAuthorization is a test-specific authorization type that accepts "0x00"
// for chainId (which hexutil.Big rejects due to leading zero).
type stAuthorization struct {
	ChainID *math.HexOrDecimal256 `json:"chainId"`
	Address common.Address        `json:"address"`
	Nonce   math.HexOrDecimal64   `json:"nonce"`
	V       math.HexOrDecimal64   `json:"v"`
	R       *math.HexOrDecimal256 `json:"r"`
	S       *math.HexOrDecimal256 `json:"s"`
}

func (a stAuthorization) ToAuthorization() (types.Authorization, error) {
	auth := types.Authorization{
		Address: a.Address,
		Nonce:   uint64(a.Nonce),
	}
	if a.ChainID != nil {
		chainId, overflow := uint256.FromBig((*big.Int)(a.ChainID))
		if overflow {
			return auth, errors.New("chainId does not fit in 256 bits")
		}
		auth.ChainID = *chainId
	}
	auth.YParity = uint8(a.V)
	if a.R != nil {
		r, overflow := uint256.FromBig((*big.Int)(a.R))
		if overflow {
			return auth, errors.New("r does not fit in 256 bits")
		}
		auth.R = *r
	}
	if a.S != nil {
		s, overflow := uint256.FromBig((*big.Int)(a.S))
		if overflow {
			return auth, errors.New("s does not fit in 256 bits")
		}
		auth.S = *s
	}
	return auth, nil
}

//go:generate gencodec -type stEnv -field-override stEnvMarshaling -out gen_stenv.go

type stEnv struct {
	Coinbase      common.Address `json:"currentCoinbase"   gencodec:"required"`
	Difficulty    *uint256.Int   `json:"currentDifficulty" gencodec:"required"`
	Random        *uint256.Int   `json:"currentRandom"     gencodec:"optional"`
	GasLimit      uint64         `json:"currentGasLimit"   gencodec:"required"`
	Number        uint64         `json:"currentNumber"     gencodec:"required"`
	Timestamp     uint64         `json:"currentTimestamp"  gencodec:"required"`
	BaseFee       *uint256.Int   `json:"currentBaseFee"    gencodec:"optional"`
	ExcessBlobGas *uint64        `json:"currentExcessBlobGas" gencodec:"optional"`
	SlotNumber    *uint64        `json:"slotNumber"        gencodec:"optional"` // EIP-7843
}

type stEnvMarshaling struct {
	Coinbase      common.UnprefixedAddress
	Difficulty    *math.HexOrDecimal256
	Random        *math.HexOrDecimal256
	GasLimit      math.HexOrDecimal64
	Number        math.HexOrDecimal64
	Timestamp     math.HexOrDecimal64
	BaseFee       *math.HexOrDecimal256
	ExcessBlobGas *math.HexOrDecimal64
	SlotNumber    *math.HexOrDecimal64
}

// GetChainConfig takes a fork definition and returns a chain config.
// The fork definition can be
// - a plain forkname, e.g. `Byzantium`,
// - a fork basename, and a list of EIPs to enable; e.g. `Byzantium+1884+1283`.
func GetChainConfig(forkString string) (baseConfig *chain.Config, eips []int, err error) {
	var (
		splitForks            = strings.Split(forkString, "+")
		ok                    bool
		baseName, eipsStrings = splitForks[0], splitForks[1:]
	)
	if baseConfig, ok = testforks.Forks[baseName]; !ok {
		return nil, nil, testforks.UnsupportedForkError{Name: baseName}
	}
	for _, eip := range eipsStrings {
		if eipNum, err := strconv.Atoi(eip); err != nil {
			return nil, nil, fmt.Errorf("syntax error, invalid eip number %v", eipNum)
		} else {
			if !vm.ValidEip(eipNum) {
				return nil, nil, fmt.Errorf("syntax error, invalid eip number %v", eipNum)
			}
			eips = append(eips, eipNum)
		}
	}
	return baseConfig, eips, nil
}

// Subtests returns all valid subtests of the test.
func (t *StateTest) Subtests() []StateSubtest {
	totalCount := 0
	for _, pss := range t.Json.Post {
		totalCount += len(pss)
	}
	sub := make([]StateSubtest, 0, totalCount)
	for fork, pss := range t.Json.Post {
		for i := range pss {
			sub = append(sub, StateSubtest{fork, i})
		}
	}
	return sub
}

// checkError checks if the error returned by the state transition matches any expected error.
func (t *StateTest) checkError(subtest StateSubtest, err error) error {
	expectedError := t.Json.Post[subtest.Fork][subtest.Index].ExpectException
	if err == nil && expectedError == "" {
		return nil
	}
	if err == nil && expectedError != "" {
		return fmt.Errorf("expected error %q, got no error", expectedError)
	}
	if err != nil && expectedError == "" {
		return fmt.Errorf("unexpected error: %w", err)
	}
	// err != nil && expectedError != "" — expected error occurred, OK
	return nil
}

// Run executes a specific subtest and verifies the post-state and logs.
// sd is the caller-owned SharedDomains: discard (Close without Flush) to
// prevent per-subtest state from polluting the long-lived branch cache.
func (t *StateTest) Run(sd *execctx.SharedDomains, tx kv.TemporalRwTx, subtest StateSubtest, vmconfig vm.Config) (*state.TransactionState, common.Hash, error) {
	st, root, _, err := t.RunNoVerify(sd, tx, subtest, vmconfig)
	return st, root, t.checkResult(subtest, st, root, err)
}

func (t *StateTest) checkResult(subtest StateSubtest, st *state.TransactionState, root common.Hash, err error) error {
	checkedErr := t.checkError(subtest, err)
	if checkedErr != nil {
		return checkedErr
	}
	if err != nil {
		return nil
	}
	post := t.Json.Post[subtest.Fork][subtest.Index]
	if root != common.Hash(post.Root) {
		return fmt.Errorf("post state root mismatch: got %x, want %x", root, post.Root)
	}
	if logs := st.LogsRlpHash(); logs != common.Hash(post.Logs) {
		return fmt.Errorf("post state logs hash mismatch: got %x, want %x", logs, post.Logs)
	}
	return nil
}

// RunNoVerify runs a specific subtest and returns the statedb, post-state root
// and gas used. sd is the caller-owned SharedDomains scope; pre-state is loaded
// into it via MakePreStateInto so the per-subtest writes can be discarded by
// closing sd without Flush — keeping ephemeral test state out of the long-lived
// branch cache.
func (t *StateTest) RunNoVerify(sd *execctx.SharedDomains, tx kv.TemporalRwTx, subtest StateSubtest, vmconfig vm.Config) (statedb *state.TransactionState, root common.Hash, gasUsed uint64, err error) {
	config, eips, err := GetChainConfig(subtest.Fork)
	if err != nil {
		return nil, common.Hash{}, 0, testforks.UnsupportedForkError{Name: subtest.Fork}
	}
	vmconfig.ExtraEips = eips
	// Only header fields feed the block context, and the genesis state root is not
	// one of them: computing it would mean a throwaway DB plus a commitment over
	// Pre, which MakePreStateInto redoes below anyway.
	header, _ := genesiswrite.GenesisWithoutStateToBlock(t.genesis(config))

	readBlockNr := header.Number.Uint64()
	writeBlockNr := readBlockNr + 1

	_, err = MakePreStateInto(&chain.Rules{}, sd, tx, t.Json.Pre, readBlockNr)
	if err != nil {
		return nil, common.Hash{}, 0, testforks.UnsupportedForkError{Name: subtest.Fork}
	}

	blockNum, txNum := readBlockNr, uint64(1)

	defer func() {
		rootBytes, rootBytesErr := sd.ComputeCommitment(context.Background(), tx, true, blockNum, txNum, "", nil)
		if rootBytesErr != nil {
			if err != nil {
				err = fmt.Errorf("ComputeCommitment: %w: %w", rootBytesErr, err)
			} else {
				err = fmt.Errorf("ComputeCommitment: %w", rootBytesErr)
			}
			return
		}
		root = common.BytesToHash(rootBytes)
	}()

	// Read through sd.AsStateGetter so execution sees never-Flushed pre-state held in sd.mem.
	r := rpchelper.NewLatestStateReader(sd.AsStateGetter(tx, execctxapi.StateGetterOptions{}))
	w := rpchelper.NewLatestStateWriter(tx, sd, (*freezeblocks.BlockReader)(nil), writeBlockNr)
	statedb = state.New(r)

	var baseFee *uint256.Int
	if config.IsLondon(0) {
		baseFee = t.Json.Env.BaseFee
		if baseFee == nil {
			// Retesteth uses `0x10` for genesis baseFee. Therefore, it defaults to
			// parent - 2 : 0xa as the basefee for 'this' context.
			baseFee = uint256.NewInt(0x0a)
		}
	}
	post := t.Json.Post[subtest.Fork][subtest.Index]

	blockContext := protocol.NewEVMBlockContext(header, protocol.GetHashFn(header, nil), nil, accounts.InternAddress(t.Json.Env.Coinbase), config)
	blockContext.GetHash = vmTestBlockHash
	if baseFee != nil {
		blockContext.BaseFee.Set(baseFee)
	}
	if t.Json.Env.Difficulty != nil {
		blockContext.Difficulty.Set(t.Json.Env.Difficulty)
	}
	if config.IsLondon(0) && t.Json.Env.Random != nil {
		rnd := common.Hash(t.Json.Env.Random.Bytes32())
		blockContext.PrevRanDao = &rnd
		blockContext.Difficulty.Clear()
	}
	if config.IsCancun(header.Time) && t.Json.Env.ExcessBlobGas != nil {
		blockContext.BlobBaseFee, err = misc.GetBlobGasPrice(config, *t.Json.Env.ExcessBlobGas, header.Time)
		if err != nil {
			return nil, common.Hash{}, 0, err
		}
	}
	chainRules := blockContext.Rules(config)

	// EEST fixtures carry the signed RLP-encoded tx in `post.txbytes`; running
	// it through the production AsMessage path means we test real validation
	// (tx-type-vs-fork from each AsMessage, plus EIP-4844 blob structural rules
	// in BlobTx.AsMessage). Decode/AsMessage failures and ApplyMessage failures
	// all bubble up as the function's err so the test framework can match them
	// against the fixture's ExpectException.
	//
	// Older in-tree corner-case fixtures only carry the JSON `transaction`
	// block; for those we build the Message via toMessage (no validation).
	var msg protocol.Message
	if len(post.Tx) > 0 {
		signer := types.LatestSignerForChainID(config.ChainID)
		signer.SetMalleable(true) // allow Frontier/Homestead malleable signatures
		decodedTx, err := types.DecodeTransaction(post.Tx)
		if err != nil {
			return statedb, root, 0, err
		}
		msg, err = decodedTx.AsMessage(*signer, baseFee, chainRules)
		if err != nil {
			return statedb, root, 0, err
		}
	} else {
		msg, err = toMessage(t.Json.Tx, post, baseFee)
		if err != nil {
			return statedb, root, 0, err
		}
	}

	// Prepare the EVM.
	txContext := protocol.NewEVMTxContext(msg)
	evm := vm.NewEVM(blockContext, txContext, statedb, config, vmconfig)
	if vmconfig.Tracer != nil && vmconfig.Tracer.OnTxStart != nil {
		vmconfig.Tracer.OnTxStart(evm.GetVMContext(), nil, accounts.ZeroAddress)
	}

	// Execute the message.
	snapshot := statedb.PushSnapshot()
	gaspool := new(protocol.GasPool)
	gaspool.AddGas(header.GasLimit).AddBlobGas(config.GetMaxBlobGasPerBlock(header.Time))
	res, err := protocol.ApplyMessage(evm, msg, gaspool, true /* refunds */, false /* gasBailout */, nil /* engine */)
	if res != nil {
		gasUsed = res.ReceiptGasUsed
	}
	if err != nil {
		statedb.RevertToSnapshot(snapshot, err)
	}
	statedb.PopSnapshot(snapshot)
	if vmconfig.Tracer.HasTxEndHook() {
		var txnGasUsage mdgas.TxnGasUsage
		if res != nil {
			txnGasUsage = res.TxnGasUsage
		}
		vmconfig.Tracer.EmitTxEnd(&types.Receipt{GasUsed: gasUsed}, txnGasUsage, err)
	}
	if err != nil {
		return statedb, root, gasUsed, err
	}

	// Add 0-value mining reward. This only makes a difference in the cases
	// where the coinbase self-destructed or the tx didn't pay any fees; in
	// those cases the coinbase isn't otherwise created and needs to be
	// touched. Matches go-ethereum's state-test runner.
	if err := statedb.AddBalance(accounts.InternAddress(t.Json.Env.Coinbase), *uint256.NewInt(0), tracing.BalanceChangeUnspecified); err != nil {
		return statedb, root, gasUsed, err
	}

	writes, err := statedb.FinalizedWrites(evm.ChainRules())
	if err != nil {
		return nil, root, gasUsed, err
	}
	statedb.FlushWritesToVersionMap(writes)
	if err := statedb.WriteFlushedTo(writes, w); err != nil {
		return nil, root, gasUsed, err
	}
	// Cross the production per-transaction boundary so the tx's logs fold into the
	// block aggregate that LogsRlpHash/Logs read; without it a runner-built state
	// reports an empty logs hash despite emitted logs.
	statedb.EndTransaction()

	return statedb, root, gasUsed, nil
}

// Loads pre-state and flushes it to db + branch cache; for callers needing pre-state to outlive the call.
func MakePreState(rules *chain.Rules, db kv.TemporalRoDB, tx kv.TemporalRwTx, alloc types.GenesisAlloc, blockNr uint64) (*state.TransactionState, error) {
	sd, err := execctx.NewSharedDomains(context.Background(), tx, log.New())
	if err != nil {
		return nil, err
	}
	defer sd.Close()
	sd.EnableParaTrieDB(db)
	statedb, err := MakePreStateInto(rules, sd, tx, alloc, blockNr)
	if err != nil {
		return nil, err
	}
	if err := sd.Flush(context.Background(), tx); err != nil {
		statedb.Close()
		return nil, err
	}
	return statedb, nil
}

// Loads pre-state into the caller-owned sd; closing sd without Flush discards it (keeps test state out of the branch cache).
func MakePreStateInto(rules *chain.Rules, sd *execctx.SharedDomains, tx kv.TemporalRwTx, alloc types.GenesisAlloc, blockNr uint64) (*state.TransactionState, error) {
	// Read through sd.AsStateGetter so SetCode/SetBalance see prior pre-state held in sd.mem.
	r := rpchelper.NewLatestStateReader(sd.AsStateGetter(tx, execctxapi.StateGetterOptions{}))
	statedb := state.New(r).WithTxContext(blockNr, 0)
	defer statedb.Close()
	for addr, a := range alloc {
		address := accounts.InternAddress(addr)
		if len(a.Code) > 0 || len(a.Storage) > 0 {
			if err := statedb.CreateAccount(address, true); err != nil {
				return nil, err
			}
		}
		if err := statedb.SetCode(address, a.Code, tracing.CodeChangeGenesis); err != nil {
			return nil, err
		}
		if err := statedb.SetNonce(address, a.Nonce, tracing.NonceChangeGenesis); err != nil {
			return nil, err
		}
		var balance uint256.Int
		if a.Balance != nil {
			_ = balance.SetFromBig(a.Balance)
		}
		if err := statedb.SetBalance(address, balance, tracing.BalanceIncreaseGenesisBalance); err != nil {
			return nil, err
		}
		for k, v := range a.Storage {
			key := accounts.InternKey(k)
			val := uint256.NewInt(0).SetBytes(v[:])
			if err := statedb.SetState(address, key, *val); err != nil {
				return nil, err
			}
		}
	}

	latestTxNum, latestBlockNum, err := sd.SeekCommitment(context.Background(), tx)
	if err != nil {
		return nil, err
	}

	w := rpchelper.NewLatestStateWriter(tx, sd, (*freezeblocks.BlockReader)(nil), blockNr-1)
	writes, err := statedb.FinalizedWrites(rules)
	if err != nil {
		return nil, err
	}
	statedb.FlushWritesToVersionMap(writes)
	if err := statedb.WriteFlushedTo(writes, w); err != nil {
		return nil, err
	}

	if _, err := sd.ComputeCommitment(context.Background(), tx, true, latestBlockNum, latestTxNum, "pre-state-commitment", nil); err != nil {
		return nil, err
	}
	// The pre-state is in sd now: the caller's run reads it through r on a state of its own.
	run := state.New(r).WithTxContext(blockNr, 0)
	return run, nil
}

func (t *StateTest) genesis(config *chain.Config) *types.Genesis {
	return &types.Genesis{
		Config:     config,
		Coinbase:   t.Json.Env.Coinbase,
		Difficulty: t.Json.Env.Difficulty,
		GasLimit:   t.Json.Env.GasLimit,
		Number:     t.Json.Env.Number,
		Timestamp:  t.Json.Env.Timestamp,
		Alloc:      t.Json.Pre,
		SlotNumber: t.Json.Env.SlotNumber,
	}
}

func vmTestBlockHash(n uint64) (common.Hash, error) {
	return crypto.Keccak256Hash([]byte(new(big.Int).SetUint64(n).String())), nil
}

// toMessage builds a protocol.Message directly from the JSON fixture's
// `transaction` block. It is only used for the in-tree corner-case fixtures
// that don't carry signed `txbytes` — EEST fixtures go through
// types.DecodeTransaction + AsMessage instead, which exercises the production
// validation path. toMessage itself does no fork-vs-tx-type validation;
// fixtures that depend on this fallback aren't testing that.
func toMessage(tx stTransaction, ps stPostState, baseFee *uint256.Int) (protocol.Message, error) {
	// Derive sender from private key if present.
	var from accounts.Address
	if len(tx.PrivateKey) > 0 {
		key, err := crypto.ToECDSA(tx.PrivateKey)
		if err != nil {
			return nil, fmt.Errorf("invalid private key: %w", err)
		}
		from = accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey))
	}

	// Parse recipient if present.
	var to accounts.Address
	if tx.To != "" {
		var txto common.Address
		if err := txto.UnmarshalText([]byte(tx.To)); err != nil {
			return nil, fmt.Errorf("invalid to address: %w", err)
		}
		to = accounts.InternAddress(txto)
	}

	// Get values specific to this post state.
	if ps.Indexes.Data > len(tx.Data) {
		return nil, fmt.Errorf("txn data index %d out of bounds", ps.Indexes.Data)
	}
	if ps.Indexes.Value > len(tx.Value) {
		return nil, fmt.Errorf("txn value index %d out of bounds", ps.Indexes.Value)
	}
	if ps.Indexes.Gas > len(tx.GasLimit) {
		return nil, fmt.Errorf("txn gas limit index %d out of bounds", ps.Indexes.Gas)
	}
	dataHex := tx.Data[ps.Indexes.Data]
	valueHex := tx.Value[ps.Indexes.Value]
	gasLimit := tx.GasLimit[ps.Indexes.Gas]

	value := new(uint256.Int)
	if valueHex != "0x" {
		va, ok := math.ParseBig256(valueHex)
		if !ok {
			return nil, fmt.Errorf("invalid txn value %q", valueHex)
		}
		v, overflow := uint256.FromBig(va)
		if overflow {
			return nil, fmt.Errorf("invalid txn value (overflowed) %q", valueHex)
		}
		value = v
	}
	data, err := hex.DecodeString(strings.TrimPrefix(dataHex, "0x"))
	if err != nil {
		return nil, fmt.Errorf("invalid txn data %q", dataHex)
	}
	var accessList types.AccessList
	if len(tx.AccessLists) > ps.Indexes.Data && tx.AccessLists[ps.Indexes.Data] != nil {
		accessList = *tx.AccessLists[ps.Indexes.Data]
	}

	var feeCap, tipCap big.Int

	// If baseFee provided, set gasPrice to effectiveGasPrice.
	gasPrice := tx.GasPrice
	if baseFee != nil {
		if tx.MaxFeePerGas == nil {
			tx.MaxFeePerGas = gasPrice
		}
		if tx.MaxFeePerGas == nil {
			tx.MaxFeePerGas = math.NewHexOrDecimal256(0)
		}
		if tx.MaxPriorityFeePerGas == nil {
			tx.MaxPriorityFeePerGas = tx.MaxFeePerGas
		}
		tipCap = big.Int(*tx.MaxPriorityFeePerGas)
		feeCap = big.Int(*tx.MaxFeePerGas)
		gp := math.BigMin(new(big.Int).Add(&tipCap, baseFee.ToBig()), &feeCap)
		gasPrice = math.NewHexOrDecimal256(gp.Int64())
	}
	if gasPrice == nil {
		return nil, errors.New("no gas price provided")
	}
	if baseFee == nil {
		feeCap = big.Int(*gasPrice)
		tipCap = big.Int(*gasPrice)
	}
	nonce := (*big.Int)(&tx.Nonce)
	if !nonce.IsUint64() {
		return nil, fmt.Errorf("invalid txn nonce (overflowed) %q", nonce)
	}
	gpi := big.Int(*gasPrice)
	gasPriceInt := uint256.NewInt(gpi.Uint64())

	var blobFeeCap *big.Int
	if tx.BlobGasFeeCap != nil {
		blobFeeCap = (*big.Int)(tx.BlobGasFeeCap)
	}

	msg := types.NewMessage(
		from,
		to,
		nonce.Uint64(),
		value,
		uint64(gasLimit),
		gasPriceInt,
		uint256.MustFromBig(&feeCap),
		uint256.MustFromBig(&tipCap),
		data,
		accessList,
		true,  /* checkNonce */
		true,  /* checkTransaction */
		true,  /* checkGas */
		false, /* isFree */
		uint256.MustFromBig(blobFeeCap),
	)

	// Add authorizations when authorizationList was present in JSON.
	// An empty list [] still marks the tx as type-4 SetCode, affecting intrinsic gas.
	if tx.IsSetCodeTx {
		authorizations := make([]types.Authorization, len(tx.Authorizations))
		for i, auth := range tx.Authorizations {
			authorizations[i], err = auth.ToAuthorization()
			if err != nil {
				return nil, err
			}
		}
		msg.SetAuthorizations(authorizations)
	}

	// Add blob versioned hashes if present.
	if len(tx.BlobVersionedHashes) > 0 {
		msg.SetBlobVersionedHashes(tx.BlobVersionedHashes)
	}

	return msg, nil
}
