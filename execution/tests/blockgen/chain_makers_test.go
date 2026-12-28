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

package blockgen_test

import (
	"encoding/json"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/tests/testforks"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/p2p/protocols/eth"
)

func TestGenerateChain(t *testing.T) {
	t.Parallel()
	var (
		key1, _ = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		key2, _ = crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
		key3, _ = crypto.HexToECDSA("49a7b37aa6f6645917e7b807e9d1c00d4fa71f18343b0d4122a4d2df64dd6fee")
		addr1   = crypto.PubkeyToAddress(key1.PublicKey)
		addr2   = crypto.PubkeyToAddress(key2.PublicKey)
		addr3   = crypto.PubkeyToAddress(key3.PublicKey)
	)

	h := log.Root().GetHandler()
	defer func() {
		log.Root().SetHandler(h)
	}()
	log.Root().SetHandler(log.DiscardHandler())

	// Ensure that key1 has some funds in the genesis block.
	gspec := &types.Genesis{
		Config:     &chain.Config{HomesteadBlock: new(uint64), ChainID: uint256.NewInt(1)},
		Difficulty: uint256.NewInt(0),
		Alloc:      types.GenesisAlloc{addr1: {Balance: big.NewInt(1000000)}},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key1))

	// This call generates a chain of 5 blocks. The function runs for
	// each block and adds different features to gen based on the
	// block index.
	signer := types.LatestSignerForChainID(nil)
	chain, err := m.GenerateChain(5, func(i int, gen *blockgen.BlockGen) {
		switch i {
		case 0:
			// In block 1, addr1 sends addr2 some ether.
			tx, _ := types.SignTx(types.NewTransaction(gen.TxNonce(addr1), addr2, uint256.NewInt(10000), params.TxGas, nil, nil), *signer, key1)
			gen.AddTx(tx)
		case 1:
			// In block 2, addr1 sends some more ether to addr2.
			// addr2 passes it on to addr3.
			tx1, _ := types.SignTx(types.NewTransaction(gen.TxNonce(addr1), addr2, uint256.NewInt(1000), params.TxGas, nil, nil), *signer, key1)
			tx2, _ := types.SignTx(types.NewTransaction(gen.TxNonce(addr2), addr3, uint256.NewInt(1000), params.TxGas, nil, nil), *signer, key2)
			gen.AddTx(tx1)
			gen.AddTx(tx2)
		case 2:
			// Block 3 is empty but was mined by addr3.
			gen.SetCoinbase(addr3)
			gen.SetExtra([]byte("yeehaw"))
		case 3:
			// Block 4 includes blocks 2 and 3 as uncle headers (with modified extra data).
			b2 := gen.PrevBlock(1).Header()
			b2.Extra = []byte("foo")
			gen.AddUncle(b2)
			b3 := gen.PrevBlock(2).Header()
			b3.Extra = []byte("foo")
			gen.AddUncle(b3)
		}
	})
	if err != nil {
		t.Errorf("generate chain: %v\n", err)
	}

	// Import the chain. This runs all block validation rules.
	if err := m.InsertChain(chain); err != nil {
		t.Errorf("insert error%v\n", err)
	}

	tx, err := m.DB.BeginTemporalRw(m.Ctx)
	if err != nil {
		t.Errorf("beginro error%v\n", err)
	}
	defer tx.Rollback()

	st := state.New(m.NewStateReader(tx))
	defer st.Close()

	if m.Current(tx).NumberU64() != 5 {
		t.Errorf("wrong block number: %d", m.Current(tx).Number())
	}
	balance, err := st.GetBalance(accounts.InternAddress(addr1))
	if err != nil {
		t.Error(err)
	}
	if !uint256.NewInt(989000).Eq(&balance) {
		t.Errorf("wrong balance of addr1: %s", &balance)
	}
	balance, err = st.GetBalance(accounts.InternAddress(addr2))
	if err != nil {
		t.Error(err)
	}
	if !uint256.NewInt(10000).Eq(&balance) {
		t.Errorf("wrong balance of addr2: %s", &balance)
	}
	balance, err = st.GetBalance(accounts.InternAddress(addr3))
	if err != nil {
		t.Error(err)
	}
	if balance.String() != "19687500000000001000" { //nolint
		t.Errorf("wrong balance of addr3: %s", &balance)
	}

	// Test of receipts
	hashPacket := make([]common.Hash, 0, len(chain.Blocks))
	for _, block := range chain.Blocks {
		hashPacket = append(hashPacket, block.Hash())
	}

	var receipts eth.ReceiptsRLPPacket
	for requestID := uint64(1); len(receipts) < len(hashPacket); requestID++ {
		pendingHashes := hashPacket[len(receipts):]
		b, err := rlp.EncodeToBytes(&eth.GetReceiptsPacket66{
			RequestId:         requestID,
			GetReceiptsPacket: pendingHashes,
		})
		if err != nil {
			t.Fatal(err)
		}

		m.ReceiveWg.Add(1)
		for _, err = range m.Send(&sentryproto.InboundMessage{Id: sentryproto.MessageId_GET_RECEIPTS_66, Data: b, PeerId: m.PeerId}) {
			if err != nil {
				t.Fatal(err)
			}
		}

		m.ReceiveWg.Wait()

		msg, err := m.SentMessage(int(requestID - 1))
		if err != nil {
			t.Fatal(err)
		}
		if msg.Id != sentryproto.MessageId_RECEIPTS_66 {
			t.Fatalf("receipt id %d does not match the expected id %d", msg.Id, sentryproto.MessageId_RECEIPTS_66)
		}

		var resp eth.ReceiptsRLPPacket66
		if err = rlp.DecodeBytes(msg.GetData(), &resp); err != nil {
			t.Fatalf("failed to decode receipts response: %v", err)
		}
		if resp.RequestId != requestID {
			t.Fatalf("wrong request id: got %d, want %d", resp.RequestId, requestID)
		}
		if received := len(resp.ReceiptsRLPPacket); received == 0 || received > len(pendingHashes) {
			t.Fatalf("expected 1 to %d receipt entries, got %d", len(pendingHashes), received)
		}
		receipts = append(receipts, resp.ReceiptsRLPPacket...)
	}

	// Decode the response and verify receipt counts per block (structure test).
	// Block 1 has 1 tx, block 2 has 2 txs, blocks 3-5 have no txs with receipts.
	var block1Receipts, block2Receipts types.Receipts
	if err = rlp.DecodeBytes(receipts[0], &block1Receipts); err != nil {
		t.Fatalf("failed to decode block 1 receipts: %v", err)
	}
	if err = rlp.DecodeBytes(receipts[1], &block2Receipts); err != nil {
		t.Fatalf("failed to decode block 2 receipts: %v", err)
	}
	if len(block1Receipts) != 1 {
		t.Errorf("block 1: expected 1 receipt, got %d", len(block1Receipts))
	}
	if len(block2Receipts) != 2 {
		t.Errorf("block 2: expected 2 receipts, got %d", len(block2Receipts))
	}
	if len(block1Receipts) > 0 && block1Receipts[0].CumulativeGasUsed != 21000 {
		t.Errorf("block 1 receipt cumulative gas: got %d, want 21000", block1Receipts[0].CumulativeGasUsed)
	}
	if len(block2Receipts) > 1 && block2Receipts[1].CumulativeGasUsed != 42000 {
		t.Errorf("block 2 receipt 2 cumulative gas: got %d, want 42000", block2Receipts[1].CumulativeGasUsed)
	}
}

func TestGenerateChainAttachesBlockAccessList(t *testing.T) {
	t.Parallel()
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: chain.AllProtocolChanges}))

	chainPack, err := m.GenerateChain(1, nil)
	if err != nil {
		t.Fatal(err)
	}

	block := chainPack.TopBlock
	bal := block.BlockAccessList()
	if bal == nil {
		t.Fatal("generated block does not carry its block access list")
	}
	if got, want := bal.Hash(), block.BlockAccessListHash(); want == nil || got != *want {
		t.Fatalf("block access list hash mismatch: got %s, want %v", got, want)
	}
}

func TestBogotaPQRegistrationAddressOverrides(t *testing.T) {
	genesis := chainspec.DeveloperGenesisBlock()
	genesis.Config.AmsterdamTime = common.NewUint64(0)
	genesis.Config.BogotaTime = common.NewUint64(10)
	validatorAddr, builderAddr := common.Address{0xa1}, common.Address{0xb1}
	genesis.Config.ValidatorPQRegistrationContract = &validatorAddr
	genesis.Config.BuilderPQRegistrationContract = &builderAddr

	// The head and record data default to zero, so a tail of one gives each queue one all-zero registration.
	queueTailSlot := common.HexToHash("0x03")
	queuedAccount := func(code []byte) types.GenesisAccount {
		return types.GenesisAccount{
			Balance: new(big.Int),
			Nonce:   1,
			Code:    code,
			Storage: map[common.Hash]common.Hash{queueTailSlot: common.HexToHash("0x01")},
		}
	}
	genesis.Alloc[validatorAddr] = queuedAccount(misc.ValidatorPQRegistrationRequestCode)
	genesis.Alloc[builderAddr] = queuedAccount(misc.BuilderPQRegistrationRequestCode)

	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis))
	blocks, err := m.GenerateChain(1, nil)
	require.NoError(t, err)
	// Each record contains the sender address, BLS public key, PQ data and, for validators, the sweep threshold.
	want := types.FlatRequests{
		{Type: types.ValidatorPQRegistrationRequestType, RequestData: make([]byte, 20+48+80+2)},
		{Type: types.BuilderPQRegistrationRequestType, RequestData: make([]byte, 20+48+40)},
	}
	require.Equal(t, want.Hash(), blocks.TopBlock.RequestsHash())
}

func TestBogotaPQRegistrationPredeployFailures(t *testing.T) {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(10)
	for _, contract := range []struct {
		name string
		addr common.Address
	}{
		{"validator", params.ValidatorPQRegistrationAddress.Value()},
		{"builder", params.BuilderPQRegistrationAddress.Value()},
	} {
		for _, tc := range []struct {
			name    string
			code    []byte
			wantErr string
		}{
			{"no code", nil, "Empty Code"},
			{"revert", []byte{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.REVERT)}, vm.ErrExecutionReverted.Error()},
		} {
			t.Run(contract.name+"/"+tc.name, func(t *testing.T) {
				m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
					Config: cfg,
					Alloc: types.GenesisAlloc{
						contract.addr: {Balance: new(big.Int), Nonce: 1, Code: tc.code},
					},
				}))
				_, err := m.GenerateChain(1, nil)
				require.ErrorContains(t, err, tc.wantErr)
				require.ErrorContains(t, err, common.Bytes2Hex(contract.addr[:]))
			})
		}
	}
}

func TestBogotaIgnoresLegacyZeroNonceStorageAccounts(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = common.NewUint64(20)
	require.NoError(t, json.Unmarshal([]byte(`{"zeroNonceStorageAccounts":["0x0000000000000000000000000000000000008253"]}`), config))
	target := common.HexToAddress("0x8253")
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: config,
		Alloc: types.GenesisAlloc{
			target: {Balance: big.NewInt(100), Storage: map[common.Hash]common.Hash{{}: common.HexToHash("0x42")}},
		},
	}))
	blocks, err := m.GenerateChain(3, nil)
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(blocks))

	activationBlock := blocks.Blocks[1]
	require.EqualValues(t, 20, activationBlock.Time())
	for _, change := range activationBlock.BlockAccessList() {
		require.NotEqual(t, target, change.Address, "activation must not access the listed account")
	}

	tx, err := m.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	ts := state.New(m.NewStateReader(tx))
	defer ts.Close()
	address := accounts.InternAddress(target)
	nonce, err := ts.GetNonce(address)
	require.NoError(t, err)
	require.Zero(t, nonce)
	slot, err := ts.GetState(address, accounts.ZeroKey)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(0x42), slot)
}

func TestGenerateChainWithdrawalsAtShanghai(t *testing.T) {
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
		Config:    testforks.Forks["ParisToShanghaiAtTime15k"].Copy(),
		Timestamp: 14_985,
	}))
	blocks, err := m.GenerateChainWithTimeOffsets(m.Genesis, []int64{0, -5}, nil)
	require.NoError(t, err)
	require.Nil(t, blocks.Blocks[0].WithdrawalsHash())
	require.NotNil(t, blocks.Blocks[1].WithdrawalsHash())
	require.NoError(t, m.InsertChain(blocks))
}

func TestGenerateChainSystemCallBlockHash(t *testing.T) {
	code := []byte{byte(vm.PUSH1), 2, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.PUSH0), byte(vm.SSTORE), byte(vm.STOP)}
	genesis := &types.Genesis{Config: chain.TestChainOsakaConfig, GasLimit: 60_000_000, Alloc: types.GenesisAlloc{
		params.BeaconRootsAddress.Value(): {Code: code, Nonce: 1, Balance: new(big.Int)},
	}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis))
	pack, err := m.GenerateChain(3, nil)
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	ts := state.New(m.NewStateReader(tx))
	defer ts.Close()
	got, err := ts.GetState(params.BeaconRootsAddress, accounts.ZeroKey)
	require.NoError(t, err)
	want := pack.Blocks[0].Hash().U256()
	require.Equal(t, want, got)
}

func TestGenerateChainSystemCallOlderBlockHash(t *testing.T) {
	code := []byte{byte(vm.PUSH1), 3, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.PUSH0), byte(vm.SSTORE), byte(vm.STOP)}
	genesis := &types.Genesis{Config: chain.TestChainOsakaConfig, GasLimit: 60_000_000, Alloc: types.GenesisAlloc{
		params.BeaconRootsAddress.Value(): {Code: code, Nonce: 1, Balance: new(big.Int)},
	}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis))
	pack, err := m.GenerateChain(4, nil)
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	ts := state.New(m.NewStateReader(tx))
	defer ts.Close()
	got, err := ts.GetState(params.BeaconRootsAddress, accounts.ZeroKey)
	require.NoError(t, err)
	want := pack.Blocks[0].Hash().U256()
	require.Equal(t, want, got)
}

type hashRecordingWriter struct {
	*state.NoopWriter
	got uint256.Int
}

func (w *hashRecordingWriter) WriteAccountStorage(addr accounts.Address, incarnation uint64, key accounts.StorageKey, original, value uint256.Int) error {
	if addr == params.BeaconRootsAddress && key == accounts.ZeroKey {
		w.got = value
	}
	return nil
}

func TestExecuteBlockEphemerallySystemCallBlockHash(t *testing.T) {
	code := []byte{byte(vm.PUSH1), 2, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.PUSH0), byte(vm.SSTORE), byte(vm.STOP)}
	genesis := &types.Genesis{Config: chain.TestChainOsakaConfig, GasLimit: 60_000_000, Alloc: types.GenesisAlloc{
		params.BeaconRootsAddress.Value(): {Code: code, Nonce: 1, Balance: new(big.Int)},
	}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis))
	pack, err := m.GenerateChain(1, nil)
	require.NoError(t, err)
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	want := pack.Blocks[0].Hash()
	header := &types.Header{Number: *uint256.NewInt(3), GasLimit: 60_000_000, ParentBeaconBlockRoot: new(common.Hash)}
	block := types.NewBlock(header, nil, nil, nil, nil, nil)
	writer := &hashRecordingWriter{NoopWriter: state.NewNoopWriter()}
	_, err = protocol.ExecuteBlockEphemerally(chain.TestChainOsakaConfig, &vm.Config{StatelessExec: true}, func(n uint64) (common.Hash, error) {
		require.Equal(t, uint64(1), n)
		return want, nil
	}, merge.New(ethash.NewFaker()), block, m.NewStateReader(tx), writer, nil, nil, log.New())
	require.NoError(t, err)
	require.Equal(t, want.U256(), writer.got)
}
