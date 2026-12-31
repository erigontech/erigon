package jsonrpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"sync"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/rawdb"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/commitment/trie"
	commitmentv3 "github.com/erigontech/erigon/execution/commitment/v3"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
)

type recordingReadSource uint8

const (
	recordingReadPreState recordingReadSource = 1 << iota
	recordingReadOverlay
)

// RecordingState combines a StateReader and StateWriter with an in-memory overlay.
// Reads check the overlay first (accounting for deletes and modifications), then
// fall back to the inner reader. Writes go to the overlay. All accesses and
// modifications are recorded for witness generation.
type RecordingState struct {
	inner  state.StateReader
	trace  bool
	prefix string

	// Read tracking (all accessed keys, including reads that hit the overlay)
	AccessedAccounts   map[common.Address]struct{}
	AccessedStorage    map[common.Address]map[common.Hash]struct{}
	AccessedCode       map[common.Address][]byte // all code seen during execution
	PreStateCode       map[common.Address][]byte // code read from the inner reader (pre-block state only)
	accountReadSources map[common.Address]recordingReadSource
	storageReadSources map[common.Address]map[common.Hash]recordingReadSource
	pbtCodeReads       map[string][]byte
	emptyCodeAccessed  bool // an empty-code account had its code loaded (legacy emits one empty bytecode)
	// createdCodeHashes holds code hashes written in-block; a pre-state read of a hash
	// already created in-block is redundant in the witness (the verifier replays the create).
	createdCodeHashes map[common.Hash]struct{}
	// codeHashes is keyed by the code itself: one code is recorded under several maps and addresses.
	codeHashes map[string]common.Hash

	// HashedCodes map[common.Hash][]byte // set of code hashes seen during execution, used to avoid duplicate code entries in result.Codes

	// In-memory state overlay (writes)
	accountOverlay map[common.Address]*accounts.Account // non-nil = updated, entry present with nil value=deleted
	storageOverlay map[common.Address]map[common.Hash]uint256.Int
	codeOverlay    map[common.Address][]byte

	// Write tracking
	ModifiedAccounts      map[common.Address]struct{}
	ReallyChangedAccounts map[common.Address]struct{} // subset of ModifiedAccounts where actual state (nonce/balance/code) changed
	ModifiedStorage       map[common.Address]map[common.Hash]struct{}
	ModifiedCode          map[common.Address][]byte
	DeletedAccounts       map[common.Address]struct{}
	CreatedContracts      map[common.Address]struct{}
	DeletedInBlock        map[common.Address]struct{}
	originalAccounts      map[common.Address]*accounts.Account
	originalStorage       map[common.Address]map[common.Hash]uint256.Int

	// for debugging: addresses to trace operations on
	accountsToTrace map[common.Address]struct{}

	systemAddrAccessed bool
}

// NewRecordingState creates a new RecordingState wrapping the given inner reader.
func NewRecordingState(inner state.StateReader) *RecordingState {
	return &RecordingState{
		inner:                 inner,
		AccessedAccounts:      make(map[common.Address]struct{}),
		AccessedStorage:       make(map[common.Address]map[common.Hash]struct{}),
		AccessedCode:          make(map[common.Address][]byte),
		PreStateCode:          make(map[common.Address][]byte),
		accountReadSources:    make(map[common.Address]recordingReadSource),
		storageReadSources:    make(map[common.Address]map[common.Hash]recordingReadSource),
		createdCodeHashes:     make(map[common.Hash]struct{}),
		codeHashes:            make(map[string]common.Hash),
		accountOverlay:        make(map[common.Address]*accounts.Account),
		storageOverlay:        make(map[common.Address]map[common.Hash]uint256.Int),
		codeOverlay:           make(map[common.Address][]byte),
		ModifiedAccounts:      make(map[common.Address]struct{}),
		ReallyChangedAccounts: make(map[common.Address]struct{}),
		ModifiedStorage:       make(map[common.Address]map[common.Hash]struct{}),
		ModifiedCode:          make(map[common.Address][]byte),
		DeletedAccounts:       make(map[common.Address]struct{}),
		CreatedContracts:      make(map[common.Address]struct{}),
		DeletedInBlock:        make(map[common.Address]struct{}),
		originalAccounts:      make(map[common.Address]*accounts.Account),
		originalStorage:       make(map[common.Address]map[common.Hash]uint256.Int),
	}
}

func (s *RecordingState) MarkSystemAddrAccessed() { s.systemAddrAccessed = true }

func (s *RecordingState) SetAccountsToTrace(addrs []common.Address) {
	if len(addrs) == 0 {
		return
	}
	s.trace = true
	s.accountsToTrace = make(map[common.Address]struct{}, len(addrs))
	for _, a := range addrs {
		s.accountsToTrace[a] = struct{}{}
	}
}

func (s *RecordingState) tracing(addr common.Address) bool {
	if !s.trace {
		return false
	}
	_, ok := s.accountsToTrace[addr]
	return ok
}

func (s *RecordingState) recordAccountRead(addr common.Address, source recordingReadSource) {
	s.accountReadSources[addr] |= source
}

func (s *RecordingState) recordStorageRead(addr common.Address, key common.Hash, source recordingReadSource) {
	if s.storageReadSources[addr] == nil {
		s.storageReadSources[addr] = make(map[common.Hash]recordingReadSource)
	}
	s.storageReadSources[addr][key] |= source
}

func (s *RecordingState) recordPBTCode(code []byte) {
	if s.pbtCodeReads == nil || len(code) == 0 {
		return
	}
	if _, seen := s.pbtCodeReads[string(code)]; !seen {
		s.pbtCodeReads[string(code)] = bytes.Clone(code)
	}
}

// --- StateReader implementation ---

func (s *RecordingState) ReadAccountData(address accounts.Address) (*accounts.Account, error) {
	addr := address.Value()
	s.AccessedAccounts[addr] = struct{}{}
	// Check overlay: deleted accounts return nil
	if _, deleted := s.DeletedAccounts[addr]; deleted {
		s.recordAccountRead(addr, recordingReadOverlay)
		if s.tracing(addr) {
			fmt.Printf("[TRACE] ReadAccountData %s -> deleted\n", addr.Hex())
		}
		return nil, nil
	}
	if acc, ok := s.accountOverlay[addr]; ok {
		s.recordAccountRead(addr, recordingReadOverlay)
		if s.tracing(addr) {
			fmt.Printf("[TRACE] ReadAccountData %s -> overlay nonce=%d balance=%d codeHash=%x\n", addr.Hex(), acc.Nonce, &acc.Balance, acc.CodeHash)
		}
		return acc, nil
	}
	s.recordAccountRead(addr, recordingReadPreState)
	acc, err := s.inner.ReadAccountData(address)
	if acc != nil && acc.IsEmptyCodeHash() {
		// Pre-state load of an empty-code account materializes the empty
		// bytecode (legacy's single empty entry); overlay reads are post-state.
		s.emptyCodeAccessed = true
	}
	if s.tracing(addr) {
		if acc != nil {
			fmt.Printf("[TRACE] ReadAccountData %s -> inner nonce=%d balance=%d codeHash=%x\n", addr.Hex(), acc.Nonce, &acc.Balance, acc.CodeHash)
		} else {
			fmt.Printf("[TRACE] ReadAccountData %s -> inner nil (err=%v)\n", addr.Hex(), err)
		}
	}
	return acc, err
}

func (s *RecordingState) ReadAccountByPlainAddr(address common.Address) (*accounts.Account, error) {
	return s.ReadAccountData(accounts.InternAddress(address))
}

func (s *RecordingState) HasAccount(address common.Address) (bool, error) {
	acc, err := s.ReadAccountByPlainAddr(address)
	return acc != nil, err
}

func (s *RecordingState) ReadAccountDataForDebug(address accounts.Address) (*accounts.Account, error) {
	addr := address.Value()
	s.AccessedAccounts[addr] = struct{}{}
	if _, deleted := s.DeletedAccounts[addr]; deleted {
		s.recordAccountRead(addr, recordingReadOverlay)
		if s.tracing(addr) {
			fmt.Printf("[TRACE] ReadAccountDataForDebug %s -> deleted\n", addr.Hex())
		}
		return nil, nil
	}
	if acc, ok := s.accountOverlay[addr]; ok {
		s.recordAccountRead(addr, recordingReadOverlay)
		if s.tracing(addr) {
			fmt.Printf("[TRACE] ReadAccountDataForDebug %s -> overlay nonce=%d balance=%d codeHash=%x\n", addr.Hex(), acc.Nonce, &acc.Balance, acc.CodeHash)
		}
		return acc, nil
	}
	s.recordAccountRead(addr, recordingReadPreState)
	acc, err := s.inner.ReadAccountDataForDebug(address)
	if s.tracing(addr) {
		if acc != nil {
			fmt.Printf("[TRACE] ReadAccountDataForDebug %s -> inner nonce=%d balance=%d codeHash=%x\n", addr.Hex(), acc.Nonce, &acc.Balance, acc.CodeHash)
		} else {
			fmt.Printf("[TRACE] ReadAccountDataForDebug %s -> inner nil (err=%v)\n", addr.Hex(), err)
		}
	}
	return acc, err
}

func (s *RecordingState) ReadAccountStorage(address accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	addr := address.Value()
	s.AccessedAccounts[addr] = struct{}{}
	if s.AccessedStorage[addr] == nil {
		s.AccessedStorage[addr] = make(map[common.Hash]struct{})
	}
	s.AccessedStorage[addr][key.Value()] = struct{}{}
	// Deleted accounts have no storage
	if _, deleted := s.DeletedAccounts[addr]; deleted {
		s.recordStorageRead(addr, key.Value(), recordingReadOverlay)
		if s.tracing(addr) {
			fmt.Printf("[TRACE] ReadAccountStorage %s key=%s -> deleted\n", addr.Hex(), key.Value().Hex())
		}
		return uint256.Int{}, false, nil
	}
	// Check if this storage slot has been written in the overlay
	if mods, ok := s.ModifiedStorage[addr]; ok {
		if _, modified := mods[key.Value()]; modified {
			s.recordStorageRead(addr, key.Value(), recordingReadOverlay)
			val := s.storageOverlay[addr][key.Value()]
			if s.tracing(addr) {
				fmt.Printf("[TRACE] ReadAccountStorage %s key=%s -> overlay val=%d\n", addr.Hex(), key.Value().Hex(), &val)
			}
			return val, !val.IsZero(), nil
		}
	}
	s.recordStorageRead(addr, key.Value(), recordingReadPreState)
	val, ok, err := s.inner.ReadAccountStorage(address, key)
	if s.tracing(addr) {
		fmt.Printf("[TRACE] ReadAccountStorage %s key=%s -> inner val=%d ok=%v err=%v\n", addr.Hex(), key.Value().Hex(), &val, ok, err)
	}
	return val, ok, err
}

func (s *RecordingState) ReadAccountCode(address accounts.Address) ([]byte, error) {
	addr := address.Value()
	s.AccessedAccounts[addr] = struct{}{}
	if _, deleted := s.DeletedAccounts[addr]; deleted {
		if s.tracing(addr) {
			fmt.Printf("[TRACE] ReadAccountCode %s -> deleted\n", addr.Hex())
		}
		return nil, nil
	}
	if code, ok := s.codeOverlay[addr]; ok {
		s.recordPBTCode(code)
		if len(code) > 0 {
			s.AccessedCode[addr] = code
		}
		if s.tracing(addr) {
			fmt.Printf("[TRACE] ReadAccountCode %s -> overlay len=%d\n", addr.Hex(), len(code))
		}
		return code, nil
	}
	code, err := s.inner.ReadAccountCode(address)
	if err != nil {
		return nil, err
	}
	if len(code) > 0 {
		s.OnCodeAccess(address, code)
	} else {
		s.emptyCodeAccessed = true
	}
	if s.tracing(addr) {
		fmt.Printf("[TRACE] ReadAccountCode %s -> inner len=%d\n", addr.Hex(), len(code))
	}
	return code, nil
}

func (s *RecordingState) ReadAccountCodeSize(address accounts.Address) (int, error) {
	addr := address.Value()
	s.AccessedAccounts[addr] = struct{}{}
	if _, deleted := s.DeletedAccounts[addr]; deleted {
		if s.tracing(addr) {
			fmt.Printf("[TRACE] ReadAccountCodeSize %s -> deleted 0\n", addr.Hex())
		}
		return 0, nil
	}
	if code, ok := s.codeOverlay[addr]; ok {
		s.recordPBTCode(code)
		if s.tracing(addr) {
			fmt.Printf("[TRACE] ReadAccountCodeSize %s -> overlay %d\n", addr.Hex(), len(code))
		}
		return len(code), nil
	}
	_, err := s.ReadAccountCode(address) // need to read code here because witness has no way of knowing code size without reading the code first
	if err != nil {
		return 0, err
	}
	size, err := s.inner.ReadAccountCodeSize(address)
	if s.tracing(addr) {
		fmt.Printf("[TRACE] ReadAccountCodeSize %s -> inner %d (err=%v)\n", addr.Hex(), size, err)
	}
	return size, err
}

func (s *RecordingState) ReadAccountIncarnation(address accounts.Address) (uint64, error) {
	addr := address.Value()
	s.AccessedAccounts[addr] = struct{}{}
	inc, err := s.inner.ReadAccountIncarnation(address)
	if s.tracing(addr) {
		fmt.Printf("[TRACE] ReadAccountIncarnation %s -> %d (err=%v)\n", addr.Hex(), inc, err)
	}
	return inc, err
}

func (s *RecordingState) SetTrace(trace bool, tracePrefix string) {
	s.trace = trace
	s.prefix = tracePrefix
}

func (s *RecordingState) Trace() bool {
	return s.trace
}

func (s *RecordingState) TracePrefix() string {
	return s.prefix
}

// --- StateWriter implementation ---

func (s *RecordingState) UpdateAccountData(address accounts.Address, original, account *accounts.Account) error {
	addr := address.Value()
	if _, seen := s.originalAccounts[addr]; !seen {
		if original != nil {
			copyOriginal := new(accounts.Account)
			copyOriginal.Copy(original)
			s.originalAccounts[addr] = copyOriginal
		} else {
			s.originalAccounts[addr] = nil
		}
	}
	s.ModifiedAccounts[addr] = struct{}{}
	if original == nil || account.Nonce != original.Nonce || !account.Balance.Eq(&original.Balance) || account.CodeHash != original.CodeHash {
		s.ReallyChangedAccounts[addr] = struct{}{}
	}
	// Store a copy in the overlay
	acctCopy := *account
	s.accountOverlay[addr] = &acctCopy
	delete(s.DeletedAccounts, addr)
	if s.tracing(addr) {
		fmt.Printf("[TRACE] UpdateAccountData %s nonce=%d balance=%d codeHash=%x\n", addr.Hex(), account.Nonce, &account.Balance, account.CodeHash)
	}
	return nil
}

func (s *RecordingState) codeHash(code []byte) common.Hash {
	if h, ok := s.codeHashes[string(code)]; ok {
		return h
	}
	h := crypto.Keccak256Hash(code)
	s.codeHashes[string(code)] = h
	return h
}

func recordCodeWrite[T any](writes map[common.Hash]T, code accounts.Code, value T) func() {
	if code.IsEmpty() {
		return nil
	}
	hash := code.Hash.Value()
	// Reverting a duplicate write must keep the code from the first write.
	if _, exists := writes[hash]; exists {
		return nil
	}
	writes[hash] = value
	return func() { delete(writes, hash) }
}

func (s *RecordingState) OnCodeChange(code accounts.Code) func() {
	return recordCodeWrite(s.createdCodeHashes, code, struct{}{})
}

func (s *RecordingState) UpdateAccountCode(address accounts.Address, incarnation uint64, codeHash accounts.CodeHash, code []byte) error {
	addr := address.Value()
	s.ModifiedAccounts[addr] = struct{}{}
	s.codeOverlay[addr] = bytes.Clone(code)
	s.ModifiedCode[addr] = bytes.Clone(code)
	if len(code) > 0 {
		s.createdCodeHashes[codeHash.Value()] = struct{}{}
	}
	// Keep accountOverlay CodeHash in sync so ReadAccountData returns a
	// consistent CodeHash even before UpdateAccountData is called.
	if acc, ok := s.accountOverlay[addr]; ok && acc != nil {
		acc.CodeHash = codeHash
	}
	if s.tracing(addr) {
		fmt.Printf("[TRACE] UpdateAccountCode %s codeHash=%x len=%d\n", addr.Hex(), codeHash, len(code))
	}
	return nil
}

func (s *RecordingState) DeleteAccount(address accounts.Address, original *accounts.Account) error {
	addr := address.Value()
	s.ModifiedAccounts[addr] = struct{}{}
	s.DeletedAccounts[addr] = struct{}{}
	s.DeletedInBlock[addr] = struct{}{}
	delete(s.accountOverlay, addr)
	// Clear storage overlay for this account
	delete(s.storageOverlay, addr)
	delete(s.codeOverlay, addr)
	delete(s.ModifiedCode, addr)
	if s.tracing(addr) {
		fmt.Printf("[TRACE] DeleteAccount %s\n", addr.Hex())
	}
	return nil
}

func (s *RecordingState) WriteAccountStorage(address accounts.Address, incarnation uint64, key accounts.StorageKey, original, value uint256.Int) error {
	addr := address.Value()
	s.ModifiedAccounts[addr] = struct{}{}
	if s.ModifiedStorage[addr] == nil {
		s.ModifiedStorage[addr] = make(map[common.Hash]struct{})
	}
	s.ModifiedStorage[addr][key.Value()] = struct{}{}
	// Store in overlay
	if s.storageOverlay[addr] == nil {
		s.storageOverlay[addr] = make(map[common.Hash]uint256.Int)
	}
	if s.originalStorage[addr] == nil {
		s.originalStorage[addr] = make(map[common.Hash]uint256.Int)
	}
	if _, seen := s.originalStorage[addr][key.Value()]; !seen {
		s.originalStorage[addr][key.Value()] = original
	}
	s.storageOverlay[addr][key.Value()] = value
	if s.tracing(addr) {
		fmt.Printf("[TRACE] WriteAccountStorage %s key=%s val=%d\n", addr.Hex(), key.Value().Hex(), &value)
	}
	return nil
}

func (s *RecordingState) CreateContract(address accounts.Address) error {
	addr := address.Value()
	s.ModifiedAccounts[addr] = struct{}{}
	s.CreatedContracts[addr] = struct{}{}
	delete(s.DeletedAccounts, addr)
	if s.tracing(addr) {
		fmt.Printf("[TRACE] CreateContract %s\n", addr.Hex())
	}
	return nil
}

// accountExists reports whether the account exists in the post-state: present and
// non-nil in the write overlay, otherwise not deleted and present in the pre-block
// (inner) reader.
func (s *RecordingState) accountExists(addr common.Address) bool {
	if _, deleted := s.DeletedAccounts[addr]; deleted {
		return false
	}
	if acc, ok := s.accountOverlay[addr]; ok {
		return acc != nil
	}
	return s.innerExists(addr)
}

// innerExists reports parent-state (pre-block) presence by reading the inner reader
// directly, so the check does not re-mark AccessedAccounts. A read error counts as
// existence: over-inclusion is harmless, a dropped key would make the witness incomplete.
func (s *RecordingState) innerExists(addr common.Address) bool {
	acc, err := s.inner.ReadAccountData(accounts.InternAddress(addr))
	return err != nil || acc != nil
}

// hasWitnessLeaf reports whether addr has a leaf in the witness trie needing a keys[]
// preimage: it exists in the post-state, or it existed pre-block (so an account emptied
// and EIP-161 state-cleared in-block still contributes its parent-trie leaf). The inner
// reader is consulted at most once.
func (s *RecordingState) hasWitnessLeaf(addr common.Address) bool {
	if _, deleted := s.DeletedAccounts[addr]; !deleted {
		if acc, ok := s.accountOverlay[addr]; ok && acc != nil {
			return true
		}
	}
	return s.innerExists(addr)
}

// --- Query methods ---

// GetAccessedKeys returns all accessed account addresses and storage keys (reads + writes)
func (s *RecordingState) GetAccessedKeys() ([]common.Address, map[common.Address][]common.Hash) {
	addresses := make([]common.Address, 0, len(s.AccessedAccounts))
	for addr := range s.AccessedAccounts {
		addresses = append(addresses, addr)
	}

	storageKeys := make(map[common.Address][]common.Hash)
	for addr, keys := range s.AccessedStorage {
		keySlice := make([]common.Hash, 0, len(keys))
		for key := range keys {
			keySlice = append(keySlice, key)
		}
		storageKeys[addr] = keySlice
	}

	return addresses, storageKeys
}

// GetModifiedKeys returns all modified account addresses and storage keys
func (s *RecordingState) GetModifiedKeys() ([]common.Address, map[common.Address][]common.Hash) {
	addresses := make([]common.Address, 0, len(s.ModifiedAccounts))
	for addr := range s.ModifiedAccounts {
		addresses = append(addresses, addr)
	}

	storageKeys := make(map[common.Address][]common.Hash)
	for addr, keys := range s.ModifiedStorage {
		keySlice := make([]common.Hash, 0, len(keys))
		for key := range keys {
			keySlice = append(keySlice, key)
		}
		storageKeys[addr] = keySlice
	}

	return addresses, storageKeys
}

func (s *RecordingState) OnCodeAccess(address accounts.Address, code []byte) {
	s.recordPBTCode(code)
	if len(code) > 0 {
		addr := address.Value()
		s.AccessedCode[addr] = code
		if _, already := s.PreStateCode[addr]; !already {
			_, modified := s.codeOverlay[addr]
			_, created := s.createdCodeHashes[s.codeHash(code)]
			if !modified && !created {
				s.PreStateCode[addr] = code
			}
		}
	}
}

// GetAccessedCode returns all code seen during execution (overlay + inner reads)
func (s *RecordingState) GetAccessedCode() map[common.Address][]byte {
	result := make(map[common.Address][]byte, len(s.AccessedCode))
	for addr, code := range s.AccessedCode {
		result[addr] = bytes.Clone(code)
	}
	return result
}

// GetPreStateCode returns code read from the inner reader only (pre-block state).
// This is the code that existed at the start of the block, before any
// transactions modified it. Used for witness trie generation where the
// CodeHash must match the parent-state commitment.
func (s *RecordingState) GetPreStateCode() map[common.Address][]byte {
	result := make(map[common.Address][]byte, len(s.PreStateCode))
	for addr, code := range s.PreStateCode {
		result[addr] = bytes.Clone(code)
	}
	return result
}

// GetModifiedCode returns all modified contract code
func (s *RecordingState) GetModifiedCode() map[common.Address][]byte {
	result := make(map[common.Address][]byte, len(s.ModifiedCode))
	for addr, code := range s.ModifiedCode {
		result[addr] = bytes.Clone(code)
	}
	return result
}

// witnessBlockInfo bundles the inputs that downstream witness-building phases need
// after resolving the target block: the block itself plus its txnum range and the
// parent block number. BlockNum is stored as a field (rather than recomputed via
// Block.NumberU64) because it's referenced in many downstream call sites.
type witnessBlockInfo struct {
	Block             *types.Block
	BlockNum          uint64
	FirstTxNumInBlock uint64
	EndTxNum          uint64
	ParentNum         uint64
}

// ExecutionWitnessResult is the response format for debug_executionWitness
type ExecutionWitnessResult struct {
	// State contains the list of RLP-encoded trie nodes in the witness trie
	State []hexutil.Bytes `json:"state"`
	// Codes is the list of bytecodes accessed via GetCode/GetCodeSize during block execution,
	// matching Geth's witness.AddCode semantics. Code that was deployed/modified but never
	// read (e.g. CREATE without a subsequent call) is intentionally excluded.
	Codes []hexutil.Bytes `json:"codes"`
	// Keys holds the standalone preimages of every accessed account address (20B) and
	// storage slot (32B), matching the reference legacy witness; populated in both modes.
	Keys []hexutil.Bytes `json:"keys,omitempty"`
	// Headers contains consecutive RLP-encoded headers from the oldest ancestor
	// requested by BLOCKHASH through the parent, in ascending block order.
	// With no such requests, it contains just the parent.
	Headers []hexutil.Bytes `json:"headers,omitempty"`

	// Header lookups for BLOCKHASH and stateless block initialization; not serialized.
	headerByNumber map[uint64]*types.Header
	auraHistory    rules.ChainReader
}

// MarshalFastJSONTo writes the result field by field, in the order and form encoding/json uses.
func (m *ExecutionWitnessResult) MarshalFastJSONTo(s *jsonstream.Stream) error {
	if m == nil {
		s.WriteNil()
		return nil
	}
	s.WriteObjectStart()
	s.Field("state")
	jsonstream.ArrayValue(s, m.State, writeHexElem)
	s.Field("codes")
	jsonstream.ArrayValue(s, m.Codes, writeHexElem)
	if len(m.Keys) > 0 {
		s.Field("keys")
		jsonstream.ArrayValue(s, m.Keys, writeHexElem)
	}
	if len(m.Headers) > 0 {
		s.Field("headers")
		jsonstream.ArrayValue(s, m.Headers, writeHexElem)
	}
	s.WriteObjectEnd()
	return nil
}

func writeHexElem(s *jsonstream.Stream, b *hexutil.Bytes) { s.WriteHex(*b) }

func (m *ExecutionWitnessResult) getHashFn(blockNum uint64) (common.Hash, error) {
	if header, ok := m.headerByNumber[blockNum]; ok {
		return header.Hash(), nil
	}
	return common.Hash{}, nil
}

// witnessMode selects the debug_executionWitness output format. legacy is the
// default full format; canonical is the minimized form the ethereum/execution-spec-tests
// zkevm corpus encodes (no empty nodes, no in-block-created bytecode, minimum siblings).
type witnessMode int

const (
	witnessModeLegacy witnessMode = iota
	witnessModeCanonical
)

type witnessTrie int

const (
	witnessTrieMPT witnessTrie = iota
	witnessTriePBT
)

type witnessRequest struct {
	trie witnessTrie
	mode witnessMode
}

var (
	errWitnessModeMPTOnly     = errors.New("witness mode applies to the MPT witness only")
	errWitnessTrieUnavailable = errors.New("requested witness trie is unavailable on this cache-only node")
)

func resolveWitnessTrie(trieParam *string, binTrie bool) (witnessTrie, error) {
	if trieParam == nil {
		if binTrie {
			return witnessTriePBT, nil
		}
		return witnessTrieMPT, nil
	}
	switch *trieParam {
	case "mpt":
		return witnessTrieMPT, nil
	case "pbt":
		return witnessTriePBT, nil
	default:
		return witnessTrieMPT, &rpc.InvalidParamsError{Message: fmt.Sprintf("invalid witness trie %q: must be \"mpt\" or \"pbt\"", *trieParam)}
	}
}

func resolveWitnessMode(modeParam *string) (witnessMode, error) {
	if modeParam == nil {
		return witnessModeLegacy, nil
	}
	switch *modeParam {
	case "", "legacy":
		return witnessModeLegacy, nil
	case "canonical":
		return witnessModeCanonical, nil
	default:
		return witnessModeLegacy, fmt.Errorf("invalid witness mode %q: must be \"legacy\" or \"canonical\"", *modeParam)
	}
}

func resolveWitnessRequest(modeParam, trieParam *string, binTrie bool) (witnessRequest, error) {
	trie, err := resolveWitnessTrie(trieParam, binTrie)
	if err != nil {
		return witnessRequest{}, err
	}
	mode, err := resolveWitnessMode(modeParam)
	if err != nil {
		return witnessRequest{}, err
	}
	if trie == witnessTriePBT && mode == witnessModeCanonical {
		return witnessRequest{}, errWitnessModeMPTOnly
	}
	return witnessRequest{trie: trie, mode: mode}, nil
}

// buildAccessedState re-executes a block against a recording historical-state reader
// and rolls the recorded accesses into an accessedState. The returned accessedBlockHashes
// are the block numbers the BLOCKHASH opcode resolved during execution.
func (api *BaseAPI) buildAccessedState(
	ctx context.Context,
	tx kv.TemporalTx,
	block *types.Block,
	chainConfig *chain.Config,
	engine rules.EngineReader,
	firstTxNumInBlock uint64,
	mode witnessMode,
	parent commitmentdb.ParentState,
	recordPBTCode bool,
) (accessed *accessedState, accessedBlockHashes []uint64, err error) {
	blockNum := block.NumberU64()

	// Create a state reader at the parent block state using the exact txnum
	var stateReader state.StateReader = state.NewHistoryReaderV3(tx, firstTxNumInBlock)
	if parent != nil {
		stateReader = &parentStateReader{StateReader: stateReader, parent: parent}
	}

	// Create a combined recording state (reader + writer with in-memory overlay)
	recordingState := NewRecordingState(stateReader)
	if recordPBTCode {
		recordingState.pbtCodeReads = make(map[string][]byte)
	}
	recordingState.SetAccountsToTrace([]common.Address{
		// Add addresses to trace here, e.g.:
		// common.HexToAddress("0x8863786beBE8eB9659DF00b49f8f1eeEc7e2C8c1"),
	})

	// Each phase runs in a fresh per-transaction state over one shared block store;
	// FinalizeCallTxTo publishes each phase's writes to that store (and the recording
	// overlay) for the next phase.
	bs := state.NewBlockState(nil)

	// Get header for block context
	header := block.HeaderNoCopy()

	// Create EVM block context
	blockCtx := transactions.NewEVMBlockContext(ctx, engine, header, tx, api._blockReader, chainConfig)
	blockRules := blockCtx.Rules(chainConfig)
	signer := types.MakeSigner(chainConfig, blockNum, header.Time)

	// Track accessed block hashes for BLOCKHASH opcode
	originalGetHash := blockCtx.GetHash
	blockCtx.GetHash = func(n uint64) (common.Hash, error) {
		accessedBlockHashes = append(accessedBlockHashes, n)
		return originalGetHash(n)
	}

	// Run block initialization (e.g. EIP-2935 blockhash contract, EIP-4788 beacon root)
	fullEngine, ok := engine.(rules.Engine)
	if !ok {
		return nil, nil, fmt.Errorf("engine does not support full rules.Engine interface")
	}
	chainReader := consensuschain.NewReader(chainConfig, tx, api._blockReader, log.Root())
	systemCallCustom := func(contract accounts.Address, data []byte, ibState *state.TransactionState, hdr *types.Header, constCall bool) ([]byte, error) {
		return protocol.SysCallContract(contract, data, chainConfig, ibState, hdr, fullEngine, constCall, vm.Config{}, blockCtx.GetHash)
	}
	if err := func() error {
		initState := state.AcquireExec(recordingState, bs, blockNum, -1)
		defer state.ReleasePooled(initState)
		if err := fullEngine.Initialize(chainConfig, chainReader, header, initState, systemCallCustom, log.Root(), nil); err != nil {
			return fmt.Errorf("failed to initialize block: %w", err)
		}
		if err := ethapi.FinalizeCallTxTo(initState, blockRules, recordingState); err != nil {
			return fmt.Errorf("failed to finalize engine.Initialize tx: %w", err)
		}
		return nil
	}(); err != nil {
		return nil, nil, err
	}

	// Execute all transactions in the block
	for txIndex, txn := range block.Transactions() {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		msg, err := txn.AsMessage(*signer, header.BaseFee, blockRules)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to convert tx %d to message: %w", txIndex, err)
		}

		if err := func() error {
			cur := state.AcquireExec(recordingState, bs, blockNum, txIndex)
			defer state.ReleasePooled(cur)
			evm := vm.NewEVM(blockCtx, protocol.NewEVMTxContext(msg), cur, chainConfig, vm.Config{})
			gp := new(protocol.GasPool).AddGas(header.GasLimit).AddBlobGas(chainConfig.GetMaxBlobGasPerBlock(header.Time))
			_, err := protocol.ApplyMessage(evm, msg, gp, true /* refunds */, false /* gasBailout */, engine)
			// A user tx that accesses the system address via an opcode keeps it in the
			// witness; the per-tx access set captures this even on state-cache hits.
			if cur.AccessedAddr(params.SystemAddress) {
				recordingState.MarkSystemAddrAccessed()
			}
			if err != nil {
				return fmt.Errorf("failed to apply tx %d: %w", txIndex, err)
			}
			if err := ethapi.FinalizeCallTxTo(cur, blockRules, recordingState); err != nil {
				return fmt.Errorf("failed to finalize tx %d: %w", txIndex, err)
			}
			return nil
		}(); err != nil {
			return nil, nil, err
		}
	}

	finState := state.AcquireExec(recordingState, bs, blockNum, len(block.Transactions()))
	defer state.ReleasePooled(finState)
	syscall := func(contract accounts.Address, data []byte) ([]byte, error) {
		return protocol.SysCallContract(contract, data, chainConfig, finState, header, fullEngine, false /* constCall */, vm.Config{}, blockCtx.GetHash)
	}

	// Collect logs accumulated during transaction execution into a synthetic receipt
	// so that Finalize can parse EIP-6110 deposit requests from them.
	allLogs := finState.Logs()
	receipts := types.Receipts{&types.Receipt{Logs: allLogs}}

	if _, err = fullEngine.Finalize(chainConfig, types.CopyHeader(header), finState, block.Uncles(), receipts, block.Withdrawals(), chainReader, syscall, false /* skipReceiptsEval */, log.Root()); err != nil {
		return nil, nil, fmt.Errorf("failed to finalize block: %w", err)
	}
	for _, withdrawal := range block.Withdrawals() {
		if withdrawal.Address == params.SystemAddress.Value() {
			recordingState.MarkSystemAddrAccessed()
		}
	}

	if err = ethapi.FinalizeCallTxTo(finState, blockRules, recordingState); err != nil {
		return nil, nil, fmt.Errorf("failed to commit block: %w", err)
	}

	return collectAccessedState(recordingState, mode), accessedBlockHashes, nil
}

type parentStateReader struct {
	state.StateReader
	parent commitmentdb.ParentState
}

func (r *parentStateReader) ReadAccountData(address accounts.Address) (*accounts.Account, error) {
	acc, ok := r.parent.GetCommittedAccount(address)
	if !ok {
		witnessCacheParentStateMissCounter.Inc()
		return r.StateReader.ReadAccountData(address)
	}
	witnessCacheParentStateHitCounter.Inc()
	var got *accounts.Account
	if acc != nil {
		c := *acc
		got = &c
	}
	if dbg.AssertEnabled {
		want, err := r.StateReader.ReadAccountData(address)
		if err != nil {
			return nil, err
		}
		if (want == nil) != (got == nil) || want != nil && *want != *got {
			return nil, fmt.Errorf("parent state account %x: %+v, history %+v", address, got, want)
		}
	}
	return got, nil
}

func (r *parentStateReader) ReadAccountDataForDebug(address accounts.Address) (*accounts.Account, error) {
	return r.ReadAccountData(address)
}

func (r *parentStateReader) ReadAccountStorage(address accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	val, ok := r.parent.GetCommittedStorage(address, key)
	if !ok {
		witnessCacheParentStateMissCounter.Inc()
		return r.StateReader.ReadAccountStorage(address, key)
	}
	witnessCacheParentStateHitCounter.Inc()
	var v uint256.Int
	v.SetBytes(val)
	if dbg.AssertEnabled {
		want, wantOK, err := r.StateReader.ReadAccountStorage(address, key)
		if err != nil {
			return v, false, err
		}
		if !wantOK {
			want.Clear()
		}
		if want != v {
			err = fmt.Errorf("parent state slot %x %x: %x, history %x", address, key, &v, &want)
			return v, false, err
		}
	}
	return v, !v.IsZero(), nil
}

// ExecutionWitness implements debug_executionWitness.
// It executes a block using a historical state reader, records all state accesses
// (accounts, storage, code), and builds merkle proofs for the accessed keys.
func (api *DebugAPIImpl) ExecutionWitness(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, mode, trieParam *string) (_ *ExecutionWitnessResult, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	if err := rejectPendingState(blockNrOrHash); err != nil {
		return nil, err
	}
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockHeader, err := api.resolveWitnessHeader(ctx, tx, blockNrOrHash)
	if err != nil {
		if _, missing := errors.AsType[rpc.BlockNotFoundErr](err); missing && api.witnessCache != nil && api.witnessCache.CacheOnly() {
			return nil, errWitnessOutOfWindow
		}
		return nil, err
	}
	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}
	isBinary := chainConfig.IsBinaryTrie(blockHeader.Time)
	defaultTrie, _ := resolveWitnessTrie(nil, isBinary)
	request, err := resolveWitnessRequest(mode, trieParam, isBinary)
	if err != nil {
		return nil, err
	}
	cached, ok, reorgedAway := api.serveFromWitnessCache(ctx, tx, blockNrOrHash, request.mode, request.trie, defaultTrie)
	if ok {
		return cached, nil
	}

	// A cache-only node (head-capture minimal: no commitment history) never recomputes
	// from history — a miss is out-of-window, a by-hash request for a reorged-out block is
	// reported distinctly, and a canonical-mode request is rejected distinctly since the
	// cache only ever builds legacy witnesses.
	if api.witnessCache != nil && api.witnessCache.CacheOnly() {
		if request.trie != defaultTrie {
			return nil, errWitnessTrieUnavailable
		}
		if request.mode != witnessModeLegacy {
			return nil, errWitnessCanonicalUnavailable
		}
		if reorgedAway {
			return nil, errWitnessReorgedAway
		}
		return nil, errWitnessOutOfWindow
	}

	info, err := api.resolveWitnessBlock(ctx, tx, blockNrOrHash)
	if err != nil {
		return nil, err
	}

	commitmentHistoryEnabled, _, err := rawdb.ReadDBCommitmentHistoryEnabled(tx)
	if err != nil {
		return nil, err
	}
	if !commitmentHistoryEnabled {
		return nil, fmt.Errorf("%w: debug_executionWitness requires commitment history: sync the node with --prune.include-commitment-history", state.ErrPruned)
	}

	build := func(ctx context.Context) (*ExecutionWitnessResult, error) {
		return api.buildWitnessResult(ctx, tx, nil, info, request.mode, request.trie)
	}
	if api.witnessCache == nil || request.mode != witnessModeLegacy || request.trie != defaultTrie {
		return build(ctx)
	}
	return api.witnessCache.buildOnce(ctx, info.Block.Hash(), build, nil)
}

// serveFromWitnessCache returns a cached legacy-mode witness when the eager cache
// is enabled and holds an exact (num, hash) match for the requested block. On a
// cache-only node a miss first waits for a running build of that hash. A nil cache,
// a canonical request, an unresolvable block, or a miss all report hit=false so the
// caller falls through to the on-demand build (or, in cache-only mode, to the typed
// out-of-window error). A by-hash request whose block number is no longer
// canonical never serves its still-resident entry; reorgedAway then flags the distinct
// orphan case so the cache-only caller can report it separately from a plain miss.
func (api *DebugAPIImpl) serveFromWitnessCache(ctx context.Context, tx kv.TemporalTx, blockNrOrHash rpc.BlockNumberOrHash, mode witnessMode, trie, defaultTrie witnessTrie) (result *ExecutionWitnessResult, hit, reorgedAway bool) {
	if api.witnessCache == nil || mode != witnessModeLegacy || trie != defaultTrie {
		return nil, false, false
	}
	// Resolve without requiring canonical even when the request set requireCanonical: this
	// function owns the by-hash canonical check below so it can flag a reorged-out orphan
	// distinctly. A caller's requireCanonical would instead error out here, collapsing the
	// orphan into a plain miss and losing the reorged-away signal.
	resolve := blockNrOrHash
	resolve.RequireCanonical = false
	num, hash, _, err := rpchelper.GetBlockNumber(ctx, resolve, tx, api._blockReader)
	if err != nil {
		witnessCacheMissCounter.Inc()
		return nil, false, false
	}
	// A by-hash request can resolve to a still-resident but reorged-out block; require the
	// hash to be canonical at its height before serving so an orphan is never returned as
	// canonical. By-number resolves are canonical by construction.
	if _, byHash := blockNrOrHash.Hash(); byHash {
		canonical, canonicalOK, err := api._blockReader.CanonicalHash(ctx, tx, num)
		if err != nil {
			witnessCacheMissCounter.Inc()
			return nil, false, false
		}
		if canonical != hash {
			witnessCacheMissCounter.Inc()
			return nil, false, canonicalOK // a canonical hash exists but differs → orphan
		}
	}
	result, ok := api.witnessCache.Get(hash)
	if !ok && api.witnessCache.CacheOnly() {
		if result, ok = api.witnessCache.awaitBuild(ctx, hash); ok {
			witnessCacheAwaitCounter.Inc()
			return result, true, false
		}
	}
	if ok {
		witnessCacheHitCounter.Inc()
	} else {
		witnessCacheMissCounter.Inc()
	}
	return result, ok, false
}

// errWitnessVerifyFailed wraps a stateless-verification failure from the shared build
// seam so the eager cache builder can classify build_fail_verify separately from other
// build errors; the on-demand handler surfaces it as a normal error.
var errWitnessVerifyFailed = errors.New("witness stateless verification failed")

// Cache-only serving (head-capture minimal node) never recomputes from history, so a
// serve miss returns one of these typed errors instead of falling through to a build.
// errWitnessOutOfWindow covers a block that was never cached, aged out, or is ahead of
// the tip; errWitnessReorgedAway is the distinct case of a by-hash request whose block
// number is no longer canonical (the hash was reorged out); errWitnessCanonicalUnavailable
// covers a canonical-mode request, which the legacy-only cache never builds.
var (
	errWitnessOutOfWindow          = errors.New("requested block is outside the head-capture witness cache window")
	errWitnessReorgedAway          = errors.New("requested block hash was reorged away and is no longer canonical")
	errWitnessCanonicalUnavailable = errors.New("canonical witness mode is unavailable on a cache-only node (serves legacy only)")
)

// headCaptureSource carries the pinned parent's commitment state for a minimal-node
// witness build. Direct tx.GetLatest reads keep it independent of the build's
// in-memory commitment fold.
type headCaptureSource struct {
	pinnedParentTx kv.TemporalGetter
	warmTxs        []kv.TemporalTx
	records        *commitmentdb.ParentRecords
	warm           *sync.Map
}

type warmRecord struct {
	data []byte
	step kv.Step
}

func (hc *headCaptureSource) recordReader() *commitmentdb.ParentRecords {
	if hc.warm == nil {
		return hc.records
	}
	r := &commitmentdb.ParentRecords{}
	if hc.records != nil {
		*r = *hc.records
	}
	parent := r.Get
	r.Get = func(key []byte) ([]byte, kv.Step, bool) {
		if parent != nil {
			if v, step, ok := parent(key); ok {
				return v, step, true
			}
		}
		if v, ok := hc.warm.Load(string(key)); ok {
			rec := v.(warmRecord)
			return rec.data, rec.step, true
		}
		return nil, 0, false
	}
	return r
}

func (hc *headCaptureSource) warmPaths(accessed *accessedState) {
	type path struct{ account, slot []byte }
	var paths []path
	for addr := range accessed.Addresses {
		paths = append(paths, path{account: crypto.Keccak256(addr[:])})
	}
	for addr := range accessed.CodeAddrs {
		paths = append(paths, path{account: crypto.Keccak256(addr[:])})
	}
	for addr, slots := range accessed.Storage {
		account := crypto.Keccak256(addr[:])
		paths = append(paths, path{account: account})
		for slot := range slots {
			paths = append(paths, path{account: account, slot: crypto.Keccak256(slot[:])})
		}
	}
	txs := make([]kv.TemporalGetter, 0, 1+len(hc.warmTxs))
	txs = append(txs, hc.pinnedParentTx)
	for _, tx := range hc.warmTxs {
		txs = append(txs, tx)
	}
	hc.warm = &sync.Map{}
	get := hc.recordReader().Get
	var wg sync.WaitGroup
	var crash sync.Once
	var crashed any
	for w, tx := range txs {
		wg.Go(func() {
			defer func() {
				if r := recover(); r != nil {
					crash.Do(func() { crashed = fmt.Sprintf("%v\n%s", r, dbg.Stack()) })
				}
			}()
			read := func(key []byte) []byte {
				if v, _, ok := get(key); ok {
					return v
				}
				v, step, err := tx.GetLatest(kv.CommitmentDomain, key, kv.GetLatestOptions{})
				if err != nil {
					return nil
				}
				hc.warm.Store(string(key), warmRecord{data: bytes.Clone(v), step: step})
				witnessCacheWarmRecordsCounter.Inc()
				return v
			}
			for i := w; i < len(paths); i += len(txs) {
				commitmentv3.PrefetchPath(read, paths[i].account, paths[i].slot)
			}
		})
	}
	wg.Wait()
	if crashed != nil {
		panic(crashed)
	}
}

// collapseReaderFor selects the collapse-detection state reader: plain state at block
// end in both modes, commitment from the pinned parent latest (head-capture) or the
// parent-block history txNum (durable).
func collapseReaderFor(hc *headCaptureSource, tx kv.TemporalTx, commitmentDomain kv.Domain, firstTxNumInBlock, endTxNum uint64) commitmentdb.StateReader {
	if hc != nil {
		return commitmentdb.NewHeadCaptureStateReaderForDomain(hc.pinnedParentTx, tx, commitmentDomain, endTxNum).WithParentRecords(hc.recordReader())
	}
	return commitmentdb.NewSplitHistoryReaderForDomain(tx, commitmentDomain, firstTxNumInBlock, endTxNum, false /* withHistory */)
}

// trieReaderFor selects the witness-trie state reader: plain state at the parent
// (firstTxNumInBlock) in both modes, commitment from the pinned parent latest
// (head-capture) or the same parent history txNum (durable). Both report
// WithHistory()==true so the read-only witness-capture fold does not write branches.
func trieReaderFor(hc *headCaptureSource, tx kv.TemporalTx, commitmentDomain kv.Domain, firstTxNumInBlock uint64) commitmentdb.StateReader {
	if hc != nil {
		return commitmentdb.NewHeadCaptureTrieStateReaderForDomain(hc.pinnedParentTx, tx, commitmentDomain, firstTxNumInBlock).WithParentRecords(hc.recordReader())
	}
	return commitmentdb.NewHistoryStateReader(tx, firstTxNumInBlock)
}

// buildWitnessResultHeadCapture builds a block's witness with parent commitment read
// from a pinned RO snapshot (pinnedParentTx's commitment-latest) instead of commitment
// history, for minimal nodes that keep no commitment history. Plain account/storage/code
// state is read from committedTx's history exactly as the durable path does; only the
// commitment source changes. Direct tx.GetLatest reads keep the pinned commitment
// state independent of the build's in-memory commitment fold.
func (api *DebugAPIImpl) buildWitnessResultHeadCapture(ctx context.Context, committedTx kv.TemporalTx, pin *rollingPin, records *commitmentdb.ParentRecords, info *witnessBlockInfo, mode witnessMode, requestedTrie witnessTrie) (*ExecutionWitnessResult, error) {
	hc := &headCaptureSource{pinnedParentTx: pin.tx, warmTxs: pin.warm, records: records}
	return api.buildWitnessResult(ctx, committedTx, hc, info, mode, requestedTrie)
}

func witnessTrieName(trie witnessTrie) string {
	if trie == witnessTriePBT {
		return "pbt"
	}
	return "mpt"
}

func witnessAnchorForBlock(tx kv.TemporalTx, header *types.Header, blockNum uint64, trie witnessTrie, chainConfig *chain.Config) (common.Hash, error) {
	trieName := witnessTrieName(trie)
	if (trie == witnessTriePBT) == chainConfig.IsBinaryTrie(header.Time) {
		return header.Root, nil
	}
	shadowRoot, err := rawdb.ReadShadowStateRoot(tx, header.Hash(), blockNum)
	if err != nil {
		return common.Hash{}, fmt.Errorf("%s witness shadow root for block %d: %w", trieName, blockNum, err)
	}
	if len(shadowRoot) != len(common.Hash{}) {
		return common.Hash{}, fmt.Errorf("%s witness shadow root missing for block %d", trieName, blockNum)
	}
	return common.BytesToHash(shadowRoot), nil
}

func (api *DebugAPIImpl) witnessAnchors(ctx context.Context, tx kv.TemporalTx, info *witnessBlockInfo, trie witnessTrie, chainConfig *chain.Config) (common.Hash, common.Hash, error) {
	blockHeader := info.Block.HeaderNoCopy()
	parentHeader := blockHeader
	if info.BlockNum > 0 {
		var err error
		parentHeader, err = api._blockReader.HeaderByNumber(ctx, tx, info.ParentNum)
		if err != nil {
			return common.Hash{}, common.Hash{}, err
		}
		if parentHeader == nil {
			return common.Hash{}, common.Hash{}, fmt.Errorf("parent header %d not found", info.ParentNum)
		}
	}
	parentRoot, err := witnessAnchorForBlock(tx, parentHeader, info.ParentNum, trie, chainConfig)
	if err != nil {
		return common.Hash{}, common.Hash{}, err
	}
	postRoot, err := witnessAnchorForBlock(tx, blockHeader, info.BlockNum, trie, chainConfig)
	if err != nil {
		return common.Hash{}, common.Hash{}, err
	}
	return parentRoot, postRoot, nil
}

type witnessAvailability struct {
	domain     kv.Domain
	parentRoot common.Hash
	postRoot   common.Hash
}

func (api *DebugAPIImpl) checkWitnessAvailability(ctx context.Context, tx kv.TemporalTx, info *witnessBlockInfo, trie witnessTrie, chainConfig *chain.Config, skipHistory bool) (witnessAvailability, error) {
	agg := tx.AggTx()
	if agg == nil {
		return witnessAvailability{}, execctx.ErrRemoteDB
	}
	trieName := witnessTrieName(trie)
	variant := dbstate.TrieVariantHex
	settings, err := dbstate.ReadErigonDBSettings(api.dirs)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return witnessAvailability{}, err
	}
	if settings != nil {
		variant = settings.TrieVariantName()
	}
	domain := kv.CommitmentBinDomain
	if trie == witnessTrieMPT || variant == dbstate.TrieVariantBin {
		domain = kv.CommitmentDomain
	}
	if (trie == witnessTrieMPT && variant == dbstate.TrieVariantBin) || (trie == witnessTriePBT && variant == dbstate.TrieVariantHex) {
		return witnessAvailability{}, fmt.Errorf("%s commitment domain is missing from datadir", trieName)
	}
	provider, ok := agg.(interface{ CommitmentDomains() []kv.Domain })
	if !ok {
		return witnessAvailability{}, fmt.Errorf("%s commitment domain is unavailable", trieName)
	}
	if !slices.Contains(provider.CommitmentDomains(), domain) {
		return witnessAvailability{}, fmt.Errorf("%s commitment domain is missing from datadir", trieName)
	}

	parentTxNum := uint64(0)
	if info.BlockNum > 0 {
		parentTxNum, err = api._txNumReader.Max(ctx, tx, info.ParentNum)
		if err != nil {
			return witnessAvailability{}, err
		}
	}
	lifecycle, hasLifecycle := agg.(interface {
		IsDomainFrozen(kv.Domain) (uint64, bool)
		CommitmentDomainStopped(kv.Domain) bool
	})
	frozenAt, frozen := uint64(0), false
	if hasLifecycle {
		frozenAt, frozen = lifecycle.IsDomainFrozen(domain)
	}
	if settingsFrozenAt, settingsFrozen := settings.FrozenAt(domain); settingsFrozen {
		frozenAt, frozen = settingsFrozenAt, true
	}
	if frozen && frozenAt < parentTxNum {
		return witnessAvailability{}, fmt.Errorf("%s commitment is frozen before parent block %d at txnum %d", trieName, info.ParentNum, frozenAt)
	}
	stopped, err := rawdb.ReadCommitmentDomainStopped(tx, domain)
	if err != nil {
		return witnessAvailability{}, err
	}
	if hasLifecycle && lifecycle.CommitmentDomainStopped(domain) {
		stopped = true
	}
	if stopped && tx.Debug().DomainProgress(domain) < parentTxNum {
		return witnessAvailability{}, fmt.Errorf("%s commitment was stopped before parent block %d", trieName, info.ParentNum)
	}
	if !skipHistory {
		historyStart, err := tx.Debug().HistoryStartFrom(domain)
		if err != nil {
			return witnessAvailability{}, err
		}
		if info.FirstTxNumInBlock < historyStart {
			return witnessAvailability{}, fmt.Errorf("%w: %s commitment history pruned: start %d, last tx: %d", state.ErrPruned, trieName, historyStart, info.FirstTxNumInBlock)
		}
	}
	parentRoot, postRoot, err := api.witnessAnchors(ctx, tx, info, trie, chainConfig)
	if err != nil {
		return witnessAvailability{}, err
	}
	return witnessAvailability{domain: domain, parentRoot: parentRoot, postRoot: postRoot}, nil
}

// ValidatedBlockWitness builds the canonical-mode witness of blockHash from blockTx, a view
// that holds the block and its executed state, reading the parent commitment from parentState.
func (api *DebugAPIImpl) ValidatedBlockWitness(ctx context.Context, blockTx kv.TemporalTx, parentState kv.TemporalGetter, blockHash common.Hash) (*ExecutionWitnessResult, error) {
	info, err := api.resolveWitnessBlock(ctx, blockTx, rpc.BlockNumberOrHashWithHash(blockHash, false))
	if err != nil {
		return nil, err
	}
	cfg, err := api.chainConfig(ctx, blockTx)
	if err != nil {
		return nil, err
	}
	selected, _ := resolveWitnessTrie(nil, cfg.IsBinaryTrie(info.Block.Time()))
	return api.buildWitnessResult(ctx, blockTx, &headCaptureSource{pinnedParentTx: parentState}, info, witnessModeCanonical, selected)
}

// buildWitnessResult runs the witness-building pipeline for an already-resolved block
// against an open temporal tx: re-execute to record accesses, fold the commitment trie,
// collect ancestor headers, verify statelessly, then append the legacy empty-storage node
// and sort. It is the single seam shared by the on-demand handler and the eager cache
// builder, so both produce byte-identical results; never fork the build logic. A non-nil
// hc redirects only the commitment-domain reads to a pinned parent snapshot (head-capture);
// nil is the durable-history path.
func (api *DebugAPIImpl) buildWitnessResult(ctx context.Context, tx kv.TemporalTx, hc *headCaptureSource, info *witnessBlockInfo, mode witnessMode, requestedTrie witnessTrie) (*ExecutionWitnessResult, error) {
	blockNum := info.BlockNum
	block := info.Block
	firstTxNumInBlock := info.FirstTxNumInBlock
	endTxNum := info.EndTxNum
	parentNum := info.ParentNum

	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}
	availability, err := api.checkWitnessAvailability(ctx, tx, info, requestedTrie, chainConfig, hc != nil)
	if err != nil {
		return nil, err
	}
	binTrie := requestedTrie == witnessTriePBT
	commitmentDomain := availability.domain
	parentRoot, postRoot := availability.parentRoot, availability.postRoot

	engine := api.engineForReplay(ctx, tx, chainConfig)
	fullEngine, fullEngineOK := engine.(rules.Engine)

	var parent commitmentdb.ParentState
	if hc != nil && hc.records != nil {
		parent = hc.records.State
	}
	accessed, accessedBlockHashes, err := api.buildAccessedState(ctx, tx, block, chainConfig, engine, firstTxNumInBlock, mode, parent, binTrie)
	if err != nil {
		return nil, err
	}

	result := &ExecutionWitnessResult{
		State:          []hexutil.Bytes{},
		Codes:          accessed.SortedCodes,
		Keys:           accessed.WitnessKeys,
		headerByNumber: make(map[uint64]*types.Header),
	}

	// Build merkle proofs for all accessed accounts
	// Use the proof infrastructure from the commitment context.
	tx = commitmentReconstructionView(tx)
	domains, err := newSnapshotCommitmentDomains(ctx, tx, log.New(), execctx.WithCommitmentDomain(commitmentDomain), execctx.WithoutCommitmentSeek())
	if err != nil {
		return nil, err
	}
	defer domains.Close()
	sdCtx := domains.GetCommitmentCtxForDomain(commitmentDomain)
	if sdCtx == nil {
		return nil, fmt.Errorf("%s commitment domain is unavailable", witnessTrieName(requestedTrie))
	}
	log.Debug("expected parent root", "stateRoot", parentRoot)
	if binTrie {
		sdCtx.SetPBinWitnessStateReader(trieReaderFor(hc, tx, commitmentDomain, firstTxNumInBlock))
		input, err := buildPBinWitnessInput(accessed.recordingState)
		if err != nil {
			return nil, err
		}
		result.Codes = make([]hexutil.Bytes, len(input.Codes))
		for index, code := range input.Codes {
			result.Codes[index] = hexutil.Bytes(code)
		}
		headers, byNumber, err := api.collectAccessedHeaders(ctx, tx, parentNum, accessedBlockHashes)
		if err != nil {
			return nil, err
		}
		result.Headers = headers
		result.headerByNumber = byNumber
		paths, blobs, pbtPostRoot, err := sdCtx.PBinWitness(ctx, parentRoot, input.PBinDriverInput)
		if err != nil {
			return nil, err
		}
		result.Keys = make([]hexutil.Bytes, len(paths))
		result.State = make([]hexutil.Bytes, len(blobs))
		for index := range paths {
			result.Keys[index] = hexutil.Bytes(paths[index])
			result.State[index] = hexutil.Bytes(blobs[index])
		}
		if pbtPostRoot != postRoot {
			return nil, fmt.Errorf("pbin witness builder post-state root %x differs from block anchor %x", pbtPostRoot, postRoot)
		}
		if parentRoot == eip8297.EmptyTreeHash && len(result.State) == 0 {
			result.Keys = nil
		}
		if !fullEngineOK {
			return nil, fmt.Errorf("engine does not support full rules.Engine interface")
		}
		if err := verifyPBinWitnessAgainstBlock(ctx, result, block, parentRoot, postRoot, chainConfig, fullEngine); err != nil {
			return nil, fmt.Errorf("%w: %w", errWitnessVerifyFailed, err)
		}
		return result, nil
	}

	if accessed.isEmpty() {
		return result, nil
	}
	if hc != nil && len(hc.warmTxs) != 0 {
		hc.warmPaths(accessed)
	}

	siblingPaths, err := detectCollapseSiblings(ctx, tx, hc, domains, sdCtx,
		firstTxNumInBlock, endTxNum, blockNum, parentNum,
		postRoot, accessed, mode)
	if err != nil {
		return nil, err
	}

	// Materialize exclusion-proof branches for strict sparse-trie verifiers in legacy/default
	// mode; canonical mode stays minimal to match the reference witness.
	nodes, err := buildWitnessTrie(ctx, tx, hc, domains, sdCtx, firstTxNumInBlock, parentRoot, siblingPaths, accessed, mode != witnessModeCanonical)
	if err != nil {
		return nil, err
	}
	result.State = nodes

	headers, byNumber, err := api.collectAccessedHeaders(ctx, tx, parentNum, accessedBlockHashes)
	if err != nil {
		return nil, err
	}
	result.Headers = headers
	result.headerByNumber = byNumber

	if !fullEngineOK {
		return nil, fmt.Errorf("engine does not support full rules.Engine interface")
	}
	if err := api.verifyWitnessStateless(ctx, tx, result, block, fullEngine, postRoot, parentRoot); err != nil {
		return nil, fmt.Errorf("%w: %w", errWitnessVerifyFailed, err)
	}

	result.State = appendLegacyEmptyStorageNode(result.State, mode)
	slices.SortFunc(result.State, func(a, b hexutil.Bytes) int {
		return bytes.Compare(a, b)
	})

	return result, nil
}

// appendLegacyEmptyStorageNode appends the empty storage-trie node (0x80) once when some
// account leaf carries an empty storage root (EmptyRoot appears only as an account-leaf
// storage-root field). It is an MPT artifact: canonical mode omits it and the binary trie
// has no such node. Called after stateless verification, which rejects the bare node.
func appendLegacyEmptyStorageNode(nodes []hexutil.Bytes, mode witnessMode) []hexutil.Bytes {
	if mode != witnessModeLegacy {
		return nodes
	}
	for _, node := range nodes {
		if bytes.Contains(node, empty.RootHash[:]) {
			return append(nodes, hexutil.Bytes{0x80})
		}
	}
	return nodes
}

// accessedState summarizes everything the witness needs from a recorded execution:
// the deduplicated set of accessed accounts/storage/code addresses, the sorted code
// blobs that go into result.Codes, and the pre-state code reads that feed witness
// trie generation. WitnessKeys holds the standalone preimages (20B addresses, 32B
// slots) that go into result.Keys.
type accessedState struct {
	WitnessKeys    []hexutil.Bytes
	Addresses      map[common.Address]struct{}
	Storage        map[common.Address]map[common.Hash]struct{}
	CodeAddrs      map[common.Address]struct{}
	SortedCodes    []hexutil.Bytes
	CodeReads      map[common.Hash][]byte
	Deleted        map[common.Address]struct{}
	recordingState *RecordingState
}

// isEmpty reports whether no accounts, storage slots, or code addresses were touched.
// Note: CodeReads / SortedCodes are intentionally NOT considered — a block can read
// code without touching the underlying account if the bytecode was already cached.
func (a *accessedState) isEmpty() bool {
	return len(a.Addresses)+len(a.Storage)+len(a.CodeAddrs) == 0
}

// touchNonZeroKeys touches only keys whose value is non-zero in at least one of pre/post state,
// skipping zero→zero no-ops that would corrupt the HPH trie's internal maps.
func (a *accessedState) touchNonZeroKeys(sdCtx *commitmentdb.SharedDomainsCommitmentContext, post, pre commitmentdb.StateReader, stepSize uint64) {
	touch := func(d kv.Domain, plainKey []byte) {
		postEnc, _, _ := post.Read(d, plainKey, stepSize)
		if len(postEnc) == 0 {
			if preEnc, _, _ := pre.Read(d, plainKey, stepSize); len(preEnc) == 0 {
				return
			}
		}
		sdCtx.TouchKey(d, string(plainKey), postEnc)
	}
	for addr := range a.Addresses {
		touch(kv.AccountsDomain, addr[:])
	}
	for addr := range a.CodeAddrs {
		if sdCtx.AcceptsFeed() {
			touch(kv.AccountsDomain, addr[:])
		} else {
			sdCtx.TouchKey(kv.AccountsDomain, string(addr[:]), nil)
		}
	}
	for addr, keys := range a.Storage {
		for key := range keys {
			plainKey := make([]byte, 0, len(addr)+len(key))
			plainKey = append(plainKey, addr[:]...)
			plainKey = append(plainKey, key[:]...)
			touch(kv.StorageDomain, plainKey)
		}
	}
}

func (a *accessedState) touchAll(sdCtx *commitmentdb.SharedDomainsCommitmentContext) {
	for addr := range a.Addresses {
		sdCtx.TouchKey(kv.AccountsDomain, string(addr[:]), nil)
	}
	for addr, keys := range a.Storage {
		for key := range keys {
			storageKey := string(append(addr[:], key[:]...))
			sdCtx.TouchKey(kv.StorageDomain, storageKey, nil)
		}
	}
	for addr := range a.CodeAddrs {
		sdCtx.TouchKey(kv.CodeDomain, string(addr[:]), nil)
	}
}

// collectAccessedState rolls the RecordingState maps into an accessedState.
// SortedCodes carries only pre-block code reads (rs.GetPreStateCode): a stateless
// verifier re-derives in-block-created code by replaying the transactions.
func collectAccessedState(rs *RecordingState, mode witnessMode) *accessedState {
	out := &accessedState{
		Addresses:      make(map[common.Address]struct{}),
		Storage:        make(map[common.Address]map[common.Hash]struct{}),
		CodeAddrs:      make(map[common.Address]struct{}),
		SortedCodes:    []hexutil.Bytes{},
		WitnessKeys:    []hexutil.Bytes{},
		CodeReads:      make(map[common.Hash][]byte),
		Deleted:        make(map[common.Address]struct{}),
		recordingState: rs,
	}

	for addr := range rs.DeletedAccounts {
		out.Deleted[addr] = struct{}{}
	}
	readAddresses, readStorageKeys := rs.GetAccessedKeys()
	writeAddresses, writeStorageKeys := rs.GetModifiedKeys()

	for _, addr := range readAddresses {
		out.Addresses[addr] = struct{}{}
	}
	for _, addr := range writeAddresses {
		out.Addresses[addr] = struct{}{}
	}

	for addr, keys := range readStorageKeys {
		if out.Storage[addr] == nil {
			out.Storage[addr] = make(map[common.Hash]struct{})
		}
		for _, key := range keys {
			out.Storage[addr][key] = struct{}{}
		}
	}
	for addr, keys := range writeStorageKeys {
		if out.Storage[addr] == nil {
			out.Storage[addr] = make(map[common.Hash]struct{})
		}
		for _, key := range keys {
			out.Storage[addr][key] = struct{}{}
		}
	}

	// Per EIP-7928, the system address (0xff...fe) must not appear in the witness
	// unless it has actual state changes. It is touched as msg.sender on every
	// block's system call but that alone does not constitute a state access.
	sysAddr := common.Address(params.SystemAddress.Value())
	if _, inAddresses := out.Addresses[sysAddr]; inAddresses {
		_, reallyChanged := rs.ReallyChangedAccounts[sysAddr]
		hasStorage := len(out.Storage[sysAddr]) > 0
		preAcct, _ := rs.inner.ReadAccountData(params.SystemAddress)
		preExists := preAcct != nil
		_, deleted := rs.DeletedAccounts[sysAddr]
		postOverlay, hasOverlay := rs.accountOverlay[sysAddr]
		var postExists bool
		switch {
		case deleted:
			postExists = false
		case hasOverlay:
			postExists = postOverlay != nil
		default:
			postExists = preExists
		}
		existenceChanged := preExists != postExists
		if !reallyChanged && !hasStorage && !existenceChanged && !rs.systemAddrAccessed {
			delete(out.Addresses, sysAddr)
		}
	}

	// Address (20B) and slot (32B) keys never collide, so a per-type set
	// reproduces the original single dedup set; slots dedup across accounts.
	slotSet := make(map[common.Hash]struct{})
	for _, keys := range out.Storage {
		for key := range keys {
			slotSet[key] = struct{}{}
		}
	}
	witnessKeys := make([]hexutil.Bytes, 0, len(out.Addresses)+len(slotSet))
	for addr := range out.Addresses {
		if !rs.hasWitnessLeaf(addr) {
			continue
		}
		witnessKeys = append(witnessKeys, bytes.Clone(addr[:]))
	}
	for slot := range slotSet {
		witnessKeys = append(witnessKeys, bytes.Clone(slot[:]))
	}
	slices.SortFunc(witnessKeys, func(a, b hexutil.Bytes) int {
		return bytes.Compare(a, b)
	})
	out.WitnessKeys = witnessKeys

	allCodesByHash := make(map[common.Hash][]byte)
	emptyEntry := false
	switch mode {
	case witnessModeCanonical:
		// canonical: only pre-state bytecode (excludes in-block-created), non-empty.
		for _, code := range rs.GetPreStateCode() {
			if len(code) > 0 {
				allCodesByHash[rs.codeHash(code)] = code
			}
		}
	default:
		// legacy: every bytecode loaded during execution plus a single empty bytecode if any
		// empty-code account was loaded. PreStateCode is folded in because AccessedCode is
		// keyed by address, so a delegated account's EIP-7702 designator is overwritten there
		// by its resolved target code and survives only in PreStateCode.
		for _, code := range rs.GetAccessedCode() {
			if len(code) > 0 {
				allCodesByHash[rs.codeHash(code)] = code
			}
		}
		for _, code := range rs.GetModifiedCode() {
			if len(code) > 0 {
				allCodesByHash[rs.codeHash(code)] = code
			}
		}
		for _, code := range rs.GetPreStateCode() {
			if len(code) > 0 {
				allCodesByHash[rs.codeHash(code)] = code
			}
		}
		emptyEntry = rs.emptyCodeAccessed
	}

	uniqueCodes := make([][]byte, 0, len(allCodesByHash)+1)
	if emptyEntry {
		uniqueCodes = append(uniqueCodes, []byte{})
	}
	for _, code := range allCodesByHash {
		uniqueCodes = append(uniqueCodes, code)
	}
	slices.SortFunc(uniqueCodes, bytes.Compare)
	for _, c := range uniqueCodes {
		out.SortedCodes = append(out.SortedCodes, c)
	}

	preCode := rs.GetPreStateCode()
	for addr, code := range preCode {
		if len(code) > 0 {
			out.CodeReads[crypto.Keccak256Hash(addr[:])] = code
		}
	}

	modCode := rs.GetModifiedCode()
	for addr := range preCode {
		out.CodeAddrs[addr] = struct{}{}
	}
	for addr := range modCode {
		out.CodeAddrs[addr] = struct{}{}
	}

	return out
}

// detectCollapseSiblings computes the block's full commitment against a split reader
// (commitment from parent state, plain state from block end) and returns the sibling
// paths the trie collapses through. The witness build must touch them, else collapsed-
// sibling data is missing and stateless re-execution diverges from the root.
//
// The whole phase is hex-only. The binary trie does collapse branches, but it needs no
// second pass to find them: its pruner keeps the sibling hanging off every branch a
// proved key descends, so the survivor of any collapse is already in the witness. Both
// tools this phase uses refuse bin anyway — SetCollapseTracer panics and
// BranchChildCount is keyed by a hex nibble prefix.
func detectCollapseSiblings(
	ctx context.Context,
	tx kv.TemporalTx,
	hc *headCaptureSource,
	domains *execctx.SharedDomains,
	sdCtx *commitmentdb.SharedDomainsCommitmentContext,
	firstTxNumInBlock, endTxNum, blockNum, parentNum uint64,
	expectedBlockRoot common.Hash,
	accessed *accessedState,
	mode witnessMode,
) (siblingPaths [][]byte, err error) {
	// Set up split reader: commitment from block beginning (durable) or the pinned
	// parent snapshot (head-capture), plain state from block end. withHistory=false
	// so branch updates are written using PutBranch().
	splitStateReader := collapseReaderFor(hc, tx, sdCtx.CommitmentDomain(), firstTxNumInBlock, endTxNum)
	sdCtx.SetStateReader(splitStateReader)
	seekTxNum, seekBlockNum, err := sdCtx.SeekCommitment(ctx, tx)
	if err != nil {
		return nil, fmt.Errorf("failed to re-seek commitment for collapse detection: %w", err)
	}
	domains.SetTxNum(seekTxNum)
	// With commitment history enabled, SeekCommitment at firstTxNumInBlock must land on the
	// parent block's committed state. Any other position means the history has been pruned
	// for this block range.
	if seekBlockNum != parentNum {
		return nil, fmt.Errorf(
			"%w: commitment trie for block %d is at block %d instead of parent %d; "+
				"commitment history may be pruned for this block range",
			state.ErrPruned, blockNum, seekBlockNum, parentNum,
		)
	}

	preReader := commitmentdb.NewHistoryStateReader(tx, firstTxNumInBlock)
	accessed.touchNonZeroKeys(sdCtx, splitStateReader, preReader, domains.StepSize())

	type collapseCandidate struct {
		siblingPath  []byte
		branchPrefix []byte
	}
	var candidates []collapseCandidate
	trace := func(hashedKeyPath, branchPrefix []byte) {
		candidates = append(candidates, collapseCandidate{
			siblingPath:  bytes.Clone(hashedKeyPath),
			branchPrefix: bytes.Clone(branchPrefix),
		})
	}
	traced := false
	var root []byte
	if mode == witnessModeLegacy && hc != nil && hc.records != nil {
		if traced, root, err = sdCtx.TraceCollapses(ctx, tx, blockNum, firstTxNumInBlock, trace); err != nil {
			return nil, fmt.Errorf("[debug_executionWitness] collapse detection via TraceCollapses failed: %w", err)
		}
	}
	if !traced {
		sdCtx.SetCollapseTracer(trace)
		defer sdCtx.SetCollapseTracer(nil)

		root, err = sdCtx.ComputeCommitment(ctx, tx, false, blockNum, firstTxNumInBlock, "debug_executionWitness_collapse_detection", nil)
		if err != nil {
			return nil, fmt.Errorf("[debug_executionWitness] collapse detection via ComputeCommitment failed: %w", err)
		}
	}
	if !bytes.Equal(root, expectedBlockRoot[:]) {
		return nil, fmt.Errorf("[debug_executionWitness] commitment root mismatch (traced=%t): got %x, want %x", traced, root, expectedBlockRoot)
	}

	// The canonical witness (insert-before-delete order) does not touch the sibling of
	// a branch whose net block change leaves it with >=2 children; erigon's replay can
	// transiently collapse such a branch, so drop those siblings to match membership.
	// Legacy keeps every collapse sibling.
	siblingPaths = make([][]byte, 0, len(candidates))
	for _, c := range candidates {
		if mode == witnessModeCanonical {
			childCount, err := sdCtx.BranchChildCount(c.branchPrefix)
			if err != nil {
				return nil, fmt.Errorf("[debug_executionWitness] read post-state branch for collapse filter: %w", err)
			}
			if childCount >= 2 {
				log.Debug("[debug_executionWitness] dropping transient-collapse sibling",
					"branchPrefix", commitment.NibblesToString(c.branchPrefix), "childCount", childCount)
				continue
			}
		}
		siblingPaths = append(siblingPaths, c.siblingPath)
	}
	return siblingPaths, nil
}

// buildWitnessTrie re-seeks the commitment against the parent-state reader, touches
// every accessed key plus the collapse-sibling paths, and builds the witness node set
// on the fly, verifying the pre-state root against expectedParentRoot.
func buildWitnessTrie(
	ctx context.Context,
	tx kv.TemporalTx,
	hc *headCaptureSource,
	domains *execctx.SharedDomains,
	sdCtx *commitmentdb.SharedDomainsCommitmentContext,
	firstTxNumInBlock uint64,
	expectedParentRoot common.Hash,
	siblingPaths [][]byte,
	accessed *accessedState,
	produceExclusionProofs bool,
) (encodedNodes []hexutil.Bytes, err error) {
	sdCtx.SetStateReader(trieReaderFor(hc, tx, sdCtx.CommitmentDomain(), firstTxNumInBlock))
	seekTxNum, _, err := sdCtx.SeekCommitment(ctx, tx)
	if err != nil {
		return nil, fmt.Errorf("failed to reset commitment for regular witness: %w", err)
	}
	domains.SetTxNum(seekTxNum)

	accessed.touchAll(sdCtx)

	if len(siblingPaths) > 0 {
		log.Debug("[debug_executionWitness] detected sibling paths", "count", len(siblingPaths))
		for _, siblingPath := range siblingPaths {
			compactSiblingPath := commitment.NibblesToString(siblingPath)
			log.Debug("[debug_executionWitness] touching sibling hashed key", "path", compactSiblingPath, "len", len(siblingPath))
			sdCtx.TouchHashedKey(siblingPath)
		}
	}

	witnessNodes, witnessRoot, err := sdCtx.WitnessNodes(ctx, produceExclusionProofs)
	if err != nil {
		return nil, fmt.Errorf("failed to generate witness: %w", err)
	}
	if !bytes.Equal(witnessRoot, expectedParentRoot[:]) {
		return nil, fmt.Errorf("collapse witness root mismatch: calculated=%x, expected=%x", common.BytesToHash(witnessRoot), expectedParentRoot)
	}

	encodedNodes = make([]hexutil.Bytes, len(witnessNodes))
	for i, node := range witnessNodes {
		encodedNodes[i] = node
	}
	return encodedNodes, nil
}

// resolveWitnessBlock resolves the target block from blockNrOrHash and computes
// the txnum range and parent block number used by subsequent witness phases.
// The genesis block has no parent and zero txns, so firstTxNumInBlock is collapsed
// to endTxNum and parentNum is forced to 0.
func (api *DebugAPIImpl) resolveWitnessBlock(
	ctx context.Context,
	tx kv.TemporalTx,
	blockNrOrHash rpc.BlockNumberOrHash,
) (*witnessBlockInfo, error) {
	// TxNums and commitment history must describe the same block view.
	blockNum, hash, _, err := rpchelper.ResolveExecutedBlock(ctx, true, blockNrOrHash, tx, api._blockReader)
	if err != nil {
		return nil, err
	}
	if err := api.checkPruneBlocks(ctx, tx, blockNum); err != nil {
		return nil, err
	}
	if err := api.checkPruneHistory(ctx, tx, blockNum); err != nil {
		return nil, err
	}

	block, err := api.blockWithSenders(ctx, tx, hash, blockNum)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, fmt.Errorf("block %d not found", blockNum)
	}

	firstTxNumInBlock, err := api._txNumReader.Min(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}

	lastTxNumInBlock, err := api._txNumReader.Max(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}

	endTxNum := lastTxNumInBlock + 1
	var parentNum uint64
	if blockNum == 0 {
		firstTxNumInBlock = endTxNum
		parentNum = 0
	} else {
		parentNum = blockNum - 1
	}

	return &witnessBlockInfo{
		Block:             block,
		BlockNum:          blockNum,
		FirstTxNumInBlock: firstTxNumInBlock,
		EndTxNum:          endTxNum,
		ParentNum:         parentNum,
	}, nil
}

func (api *DebugAPIImpl) resolveWitnessHeader(
	ctx context.Context,
	tx kv.TemporalTx,
	blockNrOrHash rpc.BlockNumberOrHash,
) (*types.Header, error) {
	resolve := blockNrOrHash
	resolve.RequireCanonical = false
	blockNum, hash, _, err := rpchelper.GetBlockNumber(ctx, resolve, tx, api._blockReader)
	if err != nil {
		return nil, err
	}
	header, err := api._blockReader.Header(ctx, tx, hash, blockNum)
	if err != nil {
		return nil, err
	}
	if header == nil {
		return nil, rpc.BlockNotFoundErr{BlockId: blockNrOrHash.String()}
	}
	return header, nil
}

// collectAccessedHeaders gathers the headers a stateless verifier needs to anchor
// pre-state and resolve BLOCKHASH lookups. The headers form a contiguous chain
// from the parent back to the oldest block reached via the BLOCKHASH opcode, so
// each header can be validated against the next one's parentHash.
func (api *BaseAPI) collectAccessedHeaders(
	ctx context.Context,
	tx kv.TemporalTx,
	parentNum uint64,
	accessedBlockNums []uint64,
) (headers []hexutil.Bytes, byNumber map[uint64]*types.Header, err error) {
	headers = []hexutil.Bytes{}
	byNumber = make(map[uint64]*types.Header)

	addHeader := func(bn uint64) error {
		if _, seen := byNumber[bn]; seen {
			return nil
		}

		h, err := api._blockReader.HeaderByNumber(ctx, tx, bn)
		if err != nil {
			return fmt.Errorf("failed to load header for block %d: %w", bn, err)
		}
		if h == nil {
			return fmt.Errorf("missing header for block %d", bn)
		}
		encoded, err := rlp.EncodeToBytes(h)
		if err != nil {
			return fmt.Errorf("failed to encode header for block %d: %w", bn, err)
		}
		headers = append(headers, encoded)
		byNumber[h.Number.Uint64()] = h

		return nil
	}

	oldest := parentNum
	for _, bn := range accessedBlockNums {
		if bn < oldest {
			oldest = bn
		}
	}
	for bn := oldest; bn <= parentNum; bn++ {
		if err := addHeader(bn); err != nil {
			return nil, nil, err
		}
	}

	return headers, byNumber, nil
}

// verifyWitnessStateless re-executes the block from the witness alone and checks the post-state root and
// result.Keys. It runs only under ERIGON_ASSERT. Without it a build still checks the parent state root, and
// for a non-empty accessed set the block-end commitment as well; what the gate removes is the stateless
// replay, which is what covers Codes, Keys and node sufficiency.
func (api *DebugAPIImpl) verifyWitnessStateless(
	ctx context.Context,
	tx kv.TemporalTx,
	result *ExecutionWitnessResult,
	block *types.Block,
	fullEngine rules.Engine,
	expectedRoot common.Hash,
	parentRoot common.Hash,
) error {
	if !dbg.AssertEnabled {
		return nil
	}

	chainCfg, err := api.chainConfig(ctx, tx)
	if err != nil {
		return fmt.Errorf("failed to get chain config: %w", err)
	}
	if chainCfg.Aura != nil {
		freshEngine, ok := api.engineForReplay(ctx, tx, chainCfg).(rules.Engine)
		if !ok {
			return fmt.Errorf("engine does not support full rules.Engine interface")
		}
		internal := *result
		internal.auraHistory = consensuschain.NewReader(chainCfg, tx, api._blockReader, log.Root())
		return verifyWitnessAgainstBlock(ctx, &internal, block, chainCfg, freshEngine, expectedRoot, parentRoot)
	}
	return verifyWitnessAgainstBlock(ctx, result, block, chainCfg, fullEngine, expectedRoot, parentRoot)
}

// verifyWitnessAgainstBlock re-executes the block from the witness alone and
// asserts it reaches the header's post-state root, then that keys[] carries a
// preimage for every leaf the re-execution resolved.
func verifyWitnessAgainstBlock(
	ctx context.Context,
	result *ExecutionWitnessResult,
	block *types.Block,
	chainCfg *chain.Config,
	fullEngine rules.Engine,
	expectedRoot common.Hash,
	parentRoot common.Hash,
) error {
	newStateRoot, stateless, err := execBlockStatelessly(result, block, chainCfg, fullEngine, expectedRoot, parentRoot)
	if err != nil {
		return fmt.Errorf("[debug_executionWitness] stateless block execution failed: %w", err)
	}

	if newStateRoot != expectedRoot {
		return fmt.Errorf("[debug_executionWitness] state root mismatch after stateless execution : got %x, expected %x", newStateRoot, expectedRoot)
	}

	if stateless != nil {
		if err := checkWitnessKeysComplete(stateless.usedTrieAddrs, stateless.usedTrieSlots, result.Keys); err != nil {
			return fmt.Errorf("[debug_executionWitness] %w", err)
		}
	}

	log.Debug("[debug_executionWitness] witness verified", "blockNum", block.NumberU64())
	return nil
}

func ReplayExecutionWitness(result *ExecutionWitnessResult, block *types.Block, chainConfig *chain.Config, engine rules.Engine) (common.Hash, error) {
	replay := *result
	replay.headerByNumber = make(map[uint64]*types.Header, len(result.Headers))
	var parent *types.Header
	for _, encoded := range result.Headers {
		header := new(types.Header)
		if err := rlp.DecodeBytes(encoded, header); err != nil {
			return common.Hash{}, fmt.Errorf("decode witness header: %w", err)
		}
		if parent != nil && header.ParentHash != parent.Hash() {
			return common.Hash{}, fmt.Errorf("witness header %d does not follow header %d", header.Number.Uint64(), parent.Number.Uint64())
		}
		replay.headerByNumber[header.Number.Uint64()] = header
		parent = header
	}
	if parent == nil || parent.Hash() != block.ParentHash() {
		return common.Hash{}, fmt.Errorf("witness headers do not end at the parent of block %d", block.NumberU64())
	}
	root, _, err := execBlockStatelessly(&replay, block, chainConfig, engine, block.Root(), parent.Root)
	return root, err
}

// checkWitnessKeysComplete verifies result.Keys carries a preimage for every account
// and storage leaf the stateless re-execution resolved from the witness trie. A missing
// preimage means a verifier treating keys[] as the closed accessed set cannot route to a
// leaf that is present in state[]. The protocol system address is exempt (intentionally
// omitted from keys[] unless it really changes).
func checkWitnessKeysComplete(usedAddrs map[common.Address]struct{}, usedSlots map[common.Hash]struct{}, keys []hexutil.Bytes) error {
	keyAddrs := make(map[common.Address]struct{})
	keySlots := make(map[common.Hash]struct{})
	for _, k := range keys {
		switch len(k) {
		case 20:
			keyAddrs[common.BytesToAddress(k)] = struct{}{}
		case 32:
			keySlots[common.BytesToHash(k)] = struct{}{}
		}
	}
	sysAddr := common.Address(params.SystemAddress.Value())
	var missing []string
	for addr := range usedAddrs {
		if addr == sysAddr {
			continue
		}
		if _, ok := keyAddrs[addr]; !ok {
			missing = append(missing, addr.Hex())
		}
	}
	for slot := range usedSlots {
		if _, ok := keySlots[slot]; !ok {
			missing = append(missing, slot.Hex())
		}
	}
	if len(missing) == 0 {
		return nil
	}
	slices.Sort(missing)
	const maxListed = 16
	listed, suffix := missing, ""
	if len(missing) > maxListed {
		listed = missing[:maxListed]
		suffix = fmt.Sprintf(" (+%d more)", len(missing)-maxListed)
	}
	return fmt.Errorf("witness keys[] incomplete: %d preimage(s) for leaves present in state[] missing: %v%s", len(missing), listed, suffix)
}

// witnessStateless is a StateReader/StateWriter implementation that operates on a witness trie.
// It's used for stateless block verification.
type witnessStateless struct {
	t              *trie.Trie                                     // Witness trie decoded from ExecutionWitnessResult.State
	codeMap        map[common.Hash][]byte                         // Code hash -> bytecode
	codeUpdates    map[common.Hash][]byte                         // Code updates during execution
	storageWrites  map[common.Address]map[common.Hash]uint256.Int // addr -> key -> value
	storageDeletes map[common.Address]map[common.Hash]struct{}    // addr -> key
	accountUpdates map[common.Address]*accounts.Account           // addr -> account
	deleted        map[common.Address]struct{}                    // deleted accounts
	created        map[common.Address]struct{}                    // created contracts
	trace          bool
	strictVerify   bool // error on trie nodes missing from the witness
	internalAuRa   bool

	// preimages the witness trie actually supplied during re-exec; keys[] must cover these
	usedTrieAddrs map[common.Address]struct{}
	usedTrieSlots map[common.Hash]struct{}

	// Debug: addresses to trace operations on
	accountsToTrace map[common.Address]struct{}
}

func (s *witnessStateless) SetAccountsToTrace(addrs []common.Address) {
	if len(addrs) == 0 {
		return // nothing to trace
	}
	s.trace = true
	s.accountsToTrace = make(map[common.Address]struct{}, len(addrs))
	for _, a := range addrs {
		s.accountsToTrace[a] = struct{}{}
	}
}

func (s *witnessStateless) tracing(addr common.Address) bool {
	if s.accountsToTrace == nil {
		return false
	}
	_, ok := s.accountsToTrace[addr]
	return ok
}

// Ensure witnessStateless implements both interfaces
var (
	_ state.StateReader = (*witnessStateless)(nil)
	_ state.StateWriter = (*witnessStateless)(nil)
)

// newWitnessStateless creates a new witnessStateless from ExecutionWitnessResult
func newWitnessStateless(result *ExecutionWitnessResult, parentRoot common.Hash) (*witnessStateless, error) {
	// Decode the witness trie from RLP-encoded nodes
	rootIndex := slices.IndexFunc(result.State, func(node hexutil.Bytes) bool { return crypto.Keccak256Hash(node) == parentRoot })
	if rootIndex < 0 {
		return nil, fmt.Errorf("witness state has no node for parent root %x", parentRoot)
	}
	encodedNodes := make([][]byte, len(result.State))
	for i, node := range result.State {
		encodedNodes[i] = node
	}
	encodedNodes[0], encodedNodes[rootIndex] = encodedNodes[rootIndex], encodedNodes[0]

	witnessTrie, err := trie.RLPDecode(encodedNodes)
	if err != nil {
		return nil, fmt.Errorf("failed to decode witness trie: %w", err)
	}

	// Build code map from codes list
	codeMap := make(map[common.Hash][]byte)
	for _, code := range result.Codes {
		codeMap[crypto.Keccak256Hash(code)] = code
	}

	return &witnessStateless{
		t:              witnessTrie,
		codeMap:        codeMap,
		codeUpdates:    make(map[common.Hash][]byte),
		storageWrites:  make(map[common.Address]map[common.Hash]uint256.Int),
		storageDeletes: make(map[common.Address]map[common.Hash]struct{}),
		accountUpdates: make(map[common.Address]*accounts.Account),
		deleted:        make(map[common.Address]struct{}),
		created:        make(map[common.Address]struct{}),
		trace:          false,
		strictVerify:   dbg.EnvBool("WITNESS_STRICT_VERIFY", false),
		internalAuRa:   result.auraHistory != nil,
		usedTrieAddrs:  make(map[common.Address]struct{}),
		usedTrieSlots:  make(map[common.Hash]struct{}),
	}, nil
}

// StateReader interface implementation

func (s *witnessStateless) SetTrace(trace bool, tracePrefix string) {
	s.trace = trace
}

func (s *witnessStateless) Trace() bool {
	return s.trace
}

func (s *witnessStateless) TracePrefix() string {
	return ""
}

func (s *witnessStateless) ReadAccountDataForDebug(address accounts.Address) (*accounts.Account, error) {
	return s.ReadAccountData(address)
}

func (s *witnessStateless) HasAccount(address common.Address) (bool, error) {
	acc, err := s.ReadAccountByPlainAddr(address)
	return acc != nil, err
}

func (s *witnessStateless) ReadAccountByPlainAddr(address common.Address) (*accounts.Account, error) {
	return s.ReadAccountData(accounts.InternAddress(address))
}

func (s *witnessStateless) ReadAccountData(address accounts.Address) (*accounts.Account, error) {
	addr := address.Value()
	addrHash := crypto.Keccak256Hash(addr[:])

	// Check if account has been updated in memory
	if acc, ok := s.accountUpdates[addr]; ok {
		if s.tracing(addr) {
			if acc != nil {
				fmt.Printf("[TRACE-S] ReadAccountData %s -> updates nonce=%d balance=%d codeHash=%x\n", addr.Hex(), acc.Nonce, &acc.Balance, acc.CodeHash)
			} else {
				fmt.Printf("[TRACE-S] ReadAccountData %s -> updates nil\n", addr.Hex())
			}
		}
		return acc, nil
	}

	// Check if account has been deleted
	if _, ok := s.deleted[addr]; ok {
		if s.tracing(addr) {
			fmt.Printf("[TRACE-S] ReadAccountData %s -> deleted\n", addr.Hex())
		}
		return nil, nil
	}

	// Read from trie
	acc, ok := s.t.GetAccount(addrHash[:])
	if ok && acc != nil {
		s.usedTrieAddrs[addr] = struct{}{}
	}
	if s.tracing(addr) {
		if ok && acc != nil {
			fmt.Printf("[TRACE-S] ReadAccountData %s -> trie nonce=%d balance=%d codeHash=%x\n", addr.Hex(), acc.Nonce, &acc.Balance, acc.CodeHash)
		} else {
			fmt.Printf("[TRACE-S] ReadAccountData %s -> trie nil\n", addr.Hex())
		}
	}
	if ok {
		return acc, nil
	}
	// gotValue==false ⟺ traversal hit an unresolved HashNode (node missing from witness).
	// Strict mode errors on that, except the protocol system address (0xff..fe), whose
	// state is protocol-fixed and intentionally omitted by reth too.
	if s.strictVerify && addr != common.Address(params.SystemAddress.Value()) {
		return nil, fmt.Errorf("strict witness: unresolved trie node reading account %x (missing from witness)", addr)
	}
	return nil, nil
}

func (s *witnessStateless) ReadAccountStorage(address accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	addr := address.Value()
	keyValue := key.Value()

	addrHash := crypto.Keccak256Hash(addr[:])
	seckey := crypto.Keccak256Hash(keyValue[:])
	// Check if storage has been updated in memory
	if m, ok := s.storageWrites[addr]; ok {
		if v, ok := m[keyValue]; ok {
			if s.tracing(addr) {
				fmt.Printf("[TRACE-S] ReadAccountStorage %s key=%s -> writes val=%d\n", addr.Hex(), keyValue.Hex(), &v)
			}
			return v, true, nil
		}
	}

	// Check if storage has been deleted
	if d, ok := s.storageDeletes[addr]; ok {
		if _, ok := d[keyValue]; ok {
			if s.tracing(addr) {
				fmt.Printf("[TRACE-S] ReadAccountStorage %s key=%s -> deleted\n", addr.Hex(), keyValue.Hex())
			}
			return uint256.Int{}, false, nil
		}
	}

	// Read from trie
	cKey := dbutils.GenerateCompositeTrieKey(addrHash, seckey)
	if enc, ok := s.t.Get(cKey); ok {
		s.usedTrieSlots[keyValue] = struct{}{}
		var res uint256.Int
		res.SetBytes(enc)
		if s.tracing(addr) {
			fmt.Printf("[TRACE-S] ReadAccountStorage %s key=%s -> trie val=%d\n", addr.Hex(), keyValue.Hex(), &res)
		}
		return res, true, nil
	}

	if s.tracing(addr) {
		fmt.Printf("[TRACE-S] ReadAccountStorage %s key=%s -> not found\n", addr.Hex(), keyValue.Hex())
	}
	if s.strictVerify && addr != common.Address(params.SystemAddress.Value()) {
		return uint256.Int{}, false, fmt.Errorf("strict witness: unresolved trie node reading storage %x/%x (missing from witness)", addr, keyValue)
	}
	return uint256.Int{}, false, nil
}

func (s *witnessStateless) ReadAccountCode(address accounts.Address) ([]byte, error) {
	addr := address.Value()
	addrHash := crypto.Keccak256Hash(addr[:])
	// Check code updates first — look up by the account's code hash (matching UpdateAccountCode key)
	acc, err := s.ReadAccountData(address)
	if err != nil {
		return nil, err
	}
	if acc != nil {
		codeHashValue := acc.CodeHash.Value()
		if code, ok := s.codeUpdates[codeHashValue]; ok {
			if s.tracing(addr) {
				fmt.Printf("[TRACE-S] ReadAccountCode %s -> codeUpdates len=%d\n", addr.Hex(), len(code))
			}
			return code, nil
		}
	}

	// Check trie for code
	if code, ok := s.t.GetAccountCode(addrHash[:]); ok {
		if s.tracing(addr) {
			fmt.Printf("[TRACE-S] ReadAccountCode %s -> trie len=%d\n", addr.Hex(), len(code))
		}
		return code, nil
	}

	// Check code map (from witness)
	if acc != nil {
		codeHashValue := acc.CodeHash.Value()
		if code, ok := s.codeMap[codeHashValue]; ok {
			if s.tracing(addr) {
				fmt.Printf("[TRACE-S] ReadAccountCode %s -> codeMap len=%d\n", addr.Hex(), len(code))
			}
			return code, nil
		}
	}

	if s.tracing(addr) {
		fmt.Printf("[TRACE-S] ReadAccountCode %s -> not found\n", addr.Hex())
	}
	return nil, nil
}

func (s *witnessStateless) ReadAccountCodeSize(address accounts.Address) (int, error) {
	code, err := s.ReadAccountCode(address)
	if err != nil {
		return 0, err
	}
	addr := address.Value()
	if s.tracing(addr) {
		fmt.Printf("[TRACE-S] ReadAccountCodeSize %s -> %d\n", addr.Hex(), len(code))
	}
	return len(code), nil
}

func (s *witnessStateless) ReadAccountIncarnation(address accounts.Address) (uint64, error) {
	addr := address.Value()
	if s.tracing(addr) {
		fmt.Printf("[TRACE-S] ReadAccountIncarnation %s -> 0\n", addr.Hex())
	}
	return 0, nil
}

// StateWriter interface implementation

func (s *witnessStateless) UpdateAccountData(address accounts.Address, original, account *accounts.Account) error {
	addr := address.Value()
	// Make a copy to avoid the account being modified later
	if account != nil {
		accCopy := new(accounts.Account)
		accCopy.Copy(account)
		s.accountUpdates[addr] = accCopy
		if s.tracing(addr) {
			fmt.Printf("[TRACE-S] UpdateAccountData %s nonce=%d balance=%d codeHash=%x\n", addr.Hex(), account.Nonce, &account.Balance, account.CodeHash)
		}
	} else {
		s.accountUpdates[addr] = nil
		if s.tracing(addr) {
			fmt.Printf("[TRACE-S] UpdateAccountData %s nil\n", addr.Hex())
		}
	}
	return nil
}

func (s *witnessStateless) DeleteAccount(address accounts.Address, original *accounts.Account) error {
	addr := address.Value()
	addrHash := crypto.Keccak256Hash(addr[:])
	// Only delete if the account exists in the original state (trie or was previously updated)
	// Skip deletes for accounts that weren't in the witness - they don't affect the state root
	accInTrie, isInTrie := s.t.GetAccount(addrHash[:])
	_, wasUpdated := s.accountUpdates[addr]
	if (!isInTrie || accInTrie == nil) && !wasUpdated {
		if s.tracing(addr) {
			fmt.Printf("[TRACE-S] DeleteAccount %s -> skipped (not in trie or updates)\n", addr.Hex())
		}
		return nil
	}
	s.accountUpdates[addr] = nil
	s.deleted[addr] = struct{}{}
	if s.tracing(addr) {
		fmt.Printf("[TRACE-S] DeleteAccount %s\n", addr.Hex())
	}
	return nil
}

func (s *witnessStateless) OnCodeChange(code accounts.Code) func() {
	return recordCodeWrite(s.codeUpdates, code, code.Bytes)
}

func (s *witnessStateless) UpdateAccountCode(address accounts.Address, incarnation uint64, codeHash accounts.CodeHash, code []byte) error {
	s.codeUpdates[codeHash.Value()] = code
	// Keep accountUpdates CodeHash in sync so ReadAccountData returns a
	// consistent CodeHash even before UpdateAccountData is called.
	addr := address.Value()
	if acc, ok := s.accountUpdates[addr]; ok && acc != nil {
		acc.CodeHash = codeHash
	}
	if s.tracing(addr) {
		fmt.Printf("[TRACE-S] UpdateAccountCode %s codeHash=%x len=%d\n", addr.Hex(), codeHash, len(code))
	}
	return nil
}

func (s *witnessStateless) WriteAccountStorage(address accounts.Address, incarnation uint64, key accounts.StorageKey, original, value uint256.Int) error {
	addr := address.Value()
	keyValue := key.Value()

	if value.IsZero() {
		// Delete: add to storageDeletes, remove from storageWrites
		d, ok := s.storageDeletes[addr]
		if !ok {
			d = make(map[common.Hash]struct{})
			s.storageDeletes[addr] = d
		}
		d[keyValue] = struct{}{}

		// Remove from writes if present
		if m, ok := s.storageWrites[addr]; ok {
			delete(m, keyValue)
		}
		if s.tracing(addr) {
			fmt.Printf("[TRACE-S] WriteAccountStorage %s key=%s -> delete\n", addr.Hex(), keyValue.Hex())
		}
	} else {
		// Write: add to storageWrites, remove from storageDeletes
		m, ok := s.storageWrites[addr]
		if !ok {
			m = make(map[common.Hash]uint256.Int)
			s.storageWrites[addr] = m
		}
		m[keyValue] = value

		// Remove from deletes if present
		if d, ok := s.storageDeletes[addr]; ok {
			delete(d, keyValue)
		}
		if s.tracing(addr) {
			fmt.Printf("[TRACE-S] WriteAccountStorage %s key=%s val=%d\n", addr.Hex(), keyValue.Hex(), &value)
		}
	}
	return nil
}

func (s *witnessStateless) CreateContract(address accounts.Address) error {
	addr := address.Value()
	s.created[addr] = struct{}{}
	delete(s.deleted, addr)
	if s.tracing(addr) {
		fmt.Printf("[TRACE-S] CreateContract %s\n", addr.Hex())
	}
	return nil
}

// Finalize applies all pending updates to the trie and returns the new root hash
func (s *witnessStateless) Finalize() (common.Hash, error) {
	// fmt.Printf("\n=== Finalize: Applying updates ===\n")

	// Handle created contracts - clear their storage subtries
	for addr := range s.created {
		if account, ok := s.accountUpdates[addr]; ok && account != nil {
			account.Root = empty.RootHash
		}
		addrHash := crypto.Keccak256Hash(addr[:])
		s.t.DeleteSubtree(addrHash[:])
		// fmt.Printf("  Created contract %x: cleared subtrie\n", addr[:8])
	}

	// Apply account updates
	for addr, account := range s.accountUpdates {
		addrHash := crypto.Keccak256Hash(addr[:])
		if _, resolved := s.t.GetAccount(addrHash[:]); !resolved {
			if s.internalAuRa && addr == params.SystemAddress.Value() && account != nil && account.Empty() {
				continue
			}
			return common.Hash{}, fmt.Errorf("cannot apply unresolved account update for %x", addr)
		}
		if account != nil {
			// fmt.Printf("  UpdateAccount %x: Nonce=%d, Balance=%s\n", addr[:8], account.Nonce, account.Balance.String())
			s.t.UpdateAccount(addrHash[:], account)
		} else {
			s.t.Delete(addrHash[:])
		}
	}

	// Apply code updates - must be done after account updates so accounts exist in trie
	for addr, account := range s.accountUpdates {
		if account == nil {
			continue
		}
		addrHash := crypto.Keccak256Hash(addr[:])
		codeHashValue := account.CodeHash.Value()
		if code, ok := s.codeUpdates[codeHashValue]; ok {
			// fmt.Printf("  UpdateAccountCode %x: codeHash=%x, len=%d\n", addr[:8], codeHashValue[:8], len(code))
			if err := s.t.UpdateAccountCode(addrHash[:], code); err != nil {
				return common.Hash{}, fmt.Errorf("failed to update account code for addr %x: %w", addr, err)
			}
		}
	}

	updatedAccounts := map[common.Address]struct{}{}

	// Apply storage writes
	for addr, m := range s.storageWrites {
		if _, ok := s.deleted[addr]; ok {
			continue
		}
		updatedAccounts[addr] = struct{}{}
		addrHash := crypto.Keccak256Hash(addr[:])
		for key, v := range m {
			keyHash := crypto.Keccak256Hash(key[:])
			cKey := dbutils.GenerateCompositeTrieKey(addrHash, keyHash)
			// fmt.Printf("  Storage write: account=%x, key=%x, value=%x\n", addr[:8], key[:8], v.Bytes())
			s.t.Update(cKey, v.Bytes())
			if _, _, err := s.t.DeepHash(addrHash[:]); err != nil {
				return common.Hash{}, err
			}
		}
	}

	// Apply storage deletes
	for addr, m := range s.storageDeletes {
		if _, ok := s.deleted[addr]; ok {
			continue
		}
		updatedAccounts[addr] = struct{}{}
		addrHash := crypto.Keccak256Hash(addr[:])
		for key := range m {
			keyHash := crypto.Keccak256Hash(key[:])
			cKey := dbutils.GenerateCompositeTrieKey(addrHash, keyHash)
			// fmt.Printf("DELETING Storage Key at path %x\n", cKey)
			s.t.Delete(cKey)
		}
	}

	// Update storage roots for modified accounts
	// DeepHash computes the storage root, then we update the account with it
	for addr := range updatedAccounts {
		if account, ok := s.accountUpdates[addr]; ok && account != nil {
			addrHash := crypto.Keccak256Hash(addr[:])
			gotRoot, root, err := s.t.DeepHash(addrHash[:])
			if err != nil {
				return common.Hash{}, err
			}
			if gotRoot {
				// Update the account's storage root and re-apply to trie
				account.Root = root
				s.t.UpdateAccount(addrHash[:], account)
			}
		}
	}

	// Handle deleted accounts
	for addr := range s.deleted {
		if _, ok := s.created[addr]; ok {
			continue
		}
		if account, ok := s.accountUpdates[addr]; ok && account != nil {
			account.Root = empty.RootHash
		}
		addrHash := crypto.Keccak256Hash(addr[:])
		s.t.DeleteSubtree(addrHash[:])
	}

	// Compute and return the final hash
	finalHash := s.t.Hash()
	return finalHash, nil
}

type witnessHeaderReader struct {
	config *chain.Config
	parent *types.Header
}

func (r witnessHeaderReader) Config() *chain.Config                  { return r.config }
func (r witnessHeaderReader) CurrentHeader() *types.Header           { return r.parent }
func (r witnessHeaderReader) CurrentFinalizedHeader() *types.Header  { return nil }
func (r witnessHeaderReader) CurrentSafeHeader() *types.Header       { return nil }
func (r witnessHeaderReader) GetHeaderByNumber(uint64) *types.Header { return nil }
func (r witnessHeaderReader) GetTd(common.Hash, uint64) *uint256.Int { return nil }
func (r witnessHeaderReader) FrozenBlocks() uint64                   { return 0 }

func matchingParent(parent *types.Header, hash common.Hash, number uint64) *types.Header {
	if parent != nil && parent.Number.Uint64() == number && parent.Hash() == hash {
		return parent
	}
	return nil
}

func (r witnessHeaderReader) GetHeader(hash common.Hash, number uint64) *types.Header {
	return matchingParent(r.parent, hash, number)
}

func (r witnessHeaderReader) GetHeaderByHash(hash common.Hash) *types.Header {
	if r.parent != nil && r.parent.Hash() == hash {
		return r.parent
	}
	return nil
}

func (r witnessHeaderReader) GetBlock(common.Hash, uint64) *types.Block { return nil }
func (r witnessHeaderReader) HasBlock(common.Hash, uint64) bool         { return false }

// execBlockStatelessly executes the block statelessly.
// It decodes the witness trie, executes all transactions and returns the resulting state root
func execBlockStatelessly(result *ExecutionWitnessResult, block *types.Block, chainConfig *chain.Config, engine rules.Engine, expectedRoot, parentRoot common.Hash) (postStateRoot common.Hash, stateless *witnessStateless, err error) {
	// Skip verification for genesis block - it has no transactions to execute
	// but has pre-allocated accounts which would cause a state root mismatch
	if block.NumberU64() == 0 {
		return expectedRoot, nil, nil
	}

	if len(result.State) == 0 {
		return common.Hash{}, nil, fmt.Errorf("empty State field in witness")
	}
	// Create stateless state from the witness - this is both reader and writer
	stateless, err = newWitnessStateless(result, parentRoot)
	if err != nil {
		return common.Hash{}, nil, fmt.Errorf("failed to create witness stateless: %w", err)
	}
	stateless.SetAccountsToTrace([]common.Address{
		// Add addresses to trace here, e.g.:
		// common.HexToAddress("0x8863786beBE8eB9659DF00b49f8f1eeEc7e2C8c1"),
	})

	if err := replayBlockOverWitness(result, block, chainConfig, engine, stateless); err != nil {
		return common.Hash{}, stateless, err
	}

	// Finalize and compute the resulting state root
	newStateRoot, err := stateless.Finalize()
	if err != nil {
		return common.Hash{}, stateless, fmt.Errorf("[statelessExec] stateless.Finalize() failed: %w", err)
	}
	return newStateRoot, stateless, nil
}

// statelessWitnessState is the reader/writer seam a witness re-execution runs
// against. Hex and bin resolve a leaf and merkelize differently but replay a
// block identically, so the replay itself is shared.
type statelessWitnessState interface {
	state.StateReader
	state.StateWriter
}

// replayBlockOverWitness drives the block through the EVM against a witness-backed
// reader/writer. It stops short of the post-state root, which each variant computes
// its own way.
func replayBlockOverWitness(result *ExecutionWitnessResult, block *types.Block, chainConfig *chain.Config, engine rules.Engine, stateless statelessWitnessState) error {
	// Each phase runs in a fresh per-transaction state over one shared block store;
	// FinalizeCallTxTo publishes each phase's writes to that store (and the witness
	// overlay) for the next phase.
	bs := state.NewBlockState(nil)
	header := block.HeaderNoCopy()
	blockNum := block.NumberU64()

	// Create EVM block context - pass header.Coinbase as the author/beneficiary
	// This ensures gas fees go to the correct address based on the block header
	coinbase := accounts.InternAddress(header.Coinbase)
	blockCtx := protocol.NewEVMBlockContext(header, result.getHashFn, nil, coinbase, chainConfig)
	blockRules := blockCtx.Rules(chainConfig)
	signer := types.MakeSigner(chainConfig, blockNum, header.Time)

	// Run block initialization (e.g. EIP-2935 blockhash contract, EIP-4788 beacon root)
	parentNumber := blockNum - 1
	var chainReader rules.ChainReader = witnessHeaderReader{
		config: chainConfig,
		parent: matchingParent(result.headerByNumber[parentNumber], header.ParentHash, parentNumber),
	}
	if result.auraHistory != nil {
		chainReader = result.auraHistory
	}
	systemCallCustom := func(contract accounts.Address, data []byte, ibState *state.TransactionState, hdr *types.Header, constCall bool) ([]byte, error) {
		return protocol.SysCallContract(contract, data, chainConfig, ibState, hdr, engine, constCall, vm.Config{}, blockCtx.GetHash)
	}
	if err := func() error {
		initState := state.AcquireExec(stateless, bs, blockNum, -1)
		defer state.ReleasePooled(initState)
		if err := engine.Initialize(chainConfig, chainReader, header, initState, systemCallCustom, log.Root(), nil); err != nil {
			return fmt.Errorf("verification: failed to initialize block: %w", err)
		}
		if err := ethapi.FinalizeCallTxTo(initState, blockRules, stateless); err != nil {
			return fmt.Errorf("verification: failed to finalize engine.Initialize tx: %w", err)
		}
		return nil
	}(); err != nil {
		return err
	}

	// Execute all transactions in the block
	_, bin := stateless.(*pbinWitnessStateless)
	var userReceipts types.Receipts
	var gasUsed protocol.GasUsed
	for txIndex, txn := range block.Transactions() {
		msg, err := txn.AsMessage(*signer, header.BaseFee, blockRules)
		if err != nil {
			return fmt.Errorf("[statelessExec] failed to convert tx %d to message: %w", txIndex, err)
		}

		if err := func() error {
			cur := state.AcquireExec(stateless, bs, blockNum, txIndex)
			defer state.ReleasePooled(cur)
			evm := vm.NewEVM(blockCtx, protocol.NewEVMTxContext(msg), cur, chainConfig, vm.Config{})
			gp := new(protocol.GasPool).AddGas(header.GasLimit).AddBlobGas(chainConfig.GetMaxBlobGasPerBlock(header.Time))
			// Apply the message - gasBailout must be false to properly deduct gas from sender
			result, err := protocol.ApplyMessage(evm, msg, gp, true /* refunds */, false /* gasBailout */, engine)
			if err != nil {
				return fmt.Errorf("[statelessExec] failed to apply tx %d: %w", txIndex, err)
			}
			// Finalize tx - state changes go to the witness stateless
			if err := ethapi.FinalizeCallTxTo(cur, blockRules, stateless); err != nil {
				return fmt.Errorf("[statelessExec] failed to finalize tx %d: %w", txIndex, err)
			}
			if bin {
				gasUsed.Receipt += result.ReceiptGasUsed
				gasUsed.BlockExecution += result.BlockExecutionGasUsed
				gasUsed.BlockState += result.BlockStateGasUsed
				gasUsed.Blob += txn.GetBlobGas()
				userReceipts = append(userReceipts, protocol.MakeReceipt(&header.Number, header.Hash(), txn, gasUsed.Receipt, result, cur, evm))
			}
			return nil
		}(); err != nil {
			return err
		}
	}

	finState := state.AcquireExec(stateless, bs, blockNum, len(block.Transactions()))
	defer state.ReleasePooled(finState)
	syscall := func(contract accounts.Address, data []byte) ([]byte, error) {
		return protocol.SysCallContract(contract, data, chainConfig, finState, header, engine, false /* constCall */, vm.Config{}, blockCtx.GetHash)
	}
	// Collect logs accumulated during transaction execution into a synthetic receipt
	// so that Finalize can parse EIP-6110 deposit requests from them.
	allLogs := finState.Logs()
	statelessReceipts := types.Receipts{&types.Receipt{Logs: allLogs}}

	_, err := engine.Finalize(chainConfig, types.CopyHeader(header), finState, block.Uncles(), statelessReceipts, block.Withdrawals(), chainReader, syscall, false /*skipReceiptsEval*/, log.Root())
	if err != nil {
		return fmt.Errorf("[statelessExec] engine.Finalize failed: %w", err)
	}

	err = ethapi.FinalizeCallTxTo(finState, blockRules, stateless)
	if err != nil {
		return fmt.Errorf("[statelessExec] FinalizeCallTxTo failed: %w", err)
	}

	if bin {
		if chainConfig.IsByzantium(blockNum) {
			if got := types.DeriveSha(userReceipts); got != header.ReceiptHash {
				return fmt.Errorf("[statelessExec] receipts root mismatch: got %x, expected %x", got, header.ReceiptHash)
			}
		}
		if got := gasUsed.BlockGasUsed(); got != header.GasUsed {
			return fmt.Errorf("[statelessExec] gas used mismatch: got %d, expected %d", got, header.GasUsed)
		}
		if header.BlobGasUsed != nil && gasUsed.Blob != *header.BlobGasUsed {
			return fmt.Errorf("[statelessExec] blob gas used mismatch: got %d, expected %d", gasUsed.Blob, *header.BlobGasUsed)
		}
	}

	return nil
}
