package state

import (
	"unsafe"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/execution/types/accounts"
)

// One-address memos in front of the IBS-local per-path maps (dbg stub). A memo is
// valid while its set's gen is unchanged; every mutating method bumps gen. Only the
// owning IBS calls the m* getters, so the memo needs no lock.

const memoPaths = int(CreateContractPath) + 1

type wsMemo struct {
	gen        uint64
	addr       accounts.Address
	known, has uint16
	ptr        [memoPaths]unsafe.Pointer
	inner      map[accounts.StorageKey]*VersionedWrite[uint256.Int]
	innerKnown bool
}

func (ws *WriteSet) bump() {
	if ws != nil {
		ws.gen++
	}
}

func (ws *WriteSet) memoFor(addr accounts.Address) *wsMemo {
	m := &ws.memo
	if m.gen != ws.gen || m.addr != addr {
		*m = wsMemo{gen: ws.gen, addr: addr}
	}
	return m
}

func wsMemoGet[T any](ws *WriteSet, src map[accounts.Address]*VersionedWrite[T], addr accounts.Address, p AccountPath) (*VersionedWrite[T], bool) {
	m := ws.memoFor(addr)
	bit := uint16(1) << p
	if m.known&bit != 0 {
		return (*VersionedWrite[T])(m.ptr[p]), m.has&bit != 0
	}
	mcHit(mcWS)
	vw, ok := src[addr]
	m.known |= bit
	if ok {
		m.has |= bit
	}
	m.ptr[p] = unsafe.Pointer(vw)
	return vw, ok
}

func (ws *WriteSet) mGetAddress(addr accounts.Address) (*VersionedWrite[*accounts.Account], bool) {
	return wsMemoGet(ws, ws.address, addr, AddressPath)
}
func (ws *WriteSet) mGetBalance(addr accounts.Address) (*VersionedWrite[uint256.Int], bool) {
	return wsMemoGet(ws, ws.balance, addr, BalancePath)
}
func (ws *WriteSet) mGetNonce(addr accounts.Address) (*VersionedWrite[uint64], bool) {
	return wsMemoGet(ws, ws.nonce, addr, NoncePath)
}
func (ws *WriteSet) mGetIncarnation(addr accounts.Address) (*VersionedWrite[uint64], bool) {
	return wsMemoGet(ws, ws.incarnation, addr, IncarnationPath)
}
func (ws *WriteSet) mGetSelfDestruct(addr accounts.Address) (*VersionedWrite[bool], bool) {
	return wsMemoGet(ws, ws.selfDestruct, addr, SelfDestructPath)
}
func (ws *WriteSet) mGetCreateContract(addr accounts.Address) (*VersionedWrite[bool], bool) {
	return wsMemoGet(ws, ws.createContract, addr, CreateContractPath)
}
func (ws *WriteSet) mGetCode(addr accounts.Address) (*VersionedWrite[accounts.Code], bool) {
	return wsMemoGet(ws, ws.code, addr, CodePath)
}
func (ws *WriteSet) mGetCodeHash(addr accounts.Address) (*VersionedWrite[accounts.CodeHash], bool) {
	return wsMemoGet(ws, ws.codeHash, addr, CodeHashPath)
}
func (ws *WriteSet) mGetCodeSize(addr accounts.Address) (*VersionedWrite[int], bool) {
	return wsMemoGet(ws, ws.codeSize, addr, CodeSizePath)
}

func (ws *WriteSet) mGetStorage(addr accounts.Address, key accounts.StorageKey) (*VersionedWrite[uint256.Int], bool) {
	m := ws.memoFor(addr)
	if !m.innerKnown {
		mcHit(mcWSst)
		m.inner, m.innerKnown = ws.storage[addr], true
	}
	if m.inner == nil {
		return nil, false
	}
	mcHit(mcWSst)
	vw, ok := m.inner[key]
	return vw, ok
}

func (ws *WriteSet) mHas(h WriteHeader) bool {
	if ws == nil {
		return false
	}
	switch h.Path {
	case AddressPath:
		_, ok := ws.mGetAddress(h.Address)
		return ok
	case BalancePath:
		_, ok := ws.mGetBalance(h.Address)
		return ok
	case NoncePath:
		_, ok := ws.mGetNonce(h.Address)
		return ok
	case IncarnationPath:
		_, ok := ws.mGetIncarnation(h.Address)
		return ok
	case SelfDestructPath:
		_, ok := ws.mGetSelfDestruct(h.Address)
		return ok
	case CreateContractPath:
		_, ok := ws.mGetCreateContract(h.Address)
		return ok
	case CodePath:
		_, ok := ws.mGetCode(h.Address)
		return ok
	case CodeHashPath:
		_, ok := ws.mGetCodeHash(h.Address)
		return ok
	case CodeSizePath:
		_, ok := ws.mGetCodeSize(h.Address)
		return ok
	case StoragePath:
		_, ok := ws.mGetStorage(h.Address, h.Key)
		return ok
	}
	return ws.Has(h)
}

type rsMemo struct {
	gen        uint64
	addr       accounts.Address
	known, has uint16
	hdr        [memoPaths]ReadHeader
	inner      map[accounts.StorageKey]VersionedRead[uint256.Int]
	innerKnown bool
}

func (s *ReadSet) bump() { s.gen++ }

func (s *ReadSet) memoFor(addr accounts.Address) *rsMemo {
	m := &s.memo
	if m.gen != s.gen || m.addr != addr {
		*m = rsMemo{gen: s.gen, addr: addr}
	}
	return m
}

func rsMemoGet[T any](s *ReadSet, src map[accounts.Address]VersionedRead[T], addr accounts.Address, p AccountPath) (VersionedRead[T], bool) {
	m := s.memoFor(addr)
	bit := uint16(1) << p
	if m.known&bit != 0 && m.has&bit == 0 {
		return VersionedRead[T]{}, false
	}
	mcHit(mcRS)
	tr, ok := src[addr]
	m.known |= bit
	if ok {
		m.has |= bit
		m.hdr[p] = tr.ReadHeader
	}
	return tr, ok
}

func (s *ReadSet) mGetAddress(addr accounts.Address) (VersionedRead[AccountView], bool) {
	return rsMemoGet(s, s.address, addr, AddressPath)
}
func (s *ReadSet) mGetBalance(addr accounts.Address) (VersionedRead[uint256.Int], bool) {
	return rsMemoGet(s, s.balance, addr, BalancePath)
}
func (s *ReadSet) mGetNonce(addr accounts.Address) (VersionedRead[uint64], bool) {
	return rsMemoGet(s, s.nonce, addr, NoncePath)
}
func (s *ReadSet) mGetIncarnation(addr accounts.Address) (VersionedRead[uint64], bool) {
	return rsMemoGet(s, s.incarnation, addr, IncarnationPath)
}
func (s *ReadSet) mGetSelfDestruct(addr accounts.Address) (VersionedRead[bool], bool) {
	return rsMemoGet(s, s.selfDestruct, addr, SelfDestructPath)
}
func (s *ReadSet) mGetCreateContract(addr accounts.Address) (VersionedRead[bool], bool) {
	return rsMemoGet(s, s.createContract, addr, CreateContractPath)
}
func (s *ReadSet) mGetCode(addr accounts.Address) (VersionedRead[accounts.Code], bool) {
	return rsMemoGet(s, s.code, addr, CodePath)
}
func (s *ReadSet) mGetCodeHash(addr accounts.Address) (VersionedRead[accounts.CodeHash], bool) {
	return rsMemoGet(s, s.codeHash, addr, CodeHashPath)
}
func (s *ReadSet) mGetCodeSize(addr accounts.Address) (VersionedRead[int], bool) {
	return rsMemoGet(s, s.codeSize, addr, CodeSizePath)
}

func (s *ReadSet) mGetStorage(addr accounts.Address, key accounts.StorageKey) (VersionedRead[uint256.Int], bool) {
	m := s.memoFor(addr)
	if !m.innerKnown {
		mcHit(mcRSst)
		m.inner, m.innerKnown = s.storage[addr], true
	}
	if m.inner == nil {
		return VersionedRead[uint256.Int]{}, false
	}
	mcHit(mcRSst)
	tr, ok := m.inner[key]
	return tr, ok
}

func (s *ReadSet) mGetHeader(addr accounts.Address, path AccountPath, key accounts.StorageKey) (ReadHeader, bool) {
	if path == StoragePath {
		tr, ok := s.mGetStorage(addr, key)
		return tr.ReadHeader, ok
	}
	if int(path) >= memoPaths {
		return s.getHeader(addr, path, key)
	}
	m := s.memoFor(addr)
	bit := uint16(1) << path
	if m.known&bit != 0 {
		return m.hdr[path], m.has&bit != 0
	}
	h, ok := s.getHeader(addr, path, key)
	m.known |= bit
	if ok {
		m.has |= bit
		m.hdr[path] = h
	}
	return h, ok
}

func (j *journal) isDirty(addr accounts.Address) bool {
	if j.memoValid && j.memoAddr == addr {
		return j.memoDirty
	}
	mcHit(mcJ)
	_, d := j.dirties[addr]
	j.memoAddr, j.memoDirty, j.memoValid = addr, d, true
	return d
}

func (ibs *IntraBlockState) committedBaseGet(addr accounts.Address) (*accounts.Account, bool) {
	if ibs.cbMemoValid && ibs.cbMemoAddr == addr {
		return ibs.cbMemoAcc, true
	}
	mcHit(mcCB)
	acc, ok := ibs.committedBase[addr]
	if ok {
		ibs.cbMemoAddr, ibs.cbMemoAcc, ibs.cbMemoValid = addr, acc, true
	}
	return acc, ok
}
