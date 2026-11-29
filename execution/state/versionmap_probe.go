package state

import (
	"strings"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// StubReadThrough lets a run read a finished but unvalidated write instead of aborting on it (measurement stub).
var StubReadThrough = strings.Contains(dbg.EnvString("BALOF_STUB", ""), "rt")

// ProbeStaleReads visits every read of rs that fails validation at txIdx, without stopping at the first.
// writer is the cell's current version; dep reports an Estimate cell; same reports a resolved cell that holds the value read.
func (vm *VersionMap) ProbeStaleReads(txIdx int, rs ReadSet, visit func(addr accounts.Address, path AccountPath, read, writer Version, dep, same bool)) {
	check := func(rv, wv Version) VersionValidity {
		if rv != wv {
			return VersionInvalid
		}
		return VersionValid
	}
	onPath := func(addr accounts.Address, path AccountPath, hdr ReadHeader, same func() bool) {
		if (hdr.Version.TxIndex == originIndex || hdr.Source == StorageRead && hdr.Version == UnknownVersion) && vm.hasNoCells(addr, path) {
			return
		}
		rr := vm.ReadStatus(addr, path, accounts.NilKey, txIdx)
		if vm.validateReadImpl(txIdx, addr, path, accounts.NilKey, hdr.Source, hdr.Version, rr, check, false, "", false) != VersionValid {
			visit(addr, path, hdr.Version, rr.Version(), rr.Status() == MVReadResultDependency, rr.resolved() && same != nil && same())
		}
	}
	for a, tr := range rs.address {
		onPath(a, AddressPath, tr.ReadHeader, nil)
	}
	for a, tr := range rs.balance {
		onPath(a, BalancePath, tr.ReadHeader, func() bool { v, _, ok := vm.ReadBalance(a, txIdx); return ok && v == tr.Val })
	}
	for a, tr := range rs.nonce {
		onPath(a, NoncePath, tr.ReadHeader, func() bool { v, _, ok := vm.ReadNonce(a, txIdx); return ok && v == tr.Val })
	}
	for a, tr := range rs.incarnation {
		onPath(a, IncarnationPath, tr.ReadHeader, func() bool { v, _, ok := vm.ReadIncarnation(a, txIdx); return ok && v == tr.Val })
	}
	for a, tr := range rs.codeHash {
		onPath(a, CodeHashPath, tr.ReadHeader, func() bool { v, _, ok := vm.ReadCodeHash(a, txIdx); return ok && v == tr.Val })
	}
	for a, inner := range rs.storage {
		quiet := vm.hasNoCells(a, StoragePath)
		for k, tr := range inner {
			if quiet && tr.Version.TxIndex == originIndex {
				continue
			}
			cur, rr, live, wipe := liveStorageValue(vm, a, k, txIdx)
			if wipe == wipeCreate && rr.resolved() && tr.Version.TxIndex == originIndex && tr.Val.IsZero() {
				continue
			}
			if vm.validateReadImpl(txIdx, a, StoragePath, k, tr.Source, tr.Version, rr, check, false, "", false) != VersionValid {
				visit(a, StoragePath, tr.Version, rr.Version(), rr.Status() == MVReadResultDependency, live && rr.resolved() && cur == tr.Val)
			}
		}
	}
	for a, tr := range rs.selfDestruct {
		onPath(a, SelfDestructPath, tr.ReadHeader, nil)
	}
	for a, tr := range rs.createContract {
		onPath(a, CreateContractPath, tr.ReadHeader, nil)
	}
	for a, tr := range rs.code {
		onPath(a, CodePath, tr.ReadHeader, nil)
	}
	for a, tr := range rs.codeSize {
		onPath(a, CodeSizePath, tr.ReadHeader, func() bool { v, _, ok := vm.ReadCodeSize(a, txIdx); return ok && v == tr.Val })
	}
}
