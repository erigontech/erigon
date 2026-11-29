package state

import (
	"github.com/erigontech/erigon/execution/types/accounts"
)

// ProbeStaleReads visits every read of rs that fails validation at txIdx, without stopping at the first.
// writer is the cell's current version (UnknownVersion when no cell resolves); dep reports an Estimate cell.
func (vm *VersionMap) ProbeStaleReads(txIdx int, rs ReadSet, visit func(addr accounts.Address, path AccountPath, read, writer Version, dep bool)) {
	check := func(rv, wv Version) VersionValidity {
		if rv != wv {
			return VersionInvalid
		}
		return VersionValid
	}
	onPath := func(addr accounts.Address, path AccountPath, hdr ReadHeader) {
		if (hdr.Version.TxIndex == originIndex || hdr.Source == StorageRead && hdr.Version == UnknownVersion) && vm.hasNoCells(addr, path) {
			return
		}
		rr := vm.ReadStatus(addr, path, accounts.NilKey, txIdx)
		if vm.validateReadImpl(txIdx, addr, path, accounts.NilKey, hdr.Source, hdr.Version, rr, check, false, "", false) != VersionValid {
			visit(addr, path, hdr.Version, rr.Version(), rr.Status() == MVReadResultDependency)
		}
	}
	for a, tr := range rs.address {
		onPath(a, AddressPath, tr.ReadHeader)
	}
	for a, tr := range rs.balance {
		onPath(a, BalancePath, tr.ReadHeader)
	}
	for a, tr := range rs.nonce {
		onPath(a, NoncePath, tr.ReadHeader)
	}
	for a, tr := range rs.incarnation {
		onPath(a, IncarnationPath, tr.ReadHeader)
	}
	for a, tr := range rs.codeHash {
		onPath(a, CodeHashPath, tr.ReadHeader)
	}
	for a, inner := range rs.storage {
		quiet := vm.hasNoCells(a, StoragePath)
		for k, tr := range inner {
			if quiet && tr.Version.TxIndex == originIndex {
				continue
			}
			_, rr, _, wipe := liveStorageValue(vm, a, k, txIdx)
			if wipe == wipeCreate && rr.resolved() && tr.Version.TxIndex == originIndex && tr.Val.IsZero() {
				continue
			}
			if vm.validateReadImpl(txIdx, a, StoragePath, k, tr.Source, tr.Version, rr, check, false, "", false) != VersionValid {
				visit(a, StoragePath, tr.Version, rr.Version(), rr.Status() == MVReadResultDependency)
			}
		}
	}
	for a, tr := range rs.selfDestruct {
		onPath(a, SelfDestructPath, tr.ReadHeader)
	}
	for a, tr := range rs.createContract {
		onPath(a, CreateContractPath, tr.ReadHeader)
	}
	for a, tr := range rs.code {
		onPath(a, CodePath, tr.ReadHeader)
	}
	for a, tr := range rs.codeSize {
		onPath(a, CodeSizePath, tr.ReadHeader)
	}
}
