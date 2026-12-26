package state

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestWriteSetSnapshotDropsAccountFieldsOfDestructed(t *testing.T) {
	t.Parallel()
	live := accounts.InternAddress(common.HexToAddress("0x01"))
	gone := accounts.InternAddress(common.HexToAddress("0x02"))
	key := accounts.InternKey(common.HexToHash("0x03"))
	var ws WriteSet
	for _, a := range []accounts.Address{live, gone} {
		ws.SetAddress(a, &VersionedWrite[*accounts.Account]{WriteHeader: WriteHeader{Address: a, Path: AddressPath}, Val: &accounts.Account{}})
		ws.SetBalance(a, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: a, Path: BalancePath}, Val: *uint256.NewInt(7)})
		ws.SetNonce(a, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: a, Path: NoncePath}, Val: 1})
		ws.SetIncarnation(a, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: a, Path: IncarnationPath}, Val: 2})
		ws.SetCreateContract(a, &VersionedWrite[bool]{WriteHeader: WriteHeader{Address: a, Path: CreateContractPath}, Val: true})
		ws.SetCode(a, &VersionedWrite[accounts.Code]{WriteHeader: WriteHeader{Address: a, Path: CodePath}})
		ws.SetCodeHash(a, &VersionedWrite[accounts.CodeHash]{WriteHeader: WriteHeader{Address: a, Path: CodeHashPath}})
		ws.SetCodeSize(a, &VersionedWrite[int]{WriteHeader: WriteHeader{Address: a, Path: CodeSizePath}, Val: 1})
		ws.SetStorage(a, key, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: a, Path: StoragePath, Key: key}, Val: *uint256.NewInt(9)})
	}
	ws.SetSelfDestruct(live, &VersionedWrite[bool]{WriteHeader: WriteHeader{Address: live, Path: SelfDestructPath}, Val: false})
	ws.SetSelfDestruct(gone, &VersionedWrite[bool]{WriteHeader: WriteHeader{Address: gone, Path: SelfDestructPath}, Val: true})

	out := ws.Snapshot()

	paths := func(a accounts.Address) []AccountPath {
		var ps []AccountPath
		for h := range out.AllHeaders() {
			if h.Address == a {
				ps = append(ps, h.Path)
			}
		}
		return ps
	}
	require.ElementsMatch(t, []AccountPath{AddressPath, BalancePath, NoncePath, IncarnationPath, SelfDestructPath,
		CreateContractPath, CodePath, CodeHashPath, CodeSizePath, StoragePath}, paths(live))
	require.ElementsMatch(t, []AccountPath{BalancePath, IncarnationPath, SelfDestructPath, CreateContractPath, StoragePath}, paths(gone))

	bal, ok := out.GetBalance(gone)
	require.True(t, ok)
	require.NotSame(t, ws.balance[gone], bal)
}
