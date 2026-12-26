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

package enode

import (
	"context"
	"encoding/binary"
	"net/netip"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/p2p/enr"
)

// TestDBFlushesRecordsOfVersion10 checks that a record with a non-canonical value, stored by a
// version that accepted it, does not make a reopened node database panic.
func TestDBFlushesRecordsOfVersion10(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "database")
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	id := PubkeyToIDV4(&key.PublicKey)
	ip := netip.AddrFrom4([4]byte{127, 0, 0, 1})

	// Sign the record by hand, because SignV4 refuses a value that is not canonical RLP.
	var r enr.Record
	r.Set(enr.ID("v4"))
	r.Set(enr.IPv4(ip.AsSlice()))
	r.Set(Secp256k1(key.PublicKey))
	r.Set(enr.UDP(30303))
	// "zz" sorts last, so its value is the last element of the content list.
	r.Set(enr.WithEntry("zz", uint(0)))
	content := r.AppendElements(nil)
	content[len(content)-1] = rlp.RawValue{0x81, 0x05}
	contentBlob, err := rlp.EncodeToBytes(content)
	require.NoError(t, err)
	sig, err := crypto.Sign(crypto.Keccak256(contentBlob), key)
	require.NoError(t, err)
	// Drop the recovery id, as SignV4 does.
	blob, err := rlp.EncodeToBytes(append([]any{sig[:len(sig)-1]}, content...))
	require.NoError(t, err)

	// Store the record, a recent pong and the version number as version 10, the last to accept it, did.
	db, err := OpenDBEx(ctx, path, "", log.Root())
	require.NoError(t, err)
	require.NoError(t, db.kv.Update(ctx, func(tx kv.RwTx) error {
		if err := tx.Put(kv.NodeRecords, nodeKey(id), blob); err != nil {
			return err
		}
		pong := binary.AppendVarint(nil, time.Now().Unix())
		if err := tx.Put(kv.Inodes, nodeItemKey(id, ip, dbNodePong), pong); err != nil {
			return err
		}
		return tx.Put(kv.Inodes, []byte(dbVersionKey), binary.AppendVarint(nil, 10))
	}))
	db.Close()

	db, err = OpenDBEx(ctx, path, "", log.Root())
	require.NoError(t, err)
	defer db.Close()
	require.NotPanics(t, func() {
		require.Nil(t, db.Node(id))
		require.Empty(t, db.QuerySeeds(10, time.Hour))
	})
}
