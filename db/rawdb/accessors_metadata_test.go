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

package rawdb_test

import (
	"bytes"
	"encoding/json"
	"runtime"
	"testing"
	"weak"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types"
)

type testL2Config struct {
	Stack string `json:"stack"`
}

func (c *testL2Config) Name() string { return c.Stack }

func (c *testL2Config) ResolveRules(l2Version, blockNum, blockTime uint64, r *chain.Rules) {}

func TestChainConfigL2JSONRoundTrip(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	hash := common.Hash{1}

	cfg := &chain.Config{L2: &testL2Config{Stack: "testl2"}}
	require.NoError(t, rawdb.WriteChainConfig(tx, hash, cfg))

	got, err := rawdb.ReadChainConfig(tx, hash)
	require.NoError(t, err)
	require.JSONEq(t, `{"stack":"testl2"}`, string(got.L2JSON))
	require.True(t, got.IsL2())
}

func TestChainConfigL2JSONNullBackfill(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	hash := common.Hash{2}

	cfg := &chain.Config{L2JSON: []byte("null"), L2: &testL2Config{Stack: "testl2"}}
	require.NoError(t, rawdb.WriteChainConfig(tx, hash, cfg))

	got, err := rawdb.ReadChainConfig(tx, hash)
	require.NoError(t, err)
	require.JSONEq(t, `{"stack":"testl2"}`, string(got.L2JSON))
	require.True(t, got.IsL2())
}

// A stored Polygon config must fail loudly: chain.Config has no Bor field to
// rehydrate into, so accepting it would run the chain under the wrong rules.
func TestChainConfigRejectsStoredBorSection(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	hash := common.Hash{2}

	require.NoError(t, tx.Put(kv.ConfigTable, hash[:], []byte(`{"chainId":137,"bor":{"sprint":{"0":64}}}`)))

	_, err := rawdb.ReadChainConfig(tx, hash)
	require.ErrorContains(t, err, "Polygon is not supported")
}

func TestChainConfigAcceptsNullBorSection(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	hash := common.Hash{3}

	require.NoError(t, tx.Put(kv.ConfigTable, hash[:], []byte(`{"chainId":1,"bor":null}`)))

	got, err := rawdb.ReadChainConfig(tx, hash)
	require.NoError(t, err)
	require.NotNil(t, got)
}

// A spec with no difficulty must still be readable back: the field is
// gencodec:"required", so storing it as null makes ReadGenesis fail.
func TestGenesisWithoutDifficultyRoundTrip(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)

	spec := &types.Genesis{Config: chain.AllProtocolChanges}
	require.NoError(t, rawdb.WriteGenesisIfNotExist(tx, spec))

	got, err := rawdb.ReadGenesis(tx)
	require.NoError(t, err)
	require.Equal(t, params.GenesisDifficulty, got.Difficulty)
}

func TestWriteGenesisDoesNotMutateSpec(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)

	spec := &types.Genesis{Config: chain.AllProtocolChanges}
	require.NoError(t, rawdb.WriteGenesisIfNotExist(tx, spec))

	require.Nil(t, spec.Difficulty)
}

// txScopedGetter hands out a fresh buffer per GetOne, as a database page that is valid only inside its transaction.
type txScopedGetter struct {
	kv.Getter
	val  []byte
	last weak.Pointer[byte]
}

func (g *txScopedGetter) GetOne(string, []byte) ([]byte, error) {
	v := bytes.Clone(g.val)
	g.last = weak.Make(&v[0])
	return v, nil
}

func TestMetadataReadersDoNotRetainTheDBValue(t *testing.T) {
	genesis, err := json.Marshal(&types.Genesis{Config: chain.AllProtocolChanges, Difficulty: params.GenesisDifficulty})
	require.NoError(t, err)
	for name, tc := range map[string]struct {
		val  []byte
		read func(kv.Getter) error
	}{
		"chain config": {[]byte(`{"chainId":1,"chainName":"test"}`), func(g kv.Getter) error {
			_, err := rawdb.ReadChainConfig(g, common.Hash{})
			return err
		}},
		"genesis": {genesis, func(g kv.Getter) error {
			_, err := rawdb.ReadGenesis(g)
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			g := &txScopedGetter{val: tc.val}
			require.NoError(t, tc.read(g))
			runtime.GC()
			require.Nil(t, g.last.Value(), "the value outlived the read: the database may unmap it while it is still referenced")
		})
	}
}
