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

package eth

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/node/ethconfig"
)

func TestStartAdvisesChaindataRemovalOnlyOnCorruption(t *testing.T) {
	hash := common.HexToHash("0xb0b0")
	for _, tc := range []struct {
		name, config, cause string
		advise              bool
	}{
		{"polygon", `{"chainId":137,"bor":{"period":{}}}`, "Polygon is not supported", false},
		{"wrong_type", `{"chainId":"x"}`, "invalid chain config JSON", false},
		{"truncated_json", `{`, "invalid chain config JSON", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, tx := mdbxtest.NewTestTx(t)
			require.NoError(t, rawdb.WriteCanonicalHash(tx, hash, 0))
			require.NoError(t, tx.Put(kv.ConfigTable, hash[:], []byte(tc.config)))
			_, err := resolveChainIdentity(tx, &ethconfig.Config{})
			require.ErrorContains(t, err, tc.cause)
			if tc.advise {
				require.ErrorContains(t, err, "remove the chaindata directory")
			} else {
				require.NotContains(t, err.Error(), "remove the chaindata directory")
			}
		})
	}
}
