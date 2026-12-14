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

package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// A disabled domain loads no files, so a read of it cannot be answered from
// anything this node has. That is unreadable, and reporting it as not-found
// hands the caller a fact about the chain that no part of this node checked.
func TestDomainRoTx_ADisabledDomainIsUnreadableNotAbsent(t *testing.T) {
	cfg := statecfg.Schema.AccountsDomain
	cfg.Hist.IiCfg.Enabled = false
	db, d := testDbAndDomainOfStep(t, cfg, 16)

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	dt := d.beginForTests()
	defer dt.Close()

	key := []byte("any-key")

	_, _, _, err = dt.GetLatest(key, tx)
	require.ErrorIs(t, err, kv.ErrDomainUnreadable, "GetLatest must not answer absent")

	_, _, err = dt.GetAsOf(key, 1, tx)
	require.ErrorIs(t, err, kv.ErrDomainUnreadable, "GetAsOf must not answer absent")

	_, _, err = dt.GetLatestValSize(key, tx)
	require.ErrorIs(t, err, kv.ErrDomainUnreadable, "GetLatestValSize must not answer absent")
}

// An enabled domain with nothing in it still answers absent: the node holds the
// role, so a miss is a fact it is entitled to report.
func TestDomainRoTx_AnEnabledEmptyDomainAnswersAbsent(t *testing.T) {
	db, d := testDbAndDomain(t)

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	dt := d.beginForTests()
	defer dt.Close()

	_, _, found, err := dt.GetLatest([]byte("any-key"), tx)
	require.NoError(t, err)
	require.False(t, found)
}
