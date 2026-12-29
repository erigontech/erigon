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

package node

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/migrations"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/p2p"
)

var testNodeKey, _ = crypto.GenerateKey()

func testNodeConfig(t *testing.T) *nodecfg.Config {
	return &nodecfg.Config{
		Name: "test node",
		P2P:  p2p.Config{PrivateKey: testNodeKey},
		Dirs: datadir.New(t.TempDir()),
	}
}

// Tests that an empty protocol stack can be closed more than once.
func TestNodeCloseMultipleTimes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fix me on win please")
	}

	stack, err := New(t.Context(), testNodeConfig(t), log.New())
	if err != nil {
		t.Fatalf("failed to create protocol stack: %v", err)
	}
	stack.Close()

	// Ensure that a stopped node can be stopped again
	for i := range 3 {
		if err := stack.Close(); !errors.Is(err, ErrNodeStopped) {
			t.Fatalf("iter %d: stop failure mismatch: have %v, want %v", i, err, ErrNodeStopped)
		}
	}
}

func TestNodeStartMultipleTimes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fix me on win please")
	}

	stack, err := New(t.Context(), testNodeConfig(t), log.New())
	if err != nil {
		t.Fatalf("failed to create protocol stack: %v", err)
	}

	// Ensure that a node can be successfully started, but only once
	if err := stack.Start(); err != nil {
		t.Fatalf("failed to start node: %v", err)
	}
	if err := stack.Start(); !errors.Is(err, ErrNodeRunning) {
		t.Fatalf("start failure mismatch: have %v, want %v ", err, ErrNodeRunning)
	}
	// Ensure that a node can be stopped, but only once
	if err := stack.Close(); err != nil {
		t.Fatalf("failed to stop node: %v", err)
	}
	if err := stack.Close(); !errors.Is(err, ErrNodeStopped) {
		t.Fatalf("stop failure mismatch: have %v, want %v ", err, ErrNodeStopped)
	}
}

// Tests that if the data dir is already in use, an appropriate error is returned.
func TestNodeUsedDataDir(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	if runtime.GOOS == "windows" {
		t.Skip("fix me on win please")
	}

	// Create a temporary folder to use as the data directory
	dir := t.TempDir()

	synctest.Test(t, func(t *testing.T) {
		// Create a new node based on the data directory
		original, originalErr := New(t.Context(), &nodecfg.Config{Dirs: datadir.New(dir)}, log.New())
		if originalErr != nil {
			t.Fatalf("failed to create original protocol stack: %v", originalErr)
		}
		defer original.Close()
		if err := original.Start(); err != nil {
			t.Fatalf("failed to start original protocol stack: %v", err)
		}

		// Create a second node based on the same data directory and ensure failure
		if _, err := New(t.Context(), &nodecfg.Config{Dirs: datadir.New(dir)}, log.New()); !errors.Is(err, datadir.ErrDataDirLocked) {
			t.Fatalf("duplicate datadir failure mismatch: have %v, want %v", err, datadir.ErrDataDirLocked)
		}
	})
}

func TestNodeRenamesOldVersionsOnlyUnderLock(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	oldPath := filepath.Join(dirs.Snap, "v1-000000-000500-headers.seg")
	require.NoError(t, os.WriteFile(oldPath, nil, 0o644))

	l, locked, err := datadir.TryFlock(dirs)
	require.NoError(t, err)
	require.True(t, locked)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = New(ctx, &nodecfg.Config{Dirs: dirs}, log.New())
	require.ErrorIs(t, err, context.Canceled)
	require.FileExists(t, oldPath)
	require.NoError(t, l.Unlock())

	stack, err := New(t.Context(), &nodecfg.Config{Dirs: dirs}, log.New())
	require.NoError(t, err)
	defer stack.Close()
	require.NoFileExists(t, oldPath)
	require.FileExists(t, filepath.Join(dirs.Snap, "v1.0-000000-000500-headers.seg"))
}

// Tests whether a Lifecycle can be registered.
func TestLifecycleRegistry_Successful(t *testing.T) {
	stack, err := New(t.Context(), testNodeConfig(t), log.New())
	if err != nil {
		t.Fatalf("failed to create protocol stack: %v", err)
	}
	defer stack.Close()

	noop := NewNoop()
	stack.RegisterLifecycle(noop)

	if !containsLifecycle(stack.lifecycles, noop) {
		t.Fatalf("lifecycle was not properly registered on the node, %v", err)
	}
}

// Tests whether a service's protocols can be registered properly on the node's p2p server.
func TestRegisterProtocols(t *testing.T) {
	t.Skip("adjust to p2p sentry")
	// TODO
}

// This test checks that open databases are closed with node.
func TestNodeCloseClosesDB(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fix me on win please")
	}

	logger := log.New()
	stack, _ := New(t.Context(), testNodeConfig(t), logger)
	defer stack.Close()

	db, err := OpenDatabase(t.Context(), stack.Config(), dbcfg.SentryDB, "", false, logger)
	if err != nil {
		t.Fatal("can't open DB:", err)
	}
	if err = db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.Inodes, []byte("testK"), []byte{})
	}); err != nil {
		t.Fatal("can't Put on open DB:", err)
	}

	stack.Close()
	//if err = db.Update(t.Context(), func(tx kv.RwTx) error {
	//	return tx.Put(kv.Inodes, []byte("testK"), []byte{})
	//}); err == nil {
	//	t.Fatal("Put succeeded after node is closed")
	//}
}

// This test checks that OpenDatabase can be used from within a Lifecycle Start method.
func TestNodeOpenDatabaseFromLifecycleStart(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fix me on win please")
	}

	logger := log.New()
	stack, err := New(t.Context(), testNodeConfig(t), logger)
	require.NoError(t, err)
	defer stack.Close()

	var db kv.RwDB
	stack.RegisterLifecycle(&InstrumentedService{
		startHook: func() {
			db, err = OpenDatabase(t.Context(), stack.Config(), dbcfg.SentryDB, "", false, logger)
			if err != nil {
				t.Fatal("can't open DB:", err)
			}
		},
		stopHook: func() {
			db.Close()
		},
	})

	stack.Start() //nolint:errcheck
	stack.Close()
}

// This test checks that OpenDatabase can be used from within a Lifecycle Stop method.
func TestNodeOpenDatabaseFromLifecycleStop(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fix me on win please")
	}

	logger := log.New()
	stack, _ := New(t.Context(), testNodeConfig(t), logger)
	defer stack.Close()

	stack.RegisterLifecycle(&InstrumentedService{
		stopHook: func() {
			db, err := OpenDatabase(t.Context(), stack.Config(), dbcfg.ChainDB, "", false, logger)
			if err != nil {
				t.Fatal("can't open DB:", err)
			}
			db.Close()
		},
	})

	stack.Start() //nolint:errcheck
	stack.Close()
}

// Tests that registered Lifecycles get started and stopped correctly.
func TestLifecycleLifeCycle(t *testing.T) {
	stack, _ := New(t.Context(), testNodeConfig(t), log.New())
	defer stack.Close()

	started := make(map[string]bool)
	stopped := make(map[string]bool)

	// Create a batch of instrumented services
	lifecycles := map[string]Lifecycle{
		"A": &InstrumentedService{
			startHook: func() { started["A"] = true },
			stopHook:  func() { stopped["A"] = true },
		},
		"B": &InstrumentedService{
			startHook: func() { started["B"] = true },
			stopHook:  func() { stopped["B"] = true },
		},
		"C": &InstrumentedService{
			startHook: func() { started["C"] = true },
			stopHook:  func() { stopped["C"] = true },
		},
	}
	// register lifecycles on node
	for _, lifecycle := range lifecycles {
		stack.RegisterLifecycle(lifecycle)
	}
	// Start the node and check that all services are running
	if err := stack.Start(); err != nil {
		t.Fatalf("failed to start protocol stack: %v", err)
	}
	for id := range lifecycles {
		if !started[id] {
			t.Fatalf("service %s: freshly started service not running", id)
		}
		if stopped[id] {
			t.Fatalf("service %s: freshly started service already stopped", id)
		}
	}
	// Stop the node and check that all services have been stopped
	if err := stack.Close(); err != nil {
		t.Fatalf("failed to stop protocol stack: %v", err)
	}
	for id := range lifecycles {
		if !stopped[id] {
			t.Fatalf("service %s: freshly terminated service still running", id)
		}
	}
}

// Tests that if a Lifecycle fails to start, all others started before it will be
// shut down.
func TestLifecycleStartupError(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fix me on win please")
	}

	stack, err := New(t.Context(), testNodeConfig(t), log.New())
	if err != nil {
		t.Fatalf("failed to create protocol stack: %v", err)
	}
	defer stack.Close()

	started := make(map[string]bool)
	stopped := make(map[string]bool)

	// Create a batch of instrumented services
	lifecycles := map[string]Lifecycle{
		"A": &InstrumentedService{
			startHook: func() { started["A"] = true },
			stopHook:  func() { stopped["A"] = true },
		},
		"B": &InstrumentedService{
			startHook: func() { started["B"] = true },
			stopHook:  func() { stopped["B"] = true },
		},
		"C": &InstrumentedService{
			startHook: func() { started["C"] = true },
			stopHook:  func() { stopped["C"] = true },
		},
	}
	// register lifecycles on node
	for _, lifecycle := range lifecycles {
		stack.RegisterLifecycle(lifecycle)
	}

	// Register a service that fails to construct itself
	failure := errors.New("fail")
	failer := &InstrumentedService{start: failure}
	stack.RegisterLifecycle(failer)

	// Start the protocol stack and ensure all started services stop
	if err := stack.Start(); !errors.Is(err, failure) {
		t.Fatalf("stack startup failure mismatch: have %v, want %v", err, failure)
	}
	for id := range lifecycles {
		if started[id] && !stopped[id] {
			t.Fatalf("service %s: started but not stopped", id)
		}
		delete(started, id)
		delete(stopped, id)
	}
}

// Tests that even if a registered Lifecycle fails to shut down cleanly, it does
// not influence the rest of the shutdown invocations.
func TestLifecycleTerminationGuarantee(t *testing.T) {
	stack, err := New(t.Context(), testNodeConfig(t), log.New())
	if err != nil {
		t.Fatalf("failed to create protocol stack: %v", err)
	}
	defer stack.Close()

	started := make(map[string]bool)
	stopped := make(map[string]bool)

	// Create a batch of instrumented services
	lifecycles := map[string]Lifecycle{
		"A": &InstrumentedService{
			startHook: func() { started["A"] = true },
			stopHook:  func() { stopped["A"] = true },
		},
		"B": &InstrumentedService{
			startHook: func() { started["B"] = true },
			stopHook:  func() { stopped["B"] = true },
		},
		"C": &InstrumentedService{
			startHook: func() { started["C"] = true },
			stopHook:  func() { stopped["C"] = true },
		},
	}
	// register lifecycles on node
	for _, lifecycle := range lifecycles {
		stack.RegisterLifecycle(lifecycle)
	}

	// Register a service that fails to shot down cleanly
	failure := errors.New("fail")
	failer := &InstrumentedService{stop: failure}
	stack.RegisterLifecycle(failer)

	// Start the protocol stack, and ensure that a failing shut down terminates all
	// Start the stack and make sure all is online
	if err1 := stack.Start(); err1 != nil {
		t.Fatalf("failed to start protocol stack: %v", err1)
	}
	for id := range lifecycles {
		if !started[id] {
			t.Fatalf("service %s: service not running", id)
		}
		if stopped[id] {
			t.Fatalf("service %s: service already stopped", id)
		}
	}
	// Stop the stack, verify failure and check all terminations
	err = stack.Close()
	if stopErr, ok := errors.AsType[*StopError](err); !ok {
		t.Fatalf("termination failure mismatch: have %v, want StopError", err)
	} else {
		failer := reflect.TypeFor[*InstrumentedService]()
		if !errors.Is(stopErr.Services[failer], failure) {
			t.Fatalf("failer termination failure mismatch: have %v, want %v", stopErr.Services[failer], failure)
		}
		if len(stopErr.Services) != 1 {
			t.Fatalf("failure count mismatch: have %d, want %d", len(stopErr.Services), 1)
		}
	}
	for id := range lifecycles {
		if !stopped[id] {
			t.Fatalf("service %s: service not terminated", id)
		}
		delete(started, id)
		delete(stopped, id)
	}
}

func TestOpenDatabaseStampsSchemaVersionOnRecreatedChaindata(t *testing.T) {
	logger := log.New()
	cfg := testNodeConfig(t)
	requireSchemaVersion := func() {
		t.Helper()
		db, err := OpenDatabase(t.Context(), cfg, dbcfg.ChainDB, "", false, logger)
		require.NoError(t, err)
		defer db.Close()
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			major, minor, _, ok, err := rawdb.ReadDBSchemaVersion(tx)
			require.True(t, ok, "binaries at an older schema must refuse this chaindata")
			require.Equal(t, kv.DBSchemaVersion.Major, major)
			require.Equal(t, kv.DBSchemaVersion.Minor, minor)
			return err
		}))
	}
	requireSchemaVersion()
	require.NoError(t, dir.RemoveAll(cfg.Dirs.Chaindata)) // a downgrade removes chaindata; the migrations DB stays
	requireSchemaVersion()
}

func TestOpenDatabaseUpgradesDomainValsExclusively(t *testing.T) {
	const holdPathEnv = "ERIGON_TEST_HOLD_CHAINDATA"
	if path := os.Getenv(holdPathEnv); path != "" {
		db := mdbx.New(dbcfg.ChainDB, log.New()).Path(path).Accede(true).MustOpen()
		defer db.Close()
		fmt.Println("holding")
		_, _ = io.Copy(io.Discard, os.Stdin)
		return
	}
	logger := log.New()
	cfg := testNodeConfig(t)
	open := func() (kv.RwDB, error) {
		return OpenDatabase(t.Context(), cfg, dbcfg.ChainDB, "", false, logger)
	}
	db, err := open() // applies all migrations
	require.NoError(t, err)
	db.Close()
	require.NoError(t, dir.RemoveAll(cfg.Dirs.Chaindata))
	step := binary.BigEndian.AppendUint64(nil, ^uint64(1))
	db = mdbx.New(dbcfg.ChainDB, logger).Path(cfg.Dirs.Chaindata).WithTableCfg(mdbxtest.LegacyDomainVals).MustOpen()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.TblAccountVals, []byte("addr"), append(step, 42))
	}))

	holder := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
	holder.Env = append(os.Environ(), holdPathEnv+"="+cfg.Dirs.Chaindata)
	stdin, err := holder.StdinPipe()
	require.NoError(t, err)
	stdout, err := holder.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, holder.Start())
	out := bufio.NewReader(stdout)
	for line := ""; strings.TrimSpace(line) != "holding"; { // the child may log first
		line, err = out.ReadString('\n')
		require.NoError(t, err)
	}
	db.Close()

	_, err = open()
	require.ErrorContains(t, err, "stop rpcdaemon")

	require.NoError(t, stdin.Close())
	require.NoError(t, holder.Wait())
	db, err = open()
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		v, err := tx.GetOne(kv.TblAccountVals, append(step, "addr"...))
		require.Equal(t, []byte{42}, v)
		return err
	}))
}

func TestOpenDatabaseClosesDBAfterFailedUpgrade(t *testing.T) {
	logger := log.New()
	cfg := testNodeConfig(t)
	opts := mdbx.New(dbcfg.ChainDB, logger).Path(cfg.Dirs.Chaindata).PageSize(16 * datasize.KB)
	db := opts.WithTableCfg(mdbxtest.LegacyDomainVals).MustOpen()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.TblCodeVals, make([]byte, 4200), []byte{42}) // longer than the upgrade can sort
	}))
	db.Close()
	_, err := OpenDatabase(t.Context(), cfg, dbcfg.ChainDB, "", false, logger)
	require.ErrorContains(t, err, "upgrade table")
	db, err = opts.Exclusive(true).Open(t.Context())
	require.NoError(t, err)
	db.Close()
}

func TestOpenDatabaseUpgradesTxLookupExclusively(t *testing.T) {
	const holdPathEnv = "ERIGON_TEST_HOLD_TXLOOKUP_CHAINDATA"
	if path := os.Getenv(holdPathEnv); path != "" {
		db := mdbx.New(dbcfg.ChainDB, log.New()).Path(path).Accede(true).MustOpen()
		defer db.Close()
		fmt.Println("holding")
		_, _ = io.Copy(io.Discard, os.Stdin)
		return
	}
	for name, makeOld := range map[string]func(tx kv.RwTx) error{
		"old keys": func(tx kv.RwTx) error {
			return tx.Put(kv.TxLookup, make([]byte, length.Hash), make([]byte, 16))
		},
		"old version, empty table": func(tx kv.RwTx) error {
			v := binary.BigEndian.AppendUint32(nil, kv.DBSchemaVersion.Major)
			v = binary.BigEndian.AppendUint32(v, kv.DBSchemaVersion.Minor-1)
			return tx.Put(kv.DatabaseInfo, kv.DBSchemaVersionKey, append(v, 0, 0, 0, 0))
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testNodeConfig(t)
			open := func() (kv.RwDB, error) {
				return OpenDatabase(t.Context(), cfg, dbcfg.ChainDB, "", false, log.New())
			}
			db, err := open() // applies all migrations
			require.NoError(t, err)
			require.NoError(t, db.Update(t.Context(), makeOld))

			holder := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestOpenDatabaseUpgradesTxLookupExclusively$")
			holder.Env = append(os.Environ(), holdPathEnv+"="+cfg.Dirs.Chaindata)
			stdin, err := holder.StdinPipe()
			require.NoError(t, err)
			stdout, err := holder.StdoutPipe()
			require.NoError(t, err)
			require.NoError(t, holder.Start())
			out := bufio.NewReader(stdout)
			for line := ""; strings.TrimSpace(line) != "holding"; { // the child may log first
				line, err = out.ReadString('\n')
				require.NoError(t, err)
			}
			db.Close()

			if db, err = open(); err == nil {
				db.Close()
			}
			require.Error(t, err, "upgraded a chaindata that another process has open")

			require.NoError(t, stdin.Close())
			require.NoError(t, holder.Wait())
			db, err = open()
			require.NoError(t, err)
			defer db.Close()
			needsUpgrade, err := migrations.NeedsUpgrade(db)
			require.NoError(t, err)
			require.False(t, needsUpgrade)
		})
	}
}
