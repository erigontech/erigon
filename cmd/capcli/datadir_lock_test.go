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

package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/execution/chain/networkname"
)

type runner interface{ Run(context.Context) error }

func TestCommandsRefuseALockedDatadir(t *testing.T) {
	var mu sync.Mutex
	var requested []string
	offline := recordingTransport(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		requested = append(requested, r.URL.Host)
		return nil, errors.New("no network in this test")
	})
	originalTransport, originalClient := http.DefaultTransport, http.DefaultClient
	http.DefaultTransport, http.DefaultClient = offline, &http.Client{Transport: offline}
	t.Cleanup(func() { http.DefaultTransport, http.DefaultClient = originalTransport, originalClient })

	chain := chainCfg{Chain: networkname.Mainnet}
	commands := map[string]func(outputFolder) runner{
		"chain": func(o outputFolder) runner {
			return &Chain{chainCfg: chain, outputFolder: o, withSentinel: withSentinel{Sentinel: "localhost:1"}}
		},
		"chain/invalid-sentinel": func(o outputFolder) runner {
			// An empty target makes grpc.Dial fail synchronously if called before the lock check.
			return &Chain{chainCfg: chain, outputFolder: o}
		},
		"chain-endpoint": func(o outputFolder) runner {
			return &ChainEndpoint{chainCfg: chain, outputFolder: o, Endpoint: "http://localhost:1"}
		},
		"dump-snapshots": func(o outputFolder) runner {
			return &DumpSnapshots{chainCfg: chain, outputFolder: o}
		},
		"check-snapshots": func(o outputFolder) runner {
			return &CheckSnapshots{chainCfg: chain, outputFolder: o}
		},
		"loop-snapshots": func(o outputFolder) runner {
			return &LoopSnapshots{chainCfg: chain, outputFolder: o}
		},
		"retrieve-historical-state": func(o outputFolder) runner {
			return &RetrieveHistoricalState{chainCfg: chain, outputFolder: o}
		},
		"blob-archive-store-check": func(o outputFolder) runner {
			return &BlobArchiveStoreCheck{chainCfg: chain, outputFolder: o}
		},
		"dump-blobs-snapshots": func(o outputFolder) runner {
			return &DumpBlobsSnapshots{chainCfg: chain, outputFolder: o, To: 1}
		},
		"check-blobs-snapshots": func(o outputFolder) runner {
			return &CheckBlobsSnapshots{chainCfg: chain, outputFolder: o}
		},
		"check-blobs-snapshots-count": func(o outputFolder) runner {
			return &CheckBlobsSnapshotsCount{chainCfg: chain, outputFolder: o}
		},
		"dump-blobs-snapshots-to-store": func(o outputFolder) runner {
			return &DumpBlobsSnapshotsToStore{chainCfg: chain, outputFolder: o}
		},
		"dump-state-snapshots": func(o outputFolder) runner {
			return &DumpStateSnapshots{chainCfg: chain, outputFolder: o, To: 1}
		},
	}
	for name, newCommand := range commands {
		t.Run(name, func(t *testing.T) {
			dirs := datadir.Open(t.TempDir())
			unlock, err := dirs.TryFlock()
			require.NoError(t, err)
			defer unlock()

			err = newCommand(outputFolder{Datadir: dirs.DataDir}).Run(t.Context())
			require.ErrorIs(t, err, datadir.ErrDataDirLocked)
			entries, err := os.ReadDir(dirs.DataDir)
			require.NoError(t, err)
			require.Len(t, entries, 1, "only the lock file may exist")
			require.Equal(t, "LOCK", entries[0].Name())
		})
	}
	require.Empty(t, requested)
}

func TestCaplinWriterBlocksDatadirLock(t *testing.T) {
	dirs := datadir.Open(t.TempDir())
	releaseWriter, err := dirs.TryCaplinFlock()
	require.NoError(t, err)

	unlock, err := tryLockDatadir(dirs)
	releaseWriter()
	if unlock != nil {
		defer unlock()
	}
	require.ErrorIs(t, err, datadir.ErrDataDirLocked)
	require.ErrorContains(t, err, "stop Caplin")
	for range 2 {
		release, err := tryLockDatadir(dirs)
		require.NoError(t, err)
		release()
	}
}

func TestDatadirLockFailureIsNotReportedAsARunningNode(t *testing.T) {
	commands := map[string]func(outputFolder) runner{
		"dump-snapshots": func(o outputFolder) runner {
			return &DumpSnapshots{chainCfg: chainCfg{Chain: networkname.Mainnet}, outputFolder: o}
		},
		"blob-archive-store-fill": func(o outputFolder) runner {
			return &BlobArchiveStoreFill{chainCfg: chainCfg{Chain: networkname.Mainnet}, outputFolder: o, DryRun: true}
		},
	}
	for name, newCommand := range commands {
		t.Run(name, func(t *testing.T) {
			datadirPath := filepath.Join(t.TempDir(), "file")
			require.NoError(t, os.WriteFile(datadirPath, nil, 0o644))

			err := newCommand(outputFolder{Datadir: datadirPath}).Run(t.Context())
			require.Error(t, err)
			require.NotErrorIs(t, err, datadir.ErrDataDirLocked)
			require.NotContains(t, err.Error(), "stop the node")
			require.Contains(t, err.Error(), datadirPath)
		})
	}
}
