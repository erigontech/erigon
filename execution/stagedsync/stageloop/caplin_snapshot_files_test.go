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

package stageloop

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/downloaderproto"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/p2p/sentry/sentry_multi_client"
)

var updateCaplinSnapshotFilesGolden = flag.Bool("update-caplin-snapshot-files-golden", false, "rewrite the Caplin snapshot files golden file")

type downloadRecorder struct {
	dbservices.DownloaderClient
	requests []*downloaderproto.DownloadRequest
}

func (r *downloadRecorder) Download(_ context.Context, request *downloaderproto.DownloadRequest) error {
	r.requests = append(r.requests, request)
	return nil
}

type caplinFilesCase struct {
	name          string
	retention     clparams.CaplinRetention
	customConfig  bool
	externalCL    bool
	localBlobFrom uint64
}

func caplinFilesCases() []caplinFilesCase {
	const fromSlot = 12_000_000
	retention := func(blocks, states, blobs bool, slot uint64) clparams.CaplinRetention {
		return clparams.CaplinRetention{Blocks: blocks, States: states, Sidecars: clparams.CaplinFloor{Archive: blobs, Slot: slot}}
	}
	return []caplinFilesCase{
		{name: "minimal"},
		{name: "blocks", retention: retention(true, false, false, 0)},
		{name: "states", retention: retention(true, true, false, 0)},
		{name: "blobs", retention: retention(true, false, true, 0)},
		{name: "states+blobs", retention: retention(true, true, true, 0)},
		{name: "from-slot", retention: retention(true, false, true, fromSlot)},
		{name: "states+from-slot", retention: retention(true, true, true, fromSlot)},
		{name: "from-slot-past-tip", retention: retention(true, false, true, math.MaxUint64)},
		{name: "from-slot+custom-config", retention: retention(true, false, true, fromSlot), customConfig: true},
		{name: "from-slot+local-blob-segment", retention: retention(true, false, true, fromSlot), localBlobFrom: fromSlot - 1_000_000},
		{name: "states+blobs+external-cl", retention: retention(true, true, true, 0), externalCL: true},
	}
}

func TestCaplinSnapshotFilesRequested(t *testing.T) {
	fixture, err := os.ReadFile(filepath.Join("testdata", "caplin_snapshot_files.names"))
	require.NoError(t, err)
	var manifest strings.Builder
	for name := range strings.FieldsSeq(string(fixture)) {
		fmt.Fprintf(&manifest, "%q = %q\n", name, strings.Repeat("0", 40))
	}
	require.NoError(t, snapcfg.SetToml(networkname.Mainnet, []byte(manifest.String()), false))
	t.Cleanup(func() { require.NoError(t, snapcfg.SetToml(networkname.Mainnet, []byte{}, false)) })
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	blockReader := freezeblocks.NewBlockReader(blocksnapshots.NewRoSnapshots(ethconfig.BlocksFreezing{}, t.TempDir(), log.New()))

	requested := func(t *testing.T, tc caplinFilesCase, newStages func(*ethconfig.Config, *sentry_multi_client.MultiClient, dbservices.DownloaderClient, func(context.Context) error) []*stagedsync.Stage) []*downloaderproto.DownloadRequest {
		t.Helper()
		dirs := datadir.New(t.TempDir())
		if tc.localBlobFrom > 0 {
			segment := snaptype.BlobSidecars.FileName(snaptype.Version{Major: 1, Minor: 1}, tc.localBlobFrom, tc.localBlobFrom+10_000)
			require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, segment), []byte("segment"), 0o644))
		}
		cfg := &ethconfig.Config{Dirs: dirs, Sync: ethconfig.Defaults.Sync, Prune: prune.ArchiveMode, InternalCL: !tc.externalCL}
		cfg.CaplinConfig.Retention = tc.retention
		if tc.customConfig {
			cfg.CaplinConfig.CustomConfigPath = "config.yaml"
		}
		downloader := &downloadRecorder{}
		stop := errors.New("stop after the download")
		stages := newStages(cfg, &sentry_multi_client.MultiClient{ChainConfig: &chain.Config{ChainName: networkname.Mainnet}}, downloader, func(context.Context) error { return stop })
		tx, err := db.BeginTemporalRw(t.Context())
		require.NoError(t, err)
		defer tx.Rollback()
		firstCycle := &stagedsync.StageState{CurrentSyncCycle: stagedsync.CurrentSyncCycleInfo{IsFirstCycle: true}}
		require.ErrorIs(t, stages[0].Forward(false, firstCycle, nil, nil, tx, log.New()), stop)
		return downloader.requests
	}
	defaultStages := func(cfg *ethconfig.Config, client *sentry_multi_client.MultiClient, downloader dbservices.DownloaderClient, after func(context.Context) error) []*stagedsync.Stage {
		return NewDefaultStages(t.Context(), db, cfg, client, shards.NewNotifications(nil), downloader, blockReader, nil, nil, after, nil, nil)
	}
	pipelineStages := func(cfg *ethconfig.Config, client *sentry_multi_client.MultiClient, downloader dbservices.DownloaderClient, after func(context.Context) error) []*stagedsync.Stage {
		return NewPipelineStages(t.Context(), db, cfg, client, shards.NewNotifications(nil), downloader, blockReader, nil, nil, after, nil, nil)
	}
	kind := func(path string) string {
		switch {
		case strings.HasPrefix(path, datadir.SnapCaplinDir+"/"):
			return "state"
		case strings.Contains(path, "-beaconblocks."):
			return "blocks"
		case strings.Contains(path, "sidecars."):
			return "blobs"
		}
		return "other"
	}
	listing := func(requests []*downloaderproto.DownloadRequest) (string, map[string]int) {
		var b strings.Builder
		kept := map[string]string{}
		for _, request := range requests {
			b.WriteString(request.LogTarget + "\n")
			for _, item := range request.Items {
				b.WriteString(item.Path + "\n")
				kept[item.Path] = kind(item.Path)
			}
		}
		count := map[string]int{}
		for _, k := range kept {
			count[k]++
		}
		return b.String(), count
	}

	var rows []string
	for _, tc := range caplinFilesCases() {
		names, count := listing(requested(t, tc, pipelineStages))
		defaultNames, _ := listing(requested(t, tc, defaultStages))
		require.Equal(t, names, defaultNames, tc.name)
		rows = append(rows, fmt.Sprintf("%s: blocks=%d blobs=%d state=%d other=%d sha256=%x",
			tc.name, count["blocks"], count["blobs"], count["state"], count["other"], sha256.Sum256([]byte(names))))
	}

	golden := filepath.Join("testdata", "caplin_snapshot_files.golden")
	if *updateCaplinSnapshotFilesGolden {
		require.NoError(t, os.WriteFile(golden, []byte(strings.Join(rows, "\n")+"\n"), 0o644))
	}
	want, err := os.ReadFile(golden)
	require.NoError(t, err, "generate with -update-caplin-snapshot-files-golden")
	wantRows := strings.Split(strings.TrimSuffix(strings.ReplaceAll(string(want), "\r\n", "\n"), "\n"), "\n")
	require.Equal(t, wantRows, rows)
}
