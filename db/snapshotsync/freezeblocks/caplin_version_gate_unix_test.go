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

//go:build unix

package freezeblocks

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

func TestOpenListRejectsNamedPipeNamedLikeSegment(t *testing.T) {
	typ := snaptype.BeaconBlocks
	for _, ver := range []version.Version{version.V2_0, typ.Versions().Current} {
		for _, optimistic := range []bool{false, true} {
			t.Run(fmt.Sprint(ver, "/", optimistic), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				name := typ.FileName(ver, false, 0, 2)
				pipe := filepath.Join(dirs.Snap, name)
				valid := typ.FileName(typ.Versions().Current, false, 2, 4)
				require.NoError(t, unix.Mkfifo(pipe, 0o644))
				writeCaplinSegmentVersion(t, dirs, typ, 2, 4, typ.Versions().Current, true, func(uint64) []byte { return []byte{1} })
				s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
				t.Cleanup(func() {
					closed := make(chan struct{})
					go func() {
						s.Close()
						close(closed)
					}()
					select {
					case <-closed:
					case <-time.After(time.Second):
						t.Error("snapshot close blocked after FIFO OpenList failure")
					}
				})

				done := make(chan error, 1)
				go func() { done <- s.OpenList([]string{name, valid}, optimistic) }()
				select {
				case err := <-done:
					if optimistic {
						require.NoError(t, err)
					} else {
						require.ErrorContains(t, err, name)
					}
				case <-time.After(10 * time.Second):
					w, writerErr := os.OpenFile(pipe, os.O_WRONLY|unix.O_NONBLOCK, 0)
					if writerErr == nil {
						writerErr = w.Close()
					}
					select {
					case <-done:
					case <-time.After(time.Second):
						t.Fatal("OpenList did not finish after the FIFO writer was opened")
					}
					if writerErr != nil {
						require.ErrorIs(t, writerErr, unix.ENXIO)
					}
					t.Fatal("OpenList blocked opening a named pipe")
				}
				if optimistic {
					require.Contains(t, s.Files(), valid)
				} else {
					require.Empty(t, s.Files())
				}
			})
		}
	}
}
