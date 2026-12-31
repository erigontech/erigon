package handlers

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/common"
)

type columnPackFS struct {
	afero.Fs
	opens, reads, live, peak int
}

func (fs *columnPackFS) Open(name string) (afero.File, error) {
	f, err := fs.Fs.Open(name)
	if err != nil || !strings.HasSuffix(name, ".pack") {
		return f, err
	}
	fs.opens++
	fs.live++
	fs.peak = max(fs.peak, fs.live)
	return &countedPack{File: f, fs: fs}, nil
}

type countedPack struct {
	afero.File
	fs *columnPackFS
}

func (f *countedPack) ReadAt(p []byte, off int64) (int, error) {
	f.fs.reads++
	return f.File.ReadAt(p, off)
}

func (f *countedPack) Close() error {
	f.fs.live--
	return f.File.Close()
}

func BenchmarkPackedColumnsByRange(b *testing.B) {
	for _, cached := range []bool{false, true} {
		for _, count := range []int{1, 8, 128} {
			b.Run(fmt.Sprintf("bitmap=%t/columns=%d", cached, count), func(b *testing.B) {
				f := newColumnHandlerFixture(b, 0, count)
				fs := &columnPackFS{Fs: afero.NewBasePathFs(afero.NewOsFs(), b.TempDir())}
				store := blob_storage.NewDataColumnStore(fs, f.handlers.beaconConfig, beaconevents.NewEventEmitter())
				f.handlers.dataColumnStorage = store
				root := common.Hash{1}
				sidecars := make([]*cltypes.DataColumnSidecar, f.handlers.beaconConfig.NumberOfColumns)
				rng := rand.NewChaCha8([32]byte{})
				for i := range sidecars {
					s := cltypes.NewDataColumnSidecar()
					s.Index = uint64(i)
					for range 6 {
						cell := new(cltypes.Cell)
						_, _ = rng.Read(cell[:])
						s.Column.Append(cell)
						s.KzgCommitments.Append(&cltypes.KZGCommitment{2})
						s.KzgProofs.Append(&cltypes.KZGProof{3})
					}
					sidecars[i] = s
				}
				require.NoError(b, store.WriteColumnSidecarsBatch(b.Context(), root, sidecars))
				if cached {
					saved, err := store.GetSavedColumnIndex(b.Context(), 0, root)
					require.NoError(b, err)
					require.Len(b, saved, len(sidecars))
				}
				tx, err := f.db.BeginRw(b.Context())
				require.NoError(b, err)
				defer tx.Rollback()
				require.NoError(b, beacon_indicies.MarkRootCanonical(tx, 0, root))
				req := &cltypes.ColumnSidecarsByRangeRequest{Count: 1, Columns: f.columns}
				fs.opens, fs.reads = 0, 0
				b.ReportAllocs()
				for b.Loop() {
					if err := f.handlers.writeColumnsByRange(b.Context(), discardStream{}, tx, req, f.clock.now(), 0, 1, 1, 128); err != nil {
						b.Fatal(err)
					}
				}
				require.Zero(b, fs.live)
				require.Positive(b, fs.opens)
				b.ReportMetric(float64(fs.opens)/float64(b.N), "pack-opens/op")
				b.ReportMetric(float64(fs.reads)/float64(b.N), "pack-reads/op")
			})
		}
	}
}
