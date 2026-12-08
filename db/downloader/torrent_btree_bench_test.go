package downloader

import (
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

const benchPieceLen = 2 << 20

// Mainnet snapshot file size histogram (release/3.6 toml): count per [lo, hi) byte bucket.
var mainnetSizeBuckets = []struct {
	n      int
	lo, hi float64
}{
	{12453, 4 << 10, 2 << 20},
	{1481, 2 << 20, 64 << 20},
	{1447, 64 << 20, 1 << 30},
	{1169, 1 << 30, 10 << 30},
	{107, 10 << 30, 168 << 30},
}

func mainnetLikeInfos(b *testing.B, scale int) (infos [][]byte, totalPieces int) {
	rng := rand.New(rand.NewPCG(1, 2))
	for _, bucket := range mainnetSizeBuckets {
		for range max(1, bucket.n/scale) {
			size := int64(math.Exp(math.Log(bucket.lo) + rng.Float64()*(math.Log(bucket.hi)-math.Log(bucket.lo))))
			numPieces := int((size + benchPieceLen - 1) / benchPieceLen)
			totalPieces += numPieces
			info := metainfo.Info{
				Name:        fmt.Sprintf("v1.0-%06d-%06d-file.seg", len(infos), numPieces),
				Length:      size,
				PieceLength: benchPieceLen,
				Pieces:      make([]byte, 20*numPieces),
			}
			bytes, err := bencode.Marshal(info)
			if err != nil {
				b.Fatal(err)
			}
			infos = append(infos, bytes)
		}
	}
	return
}

// Local UDP ports with nothing listening, so announces fail fast without leaving the host.
func closedUdpTrackers(b *testing.B, n int) (tier []string) {
	for range n {
		pc, err := new(net.ListenConfig).ListenPacket(b.Context(), "udp4", "127.0.0.1:0")
		if err != nil {
			b.Fatal(err)
		}
		tier = append(tier, fmt.Sprintf("udp://%s/announce", pc.LocalAddr()))
		pc.Close()
	}
	return
}

// Adds mainnet-shaped snapshot torrents the way Downloader does (file storage, trackers,
// DownloadAll), then lets the tracker announcer and request order run.
func BenchmarkTorrentClientMainnetShape(b *testing.B) {
	for _, scale := range []int{10, 1} {
		infos, totalPieces := mainnetLikeInfos(b, scale)
		b.Run(fmt.Sprintf("torrents=%d", len(infos)), func(b *testing.B) {
			b.ReportAllocs()
			trackers := [][]string{closedUdpTrackers(b, len(udpOrHttpTrackers))}
			var addTime time.Duration
			cpuStart := processCPU(b)
			for b.Loop() {
				cfg := torrent.NewDefaultClientConfig()
				cfg.NoDHT = true
				cfg.Seed = true
				cfg.MaxUnverifiedBytes = 0
				cfg.ListenPort = 0
				cfg.DataDir = b.TempDir()
				cfg.Slogger = slog.New(slog.NewTextHandler(io.Discard, nil))
				m, cl, err := newTorrentClient(cfg.DataDir, cfg)
				if err != nil {
					b.Fatal(err)
				}
				start := time.Now()
				for _, infoBytes := range infos {
					t, _ := cl.AddTorrentOpt(torrent.AddTorrentOpts{
						InfoHash:  metainfo.HashBytes(infoBytes),
						InfoBytes: infoBytes,
					})
					t.AddTrackers(trackers)
					t.DownloadAll()
				}
				addTime += time.Since(start)
				// A fixed window for the announcer to work through the failing announces.
				time.Sleep(3 * time.Second)
				cl.Close()
				m.Close()
			}
			b.ReportMetric(float64((processCPU(b)-cpuStart).Milliseconds())/float64(b.N), "cpu-ms/op")
			b.ReportMetric(float64(addTime.Milliseconds())/float64(b.N), "add-ms/op")
			b.ReportMetric(float64(totalPieces), "pieces")
		})
	}
}

func processCPU(b *testing.B) time.Duration {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		b.Fatal(err)
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}
