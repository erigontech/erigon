package downloader

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/anacrolix/torrent"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
)

// A mirror list that resolves after startup is still worth having: the node
// runs for days, and a torrent already in flight gains nothing from a mirror
// the Downloader merely remembers.
func TestLateMirrorsReachTorrentsAlreadyAdded(t *testing.T) {
	client, err := torrent.NewClient(newTestClientConfig(t, t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })

	d := &Downloader{
		cfg:            &downloadercfg.Cfg{WebSeedUrls: []string{"https://first.example/"}},
		logger:         log.New(),
		torrentClient:  client,
		torrentsByName: map[snapshotName]*torrent.Torrent{},
	}
	d.initWebSeeds()
	require.Equal(t, []string{"https://first.example/"}, d.webSeedUrls())

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "f.seg"), []byte("payload"), 0o644))
	mi := buildTestMetainfo(t, dir, "f.seg")
	tt, err := client.AddTorrent(&mi)
	require.NoError(t, err)
	d.torrentsByName[snapshotName("f.seg")] = tt
	require.Empty(t, webSeedUrlsOf(tt), "nothing has been offered to it yet")

	d.AddWebSeeds([]string{"https://second.example/", "https://first.example/"})

	require.ElementsMatch(t, []string{"https://first.example/", "https://second.example/"}, d.webSeedUrls())
	require.Len(t, webSeedUrlsOf(tt), 1, "the new mirror reaches a torrent added before it resolved")
	require.Contains(t, webSeedUrlsOf(tt)[0], "second.example")
}

func TestAddingAKnownMirrorChangesNothing(t *testing.T) {
	d := &Downloader{
		cfg:            &downloadercfg.Cfg{WebSeedUrls: []string{"https://first.example/"}},
		logger:         log.New(),
		torrentsByName: map[snapshotName]*torrent.Torrent{},
	}
	d.initWebSeeds()
	d.AddWebSeeds([]string{"https://first.example/"})
	require.Equal(t, []string{"https://first.example/"}, d.webSeedUrls())
}

func webSeedUrlsOf(t *torrent.Torrent) []string {
	var urls []string
	for _, ws := range t.WebSeeds() {
		urls = append(urls, ws.String())
	}
	return urls
}

// snapcfg speaks "v1:https://host", the torrent client wants "https://host/".
// Handing the stored form straight to a torrent registers a mirror it can
// never fetch from, and nothing downstream reports it.
func TestLateMirrorsAreNormalisedBeforeUse(t *testing.T) {
	got, err := normaliseWebSeeds([]string{"v1:https://erigon310-v1-snapshots-hoodi.erigon.network"})
	require.NoError(t, err)
	require.Equal(t, []string{"https://erigon310-v1-snapshots-hoodi.erigon.network/"}, got)
}
