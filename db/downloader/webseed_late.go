package downloader

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/snapcfg"
)

// webSeedUrls returns the mirrors currently on offer: the configured ones plus
// any that resolved later. Config is read on every call, not snapshotted at
// construction, so a list supplied after the Downloader exists still counts.
func (d *Downloader) webSeedUrls() []string {
	d.webSeedLock.Lock()
	defer d.webSeedLock.Unlock()
	urls := slices.Clone(d.cfg.WebSeedUrls)
	for _, u := range d.webSeeds {
		if !slices.Contains(urls, u) {
			urls = append(urls, u)
		}
	}
	return urls
}

// AddWebSeeds offers mirrors that were not known at startup, to this
// downloader and to every torrent already added. Remembering them alone would
// leave a torrent already in flight fetching from peers for the rest of its
// life.
func (d *Downloader) AddWebSeeds(urls []string) {
	d.webSeedLock.Lock()
	var added []string
	for _, u := range urls {
		if !slices.Contains(d.cfg.WebSeedUrls, u) && !slices.Contains(d.webSeeds, u) {
			d.webSeeds = append(d.webSeeds, u)
			added = append(added, u)
		}
	}
	d.webSeedLock.Unlock()
	if len(added) == 0 {
		return
	}
	d.lock.RLock()
	live := slices.Collect(maps.Values(d.torrentsByName))
	d.lock.RUnlock()
	for _, t := range live {
		t.AddWebSeeds(added, d.addWebSeedOpts...)
	}
	d.log(log.LvlInfo, "webseed mirrors resolved after startup", "added", added, "torrents", len(live))
}

// webseedResolveAttempts bounds the background retry. A rate limit clears in
// seconds and an outage in minutes; a branch that publishes no list at all
// never resolves, and polling it forever would be a standing request per node.
const (
	webseedResolveAttempts = 6
	webseedResolveFirstGap = 30 * time.Second
	webseedResolveLongest  = 10 * time.Minute
)

// resolveWebSeedsInBackground asks for the snapshot branch's mirror list until
// it answers. Resolving only at startup would cost a node rate-limited at boot
// those mirrors for as long as it runs.
func (d *Downloader) resolveWebSeedsInBackground(ctx context.Context) {
	wait := webseedResolveFirstGap
	for attempt := range webseedResolveAttempts {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		stored, err := snapcfg.BranchWebseeds(ctx, d.cfg.ChainName)
		if err == nil {
			urls, nerr := normaliseWebSeeds(stored)
			if nerr != nil {
				d.log(log.LvlWarn, "unusable webseed in the snapshot branch's list", "err", nerr)
				return
			}
			d.AddWebSeeds(urls)
			return
		}
		d.log(log.LvlDebug, "no webseed list for the snapshot branch yet",
			"err", err, "attempt", attempt+1, "of", webseedResolveAttempts)
		if wait *= 2; wait > webseedResolveLongest {
			wait = webseedResolveLongest
		}
	}
	d.log(log.LvlInfo, "giving up on the snapshot branch's webseed list; downloading from the mirrors already known and from peers")
}

// normaliseWebSeeds turns snapcfg's stored form into the base URLs a torrent
// appends file names to.
func normaliseWebSeeds(stored []string) ([]string, error) {
	urls := make([]string, 0, len(stored))
	for _, w := range stored {
		u, err := snapcfg.WebseedToUrl(w)
		if err != nil {
			return nil, err
		}
		urls = append(urls, u+"/")
	}
	return urls, nil
}
