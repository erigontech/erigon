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

package downloader

import "github.com/anacrolix/torrent"

// isRegistered says whether this downloader is the one that added a torrent.
//
// The torrent client can be shared with anything else in the process that
// needs one, so what the client holds is a wider set than this downloader's
// files. Asking the client alone would count a stranger's torrent as a
// snapshot file and advertise it as part of the set.
func (d *Downloader) isRegistered(name string) bool {
	d.lock.RLock()
	defer d.lock.RUnlock()
	_, ok := d.torrentsByName[snapshotNameKey(name)]
	return ok
}

func ownNames(all []string, registered func(string) bool) []string {
	own := make([]string, 0, len(all))
	for _, name := range all {
		if registered(name) {
			own = append(own, name)
		}
	}
	return own
}

// ownTorrents is the client's torrents this downloader added.
//
// Still read from the client rather than from the registry, because the gap
// between the two is the point: a node that bootstrapped from preverified
// holds a complete set for minutes before the client finishes registering it,
// and that lag is what the advertisement waits on.
func (d *Downloader) ownTorrents() []*torrent.Torrent {
	if d.torrentClient == nil {
		return nil
	}
	all := d.torrentClient.Torrents()
	own := make([]*torrent.Torrent, 0, len(all))
	for _, t := range all {
		if d.isRegistered(torrentSnapshotName(t)) {
			own = append(own, t)
		}
	}
	return own
}

// torrentSnapshotName is the snapshot name a torrent is registered under. A
// BEP-52 file tree names the torrent after the tree's root, so t.Name() on a
// nested name yields the directory rather than the file; only the file itself
// carries the whole name. Until the metadata arrives there is nothing else to
// go on.
func torrentSnapshotName(t *torrent.Torrent) string {
	if info := t.Info(); info != nil {
		return snapshotFileName(info)
	}
	return t.Name()
}
