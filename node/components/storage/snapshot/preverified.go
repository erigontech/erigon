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

package snapshot

import (
	"encoding/hex"

	"github.com/erigontech/erigon/db/preverified"
)

// EntryFromPreverified translates a preverified.Item (name + hex
// hash) into a FileEntry suitable for inclusion in a
// flow.PeerManifestReceived. Returns nil for entries whose hash is
// malformed.
func EntryFromPreverified(item preverified.Item) *FileEntry {
	hashBytes, err := hex.DecodeString(item.Hash)
	if err != nil || len(hashBytes) != 20 {
		return nil
	}
	var hash [20]byte
	copy(hash[:], hashBytes)

	entry := &FileEntry{
		Name:        item.Name,
		TorrentHash: hash,
		Trust:       TrustNone,
	}
	// Populate Kind, Domain, FromStep/ToStep (state) or
	// FromBlock/ToBlock (block) from the filename. Returns silently for
	// unrecognised patterns; the entry still gets through with whatever
	// fields we set above.
	PopulateFromName(entry)

	// Block files (Domain=="" with a parsed FromBlock/ToBlock range)
	// MUST also carry the range in FromStep/ToStep — the orchestrator's
	// requestGapsFor coverage check uses FromStep/ToStep (see
	// flow/orchestrator.go:coverageForRoleLocked + IsComplete). Without
	// this copy, the entry's range is (0, 0), IsComplete(0, 0) returns
	// true (vacuously covered), and the file is silently dropped before
	// any DownloadRequested fires. This is why the bootstrap path used
	// to download state files but not block .seg files — block entries
	// were silently coverage-skipped, the publisher's chain.v2.toml
	// emerged with zero block entries, and Caplin never saw a tip
	// header on disk. The manifest_exchange/convert.go V2-to-peer
	// translator handles this for peer-fed manifests via
	// parseBlockFileRange; the bootstrap-side path needs the same
	// shape.
	if entry.Domain == "" && entry.FromStep == 0 && entry.ToStep == 0 && entry.ToBlock > 0 {
		entry.FromStep = entry.FromBlock
		entry.ToStep = entry.ToBlock
	}
	return entry
}
