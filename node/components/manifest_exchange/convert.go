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

package manifest_exchange

import (
	"encoding/hex"
	"strconv"
	"strings"

	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// v2ToPeerManifest translates a parsed V2 manifest into the flow event
// shape the orchestrator subscribes to. Malformed hex in hash fields and
// unrecognised trust strings are tolerated: the offending entry is dropped,
// not the whole manifest.
func v2ToPeerManifest(peerID, generation string, m *downloader.ChainTomlV2) flow.PeerManifestReceived {
	out := flow.PeerManifestReceived{PeerID: peerID, Generation: generation}
	if m == nil {
		return out
	}

	if len(m.Domains) > 0 {
		out.Domains = make(map[snapshot.Domain][]*snapshot.FileEntry, len(m.Domains))
		for domainName, dm := range m.Domains {
			if dm == nil {
				continue
			}
			domain := snapshot.Domain(domainName)
			entries := make([]*snapshot.FileEntry, 0, len(dm.Files))
			for fi := range dm.Files {
				f := &dm.Files[fi]
				hash, ok := decodeHash(f.Hash)
				if !ok {
					continue
				}
				trust, err := snapshot.ParseTrustLevel(f.Trust)
				if err != nil {
					// Treat unknown trust as the safest default — peer's
					// advertisement gets the weakest level.
					trust = snapshot.TrustNone
				}
				entries = append(entries, &snapshot.FileEntry{
					Domain:      domain,
					Kind:        domainKindFromV2(f.Kind),
					Name:        f.Name,
					FromStep:    f.Range[0],
					ToStep:      f.Range[1],
					TorrentHash: hash,
					ContentRoot: f.Root,
					Anchors:     anchorsFromV2(f),
					Trust:       trust,
				})
			}
			if len(entries) > 0 {
				out.Domains[domain] = entries
			}
			if dm.Coverage != [2]uint64{} {
				if out.Coverage == nil {
					out.Coverage = make(map[snapshot.Domain][2]uint64, len(m.Domains))
				}
				out.Coverage[domain] = dm.Coverage
			}
		}
	}

	if len(m.Blocks) > 0 {
		out.Blocks = make([]*snapshot.FileEntry, 0, len(m.Blocks))
		for bi := range m.Blocks {
			b := &m.Blocks[bi]
			hash, ok := decodeHash(b.Hash)
			if !ok {
				continue
			}
			// Range comes from the typed entry when populated; legacy
			// parsing fills it from the filename, so a zero range here
			// means the filename did not parse — fall back so the
			// orchestrator's gap-fill comparison still sees coverage.
			from, to := b.Range[0], b.Range[1]
			if from == 0 && to == 0 {
				from, to = parseBlockFileRange(b.Name)
			}
			trust := snapshot.TrustNone
			if b.Trust != "" {
				if t, err := snapshot.ParseTrustLevel(b.Trust); err == nil {
					trust = t
				}
			}
			entry := &snapshot.FileEntry{
				Name:        b.Name,
				TorrentHash: hash,
				ContentRoot: b.Root,
				FromStep:    from,
				ToStep:      to,
				Trust:       trust,
			}
			// BlockFileEntry has no kind field, so the publisher's Kind is
			// lost on the wire. Anything the sender could not attribute
			// to a known domain lands here — including state files such as
			// the standalone logaddrs/logtopics indices — and reaches the
			// consumer's own kind-consistency validator untagged.
			if kind, ok := snapshot.InferKind(entry.Name); ok {
				entry.Kind = kind
			}
			// The sender's domain table may be narrower than this build's,
			// so a file whose role names a domain here is routed by its
			// name rather than by the list it arrived in.
			if domain := snapshot.DomainForName(entry.Name); domain != "" {
				entry.Domain = domain
				if out.Domains == nil {
					out.Domains = make(map[snapshot.Domain][]*snapshot.FileEntry, 1)
				}
				out.Domains[domain] = append(out.Domains[domain], entry)
				continue
			}
			// Fill the block axis from the name. The consumer's
			// local-coverage filter reads a block entry there, and the
			// range above went into the step fields, which block files
			// document as "step unknown". Read by the shared parser, which
			// knows that six digits or fewer spell thousands.
			snapshot.PopulateFromName(entry)
			out.Blocks = append(out.Blocks, entry)
		}
	}

	if len(m.Caplin) > 0 {
		out.Caplin = make([]*snapshot.FileEntry, 0, len(m.Caplin))
		for ci := range m.Caplin {
			c := &m.Caplin[ci]
			hash, ok := decodeHash(c.Hash)
			if !ok {
				continue
			}
			trust, err := snapshot.ParseTrustLevel(c.Trust)
			if err != nil {
				trust = snapshot.TrustNone
			}
			out.Caplin = append(out.Caplin, &snapshot.FileEntry{
				Kind:        snapshot.KindCaplin,
				Name:        c.Name,
				TorrentHash: hash,
				ContentRoot: c.Root,
				Trust:       trust,
			})
		}
	}

	out.Meta = plainEntriesToPeerEntries(m.Meta, snapshot.KindMeta)
	out.Salt = plainEntriesToPeerEntries(m.Salt, snapshot.KindSalt)

	return out
}

// plainEntriesToPeerEntries converts the meta and salt sections into peer
// FileEntry slices tagged with the given Kind. Entries with malformed hex are
// skipped silently.
func plainEntriesToPeerEntries(entries []downloader.PlainFileEntry, kind snapshot.FileKind) []*snapshot.FileEntry {
	if len(entries) == 0 {
		return nil
	}
	out := make([]*snapshot.FileEntry, 0, len(entries))
	for ei := range entries {
		e := &entries[ei]
		hash, ok := decodeHash(e.Hash)
		if !ok {
			continue
		}
		out = append(out, &snapshot.FileEntry{
			Kind:        kind,
			Name:        e.Name,
			TorrentHash: hash,
			ContentRoot: e.Root,
			Trust:       snapshot.TrustNone,
		})
	}
	return out
}

// domainKindFromV2 maps the on-the-wire kind string to a snapshot.FileKind.
// Empty (back-compat for older publishers) and unrecognised strings both
// default to KindKV — preserves forward-compat while keeping the
// orchestrator's gap-fill on a known kind.
func domainKindFromV2(s string) snapshot.FileKind {
	switch s {
	case downloader.KindHistoryName:
		return snapshot.KindHistory
	case downloader.KindIdxName:
		return snapshot.KindIdx
	case downloader.KindAccessorName:
		return snapshot.KindAccessor
	default:
		return snapshot.KindKV
	}
}

// parseBlockFileRange extracts the block-number range from a V1-era
// block snapshot filename of the form "v1.0-<from>-<to>-<role>.<ext>".
// Returns (0, 0) if the filename doesn't follow the expected shape —
// the orchestrator will then treat the entry as zero-range and
// decline to gap-fill it, which is the correct behaviour for a
// non-canonical name.
func parseBlockFileRange(name string) (uint64, uint64) {
	// Strip the extension and the role segment.
	base, _, ok := strings.CutLast(name, ".")
	if !ok {
		return 0, 0
	}

	// "v1.0-000000-000500-headers" → split on '-'.
	parts := strings.Split(base, "-")
	if len(parts) < 4 {
		return 0, 0
	}
	// The two numeric segments sit at [len-3] and [len-2]; the last
	// segment is the role ("headers", "bodies", etc.).
	from, err := strconv.ParseUint(parts[len(parts)-3], 10, 64)
	if err != nil {
		return 0, 0
	}
	to, err := strconv.ParseUint(parts[len(parts)-2], 10, 64)
	if err != nil {
		return 0, 0
	}
	return from, to
}

// decodeHash parses a 40-char hex torrent hash into a fixed-size array.
// Returns ok=false if the input isn't the right shape.
func decodeHash(s string) ([20]byte, bool) {
	var out [20]byte
	if len(s) != 40 {
		return out, false
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return out, false
	}
	copy(out[:], b)
	return out, true
}

// anchorsFromV2 reads an entry's chain anchor. Without it on the peer entry
// the download-time re-verification never fires on this path, because it runs
// only for an entry that carries one. A malformed root reads as no anchor:
// the claim is unusable either way, and the entry is judged by the
// acceptance-time check that can say so.
func anchorsFromV2(f *downloader.DomainFileEntry) snapshot.Anchors {
	if f.ProofRoot == "" {
		return snapshot.Anchors{}
	}
	raw, err := hex.DecodeString(f.ProofRoot)
	if err != nil || len(raw) != 32 {
		return snapshot.Anchors{}
	}
	var root [32]byte
	copy(root[:], raw)
	return snapshot.Anchors{
		Root:           root,
		AtBlock:        f.AtBlock,
		AtTxNum:        f.AtTxNum,
		IsPartialBlock: f.IsPartialBlock,
	}
}
