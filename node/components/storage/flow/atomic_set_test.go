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

package flow

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// TestStaleCoordinates pins the consume half of the atomic-set rule: holding a
// file by name is not the same as holding the generation a peer is currently
// advertising.
//
// A publisher that rebuilds a file in place keeps its name and changes its
// hash. Matching on name alone leaves the rest of the coordinate a generation
// behind, and an accessor built from a different primary indexes past the end
// of the one it is paired with.
func TestStaleCoordinates(t *testing.T) {
	hash := func(b byte) [20]byte {
		var h [20]byte
		h[0] = b
		return h
	}
	entry := func(name string, h byte) *snapshot.FileEntry {
		return &snapshot.FileEntry{Name: name, TorrentHash: hash(h)}
	}

	held := map[string][20]byte{
		"domain/v2.2-commitment.330-331.kv":  hash(0x11),
		"domain/v2.1-commitment.330-331.kvi": hash(0x22),
		"domain/v2.2-commitment.328-330.kv":  hash(0x33),
		"domain/v2.1-commitment.328-330.kvi": hash(0x44),
	}

	peer := []*snapshot.FileEntry{
		entry("domain/v2.2-commitment.330-331.kv", 0x11),
		// Rebuilt: same name, new hash.
		entry("domain/v2.1-commitment.330-331.kvi", 0x99),
		entry("domain/v2.2-commitment.328-330.kv", 0x33),
		entry("domain/v2.1-commitment.328-330.kvi", 0x44),
	}

	stale := staleCoordinates(peer, held)

	rebuilt, ok := snapshot.CoordinateOf("domain/v2.1-commitment.330-331.kvi")
	require.True(t, ok)
	require.Contains(t, stale, rebuilt,
		"a member advertised with a different hash makes its whole coordinate stale")

	intact, ok := snapshot.CoordinateOf("domain/v2.2-commitment.328-330.kv")
	require.True(t, ok)
	require.NotContains(t, stale, intact, "an unchanged coordinate stays put")
	require.Len(t, stale, 1)
}

// TestStaleCoordinates_UnheldAndUnhashedAreNotStale keeps the gate from
// re-requesting on absent information: a file we do not hold is an ordinary
// gap, and a peer entry with no hash says nothing about generations.
func TestStaleCoordinates_UnheldAndUnhashedAreNotStale(t *testing.T) {
	held := map[string][20]byte{"domain/v2.2-commitment.330-331.kv": {0x11}}
	peer := []*snapshot.FileEntry{
		{Name: "domain/v2.1-commitment.330-331.kvi", TorrentHash: [20]byte{0x99}}, // not held
		{Name: "domain/v2.2-commitment.330-331.kv"},                               // held, no hash advertised
	}
	require.Empty(t, staleCoordinates(peer, held))
}

// TestWarnOnMixedGeneration pins that a coordinate claimed from two manifest
// generations is named where it happens.
//
// A primary and its accessor must come from one generation; an accessor built
// from a different primary indexes past the end of the one it is paired with.
// That only surfaces much later, as an out-of-range read inside seg.Getter, by
// which point neither source is recoverable from the process state.
func TestWarnOnMixedGeneration(t *testing.T) {
	var mu sync.Mutex
	var lines []string
	logger := log.New()
	logger.SetHandler(&captureHandler{onLog: func(msg string) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, msg)
	}})
	o := &Orchestrator{
		peerFiles: map[string]*peerFileClaim{},
		log:       logger,
	}

	kv := &snapshot.FileEntry{Name: "domain/v2.2-commitment.332-333.kv"}
	kvi := &snapshot.FileEntry{Name: "domain/v2.1-commitment.332-333.kvi"}

	o.recordPeerClaimLocked(kv, "peer", "gen-b")
	o.warnOnMixedGenerationLocked()
	require.Empty(t, lines, "a single generation is not a conflict")

	o.recordPeerClaimLocked(kvi, "peer", "gen-a")
	o.warnOnMixedGenerationLocked()
	require.Len(t, lines, 1,
		"the accessor arriving from a different generation than its primary must be reported")
	require.Contains(t, lines[0], "coordinate spans manifest generations")
}

// captureHandler records log messages so a test can assert on what was
// reported rather than on a side effect.
type captureHandler struct{ onLog func(string) }

func (h *captureHandler) Log(r *log.Record) error {
	h.onLog(r.Msg)
	return nil
}

func (h *captureHandler) Enabled(context.Context, log.Lvl) bool { return true }

// A file re-advertised under a new manifest generation is one file, not a
// coordinate spanning two. The pairing the warning exists to catch is between
// two different members, so a claim may never be its own sibling.
func TestWarnOnMixedGenerationIgnoresTheSameName(t *testing.T) {
	var mu sync.Mutex
	var lines []string
	logger := log.New()
	logger.SetHandler(&captureHandler{onLog: func(msg string) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, msg)
	}})
	o := &Orchestrator{
		peerFiles: map[string]*peerFileClaim{},
		log:       logger,
	}

	kv := &snapshot.FileEntry{Name: "domain/v2.2-commitment.334-335.kv"}
	o.recordPeerClaimLocked(kv, "peer", "gen-a")
	o.recordPeerClaimLocked(kv, "peer", "gen-b")
	o.warnOnMixedGenerationLocked()

	require.Empty(t, lines, "the same name under a revised manifest is not a mixed coordinate")
}

// A secondary accessor parses as a type of its own, so its own coordinate
// never equals its primary's. The members of one set are SetKeyOf's answer.
func TestWarnOnMixedGenerationPairsASecondaryAccessorWithItsSeg(t *testing.T) {
	var mu sync.Mutex
	var lines []string
	logger := log.New()
	logger.SetHandler(&captureHandler{onLog: func(msg string) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, msg)
	}})
	o := &Orchestrator{
		peerFiles: map[string]*peerFileClaim{},
		log:       logger,
	}

	seg := &snapshot.FileEntry{Name: "v1.1-004261-004262-transactions.seg"}
	idx := &snapshot.FileEntry{Name: "v2.0-004261-004262-transactions-to-block.idx"}

	o.recordPeerClaimLocked(seg, "peer", "gen-b")
	o.warnOnMixedGenerationLocked()
	require.Empty(t, lines, "a single generation is not a conflict")

	o.recordPeerClaimLocked(idx, "peer", "gen-a")
	o.warnOnMixedGenerationLocked()
	require.Len(t, lines, 1,
		"an index built from a different generation than the segment it indexes must be reported")
}

// A manifest is applied one entry at a time, so while it is being recorded a
// set holds new members beside members the same pass is about to replace.
// That is not a mixture; asking before the pass ends reports one.
func TestWarnOnMixedGenerationIgnoresAPartlyAppliedManifest(t *testing.T) {
	var mu sync.Mutex
	var lines []string
	logger := log.New()
	logger.SetHandler(&captureHandler{onLog: func(msg string) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, msg)
	}})
	o := &Orchestrator{
		peerFiles: map[string]*peerFileClaim{},
		log:       logger,
	}

	kv := &snapshot.FileEntry{Name: "domain/v2.2-commitment.336-337.kv"}
	kvi := &snapshot.FileEntry{Name: "domain/v2.1-commitment.336-337.kvi"}

	for _, gen := range []string{"gen-a", "gen-b"} {
		o.recordPeerClaimLocked(kv, "peer", gen)
		o.recordPeerClaimLocked(kvi, "peer", gen)
		o.warnOnMixedGenerationLocked()
		require.Emptyf(t, lines, "every member of the set came from %s", gen)
	}
}
