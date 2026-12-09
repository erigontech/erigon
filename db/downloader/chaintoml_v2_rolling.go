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

// Versioned V2 chain manifest publish. Each call to RollingV2Publisher.Publish
// creates a fresh chain.v2.<seq>.toml plus its .torrent sidecar, registers the
// new torrent with the underlying Downloader, and evicts any retained
// generation that has gone out of scope.
//
// Validity rule
//
// A retained chain.v2.<seq>.toml is VALID iff every snapshot name it lists
// is present in the publisher's current inventory (equivalently: in the
// most recent generation written). The moment a merge retires a snapshot
// file from inventory, any older generation that listed that name becomes
// INVALID and is removed: the .toml manifest, its Content UCAN, the
// paired Authority UCAN, and their .torrent
// sidecars are deleted from disk and dropped from the torrent client, and
// the orphan snapshot names — names in the evicted generation that are
// not in the current inventory and are therefore no longer seedable —
// are also dropped from the torrent client.
//
// Older generations that remain a subset of the current inventory stay
// seedable, so a peer that captured a stale ENR snapshot can still fetch
// the infohash it handshaked on.
//
// Cleanup() is the defence-in-depth for crashed-mid-publish cases (file
// written but the in-memory seq never advanced).

package downloader

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/anacrolix/torrent/metainfo"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/node/components/cidstore"
	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/p2p/enr"
)

// ChainTomlV2BaseName is the prefix every V2 manifest filename starts
// with. Generations append `.<genID>.toml` so the .toml extension stays
// terminal for tool recognition (parsers, IDEs, etc).
const ChainTomlV2BaseName = "chain.v2"

// ChainAuthorityUCANBaseName is the prefix every Authority UCAN sidecar
// filename starts with. Unlike the per-generation manifest + Content
// UCAN, the Authority UCAN is long-lived (it changes only when the
// operator rotates the delegation) and is named by a content-addressed
// <rev>, NOT a generation's <genID> — so a generation republish that
// does not change the delegation reuses the exact same sidecar file,
// torrent, and info-hash. That stability keeps a manifest's
// AuthorityUCANHash from churning across generations.
const ChainAuthorityUCANBaseName = "chain.ucan.authority"

// GenIDLen is the byte length of a generation ID. The ID is derived
// from the artefact's own content (see genIDFromContent), NOT a
// counter — replacing a monotonic <seq> so a passive discv5 scraper
// cannot read a publisher's republish rate from its ENR. 8 bytes
// renders as 16 lowercase hex chars in filenames.
const GenIDLen = 8

// chainTomlV2NameRE matches chain.v2.<enr-fp>.<genID>.toml — the only
// filename shape RollingV2Publisher emits and recognises. Both
// <enr-fp> and <genID> are 16 lowercase hex chars (see ENRFingerprint,
// genIDFromContent).
var chainTomlV2NameRE = regexp.MustCompile(`^chain\.v2\.([0-9a-f]{16})\.([0-9a-f]{16})\.toml$`)

// chainAuthorityUCANNameRE matches chain.ucan.authority.<enr-fp>.<rev>.bin
// — the long-lived Authority UCAN sidecar. <rev> is content-addressed
// (see ChainAuthorityUCANFileName), not a generation <genID>.
var chainAuthorityUCANNameRE = regexp.MustCompile(`^chain\.ucan\.authority\.([0-9a-f]{16})\.([0-9a-f]{16})\.bin$`)

// Sidecar kinds. A sidecar is a publisher artefact named by its own
// content and shared across generations, so a republish that does not
// change it reuses the same file, torrent and info-hash.
const (
	SidecarKindAuthorityUCAN = "ucan.authority"
	SidecarKindIdentityLog   = "identity.log"
)

// chainSidecarNameRE matches chain.<kind>.<enr-fp>.<rev>.bin. The
// Authority UCAN's existing name is already of this shape, so one
// parser serves every sidecar rather than a parallel set per artefact.
var chainSidecarNameRE = regexp.MustCompile(`^chain\.([a-z]+(?:\.[a-z]+)*)\.([0-9a-f]{16})\.([0-9a-f]{16})\.bin$`)

// ChainSidecarFileName formats a content-addressed sidecar filename.
func ChainSidecarFileName(kind, enrFP, rev string) string {
	return fmt.Sprintf("chain.%s.%s.%s.bin", kind, enrFP, rev)
}

// ParseChainSidecarFileName splits a sidecar filename into its kind,
// ENR fingerprint and content-addressed revision.
func ParseChainSidecarFileName(name string) (kind, enrFP, rev string, ok bool) {
	m := chainSidecarNameRE.FindStringSubmatch(name)
	if m == nil {
		return "", "", "", false
	}
	return m[1], m[2], m[3], true
}

// chainV2ContentUCANNameRE matches chain.v2.<enr-fp>.<genID>.ucan — the
// Content UCAN sidecar shape paired with each V2 generation.
var chainV2ContentUCANNameRE = regexp.MustCompile(`^chain\.v2\.([0-9a-f]{16})\.([0-9a-f]{16})\.ucan$`)

// ENRFingerprint formats the 16-hex-char node fingerprint used in
// per-node advertisement filenames — the first 8 bytes of the node's
// discv5 ID. The node ID is keccak(pubkey), stable across ENR-record
// updates, so the fingerprint identifies the node, not a record
// version.
func ENRFingerprint(nodeID [32]byte) string {
	return hex.EncodeToString(nodeID[:8])
}

// genIDFromContent derives a generation ID deterministically from an
// artefact's own bytes — the first GenIDLen bytes of their SHA-256,
// lowercase hex. The ID is a per-node property: a node's own republish
// of byte-identical content yields the same ID (so a no-op republish
// dedups) and the ID is stable across a restart. It does NOT converge
// across publishers — the manifest embeds the node's own Authority UCAN
// hash and the filename carries the node's <enr-fp>, so each node's L3
// advertisement is unique by design. Swarm-wide agreement is a property
// of the canonical chain.toml (a consumer-computed quorum view), never
// of any per-node advertisement.
func genIDFromContent(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:GenIDLen])
}

// ChainTomlV2FileName formats the per-node advertisement filename for
// the given ENR fingerprint and generation ID:
// chain.v2.<enr-fp>.<genID>.toml.
func ChainTomlV2FileName(enrFP, genID string) string {
	return fmt.Sprintf("%s.%s.%s.toml", ChainTomlV2BaseName, enrFP, genID)
}

// ChainAuthorityUCANFileName formats the Authority UCAN sidecar filename
// for the given ENR fingerprint and content-addressed revision:
// chain.ucan.authority.<enr-fp>.<rev>.bin. <rev> is genIDFromContent of
// the Authority UCAN bytes — so byte-identical delegations across
// generations resolve to one shared file.
func ChainAuthorityUCANFileName(enrFP, rev string) string {
	return fmt.Sprintf("%s.%s.%s.bin", ChainAuthorityUCANBaseName, enrFP, rev)
}

// ChainV2ContentUCANFileName formats the Content UCAN sidecar filename
// paired with chain.v2.<enr-fp>.<genID>.toml. The Content UCAN is a
// self-issued snapshotauth delegation binding chain.v2:hash:<sha256>
// to the .toml bytes; per
// docs/plans/20260520-chaintoml-ucan-flow-spec.md it replaces the
// interim .sig sidecar. A consumer name-derives it from the publisher
// ENR fingerprint + the genID carried in the peer's ENR manifest
// entry.
func ChainV2ContentUCANFileName(enrFP, genID string) string {
	return fmt.Sprintf("%s.%s.%s.ucan", ChainTomlV2BaseName, enrFP, genID)
}

// ParseChainTomlV2FileName extracts the ENR fingerprint and generation
// ID from a filename matching chain.v2.<enr-fp>.<genID>.toml. ok=false
// for any other shape.
func ParseChainTomlV2FileName(name string) (enrFP, genID string, ok bool) {
	m := chainTomlV2NameRE.FindStringSubmatch(name)
	if m == nil {
		return "", "", false
	}
	return m[1], m[2], true
}

// ParseChainAuthorityUCANFileName extracts the ENR fingerprint and
// content-addressed revision from a filename matching
// chain.ucan.authority.<enr-fp>.<rev>.bin. ok=false for any other shape.
func ParseChainAuthorityUCANFileName(name string) (enrFP, rev string, ok bool) {
	m := chainAuthorityUCANNameRE.FindStringSubmatch(name)
	if m == nil {
		return "", "", false
	}
	return m[1], m[2], true
}

// ParseChainV2ContentUCANFileName extracts the ENR fingerprint and
// generation ID from a filename matching chain.v2.<enr-fp>.<genID>.ucan.
// ok=false for any other shape.
func ParseChainV2ContentUCANFileName(name string) (enrFP, genID string, ok bool) {
	m := chainV2ContentUCANNameRE.FindStringSubmatch(name)
	if m == nil {
		return "", "", false
	}
	return m[1], m[2], true
}

// generationArtefactGenID returns the genID of a per-generation
// artefact filename — the chain.v2.<fp>.<genID>.toml manifest or its
// Content UCAN chain.v2.<fp>.<genID>.ucan. ok=false for anything else.
//
// The Authority UCAN (chain.ucan.authority.<fp>.<rev>.bin) is NOT a
// per-generation artefact — it is content-addressed and shared across
// generations, so it is deliberately excluded here and handled
// separately by ResumeSeeding.
func generationArtefactGenID(name string) (genID string, ok bool) {
	if _, genID, ok = ParseChainTomlV2FileName(name); ok {
		return genID, true
	}
	if _, genID, ok = ParseChainV2ContentUCANFileName(name); ok {
		return genID, true
	}
	return "", false
}

// generationEntry caches the genID and the set of snapshot names a
// retained chain.v2.<genID>.toml lists. The name-set drives the
// validity check on each Publish — keeping it in memory avoids
// re-parsing each retained generation off disk every cycle.
type generationEntry struct {
	genID string
	names map[string]struct{}
}

// RollingV2Publisher writes successive generations of the V2 chain
// manifest into snapDir, each under a numbered filename. Construction
// scans snapDir for existing generations and resumes numbering from
// max+1.
//
// Concurrency: every public method holds the publisher's lock; safe to
// call from multiple goroutines. Publish() is the only mutator; Cleanup
// and inspection helpers are read-mostly.
type RollingV2Publisher struct {
	snapDir    string
	torrentFS  *AtomicTorrentFS
	downloader *Downloader

	// contentRoots names the bytes of each advertised file. Hashing runs
	// outside Publish, so early rounds advertise entries without a root.
	contentRoots *ContentRootIndex

	// residency is what the last publish left for the residency loop, which
	// renews on the lease period rather than per generation.
	residency     *residencyInput
	residencyRev  string
	residencyHash [20]byte
	residencySeq  uint64

	mu               sync.Mutex
	history          []generationEntry // chronological, oldest first
	delegationSource DelegationSource
	identityLogSrc   IdentityLogSource

	// mergedHold is how long a file stays in the merged directory after
	// the last generation naming it is gone. It covers the window in
	// which a consumer that fetched the previous generation is still
	// working through the files it named. Zero means defaultMergedHold.
	mergedHold time.Duration

	// enrFP is an explicit ENR-fingerprint override. When empty,
	// resolveENRFP falls back to downloader.SelfENRFingerprint().
	// Production leaves this empty (the Downloader carries the
	// fingerprint); tests / the harness / the cold-start helper set it
	// directly via SetENRFingerprint.
	enrFP string

	// selfCheck is invoked on every Publish() after the manifest has
	// been generated but before any file is written. It receives the
	// just-generated ChainTomlV2 and returns an error if the manifest
	// fails the producer-side self-check against canonical
	// (per docs/plans/20260515-three-layer-snapshot-distribution.md).
	//
	// Wired via a callback rather than a direct snapshotsync dependency
	// to avoid an import cycle (db/snapshotsync already imports
	// db/downloader). Production wires this to a closure that flattens
	// ChainTomlV2 to PreverifiedItems and calls
	// snapshotsync.CheckOwnAdvertisement; tests/harness leave it nil.
	//
	// nil means the check is skipped — fine for tests, but production
	// MUST wire it via SetSelfCheck. The downloader's
	// PublishLocalChainTomlV2 caller logs a Warn on a non-nil return,
	// stops the publish for that generation, and lets the node continue
	// running (per direction: "node stops publishing, can still run").
	selfCheck ManifestSelfCheckFn

	// contentMinter mints a Content UCAN over the bytes of each
	// chain.v2.<seq>.toml file immediately after they're written. The
	// returned canonical-CBOR delegation is persisted as
	// chain.v2.<enr-fp>.<seq>.ucan in the same directory and registered
	// as a seedable file. Per
	// docs/plans/20260520-chaintoml-ucan-flow-spec.md the Content UCAN
	// replaces the interim .sig sidecar: it binds chain.v2:hash:<sha256>
	// to the .toml bytes so a redistributor cannot modify them without
	// invalidating the attestation.
	//
	// Wired via a callback — production supplies a closure that calls
	// snapshotauth.MintAttestation under the node's identity. nil means
	// nothing is attested (fine for tests; production wires this via
	// SetContentUCANMinter).
	contentMinter ContentUCANMinterFn

	// chainIdentity{GenesisFork,Forks} are stamped into every published
	// manifest's chain-identity fields. Set once at startup via
	// SetChainIdentity; an empty GenesisFork leaves the fields absent
	// (legacy behaviour). See fork-spec.md § Identification.
	chainIdentityGenesisFork string
	chainIdentityForks       []ForkActivation

	// forkCutBlock is the fork's divergence point — set by a fork-chain
	// publisher via SetForkCutBlock so Publish drops pre-cut entries
	// (parent-lineage files we hold but cannot authoritatively speak
	// about under the fork's trust root). Zero disables filtering
	// (the root-chain default). See memory/fork-trust-root-model-2026-05-24
	// for the write-side rule and FilterForkManifestPostCutOnly for
	// the classifier reuse.
	forkCutBlock    uint64
	forkStepToBlock StepToBlock

	// parentSection is stamped onto every published manifest for a fork
	// chain. Nil on root-chain publishers. Set via SetParentSection.
	parentSection *ParentSection

	// retentionFloor is the step-unit floor below which state-domain
	// files are dropped from the advertisement. Set by a minimal-mode
	// publisher via SetRetentionFloor so the manifest never claims
	// coverage the publisher cannot serve. Zero disables the filter
	// (full-history publisher default).
	retentionFloor uint64

	// servableSource samples the torrent client's loaded info-hashes at
	// publish time — the set changes between publishes, so it cannot be
	// captured once. Nil disables the servable gate (callers with no
	// torrent client). See FilterManifestByServable.
	servableSource func() map[metainfo.Hash]struct{}
}

// ManifestSelfCheckFn is the type of the producer-side self-check
// callback (see RollingV2Publisher.selfCheck). Receives the just-
// generated manifest; returns an error to abort the publish for
// this generation. The publisher does not write the file, does not
// build the .torrent, does not update the ENR — the failure is
// graceful: this generation is skipped, the node keeps running, the
// next inventory-change-triggered publish will retry.
type ManifestSelfCheckFn func(manifest *ChainTomlV2) error

// ContentUCANMinterFn is the type of the producer-side attestation
// callback (see RollingV2Publisher.contentMinter). Receives the bytes of
// the just-written chain.v2.<seq>.toml file; returns the sealed
// attestation over them. Persistence as the chain.v2.<enr-fp>.<seq>.ucan
// sidecar and torrent registration happen inside Publish — the minter is
// content-only.
//
// Returning an error aborts the publish for this generation: the
// .toml file is removed (don't seed unattested content), no .ucan is
// written, no .torrent is built, history is not advanced. The publish
// caller logs at Warn and the node continues running, same as for
// self-check failure.
type ContentUCANMinterFn func(tomlBytes []byte) ([]byte, error)

// DelegationSource yields the snapshotauth UCAN attestation bytes (canonical
// CBOR) that should be paired with the next published V2 manifest. Returning
// (nil, nil) means "no delegation this generation" — Publish() writes the V2
// without a UCAN sidecar and leaves AuthorityUCANHash empty. An error aborts Publish.
//
// The source is consulted on every Publish() call so operators can rotate
// delegations without restarting the publisher (e.g. when the operator's
// signing key gets rolled).
type DelegationSource func() ([]byte, error)

// SetDelegationSource configures the publisher to write a paired
// chain.ucan.<seq>.bin alongside each chain.v2.<seq>.toml. Pass nil to
// clear (V2-only publication).
func (r *RollingV2Publisher) SetDelegationSource(src DelegationSource) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.delegationSource = src
}

// IdentityLogSource yields this publisher's own SCID log. Returning
// (nil, nil) means the node has no identity to advertise and the
// manifest's IdentityLogHash stays empty. An error aborts Publish.
type IdentityLogSource func() ([]byte, error)

// SetIdentityLogSource configures the publisher to write its SCID log
// as a sidecar beside each manifest and stamp its info-hash into
// IdentityLogHash. Pass nil to clear.
func (r *RollingV2Publisher) SetIdentityLogSource(src IdentityLogSource) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.identityLogSrc = src
}

// SetSelfCheck configures the producer-side fail-loud check called
// on every Publish() before any file is written. Pass nil to clear
// (no check; default for tests/harness). Production callers wire a
// closure that flattens the manifest and runs
// snapshotsync.CheckOwnAdvertisement against the current canonical
// set.
func (r *RollingV2Publisher) SetSelfCheck(fn ManifestSelfCheckFn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.selfCheck = fn
}

// SetContentUCANMinter configures the producer-side Content UCAN
// callback called on every Publish() after the .toml file is written.
// Pass nil to clear (nothing attested; default for tests/harness).
// Production callers wire snapshotauth.MintAttestation under the node's
// identity.
func (r *RollingV2Publisher) SetContentUCANMinter(fn ContentUCANMinterFn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.contentMinter = fn
}

// SetENRFingerprint sets an explicit ENR fingerprint, overriding the
// downloader-carried one. Used by the cold-start helper, the harness,
// and tests — production leaves it unset (the Downloader carries it).
// defaultMergedHold is sized off the path a consumer takes to notice a
// merge: one manifest republish, one ENR rescan, one sidecar fetch. That
// is a few minutes in practice; the default leaves an order of magnitude.
const defaultMergedHold = 30 * time.Minute

// SetMergedHold overrides how long unreferenced files stay in the merged
// directory.
func (r *RollingV2Publisher) SetMergedHold(d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.mergedHold = d
}

// reapMergedLocked deletes held files that no retained generation names
// and that have sat unreferenced for longer than the hold. Caller must
// hold r.mu.
func (r *RollingV2Publisher) reapMergedLocked() {
	mergedRoot := filepath.Join(r.snapDir, snaptype.MergedDirName)
	hold := r.mergedHold
	if hold <= 0 {
		hold = defaultMergedHold
	}

	referenced := make(map[string]struct{})
	for _, gen := range r.history {
		for name := range gen.names {
			referenced[snapshotinv.RelPathForName(name)] = struct{}{}
		}
	}

	_ = filepath.WalkDir(mergedRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil //nolint:nilerr // a merged dir we cannot read is not worth failing a publish
		}
		rel, err := filepath.Rel(mergedRoot, path)
		if err != nil {
			return nil //nolint:nilerr
		}
		if _, ok := referenced[strings.TrimSuffix(rel, ".torrent")]; ok {
			return nil
		}
		info, err := d.Info()
		if err != nil || time.Since(info.ModTime()) < hold {
			return nil //nolint:nilerr
		}
		_ = dir.RemoveFile(path)
		return nil
	})
}

func (r *RollingV2Publisher) SetENRFingerprint(fp string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.enrFP = fp
}

// SetChainIdentity installs the chain-identity fields stamped into every
// published manifest (GenesisFork + Forks). Compute via
// BuildChainIdentity. An empty genesisFork leaves the fields absent on
// each generated manifest (legacy behaviour). See fork-spec.md
// § Identification and docs/plans/20260522-fork-identification-impl.md.
func (r *RollingV2Publisher) SetChainIdentity(genesisFork string, forks []ForkActivation) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.chainIdentityGenesisFork = genesisFork
	r.chainIdentityForks = forks
}

// SetForkCutBlock configures the fork-publisher post-cut-only filter.
// On a fork chain (chain.Config.Parent != ""), backend.go calls this
// with the chain config's CutBlock. Each Publish() then runs
// FilterForkManifestPostCutOnly against the generated manifest to
// drop pre-cut entries (parent-lineage files the fork's trust root
// cannot authoritatively attest). Zero cutBlock disables filtering
// (the root-chain default).
//
// stepToBlock maps state-file step boundaries to parent EL blocks at
// fork-creation time. Empty map → state files conservatively
// classify as straddle and get dropped, which is the right semantics
// for a fork publisher (its first retire produces fresh
// fork-lineage state files; the parent's are never authoritative
// from the fork's perspective).
func (r *RollingV2Publisher) SetForkCutBlock(cutBlock uint64, stepToBlock StepToBlock) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.forkCutBlock = cutBlock
	r.forkStepToBlock = stepToBlock
}

// SetRetentionFloor records the publisher's prune-window floor in step
// units. State-domain files whose entire range falls below this value
// are dropped from the published manifest, and each domain's
// Coverage[0] is pinned to the floor so the advertisement matches what
// the publisher can actually serve. Zero is the full-history default.
func (r *RollingV2Publisher) SetRetentionFloor(floor uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.retentionFloor = floor
}

// SetServableSource installs the publish-time sampler for the torrent
// client's loaded info-hashes. Entries the client cannot serve are
// dropped from the manifest — the V2 half of "validate before
// advertise". Nil (the default) disables the gate.
func (r *RollingV2Publisher) SetServableSource(fn func() map[metainfo.Hash]struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.servableSource = fn
}

// SetParentSection installs the ParentSection stamped onto every
// published manifest. Fork publishers call this at startup with the
// section built by ParentSectionFromCut. Nil clears (root-chain).
func (r *RollingV2Publisher) SetParentSection(section *ParentSection) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.parentSection = section
}

// resolveENRFP returns the ENR fingerprint for filename construction:
// the explicit override if set, else the downloader's. Caller must
// hold r.mu. Empty result means the fingerprint is not yet known —
// Publish treats that as a wiring error.
func (r *RollingV2Publisher) resolveENRFP() string {
	if r.enrFP != "" {
		return r.enrFP
	}
	if r.downloader != nil {
		return r.downloader.SelfENRFingerprint()
	}
	return ""
}

// NewRollingV2Publisher constructs a publisher for snapDir. Discovers
// existing chain.v2.<genID>.toml files and parses each to recover its
// name set. A generation whose .toml is unparseable is skipped —
// Cleanup() will sweep the orphan.
//
// Resumed generations have no recoverable order (genID is opaque, not a
// counter) — history is in directory-scan order. That is harmless: the
// first post-resume Publish appends the new canonical generation last,
// and eviction keys on subset-validity, not ordering.
//
// Returns an error if snapDir can't be read. A snapDir with no existing
// V2 generations is fine.
func NewRollingV2Publisher(snapDir string, torrentFS *AtomicTorrentFS, dl *Downloader) (*RollingV2Publisher, error) {
	if torrentFS == nil {
		return nil, fmt.Errorf("NewRollingV2Publisher: nil torrent fs")
	}

	entries, err := os.ReadDir(snapDir)
	if err != nil {
		return nil, fmt.Errorf("NewRollingV2Publisher: scanning %s: %w", snapDir, err)
	}
	var history []generationEntry
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		_, genID, ok := ParseChainTomlV2FileName(e.Name())
		if !ok {
			continue
		}
		names, err := loadManifestNames(filepath.Join(snapDir, e.Name()))
		if err != nil {
			// Unparseable — leave on disk, Cleanup() will sweep.
			continue
		}
		history = append(history, generationEntry{genID: genID, names: names})
	}

	return &RollingV2Publisher{
		contentRoots: NewContentRootIndex(),
		snapDir:      snapDir,
		torrentFS:    torrentFS,
		downloader:   dl,
		history:      history,
	}, nil
}

// loadManifestNames reads chain.v2.<seq>.toml at path and returns the
// set of snapshot names it references (blocks + meta + salt + domain
// kv/history/idx + caplin). Used during discovery and tests.
func loadManifestNames(path string) (map[string]struct{}, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	manifest, err := ParseV2(data)
	if err != nil {
		return nil, err
	}
	return manifestFileNames(manifest), nil
}

// manifestFileNames collects every snapshot file name a V2 manifest
// references. The result drives the validity check on each Publish: a
// retained generation is valid iff its set ⊆ the current generation's
// set.
//
// chain.v2.*.toml / .ucan + chain.ucan.* sidecars are NOT in the result
// — they are the publisher's own per-generation artefacts, not advertised
// snapshot files. Their lifecycle is handled by evictGenerationLocked.
func manifestFileNames(m *ChainTomlV2) map[string]struct{} {
	out := make(map[string]struct{})
	if m == nil {
		return out
	}
	for bi := range m.Blocks {
		b := &m.Blocks[bi]
		out[b.Name] = struct{}{}
	}
	for fi := range m.Meta {
		f := &m.Meta[fi]
		out[f.Name] = struct{}{}
	}
	for fi := range m.Salt {
		f := &m.Salt[fi]
		out[f.Name] = struct{}{}
	}
	for _, dom := range m.Domains {
		if dom == nil {
			continue
		}
		for fi := range dom.Files {
			out[dom.Files[fi].Name] = struct{}{}
		}
	}
	for ci := range m.Caplin {
		c := &m.Caplin[ci]
		out[c.Name] = struct{}{}
	}
	return out
}

// Publish generates a fresh V2 manifest from inv, writes it as
// chain.v2.<nextSeq>.toml in snapDir, builds its .torrent, registers
// the new generation with the underlying Downloader (if non-nil), and
// trims the oldest retained generation if history is over cap.
// enrUpdater receives the new generation's infohash.
//
// When a DelegationSource is configured, Publish ALSO writes the
// Authority UCAN sidecar (chain.ucan.authority.<fp>.<rev>.bin, the
// snapshotauth attestation) and stamps the V2 manifest's
// AuthorityUCANHash field with the UCAN torrent's infohash so consumers
// can fetch the sidecar by that hash. The sidecar is content-addressed
// by <rev>, so an unchanged delegation reuses the same file across
// generations; it is not evicted or cleaned up with a generation.
//
// On error, partial state is best-effort cleaned up (file written may
// stay; .torrent may be missing) — the caller should inspect snapDir
// state if precision matters. The returned hash is non-zero on success.
func (r *RollingV2Publisher) Publish(
	ctx context.Context,
	inv *snapshotinv.Inventory,
	authoritativeBlocks uint64,
	enrUpdater func(enr.Manifest),
) (metainfo.Hash, error) {
	if inv == nil {
		return metainfo.Hash{}, fmt.Errorf("RollingV2Publisher.Publish: nil inventory")
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	enrFP := r.resolveENRFP()
	if enrFP == "" {
		return metainfo.Hash{}, fmt.Errorf("RollingV2Publisher.Publish: ENR fingerprint not set (P2P not up, or SetENRFingerprint not called)")
	}

	// The storage component doesn't yet feed torrent hashes back into
	// the inventory after Seed (no downloader→storage callback wired),
	// so a publisher whose files are all on disk still has inventory
	// entries with zero TorrentHash — and GenerateV2 skips those,
	// emitting an effectively empty manifest. Stamp hashes from the
	// .torrent files on disk first so the published V2 manifest
	// actually lists the node's files.
	pieceCounts := populateInventoryTorrentHashes(inv, r.snapDir)
	populateInventoryContentRoots(inv, r.snapDir, r.contentRoots)

	manifest := GenerateV2(inv)

	// Servable gate: the inventory is add-only with respect to file
	// deletion, so an unwind's discard, an adoption cutover, or any
	// other unlink leaves entries carrying a stale TorrentHash. Drop
	// whatever the torrent client cannot actually serve before any
	// downstream step sees the manifest.
	if r.servableSource != nil {
		if servable := r.servableSource(); servable != nil {
			// Atomic-set gate first: a file rebuilt in place leaves its old
			// hash unservable, and the rest of its coordinate must go with
			// it rather than be advertised for a consumer to pair with the
			// previous generation.
			if dropped := FilterManifestByAtomicSet(manifest, servable); dropped > 0 && r.downloader != nil {
				r.downloader.log(log.LvlWarn, "[chaintoml] v2 atomic-set gate dropped incomplete coordinates",
					"dropped", dropped)
			}
			if dropped := FilterManifestByServable(manifest, servable); dropped > 0 && r.downloader != nil {
				r.downloader.log(log.LvlWarn, "[chaintoml] v2 servable gate dropped unservable entries",
					"dropped", dropped)
			}
		}
	}

	// Retention-floor filter: a minimal-mode publisher drops entries
	// whose range falls entirely below its prune window. Coverage[0]
	// gets pinned to the floor so the advertisement matches what the
	// publisher can serve. Zero floor (full-history default) is a no-op.
	if r.retentionFloor > 0 {
		FilterManifestByRetentionFloor(manifest, r.retentionFloor)
	}

	// Fork-publisher filter: on a fork chain, drop pre-cut + straddle
	// entries before any downstream step sees the manifest. The fork's
	// chain.v2 can only authoritatively attest post-cut files under
	// the fork's own trust root; pre-cut entries are
	// parent-canonicity, transported via raw BT info-hash discovery
	// on the parent's manifest. Self-check, marshalling, content-UCAN
	// mint all see the filtered manifest. Zero forkCutBlock (root
	// chain) is a no-op.
	if r.forkCutBlock > 0 {
		FilterForkManifestPostCutOnly(manifest, r.forkCutBlock, r.forkStepToBlock)
	}

	// Stamp chain identity (see fork-spec.md § Identification). The
	// fields are absent — and consumers fall back to the legacy
	// chain-by-association — until SetChainIdentity is wired. r.mu is
	// already held by Publish (see top of this function), so read
	// directly.
	manifest.GenesisFork = r.chainIdentityGenesisFork
	manifest.Forks = r.chainIdentityForks
	if r.parentSection != nil {
		sectionCopy := *r.parentSection
		manifest.Parent = &sectionCopy
	}

	// Producer self-check: fail loud if this manifest disagrees with
	// canonical for any known-canonical name. The check happens BEFORE
	// any file is written / built / seeded / advertised — on failure
	// nothing about this generation makes it onto disk, into the
	// torrent client, or into the ENR. Per direction
	// (docs/plans/20260515-three-layer-snapshot-distribution.md): the
	// node stops publishing this generation but keeps running; the
	// caller logs at Warn and the next inventory-change-triggered
	// Publish retries (in case the underlying retire bug is transient).
	if r.selfCheck != nil {
		if err := r.selfCheck(manifest); err != nil {
			return metainfo.Hash{}, fmt.Errorf("publisher self-check: %w", err)
		}
	}

	// The generation ID is derived from this generation's content — the
	// inventory-derived manifest bytes plus the Authority UCAN bytes.
	// This makes the genID a per-node property: a no-op republish of
	// unchanged content reuses the same genID (and dedups), and the ID
	// is stable across a restart. It is NOT a cross-publisher converger
	// — each node embeds its own Authority UCAN, so two nodes never
	// share a genID. It is derived from the manifest BEFORE its
	// AuthorityUCANHash is stamped, breaking the circular dependency —
	// AuthorityUCANHash names the UCAN torrent, which is itself named by
	// this genID.
	coreBytes, err := MarshalV2(manifest)
	if err != nil {
		return metainfo.Hash{}, fmt.Errorf("marshal chain.v2 manifest: %w", err)
	}
	var ucanBytes []byte
	if r.delegationSource != nil {
		ucanBytes, err = r.delegationSource()
		if err != nil {
			return metainfo.Hash{}, fmt.Errorf("delegation source: %w", err)
		}
	}
	var identityLog []byte
	if r.identityLogSrc != nil {
		identityLog, err = r.identityLogSrc()
		if err != nil {
			return metainfo.Hash{}, fmt.Errorf("identity log source: %w", err)
		}
	}
	genID := genIDFromContent(append(append([]byte(nil), coreBytes...), ucanBytes...))
	name := ChainTomlV2FileName(enrFP, genID)
	path := filepath.Join(r.snapDir, name)

	// Write the Authority UCAN sidecar first when one is configured: its
	// torrent info-hash is stamped into the manifest's AuthorityUCANHash,
	// so the final manifest bytes can only be produced once the UCAN
	// torrent exists. The sidecar is named by a content-addressed <rev>,
	// not the manifest's genID — a generation republish that does not
	// rotate the delegation reuses the exact same file/torrent/info-hash
	// (the writes below are all idempotent for byte-identical content).
	ucanHashHex, err := r.publishSidecar(ctx, SidecarKindAuthorityUCAN, enrFP, ucanBytes)
	if err != nil {
		return metainfo.Hash{}, err
	}
	logHashHex, err := r.publishSidecar(ctx, SidecarKindIdentityLog, enrFP, identityLog)
	if err != nil {
		return metainfo.Hash{}, err
	}

	tomlBytes := coreBytes
	if ucanHashHex != "" || logHashHex != "" {
		manifest.AuthorityUCANHash = ucanHashHex
		manifest.IdentityLogHash = logHashHex
		// The CID is the integrity check and the info-hash beside it only a
		// locator, so both are stamped from the same bytes the sidecar holds.
		if manifest.AuthorityUCANCID, err = sidecarCID(ucanHashHex, ucanBytes); err != nil {
			return metainfo.Hash{}, err
		}
		if manifest.IdentityLogCID, err = sidecarCID(logHashHex, identityLog); err != nil {
			return metainfo.Hash{}, err
		}
		tomlBytes, err = MarshalV2(manifest)
		if err != nil {
			return metainfo.Hash{}, fmt.Errorf("marshal chain.v2 manifest: %w", err)
		}
	}
	if serr := saveChainTomlFile(path, tomlBytes); serr != nil {
		return metainfo.Hash{}, fmt.Errorf("save %s: %w", name, serr)
	}

	// Producer Content UCAN: mint a Content UCAN over the just-written
	// .toml bytes and persist chain.v2.<enr-fp>.<seq>.ucan alongside.
	// Per docs/plans/20260520-chaintoml-ucan-flow-spec.md the Content
	// UCAN replaces the interim .sig — it binds chain.v2:hash:<sha256>
	// to the .toml so a redistributor cannot modify the bytes without
	// invalidating the attestation. Failure here removes the .toml that
	// was just written (don't seed unattested content) and aborts the
	// publish for this generation; the caller logs at Warn and the node
	// continues running.
	// The Content UCAN is for a consumer holding these bytes with no live
	// identity vouching for them — a webseed, a stranger in the swarm, an
	// archive. On the live path the peer is authenticated as its identity,
	// so nothing fetches this by hash and none is advertised; it is found
	// by name beside the generation it attests.
	var attestationHash [20]byte
	if r.contentMinter != nil {
		cucanName := ChainV2ContentUCANFileName(enrFP, genID)
		cucanPath := filepath.Join(r.snapDir, cucanName)
		// genID is content-addressed over the manifest+authority-UCAN
		// bytes, so a republish of the same generation must reuse the
		// existing .ucan/.torrent pair. Re-minting would produce
		// different bytes, which then desynchronises the .ucan content
		// from the piece hash in the already-built .torrent — consumers
		// download the current .ucan bytes over BT, verify against the
		// stale .torrent's piece hash, mismatch, retry forever. Skip the
		// mint when both artefacts are already on disk from a prior
		// publish of this generation.
		_, cucanErr := os.Stat(cucanPath)
		_, cucanTorrentErr := os.Stat(cucanPath + ".torrent")
		if cucanErr != nil || cucanTorrentErr != nil {
			ucanBytes, uerr := r.contentMinter(tomlBytes)
			if uerr != nil {
				_ = dir.RemoveFile(path)
				return metainfo.Hash{}, fmt.Errorf("publisher content UCAN %s: %w", name, uerr)
			}
			// Removing any stale artefacts before write forces
			// BuildTorrentIfNeed to rebuild the .torrent to match
			// the fresh .ucan bytes — its exists-short-circuit would
			// otherwise leave the .torrent pointing at the previous
			// generation's piece hash.
			_ = dir.RemoveFile(cucanPath + ".torrent")
			if serr := saveChainTomlFile(cucanPath, ucanBytes); serr != nil {
				_ = dir.RemoveFile(path)
				return metainfo.Hash{}, fmt.Errorf("save %s: %w", cucanName, serr)
			}
		}
		if _, berr := BuildTorrentIfNeed(ctx, cucanName, r.snapDir, r.torrentFS); berr != nil {
			_ = dir.RemoveFile(path)
			_ = dir.RemoveFile(cucanPath)
			return metainfo.Hash{}, fmt.Errorf("build %s.torrent: %w", cucanName, berr)
		}
		cucanSpec, lerr := r.torrentFS.LoadByName(cucanName + ".torrent")
		if lerr != nil {
			_ = dir.RemoveFile(path)
			_ = dir.RemoveFile(cucanPath)
			return metainfo.Hash{}, fmt.Errorf("load %s.torrent: %w", cucanName, lerr)
		}
		attestationHash = cucanSpec.InfoHash
		if r.downloader != nil {
			if aerr := r.downloader.AddNewSeedableFile(ctx, cucanName); aerr != nil {
				_ = dir.RemoveFile(path)
				_ = dir.RemoveFile(cucanPath)
				return metainfo.Hash{}, fmt.Errorf("seed %s: %w", cucanName, aerr)
			}
		}
	}

	if _, berr := BuildTorrentIfNeed(ctx, name, r.snapDir, r.torrentFS); berr != nil {
		return metainfo.Hash{}, fmt.Errorf("build %s.torrent: %w", name, berr)
	}
	spec, err := r.torrentFS.LoadByName(name + ".torrent")
	if err != nil {
		return metainfo.Hash{}, fmt.Errorf("load %s.torrent: %w", name, err)
	}

	if r.downloader != nil {
		if err := r.downloader.AddNewSeedableFile(ctx, name); err != nil {
			return metainfo.Hash{}, fmt.Errorf("seed %s: %w", name, err)
		}
	}

	domainSteps, mergeDepth, minStep := ComputeENRFields(manifest)
	entry := enr.Manifest{
		AuthoritativeBlocks: authoritativeBlocks,
		KnownBlocks:         authoritativeBlocks,
		InfoHash:            spec.InfoHash,
		DomainSteps:         domainSteps,
		MergeDepth:          mergeDepth,
		MinStep:             minStep,
		AttestationHash:     attestationHash,
	}
	// The residency locator survives a manifest republish: holdings did not
	// change because a generation was cut, and dropping the locator would
	// read as "this node holds nothing".
	entry.ResidencyHash = r.residencyHashLocked()
	if enrUpdater != nil {
		enrUpdater(entry)
	}
	r.residency = &residencyInput{
		manifest: manifest,
		pieces:   pieceCounts,
		enrFP:    enrFP,
		entry:    entry,
		updater:  enrUpdater,
	}

	canonical := manifestFileNames(manifest)
	// Content-addressed genID: republishing identical content yields the
	// same genID. If this generation is already in history — a no-op
	// republish, or one a post-restart directory scan re-discovered
	// (discovery rebuilds history in scan order, not publish order) —
	// drop the stale entry so the just-published generation lands at the
	// tail. evictInvalidLocked treats the tail as the canonical
	// generation, so the freshly published one must be there.
	for i, gen := range r.history {
		if gen.genID == genID {
			r.history = append(r.history[:i], r.history[i+1:]...)
			break
		}
	}
	r.history = append(r.history, generationEntry{genID: genID, names: canonical})
	r.evictInvalidLocked(enrFP, canonical)
	r.reapMergedLocked()

	return spec.InfoHash, nil
}

// evictInvalidLocked walks retained generations (excluding the latest,
// which IS canonical) and evicts any whose name-set isn't a subset of
// canonical. The latest is always kept. Caller must hold r.mu.
//
// After per-generation eviction the function unseeds orphan snapshot
// names — names that appeared in an evicted generation but are not in
// canonical and not in any surviving retained generation. The merger
// is expected to delete those files from disk; this step ensures the
// torrent client stops advertising them even if the merger didn't drop
// the torrent registration.
func (r *RollingV2Publisher) evictInvalidLocked(enrFP string, canonical map[string]struct{}) {
	if len(r.history) <= 1 {
		return
	}

	kept := r.history[:0:0]
	var evicted []generationEntry

	for i := 0; i < len(r.history)-1; i++ {
		gen := r.history[i]
		if r.allDeliverableLocked(gen.names, canonical) {
			kept = append(kept, gen)
			continue
		}
		evicted = append(evicted, gen)
	}

	if len(evicted) == 0 {
		return
	}

	// Survivors keep their insertion order; the canonical entry (newest)
	// is appended last so r.history's tail stays the most recent Publish.
	kept = append(kept, r.history[len(r.history)-1])
	r.history = kept

	// Build the union of names still referenced by any retained
	// generation. Anything in an evicted gen but NOT in this union is
	// an orphan — unseed it.
	stillReferenced := make(map[string]struct{})
	for _, gen := range r.history {
		for name := range gen.names {
			stillReferenced[name] = struct{}{}
		}
	}

	orphanNames := make(map[string]struct{})
	for _, gen := range evicted {
		r.evictGenerationLocked(enrFP, gen.genID)
		for name := range gen.names {
			if _, kept := stillReferenced[name]; kept {
				continue
			}
			orphanNames[name] = struct{}{}
		}
	}

	if r.downloader != nil {
		for name := range orphanNames {
			// DropTorrentByName deliberately preserves the .torrent
			// sidecar for republish-in-place callers; an orphaned name
			// is going away for good, so Delete instead — drops the
			// registration AND removes the sidecar. Data-file removal
			// stays with the merger (per this method's docstring).
			_ = r.downloader.Delete(name)
		}
	}
}

// isSubsetOf reports whether every key in a is also in b.
// allDeliverableLocked reports whether every name is still servable:
// either the current generation lists it, or the merge moved its bytes to
// the merged directory, where the torrent keeps the same info-hash. A
// generation is only evicted once it promises something that can no
// longer be delivered. Caller must hold r.mu.
func (r *RollingV2Publisher) allDeliverableLocked(names, canonical map[string]struct{}) bool {
	for name := range names {
		if _, ok := canonical[name]; ok {
			continue
		}
		held := snapshotinv.ResolveExistingPath(filepath.Join(r.snapDir, snaptype.MergedDirName), name)
		if _, err := os.Stat(held); err != nil {
			return false
		}
	}
	return true
}

//nolint:unused // superseded by the per-item variant this branch uses; kept to match upstream
func isSubsetOf(a, b map[string]struct{}) bool {
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}

// evictGenerationLocked removes the V2 manifest + its paired Content
// UCAN for a single genID. The Content UCAN may not exist (content
// minter unset for that generation); RemoveFile on a missing path is a
// silent no-op. Caller must hold r.mu.
//
// The Authority UCAN sidecar is deliberately NOT removed here — it is
// content-addressed and shared across generations, so evicting one
// generation must not delete an Authority UCAN another generation (or a
// future republish) still references. Authority UCANs are long-lived;
// they are not garbage-collected by the rolling buffer.
//
// Unseeding orphan snapshot files is done by evictInvalidLocked once
// the full set of evictions for this Publish is known.
func (r *RollingV2Publisher) evictGenerationLocked(enrFP, genID string) {
	tomlName := ChainTomlV2FileName(enrFP, genID)
	contentUCANName := ChainV2ContentUCANFileName(enrFP, genID)
	if r.downloader != nil {
		r.downloader.DropTorrentByName(tomlName)
		r.downloader.DropTorrentByName(contentUCANName)
	}
	_ = dir.RemoveFile(filepath.Join(r.snapDir, tomlName))
	_ = dir.RemoveFile(filepath.Join(r.snapDir, tomlName+".torrent"))
	_ = dir.RemoveFile(filepath.Join(r.snapDir, contentUCANName))
	_ = dir.RemoveFile(filepath.Join(r.snapDir, contentUCANName+".torrent"))
}

// ResumeSeeding re-registers, with the downloader, every retained
// generation's artefacts — the chain.v2.<fp>.<genID>.toml manifest plus
// any Content UCAN (.ucan) sidecar — AND every Authority UCAN
// (chain.ucan.authority.<fp>.<rev>.bin) on disk, so a restarted
// publisher keeps seeding the generations NewRollingV2Publisher
// recovered from disk. Authority UCANs are re-seeded unconditionally:
// they are content-addressed and shared across generations, so they are
// not gated on the per-generation retained set.
//
// NewRollingV2Publisher's directory scan rebuilds history but does NOT
// seed, and the downloader's general AddTorrentsFromDisk pass
// deliberately skips chain.v2.* / chain.ucan.* files (consumers fetch
// those on demand). Without this call a restarted publisher would stop
// seeding every retained generation until its next Publish — breaking
// the validity rule's promise that a peer holding a stale ENR can
// still fetch the generation it handshook on.
//
// No-op when no downloader is wired (tests). Idempotent — re-seeding an
// already-registered torrent is harmless. Per-artefact errors are
// joined and returned, never fatal individually, so one missing
// sidecar can't stop the rest being re-seeded.
func (r *RollingV2Publisher) ResumeSeeding(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.downloader == nil {
		return nil
	}

	retained := make(map[string]struct{}, len(r.history))
	for _, gen := range r.history {
		retained[gen.genID] = struct{}{}
	}

	entries, err := os.ReadDir(r.snapDir)
	if err != nil {
		return fmt.Errorf("RollingV2Publisher.ResumeSeeding: %w", err)
	}
	var errs []error
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if _, _, ok := ParseChainAuthorityUCANFileName(name); ok {
			if err := r.downloader.AddNewSeedableFile(ctx, name); err != nil {
				errs = append(errs, fmt.Errorf("re-seed %s: %w", name, err))
			}
			continue
		}
		genID, ok := generationArtefactGenID(name)
		if !ok {
			continue
		}
		if _, kept := retained[genID]; !kept {
			continue
		}
		if err := r.downloader.AddNewSeedableFile(ctx, name); err != nil {
			errs = append(errs, fmt.Errorf("re-seed %s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

// Cleanup removes any per-generation artefact (chain.v2.<genID>.toml,
// its Content UCAN .ucan, and their .torrent sidecars) in snapDir whose
// genID is not in the current history. Useful after a crash mid-publish
// (file written but the genID never reached history). Idempotent.
//
// Authority UCAN sidecars (chain.ucan.authority.<fp>.<rev>.bin) are not
// per-generation and are left untouched — they are long-lived and
// content-deduped; the rolling buffer does not garbage-collect them.
//
// The current generations stay registered in the torrent client; only
// orphans are removed.
func (r *RollingV2Publisher) Cleanup() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	keep := make(map[string]struct{}, len(r.history))
	for _, gen := range r.history {
		keep[gen.genID] = struct{}{}
	}

	entries, err := os.ReadDir(r.snapDir)
	if err != nil {
		return fmt.Errorf("RollingV2Publisher.Cleanup: %w", err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		genID, ok := generationArtefactGenID(e.Name())
		if !ok {
			continue
		}
		if _, kept := keep[genID]; kept {
			continue
		}
		// Orphan — drop torrent registration just in case, then
		// remove files. DropTorrentByName is a no-op if not registered.
		if r.downloader != nil {
			r.downloader.DropTorrentByName(e.Name())
		}
		_ = dir.RemoveFile(filepath.Join(r.snapDir, e.Name()))
		_ = dir.RemoveFile(filepath.Join(r.snapDir, e.Name()+".torrent"))
	}
	return nil
}

// LatestGenID returns the most recent generation's genID and ok=true.
// ok is false if no generation has ever been published. "Most recent"
// is the last Publish in this process; after a resume with no Publish
// yet it is whichever generation the directory scan saw last.
func (r *RollingV2Publisher) LatestGenID() (genID string, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.history) == 0 {
		return "", false
	}
	return r.history[len(r.history)-1].genID, true
}

// History returns a copy of the current generation IDs in history
// order (most recent last). For tests + diagnostics.
func (r *RollingV2Publisher) History() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.history))
	for i, gen := range r.history {
		out[i] = gen.genID
	}
	return out
}

// populateInventoryTorrentHashes scans snapDir (and the known state
// subdirs) for .torrent files and stamps their infohashes onto matching
// inventory entries. It's the stop-gap until the downloader feeds hashes
// back into the inventory after Seed: without it, a node whose snapshot
// files are all on disk still has zero-hash inventory entries, and
// GenerateV2 skips those — yielding an essentially empty V2 manifest.
//
// SetTorrentHash is a no-op for names with no matching entry, so scanning
// every .torrent file (including chain.v2.*.toml.torrent) is safe.
func populateInventoryTorrentHashes(inv *snapshotinv.Inventory, snapDir string) map[string]uint64 {
	pieces := map[string]uint64{}
	if inv == nil || snapDir == "" {
		return pieces
	}
	stamp := func(d string) {
		entries, err := os.ReadDir(d)
		if err != nil {
			return
		}
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".torrent") {
				continue
			}
			mi, err := metainfo.LoadFromFile(filepath.Join(d, e.Name()))
			if err != nil {
				continue
			}
			base := strings.TrimSuffix(e.Name(), ".torrent")
			hash := [20]byte(mi.HashInfoBytes())
			snapshotinv.SetTorrentHash(inv, base, hash)
			if info, infoErr := mi.UnmarshalInfo(); infoErr == nil {
				if n := info.NumPieces(); n > 0 {
					pieces[base] = uint64(n)
				}
			}
		}
	}
	stamp(snapDir)
	for _, sub := range chainTomlScanSubdirs {
		stamp(filepath.Join(snapDir, sub))
	}
	// caplin/ is not in chainTomlScanSubdirs, which is V1's state-only
	// scan list; scan it explicitly so caplin hashes land.
	stamp(filepath.Join(snapDir, "caplin"))
	return pieces
}

// populateInventoryContentRoots stamps the content root of every local file
// the index has already hashed. A name the index has no value for yet is left
// without one and picked up by a later publish; GenerateV2 omits the field
// rather than advertising a root it cannot stand behind.
func populateInventoryContentRoots(inv *snapshotinv.Inventory, snapDir string, idx *ContentRootIndex) {
	if inv == nil || snapDir == "" || idx == nil {
		return
	}
	paths := map[string]string{}
	index := func(d string) {
		entries, err := os.ReadDir(d)
		if err != nil {
			return
		}
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			paths[e.Name()] = filepath.Join(d, e.Name())
		}
	}
	index(snapDir)
	for _, sub := range chainTomlScanSubdirs {
		index(filepath.Join(snapDir, sub))
	}
	index(filepath.Join(snapDir, "caplin"))

	for _, e := range inv.AllLocalFiles() {
		path, ok := paths[e.Name]
		if !ok {
			continue
		}
		if root, size, held := idx.Lookup(path); held {
			snapshotinv.SetContentRoot(inv, e.Name, root, size)
		}
	}
}

// StartContentRoots begins hashing the files this publisher advertises, so
// their roots can be published. Until it is called no entry carries one.
func (r *RollingV2Publisher) StartContentRoots(ctx context.Context) {
	r.contentRoots.Start(ctx)
}

// SetContentRootIndex adopts an index that outlives this publisher. A round's
// publisher is built and discarded, so hashing only ever completes in an index
// owned by something longer-lived.
func (r *RollingV2Publisher) SetContentRootIndex(idx *ContentRootIndex) {
	if idx == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.contentRoots = idx
}

// publishSidecar writes a content-addressed sidecar, builds its torrent
// and seeds it, returning the info-hash to stamp into the manifest.
// Empty content means there is nothing to advertise.
//
// The name carries a revision taken from the content, not the
// manifest's generation: a republish that does not change the artefact
// reuses the same file, torrent and info-hash, so consumers refetch
// exactly when it actually changed.
func (r *RollingV2Publisher) publishSidecar(ctx context.Context, kind, enrFP string, content []byte) (string, error) {
	if len(content) == 0 {
		return "", nil
	}
	name := ChainSidecarFileName(kind, enrFP, genIDFromContent(content))
	if err := saveChainTomlFile(filepath.Join(r.snapDir, name), content); err != nil {
		return "", fmt.Errorf("save %s: %w", name, err)
	}
	if _, err := BuildTorrentIfNeed(ctx, name, r.snapDir, r.torrentFS); err != nil {
		return "", fmt.Errorf("build %s.torrent: %w", name, err)
	}
	spec, err := r.torrentFS.LoadByName(name + ".torrent")
	if err != nil {
		return "", fmt.Errorf("load %s.torrent: %w", name, err)
	}
	if r.downloader != nil {
		if err := r.downloader.AddNewSeedableFile(ctx, name); err != nil {
			return "", fmt.Errorf("seed %s: %w", name, err)
		}
	}
	return hex.EncodeToString(spec.InfoHash[:]), nil
}

// sidecarCID names a sidecar's content, or nothing when there is no sidecar.
func sidecarCID(infoHashHex string, body []byte) (string, error) {
	if infoHashHex == "" || len(body) == 0 {
		return "", nil
	}
	id, err := cidstore.CIDOf(body)
	if err != nil {
		return "", fmt.Errorf("naming sidecar content: %w", err)
	}
	return id.String(), nil
}
