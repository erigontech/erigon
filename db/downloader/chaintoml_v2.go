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

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/preverified"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/chain"
	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/p2p/forkid"
	"github.com/pelletier/go-toml/v2"
)

// ChainTomlVersion is the format version for chain.toml.
// V1 (implicit): flat key-value map of filename → torrent hash.
// V2 (explicit): versioned format with [blocks], [meta], [salt],
// [domains.*], [[caplin]] sections.
const ChainTomlV2Version = 2

// Wire-level kind names for DomainFileEntry.Kind. The on-disk format
// always uses these explicit strings; an empty Kind from an older
// publisher is normalized to KindKVName by the parser.
const (
	KindKVName       = "kv"
	KindHistoryName  = "history"
	KindIdxName      = "idx"
	KindAccessorName = "accessor" // index/accessor of a primary (.bt/.kvi/.kvei/.vi/.efi/.idx)
)

// ChainTomlV2 is the structured representation of a V2 chain.toml manifest.
type ChainTomlV2 struct {
	Version int `toml:"version"`

	// GenesisFork is hex(CRC32(genesis_hash)) — the identity-tree anchor
	// shared by a chain and every fork of it. The live EIP-2124 fork ID
	// is derived from GenesisFork + Forks; it is not stored as a scalar.
	// Empty for back-compat on manifests produced before Phase-1 fork
	// identification landed; a consumer with a populated local
	// GenesisFork rejects peers whose value differs.
	// See erigon-documents/.../fork-spec.md § Identification.
	GenesisFork string `toml:"genesis-fork,omitempty"`

	// Forks is the activated continuous (non-contentious) fork schedule.
	// Each entry pins where its fork activated (block height or
	// timestamp) so a consumer can map any file to its fork epoch and
	// derive the chain's EIP-2124 fork ID. A contentious fork is NOT an
	// entry here — it is a separate manifest with a [parent] section.
	Forks []ForkActivation `toml:"forks,omitempty"`

	// Parent is populated only on a fork manifest. It records the
	// derived chain's lineage so a fork-follower can wire both EL and
	// CL halves at bootstrap: which parent chain, where the cut
	// happened, against which parent V2 manifest, and the CL details
	// (genesis-validators-root + fork-version + config name) needed to
	// stand up the fork's Caplin alongside the EL. Absent on a root
	// chain. See docs/plans/20260522-fork-identification-impl.md
	// § Phase 2.
	Parent *ParentSection `toml:"parent,omitempty"`

	// AuthorityUCANHash is the torrent infohash of the Authority UCAN
	// (chain.ucan.authority.<enr-fp>.<rev>.bin) — the long-lived
	// delegation rooting this node's publish authority in a configured
	// trust anchor. Hex-encoded 20 bytes; empty when this node is not
	// running with attestation. Verifiers configured with a non-nil
	// TrustConfig MUST reject peers whose manifest carries no
	// AuthorityUCANHash; trust-everyone deployments ignore the field.
	// The per-generation Content UCAN is name-derived
	// (chain.v2.<enr-fp>.<seq>.ucan), so it needs no manifest field.
	AuthorityUCANHash string `toml:"authority_ucan_hash,omitempty"`

	// AuthorityUCANCID names the same bundle by its content: a CIDv1 over
	// SHA2-256. The info-hash beside it is only a locator, and a torrent v1
	// info-hash is SHA-1 — so without this the reference's integrity rests on
	// SHA-1, and with it that weakness is a routing nuisance rather than an
	// authenticity break. Empty from a publisher that predates it, which says
	// nothing about the content rather than naming the wrong thing.
	AuthorityUCANCID string `toml:"authority_ucan_cid,omitempty"`

	// IdentityLogHash is the torrent infohash of this publisher's SCID
	// log sidecar. A consumer fetches it to learn which keys and which
	// peers are this identity, which is what lets a trust root name an
	// identity rather than a key. Empty when the node has no identity.
	IdentityLogHash string `toml:"identity_log_hash,omitempty"`

	// IdentityLogCID names the log by its content, for the same reason.
	IdentityLogCID string `toml:"identity_log_cid,omitempty"`

	// Block snapshot files — deterministic, all nodes produce identical
	// files. Typed list of BlockFileEntry (name + range + hash + trust +
	// optional proof_root). The wire form is `[[blocks]]` array-of-tables;
	// the parser also accepts the legacy `[blocks]` flat map (name → hash)
	// for back-compat and normalises it into typed entries with the range
	// derived from the filename.
	Blocks []BlockFileEntry `toml:"blocks,omitempty"`

	// Chain-config metadata files (erigondb.toml).
	Meta []PlainFileEntry `toml:"meta,omitempty"`

	// Hash-derivation salts (salt-blocks.txt, salt-state.txt). Separated
	// from meta because semantics differ — salts feed the deterministic
	// rebuild of accessors, meta is human-edited config.
	Salt []PlainFileEntry `toml:"salt,omitempty"`

	// Per-domain state snapshot sections (covers kv + history + idx kinds).
	Domains map[string]*DomainManifest `toml:"domains,omitempty"`

	// Caplin beacon archive files (caplin/v*.seg).
	Caplin []CaplinFileEntry `toml:"caplin,omitempty"`

	// Auxiliary is **reserved and unimplemented**: derived data from outside
	// the standard set - analytics extracts, app datasets. Nothing writes it
	// and no consumer reads it yet.
	//
	// It is a section rather than a flag on an existing entry so that a reader
	// which predates it skips the whole thing; a reader ignoring an unknown
	// *field* would still parse the entry and treat it as chain data.
	//
	// These entries reach neither items view because their root of trust is
	// per-file, named by Provenance, rather than the chain's. Serving RPC
	// rather than consensus does not put a file here: a standard-set file is
	// trusted like a domain whatever it is for, and whether a node wants one
	// is its own config.
	Auxiliary []AuxiliaryFileEntry `toml:"auxiliary,omitempty"`
}

// DomainManifest describes the available files for a single state domain.
// Files may be of mixed kind (kv, history, idx); coverage is computed
// from the kv kind only — that's the canonical primary that defines the
// domain's step coverage.
type DomainManifest struct {
	// Coverage is the [from, to) step range covered by kv files. Other
	// kinds align to the same ranges but coverage is reported on kv.
	Coverage [2]uint64 `toml:"coverage"`

	// Files lists the individual snapshot files with their step ranges,
	// kinds, hashes, and trust.
	Files []DomainFileEntry `toml:"files,omitempty"`
}

// DomainFileEntry is a single file in a domain manifest.
type DomainFileEntry struct {
	Name string `toml:"name"`
	// Range is the [from, to) step range this file covers.
	Range [2]uint64 `toml:"range"`
	// Kind is "kv" (default when empty for back-compat), "history" (.v),
	// "idx" (.ef), or "accessor" (a primary's index — .bt/.kvi/.kvei/
	// .vi/.efi).
	Kind  string `toml:"kind,omitempty"`
	Hash  string `toml:"hash"`
	Trust string `toml:"trust"`

	FileIdentity
	ContentDeclaration

	// ProofRoot is the hex-encoded state-trie root recorded inside this
	// file (currently populated for commitment-domain primaries — the
	// `state` key carries this for every step boundary regardless of
	// pruning mode). Empty when the file records no root.
	//
	// Closes the cryptographic chain that ties state to blocks: a
	// consumer can verify ProofRoot against its own block header's
	// stateRoot for AtBlock — using only block headers, no snapshot
	// data — before downloading the file.
	ProofRoot string `toml:"proof_root,omitempty"`

	// AtBlock is the block whose execution produced ProofRoot. Together
	// with AtTxNum it positions the proof in the chain timeline.
	AtBlock uint64 `toml:"at_block,omitempty"`

	// AtTxNum is the txnum at which ProofRoot was recorded.
	AtTxNum uint64 `toml:"at_tx_num,omitempty"`

	// IsPartialBlock is true when AtTxNum < the block's max txnum — the
	// file's last record is mid-block. Consumers MUST NOT treat such
	// files as a valid snapshot-tip state.
	IsPartialBlock bool `toml:"is_partial_block,omitempty"`

	// PendingReplacement is true when this file's step range is not
	// power-of-two aligned, which any cut landing mid-step produces - a
	// fork-from, or an unwind. A later merge supersedes it. Such an entry is
	// offered and kept out of the canonical view: a consumer needs the bytes,
	// and quorum must not lock onto a shape that is about to change.
	PendingReplacement bool `toml:"pending_replacement,omitempty"`
}

// BlockFileEntry is a single block snapshot file (.seg or .idx).
// Mirrors DomainFileEntry's shape so block files carry the same
// (Name, Range, Hash, Trust, ProofRoot, PendingReplacement) surface
// as domain primaries. Range is [from, to) in block units; ProofRoot
// is currently always empty for blocks (no anchor recorded today)
// but reserved so a future history-proof commitment can attach
// without another schema rev.
type BlockFileEntry struct {
	Name string `toml:"name"`
	// Range is the [from, to) block range this file covers. Derived
	// from the filename for legacy entries.
	Range [2]uint64 `toml:"range,omitempty"`
	Hash  string    `toml:"hash"`
	Trust string    `toml:"trust,omitempty"`
	FileIdentity
	ContentDeclaration
	// ProofRoot is hex-encoded; empty for the canonical block files
	// today. Reserved for a future history-proof commitment.
	ProofRoot string `toml:"proof_root,omitempty"`
	// PendingReplacement mirrors DomainFileEntry.PendingReplacement.
	PendingReplacement bool `toml:"pending_replacement,omitempty"`
}

// CaplinFileEntry is a single caplin beacon-archive file. Same shape as
// the (currently flat-map) Blocks section, promoted to a typed list so
// it can grow a Kind field if blob/state archives appear.
type CaplinFileEntry struct {
	Name  string `toml:"name"`
	Hash  string `toml:"hash"`
	Trust string `toml:"trust,omitempty"`
	FileIdentity
	ContentDeclaration
}

// FileIdentity is what a manifest entry says about a file's bytes, as opposed
// to where to fetch them. Shared by every section because every one of them
// names files, and because a field defined in only some of them is a field a
// producer cannot use.
//
// Hash and HashV2 are locators; everything here is identity. A consumer that
// downloaded a file checks it against Root and Size. A node that could *build*
// the file needs more than that: the bytes are a function of production
// parameters, so Encoding names the compression profile it was written under
// and Salt the salt an accessor was built with. Without those a rebuild that
// differs is unattributable - which is the gap the chain.toml self-check kept
// reporting and could not interpret.
type FileIdentity struct {
	// Size is the file's length in bytes, which Root does not carry.
	Size uint64 `toml:"size,omitempty"`

	// Root is the hex-encoded content root: SHA-256 over 16 KiB blocks with
	// the leaf layer zero-padded to a power of two. Being a function of
	// content alone is what lets two producers record the same value without
	// coordinating, and what a residency claim keys on. Empty when the
	// producer has not computed it yet.
	Root string `toml:"root,omitempty"`

	// PieceLength is the torrent piece length, a power of two at least
	// 16 KiB. It is the unit a residency claim counts in and the unit a
	// sampler addresses.
	PieceLength uint64 `toml:"piece_length,omitempty"`

	// HashV2 is the BitTorrent v2 locator, for when the swarm carries one.
	HashV2 string `toml:"hash_v2,omitempty"`

	// Encoding names the compression profile the bytes were written under, or
	// "none". It is per entry rather than per manifest because a set can hold
	// files written by different producers.
	Encoding string `toml:"encoding,omitempty"`

	// Salt is the salt an accessor was built with, and is meaningless for
	// anything else. One salt per chain, distributed with the snapshots.
	Salt string `toml:"salt,omitempty"`

	// DA states the file's erasure coding, when it has any.
	DA *DABlock `toml:"da,omitempty"`
}

// ContentDeclaration is what a supplier says it checked about a file, as
// opposed to what the bytes are. FileIdentity is a function of content alone,
// so two producers record the same values without coordinating; a declaration
// is one holder's statement and two holders may differ.
type ContentDeclaration struct {
	// Attestation is "vouched", "unvouched" or "undeclared" - see
	// snapshot.ParseAttestation. Absent reads as undeclared, so a manifest
	// predating the field declares nothing rather than a vouching.
	Attestation string `toml:"attestation,omitempty"`
}

// DABlock states a file's erasure coding. Parity is its own file with its own
// torrent and its own root, so a file that gains parity keeps its info-hash
// and its swarm, and a consumer that only wants data never touches it.
type DABlock struct {
	ParityRoot string `toml:"parity_root"`
	ParitySize uint64 `toml:"parity_size"`

	// K data pieces and M parity pieces per stripe. Striped rather than one
	// code over the whole file so serving or rebuilding one parity piece
	// reads K pieces, not everything.
	K uint64 `toml:"k"`
	M uint64 `toml:"m"`

	// Field is the Galois field the code is over.
	Field string `toml:"field"`

	// ProofCID and ProofHash name the encoding proof: what says the data and
	// parity pieces form a codeword, so that sampling means something without
	// trusting the parity root.
	ProofCID  string `toml:"proof_cid,omitempty"`
	ProofHash string `toml:"proof_hash,omitempty"`
}

// PlainFileEntry is a file the manifest names with no coverage range: the
// chain config and the hash-derivation salts. They were name-to-hash maps,
// which left them the only sections that could not carry a root.
type PlainFileEntry struct {
	Name  string `toml:"name"`
	Hash  string `toml:"hash"`
	Trust string `toml:"trust,omitempty"`
	FileIdentity
}

// ForkActivation is one entry in the manifest's activated continuous fork
// schedule. Exactly one of Block or Time is set: height-based forks
// (pre-Merge upgrades) set Block; time-based forks (post-Merge upgrades,
// e.g. Shanghai/Cancun) set Time. Name is the chain.Config field name
// (e.g. "ShanghaiTime", "CancunTime") — informational and not
// load-bearing for fork-ID derivation, which depends only on the sorted
// activation values.
type ForkActivation struct {
	Name  string `toml:"name,omitempty"`
	Block uint64 `toml:"block,omitempty"`
	Time  uint64 `toml:"time,omitempty"`
}

// ParentSection records a fork chain's lineage. Present only on a
// derived (shadow-fork) manifest. EL fields come from the producer
// chain.Config (Parent + CutBlock + ParentManifestHash); CL fields
// are needed so a fork-follower can stand up the fork's Caplin
// alongside the EL — post-merge update processing is driven by the
// CL via Engine API, so a fork that omits CL identity cannot advance
// past the cut block.
//
// Hex-encoded strings are lower-case without `0x` prefix.
type ParentSection struct {
	// Chain is the parent chain's name (e.g. "mainnet", "sepolia").
	Chain string `toml:"chain"`

	// ManifestHash is hex(20-byte info-hash) of the parent's V2 manifest
	// at the time the fork was created — the content-addressed pin.
	ManifestHash string `toml:"manifest_hash"`

	// CutBlock is the EL block number at which the fork diverged.
	// Must resolve to a post-merge block; pre-merge cuts are rejected
	// at fork-from time (we don't support PoW processing).
	CutBlock uint64 `toml:"cut_block"`

	// CutTxNum is the post-cut starting txnum (parent block's max
	// txnum + 1, or the cut block's first txnum). Aligns state-domain
	// boundaries with the EL block boundary.
	CutTxNum uint64 `toml:"cut_tx_num"`

	// CutBlockHash is hex(32-byte) of the parent block at CutBlock.
	// Cross-references the EL block header so a fork-follower can
	// independently confirm the cut point.
	CutBlockHash string `toml:"cut_block_hash"`

	// Name is the fork's human-readable identifier
	// (e.g. "mainnet-fork-23760000", "fusaka-msf-0"). Used by tooling
	// for display; not load-bearing for verification.
	Name string `toml:"name,omitempty"`

	// NetworkID is the fork's p2p network identity. Distinct from the
	// chain.Config.ChainID (which stays = parent for EL replay
	// protection); NetworkID makes the fork's p2p network
	// distinguishable from the parent's. Matches ethpandaops shadow-fork
	// `shadowfork_network_id`.
	NetworkID uint64 `toml:"network_id"`

	// CLGenesisValidatorsRoot is hex(32-byte) of the fork CL's
	// genesis_validators_root. A fork-follower's Caplin uses this as
	// the trust anchor for the fork's CL state.
	CLGenesisValidatorsRoot string `toml:"cl_genesis_validators_root"`

	// CLForkVersion is hex(4-byte) of the fork CL's GENESIS_FORK_VERSION.
	// Distinct from parent's to keep gossip topics and signatures
	// disjoint.
	CLForkVersion string `toml:"cl_fork_version"`

	// CLConfigName is the fork CL's CONFIG_NAME (e.g. "msf-0").
	CLConfigName string `toml:"cl_config_name,omitempty"`

	// ValidParentTrustRoots is the set of parent-chain trust roots this
	// fork is willing to accept the pre-cut state from. Mirrors the
	// same field on chain.Config so fork-followers can read the operator-
	// facing accept-set directly from the V2 manifest without separately
	// fetching the fork's chain.Config. The fork's authority UCAN embeds
	// the specific trust root that vetted ParentManifestHash at fork
	// creation as a forked-from:<id> capability — that's the
	// cryptographic enforcement; this field is the auditable record.
	// See memory/fork-trust-root-model-2026-05-24.
	ValidParentTrustRoots []string `toml:"valid_parent_trust_roots,omitempty"`

	// MinForkUnwindBlock mirrors chain.Config.MinForkUnwindBlock on the
	// wire so a fork-follower reads the setHead floor directly from the
	// V2 manifest. Zero is interpreted as CutBlock (only-current-fork
	// unwind); a positive value below CutBlock permits deeper unwinds
	// down to the given block, requiring explicit operator configuration.
	MinForkUnwindBlock uint64 `toml:"min_fork_unwind_block,omitempty"`

	// ParentGenesisHash is hex(32-byte) of the parent chain's genesis
	// block hash, captured at fork-from time. Cross-checked by a
	// fork-follower against the locally-known genesis hash for the
	// declared parent chain — a mismatch rejects the fork's lineage
	// claim before any UCAN work is done.
	ParentGenesisHash string `toml:"parent_genesis_hash,omitempty"`

	// ParentForks is the parent chain's activated continuous fork
	// schedule at cut time. Immutable snapshot: parent's later hard
	// forks don't retroactively invalidate this fork's lineage anchor
	// (F.4). A fork-follower recomputes the parent's EIP-2124 ForkID
	// from ParentGenesisHash + ParentForks + CutBlock and cross-checks
	// it against the ForkID derived from the local registry's
	// snapshot of the parent's schedule — a mismatch rejects the
	// manifest.
	ParentForks []ForkActivation `toml:"parent_forks,omitempty"`

	// CLConfig carries the fork's beacon-chain config bytes verbatim.
	// Absent → fork-follower falls back to reading cl-config.<fork>.yaml
	// from the datadir. Present → the follower writes the yaml bytes to
	// that path (the projection) before Caplin boot.
	CLConfig *ParentCLConfig `toml:"cl_config,omitempty"`

	// ParentCut carries the fork's parent-cut record bytes verbatim.
	// Same envelope semantics as CLConfig: absent → fall back to
	// parent-cut.<fork>.json on disk; present → written as projection.
	ParentCut *ParentCutSection `toml:"parent_cut,omitempty"`
}

// ParentCLConfig is the envelope carrying the fork's CL beacon-chain
// config as opaque yaml bytes plus a sha256 digest of those bytes.
// Envelope semantics: chain.toml does not parse the yaml — it just
// distributes it. Config changes across chain.toml versions are
// whole-blob deltas, not field-level diffs.
type ParentCLConfig struct {
	// YAML is the raw beacon-config yaml the fork's Caplin will read.
	// TOML multi-line-literal-friendly (embedded newlines are fine).
	YAML string `toml:"yaml"`
	// SHA256 is hex(sha256(YAML bytes)) — the digest a UCAN attestation
	// binds to. Recomputed at parse time; a mismatch rejects.
	SHA256 string `toml:"sha256"`
}

// ParentCutSection is the envelope carrying the fork's parent-cut
// record as opaque json bytes plus a sha256 digest. Same envelope
// semantics as ParentCLConfig.
type ParentCutSection struct {
	// JSON is the raw parent-cut json (ParentCut struct's canonical
	// marshal) the fork-follower reads at boot.
	JSON string `toml:"json"`
	// SHA256 is hex(sha256(JSON bytes)) — UCAN attestation anchor.
	// Recomputed at parse time; mismatch rejects.
	SHA256 string `toml:"sha256"`
}

// BuildChainIdentity computes the manifest's identity fields for the
// given chain configuration. It returns:
//
//   - genesisFork: hex(CRC32(genesisHash)), the identity-tree anchor —
//     equal to the EIP-2124 FORK_HASH with zero forks applied.
//   - forks: the activated continuous fork schedule.
//
// Activation values come from p2p/forkid.GatherForks — the same source
// the devp2p stack uses to compute the live EIP-2124 fork ID, so the
// derived fork ID from (genesisHash, forks) matches forkid.NewIDFromForks
// for any head position. Each entry's Name is the chain.Config field
// name that holds its activation value (e.g. "ShanghaiTime"), looked up
// via parallel reflection. Names are informational; values that have no
// resolvable field name (a few special-case Aura/Bor entries that
// GatherForks adds outside the *uint64 field pattern) keep Name empty.
//
// genesisFork is always populated. cfg may be nil for a chain config we
// cannot resolve; in that case forks is nil but genesisFork is still
// computed from genesisHash.
func BuildChainIdentity(cfg *chain.Config, genesisHash common.Hash, genesisTime uint64) (genesisFork string, forks []ForkActivation) {
	zeroID := forkid.NewIDFromForks(nil, nil, genesisHash, 0, 0)
	genesisFork = hex.EncodeToString(zeroID.Hash[:])
	if cfg == nil {
		return genesisFork, nil
	}
	heightForks, timeForks := forkid.GatherForks(cfg, genesisTime)
	if len(heightForks) == 0 && len(timeForks) == 0 {
		return genesisFork, nil
	}
	heightName, timeName := chainConfigForkFieldNames(cfg)
	forks = make([]ForkActivation, 0, len(heightForks)+len(timeForks))
	for _, v := range heightForks {
		forks = append(forks, ForkActivation{Name: heightName[v], Block: v})
	}
	for _, v := range timeForks {
		forks = append(forks, ForkActivation{Name: timeName[v], Time: v})
	}
	return genesisFork, forks
}

// chainConfigForkFieldNames returns two maps from activation value to
// the chain.Config field name that holds it: one for *Block fields
// (height activations) and one for *Time fields (time activations).
// Mirrors forkid.GatherForks's reflection so a value the gatherer
// produced can be labeled with the field it came from.
func chainConfigForkFieldNames(cfg *chain.Config) (heightName, timeName map[uint64]string) {
	heightName = map[uint64]string{}
	timeName = map[uint64]string{}
	kind := reflect.TypeFor[chain.Config]()
	conf := reflect.ValueOf(cfg).Elem()
	for i := 0; i < kind.NumField(); i++ {
		field := kind.Field(i)
		if field.Type != reflect.TypeFor[*uint64]() {
			continue
		}
		rule := conf.Field(i).Interface().(*uint64)
		if rule == nil {
			continue
		}
		switch {
		case strings.HasSuffix(field.Name, "Block"):
			heightName[*rule] = field.Name
		case strings.HasSuffix(field.Name, "Time"):
			timeName[*rule] = field.Name
		}
	}
	return heightName, timeName
}

// GenerateV2 builds a V2 chain.toml from a snapshot inventory.
//
// Domain files are filtered by canonicity (power-of-2 aligned, see
// isCanonicalFile). Non-canonical files (merge backlog) are excluded —
// they'll appear in a future publication once merges catch up. The
// canonicity filter applies to every kind; a non-canonical .v won't be
// advertised even if the matching .kv is canonical.
//
// Block, caplin, meta, and salt files are emitted as-is (no canonicity
// filter — their alignment is implicit).
// manifestSize is the length to advertise alongside a content root. Without a
// root there is nothing for the length to describe, and an advertised length
// that no root pins is a claim a consumer cannot check.
func manifestSize(f *snapshotinv.FileEntry) uint64 {
	if f.ContentRoot == "" || f.Size < 0 {
		return 0
	}
	return uint64(f.Size)
}

// declaredAttestation is what an entry says about the content check, empty when
// it declares nothing: absent and "undeclared" read the same, so the shorter
// one keeps a field that says nothing out of the manifest.
func declaredAttestation(f *snapshotinv.FileEntry) string {
	if f.Attestation == snapshotinv.AttestationUndeclared {
		return ""
	}
	return f.Attestation.String()
}

func GenerateV2(inv *snapshotinv.Inventory) *ChainTomlV2 {
	manifest := &ChainTomlV2{
		Version: ChainTomlV2Version,
		Domains: make(map[string]*DomainManifest),
	}

	// Block files, including their .idx accessors — emitted as typed
	// BlockFileEntry. The range is derived from the file's block-unit
	// FromBlock/ToBlock fields; trust comes from the inventory record.
	for _, f := range inv.BlockFiles() {
		// A peer-advertised entry carries its supplier's torrent hash, so the
		// hash says nothing about whether this node holds the bytes. The
		// domain loop reads LocalFiles; blocks and caplin ask per entry.
		if !f.Local {
			continue
		}
		if f.TorrentHash == [20]byte{} {
			continue
		}
		if !inv.Advertises(f.Name) {
			continue
		}
		entry := BlockFileEntry{
			Name:  f.Name,
			Range: [2]uint64{f.FromBlock, f.ToBlock},
			Hash:  fmt.Sprintf("%x", f.TorrentHash),
			Trust: f.Trust.String(),

			FileIdentity:       FileIdentity{Root: f.ContentRoot, Size: manifestSize(f)},
			ContentDeclaration: ContentDeclaration{Attestation: declaredAttestation(f)},
		}
		if !f.Anchors.IsZero() {
			entry.ProofRoot = fmt.Sprintf("%x", f.Anchors.Root)
		}
		manifest.Blocks = append(manifest.Blocks, entry)
	}
	sort.Slice(manifest.Blocks, func(i, j int) bool {
		return manifest.Blocks[i].Name < manifest.Blocks[j].Name
	})

	// Meta files (chain config).
	for _, f := range inv.MetaFiles() {
		if f.Local && f.TorrentHash != [20]byte{} {
			manifest.Meta = append(manifest.Meta, plainEntry(f))
		}
	}

	// Salt files (hash-derivation seeds).
	for _, f := range inv.SaltFiles() {
		if f.Local && f.TorrentHash != [20]byte{} {
			manifest.Salt = append(manifest.Salt, plainEntry(f))
		}
	}

	// Both sections are sorted by name: the entry list keeps the order it is
	// given, where the map these replaced was sorted by the encoder, and the
	// manifest's genID is its content hash.
	sortPlainEntries(manifest.Meta)
	sortPlainEntries(manifest.Salt)

	// Caplin beacon archive — sorted by name for deterministic output.
	caplin := inv.CaplinFiles()
	sort.Slice(caplin, func(i, j int) bool { return caplin[i].Name < caplin[j].Name })
	for _, f := range caplin {
		if !f.Local || f.TorrentHash == [20]byte{} {
			continue
		}
		manifest.Caplin = append(manifest.Caplin, CaplinFileEntry{
			Name:  f.Name,
			Hash:  fmt.Sprintf("%x", f.TorrentHash),
			Trust: f.Trust.String(),

			FileIdentity:       FileIdentity{Root: f.ContentRoot, Size: manifestSize(f)},
			ContentDeclaration: ContentDeclaration{Attestation: declaredAttestation(f)},
		})
	}

	// Domain files — kv + history + idx, all canonical.
	for _, domain := range inv.Domains() {
		files := inv.LocalFiles(domain)
		if len(files) == 0 {
			continue
		}
		if !inv.AdvertisesRole(string(domain)) {
			continue
		}

		dm := &DomainManifest{}

		// Coverage is computed from kv files only — that's the canonical
		// primary defining the domain's step coverage.
		for _, f := range files {
			r := f.Range()
			if f.TorrentHash == [20]byte{} {
				continue // no torrent hash yet
			}
			// An off-boundary range is the normal product of an unwind that
			// cut mid-step, and a later merge supersedes it. It is declared
			// transitional rather than withheld: shape decides what the
			// catalogue counts, never what a consumer may fetch, and a
			// consumer needs these bytes to unwind through the steps only
			// this file covers.
			transitional := !isCanonicalFile(r)
			// Always emit an explicit kind so the on-disk file is
			// unambiguous; the parser still tolerates an empty kind
			// from older publishers (defaults it to "kv").
			kind := string(f.Kind)
			if kind == "" {
				kind = KindKVName
			}
			entry := DomainFileEntry{
				Name:  f.Name,
				Range: [2]uint64{r.From, r.To},
				Kind:  kind,
				Hash:  fmt.Sprintf("%x", f.TorrentHash),
				Trust: f.Trust.String(),

				FileIdentity:       FileIdentity{Root: f.ContentRoot, Size: manifestSize(f)},
				ContentDeclaration: ContentDeclaration{Attestation: declaredAttestation(f)},
			}
			// Carry the per-file step-header anchors when the validator
			// has populated them. Zero ProofRoot means no validator has
			// recorded a root for this file — emit nothing rather than
			// a bogus all-zero hash.
			if !f.Anchors.IsZero() {
				entry.ProofRoot = fmt.Sprintf("%x", f.Anchors.Root)
				entry.AtBlock = f.Anchors.AtBlock
				entry.AtTxNum = f.Anchors.AtTxNum
				entry.IsPartialBlock = f.Anchors.IsPartialBlock
			}
			entry.PendingReplacement = transitional
			dm.Files = append(dm.Files, entry)
		}

		// Sort files deterministically: by range, then kind, then name.
		// Mixing kinds with overlapping ranges needs a tiebreak so the
		// output is byte-stable.
		sort.Slice(dm.Files, func(i, j int) bool {
			a, b := dm.Files[i], dm.Files[j]
			if a.Range[0] != b.Range[0] {
				return a.Range[0] < b.Range[0]
			}
			if a.Range[1] != b.Range[1] {
				return a.Range[1] < b.Range[1]
			}
			if a.Kind != b.Kind {
				return a.Kind < b.Kind
			}
			return a.Name < b.Name
		})

		// Coverage from kv-kind entries only.
		var kvFiles []DomainFileEntry
		for fi := range dm.Files {
			f := &dm.Files[fi]
			if f.PendingReplacement {
				continue
			}
			if f.Kind == "" || f.Kind == KindKVName {
				kvFiles = append(kvFiles, *f)
			}
		}
		if len(kvFiles) > 0 {
			dm.Coverage = [2]uint64{
				kvFiles[0].Range[0],
				kvFiles[len(kvFiles)-1].Range[1],
			}
		}

		if len(dm.Files) > 0 {
			manifest.Domains[string(domain)] = dm
		}
	}

	return manifest
}

// spec:Coordinates.alignment_must_not_gate_the_offer
//
// isCanonicalFile reports whether a file sits at a power-of-two aligned step
// boundary. It marks a transitional entry; it does not gate publication.
func isCanonicalFile(r snapshotinv.StepRange) bool {
	size := r.Len()
	if size == 0 {
		return false
	}
	// Power of 2 check.
	if size&(size-1) != 0 {
		return false
	}
	// Alignment check: From must be divisible by size.
	if r.From%size != 0 {
		return false
	}
	return true
}

// MarshalV2 serializes a V2 manifest to deterministic TOML bytes.
func MarshalV2(manifest *ChainTomlV2) ([]byte, error) {
	var buf bytes.Buffer
	enc := toml.NewEncoder(&buf)
	if err := enc.Encode(manifest); err != nil {
		return nil, fmt.Errorf("encoding chain.toml V2: %w", err)
	}
	return buf.Bytes(), nil
}

// ParseV2 parses V2 chain.toml bytes into the structured representation.
// Returns an error if the version field is not 2.
//
// Accepts both the legacy `[blocks]` flat-map and the typed `[[blocks]]`
// array-of-tables form. Legacy entries are normalised into typed
// BlockFileEntry with the range derived from the filename and no
// trust/proof_root populated.
//
// Tolerates older publishers that didn't emit per-file Kind by defaulting
// empty Kind to KindKVName — the original V2 only carried kv files in
// the domains section.
func ParseV2(data []byte) (*ChainTomlV2, error) {
	// Intermediate shape: Blocks captured as `any` so go-toml accepts
	// either a flat table (legacy map[string]any) or an array of tables
	// ([]any). normalizeBlocks reshapes either into the typed slice.
	type rawTomlV2 struct {
		Version           int                        `toml:"version"`
		GenesisFork       string                     `toml:"genesis-fork,omitempty"`
		Forks             []ForkActivation           `toml:"forks,omitempty"`
		Parent            *ParentSection             `toml:"parent,omitempty"`
		AuthorityUCANHash string                     `toml:"authority_ucan_hash,omitempty"`
		AuthorityUCANCID  string                     `toml:"authority_ucan_cid,omitempty"`
		IdentityLogHash   string                     `toml:"identity_log_hash,omitempty"`
		IdentityLogCID    string                     `toml:"identity_log_cid,omitempty"`
		Blocks            any                        `toml:"blocks,omitempty"`
		Meta              []PlainFileEntry           `toml:"meta,omitempty"`
		Salt              []PlainFileEntry           `toml:"salt,omitempty"`
		Domains           map[string]*DomainManifest `toml:"domains,omitempty"`
		Caplin            []CaplinFileEntry          `toml:"caplin,omitempty"`
		Auxiliary         []AuxiliaryFileEntry       `toml:"auxiliary,omitempty"`
	}
	// The version is read leniently first, so a manifest of another version is
	// diagnosed as such instead of as a pile of unknown fields.
	if v := DetectVersion(data); v != ChainTomlV2Version {
		return nil, fmt.Errorf("expected chain.toml version %d, got %d", ChainTomlV2Version, v)
	}

	var raw rawTomlV2
	// Strict for a document claiming to be V2: every manifest is ours, so a
	// key we do not recognise is a producer we do not control or a skewed
	// pair - faults to report, not to read past. Tolerance would hide both.
	dec := toml.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&raw); err != nil {
		return nil, fmt.Errorf("parsing chain.toml V2: %s", describeTomlError(err))
	}
	if raw.Version != ChainTomlV2Version {
		return nil, fmt.Errorf("expected chain.toml version %d, got %d", ChainTomlV2Version, raw.Version)
	}
	blocks, err := normalizeBlocks(raw.Blocks)
	if err != nil {
		return nil, fmt.Errorf("parsing chain.toml V2 blocks: %w", err)
	}
	manifest := &ChainTomlV2{
		Version:           raw.Version,
		GenesisFork:       raw.GenesisFork,
		Forks:             raw.Forks,
		Parent:            raw.Parent,
		AuthorityUCANHash: raw.AuthorityUCANHash,
		AuthorityUCANCID:  raw.AuthorityUCANCID,
		IdentityLogHash:   raw.IdentityLogHash,
		IdentityLogCID:    raw.IdentityLogCID,
		Blocks:            blocks,
		Meta:              raw.Meta,
		Salt:              raw.Salt,
		Domains:           raw.Domains,
		Caplin:            raw.Caplin,
		Auxiliary:         raw.Auxiliary,
	}
	for _, dm := range manifest.Domains {
		if dm == nil {
			continue
		}
		for i := range dm.Files {
			if dm.Files[i].Kind == "" {
				dm.Files[i].Kind = KindKVName
			}
		}
	}
	if err := verifyParentEnvelopeDigests(manifest.Parent); err != nil {
		return nil, err
	}
	if err := validateManifestIdentities(manifest); err != nil {
		return nil, fmt.Errorf("parsing chain.toml V2: %w", err)
	}
	return manifest, nil
}

// verifyParentEnvelopeDigests recomputes sha256 over each envelope's
// bytes and rejects if the manifest's declared SHA256 disagrees. An
// attacker who tampered with the yaml/json body without updating the
// digest would silently propagate a bad config to fork-followers
// otherwise — the digest is what UCAN attestations bind to, and it
// has to match the bytes it claims to cover.
func verifyParentEnvelopeDigests(p *ParentSection) error {
	if p == nil {
		return nil
	}
	if p.CLConfig != nil {
		if err := verifyEnvelopeDigest("[parent.cl_config]", p.CLConfig.YAML, p.CLConfig.SHA256); err != nil {
			return err
		}
	}
	if p.ParentCut != nil {
		if err := verifyEnvelopeDigest("[parent.parent_cut]", p.ParentCut.JSON, p.ParentCut.SHA256); err != nil {
			return err
		}
	}
	return nil
}

func verifyEnvelopeDigest(section, body, declared string) error {
	if body == "" && declared == "" {
		return nil
	}
	if body == "" {
		return fmt.Errorf("%s: sha256 declared but body empty", section)
	}
	if declared == "" {
		return fmt.Errorf("%s: body present but sha256 empty", section)
	}
	computed := envelopeDigest(body)
	if !strings.EqualFold(computed, declared) {
		return fmt.Errorf("%s: sha256 mismatch (declared=%s computed=%s)", section, declared, computed)
	}
	return nil
}

// envelopeDigest is hex(sha256(body)) — the canonical form both writer
// and parser use. Lowercase without 0x prefix, matching the rest of
// the manifest's hex conventions.
func envelopeDigest(body string) string {
	sum := sha256.Sum256([]byte(body))
	return hex.EncodeToString(sum[:])
}

// NewParentCLConfig wraps the given yaml bytes as an envelope with
// its sha256 digest. Emitter-side helper — parse-side round-trip is
// verified by verifyParentEnvelopeDigests.
func NewParentCLConfig(yamlBytes []byte) *ParentCLConfig {
	body := string(yamlBytes)
	return &ParentCLConfig{YAML: body, SHA256: envelopeDigest(body)}
}

// NewParentCutSection wraps the given json bytes as an envelope with
// its sha256 digest.
func NewParentCutSection(jsonBytes []byte) *ParentCutSection {
	body := string(jsonBytes)
	return &ParentCutSection{JSON: body, SHA256: envelopeDigest(body)}
}

// normalizeBlocks converts the raw `blocks` field (as parsed by
// go-toml/v2 into an untyped value) into the canonical typed slice.
//
// Accepts:
//   - nil → empty slice
//   - map[string]any (legacy `[blocks]` form) → typed entries with Name
//   - Hash + Range derived from filename
//   - []any (typed `[[blocks]]` form) → entries populated from table
//     fields
//
// Output is sorted by Name for deterministic comparison.
// blockEntryKeys is every field a typed [[blocks]] table may carry. The
// section decodes into an untyped value, so the manifest-wide strict decode
// never sees it and a misspelled key would otherwise be read as absent.
var blockEntryKeys = map[string]struct{}{
	"name":                {},
	"range":               {},
	"hash":                {},
	"trust":               {},
	"proof_root":          {},
	"pending_replacement": {},
	"attestation":         {},
	"root":                {},
	"size":                {},
	"piece_length":        {},
	"hash_v2":             {},
	"encoding":            {},
	"salt":                {},
	"da":                  {},
}

func normalizeBlocks(raw any) ([]BlockFileEntry, error) {
	if raw == nil {
		return nil, nil
	}
	switch v := raw.(type) {
	case map[string]any:
		names := make([]string, 0, len(v))
		for name := range v {
			names = append(names, name)
		}
		sort.Strings(names)
		out := make([]BlockFileEntry, 0, len(names))
		for _, name := range names {
			hashStr, ok := v[name].(string)
			if !ok {
				return nil, fmt.Errorf("legacy blocks entry %q: hash not a string", name)
			}
			entry := BlockFileEntry{Name: name, Hash: hashStr}
			if _, from, to, ok := snaptype.ParseRange(name); ok {
				entry.Range = [2]uint64{from, to}
			}
			out = append(out, entry)
		}
		return out, nil
	case []any:
		out := make([]BlockFileEntry, 0, len(v))
		for _, item := range v {
			m, ok := item.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("typed blocks entry: not a table (got %T)", item)
			}
			for key := range m {
				if _, known := blockEntryKeys[key]; !known {
					return nil, fmt.Errorf("typed blocks entry: unknown field %q", key)
				}
			}
			entry := BlockFileEntry{}
			if s, ok := m["name"].(string); ok {
				entry.Name = s
			}
			if s, ok := m["hash"].(string); ok {
				entry.Hash = s
			}
			if s, ok := m["trust"].(string); ok {
				entry.Trust = s
			}
			if s, ok := m["proof_root"].(string); ok {
				entry.ProofRoot = s
			}
			if s, ok := m["attestation"].(string); ok {
				entry.Attestation = s
			}
			if s, ok := m["root"].(string); ok {
				entry.Root = s
			}
			if n, ok := tomlToUint64(m["size"]); ok {
				entry.Size = n
			}
			if n, ok := tomlToUint64(m["piece_length"]); ok {
				entry.PieceLength = n
			}
			if s, ok := m["hash_v2"].(string); ok {
				entry.HashV2 = s
			}
			if s, ok := m["encoding"].(string); ok {
				entry.Encoding = s
			}
			if s, ok := m["salt"].(string); ok {
				entry.Salt = s
			}
			da, daErr := blockDA(m["da"])
			if daErr != nil {
				return nil, daErr
			}
			entry.DA = da
			if b, ok := m["pending_replacement"].(bool); ok {
				entry.PendingReplacement = b
			}
			if rng, ok := m["range"].([]any); ok && len(rng) == 2 {
				if from, ok := tomlToUint64(rng[0]); ok {
					entry.Range[0] = from
				}
				if to, ok := tomlToUint64(rng[1]); ok {
					entry.Range[1] = to
				}
			}
			out = append(out, entry)
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
		return out, nil
	default:
		return nil, fmt.Errorf("blocks field: unexpected type %T", raw)
	}
}

// tomlToUint64 converts a TOML-decoded numeric value to uint64. go-toml/v2
// decodes TOML integers as int64 by default; we tolerate float64 (in
// case a producer emits a scientific-notation literal) and uint64 (some
// decoders).
func tomlToUint64(v any) (uint64, bool) {
	switch n := v.(type) {
	case int64:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case uint64:
		return n, true
	case int:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case float64:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	}
	return 0, false
}

// DetectVersion reads the version field from chain.toml bytes without full parsing.
// Returns 1 for V1 (no version field) or the version number for V2+.
func DetectVersion(data []byte) int {
	var header struct {
		Version int `toml:"version"`
	}
	if err := toml.Unmarshal(data, &header); err != nil {
		return 1 // parse error → assume V1
	}
	if header.Version == 0 {
		return 1 // no version field → V1
	}
	return header.Version
}

// decodeHash32 parses a 64-char hex string into a 32-byte array.
// Returns a descriptive error on length or hex-decode failure.
func decodeHash32(s string) ([32]byte, error) {
	var out [32]byte
	b, err := hex.DecodeString(s)
	if err != nil {
		return out, fmt.Errorf("decode hex: %w", err)
	}
	if len(b) != 32 {
		return out, fmt.Errorf("got %d bytes, want 32", len(b))
	}
	copy(out[:], b)
	return out, nil
}

// HeaderStateRootFn looks up the consensus block-header stateRoot for
// a given block number. Used by ApplyV2AnchorsToInventory's optional
// cross-check: if provided, every entry's ProofRoot must equal the
// stateRoot the chain committed at AtBlock. Pass nil to skip the
// cross-check (still applies anchors). Returning an error from the
// callback is treated as a lookup failure — the entry is skipped, not
// rejected, since the consumer may not yet have the header for AtBlock.
type HeaderStateRootFn func(blockNum uint64) (root [32]byte, err error)

// ApplyV2AnchorsToInventory walks the manifest's domain files and stamps
// step-header anchors (ProofRoot/AtBlock/AtTxNum/IsPartialBlock) onto
// matching FileEntries in inv via SetAnchors. Returns the count of
// entries updated.
//
// When headerRoot is non-nil, every entry's ProofRoot is verified
// against the stateRoot the chain header records for AtBlock. A
// mismatch is reported via the returned mismatches list — the entry's
// anchors are NOT applied. Lookup errors (chain not yet at AtBlock) are
// silent: the anchors are skipped this pass and can be re-applied later.
//
// Files in Blocks/Meta/Salt/Caplin sections carry no anchors today, so
// they're untouched. Anchors in V2 are emitted only on domain files
// (currently the commitment domain — that's where the state-key sits).
//
// MismatchedAnchor names a file whose published ProofRoot disagrees
// with the chain header — pinpoints where the publisher's manifest
// claim diverges from consensus.
func ApplyV2AnchorsToInventory(inv *snapshotinv.Inventory, manifest *ChainTomlV2, headerRoot HeaderStateRootFn) (applied int, mismatches []MismatchedAnchor, err error) {
	if inv == nil || manifest == nil {
		return 0, nil, nil
	}
	for _, dm := range manifest.Domains {
		if dm == nil {
			continue
		}
		for fi := range dm.Files {
			f := &dm.Files[fi]
			if f.ProofRoot == "" {
				continue
			}
			root, err := decodeHash32(f.ProofRoot)
			if err != nil {
				return applied, mismatches, fmt.Errorf("ProofRoot for %s: %w", f.Name, err)
			}

			if bad, ok := anchorContradictsChain(f, root, headerRoot); ok {
				mismatches = append(mismatches, bad)
				continue
			}

			if inv.SetAnchors(f.Name, snapshotinv.Anchors{
				Root:           root,
				AtBlock:        f.AtBlock,
				AtTxNum:        f.AtTxNum,
				IsPartialBlock: f.IsPartialBlock,
			}) {
				applied++
			}
		}
	}
	return applied, mismatches, nil
}

// V2ApplyResult is the aggregate outcome of applying a V2 manifest to
// a local inventory: counts of anchors applied, partial-block entries
// skipped because the manifest lacked block coverage, and entries
// rejected because their ProofRoot disagreed with the chain header's
// stateRoot.
type V2ApplyResult struct {
	Applied           int
	UncoveredPartial  []PartialBlockWithoutCoverage
	MismatchedAnchors []MismatchedAnchor
}

// ApplyV2Manifest is the consumer-side combined gate. Callers that own
// an inventory + a BlockReader (storage Provider in production) parse
// the manifest, then call this to (a) skip partial-block commitments
// whose AtBlock isn't covered by any block .seg in the same manifest,
// (b) cross-check ProofRoot against header.stateRoot for the rest,
// (c) stamp validated anchors onto matching FileEntries.
//
// Skipped + mismatched entries are returned for caller logging/alert;
// neither category gets its anchors applied.
func ApplyV2Manifest(inv *snapshotinv.Inventory, manifest *ChainTomlV2, headerRoot HeaderStateRootFn) (V2ApplyResult, error) {
	var res V2ApplyResult
	if inv == nil || manifest == nil {
		return res, nil
	}
	res.UncoveredPartial = FindPartialBlockCommitmentsWithoutCoverage(manifest)
	skip := make(map[string]struct{}, len(res.UncoveredPartial))
	for _, u := range res.UncoveredPartial {
		skip[u.Name] = struct{}{}
	}
	// Filter: a stripped-down manifest with the uncovered-partial
	// files removed, so ApplyV2AnchorsToInventory doesn't stamp them.
	filtered := *manifest
	if len(skip) > 0 {
		filtered.Domains = make(map[string]*DomainManifest, len(manifest.Domains))
		for name, dm := range manifest.Domains {
			if dm == nil {
				continue
			}
			files := dm.Files
			out := make([]DomainFileEntry, 0, len(files))
			for fi := range files {
				f := &files[fi]
				if _, drop := skip[f.Name]; drop {
					continue
				}
				out = append(out, *f)
			}
			fc := *dm
			fc.Files = out
			filtered.Domains[name] = &fc
		}
	}
	applied, mismatches, err := ApplyV2AnchorsToInventory(inv, &filtered, headerRoot)
	res.Applied = applied
	res.MismatchedAnchors = mismatches
	return res, err
}

// MismatchedAnchor reports a file whose manifest-published ProofRoot
// disagrees with the chain header's stateRoot for AtBlock. The
// publisher's claim cannot be trusted for this file; consumer must not
// advertise it.
type MismatchedAnchor struct {
	Name       string
	AtBlock    uint64
	Manifest   [32]byte
	ChainState [32]byte
}

// PartialBlockWithoutCoverage names a manifest entry that the publisher
// flagged as partial-block (IsPartialBlock=true) but for which the
// same manifest lacks any block .seg covering AtBlock. The consumer
// cannot replay-verify across the partial boundary without that block
// data, so the file must NOT be treated as a usable snapshot tip
// until the manifest catches up — typically the publisher's next
// republish will include the missing block .seg once its lifecycle
// completes.
type PartialBlockWithoutCoverage struct {
	Name    string
	AtBlock uint64
}

// FindPartialBlockCommitmentsWithoutCoverage returns manifest entries
// flagged IsPartialBlock=true whose AtBlock is not covered by any
// block .seg in the same manifest's [blocks] section. Pure function;
// the consumer's defensive gate that mirrors the publisher's
// blockSegAdvertisableForBlock check.
func FindPartialBlockCommitmentsWithoutCoverage(m *ChainTomlV2) []PartialBlockWithoutCoverage {
	if m == nil {
		return nil
	}
	type blockRange struct{ from, to uint64 }
	var ranges []blockRange
	for bi := range m.Blocks {
		b := &m.Blocks[bi]
		from, to := b.Range[0], b.Range[1]
		if from == 0 && to == 0 {
			// Legacy entry without explicit range; derive from name.
			_, f, t, ok := snaptype.ParseRange(b.Name)
			if !ok {
				continue
			}
			from, to = f, t
		}
		ranges = append(ranges, blockRange{from: from, to: to})
	}

	var out []PartialBlockWithoutCoverage
	for _, dm := range m.Domains {
		if dm == nil {
			continue
		}
		for fi := range dm.Files {
			f := &dm.Files[fi]
			if !f.IsPartialBlock {
				continue
			}
			covered := false
			for _, r := range ranges {
				if f.AtBlock >= r.from && f.AtBlock < r.to {
					covered = true
					break
				}
			}
			if !covered {
				out = append(out, PartialBlockWithoutCoverage{Name: f.Name, AtBlock: f.AtBlock})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// DomainCoverage extracts the step ranges from a V2 domain manifest.
func (dm *DomainManifest) StepRanges() snapshotinv.StepRanges {
	ranges := make(snapshotinv.StepRanges, 0, len(dm.Files))
	for fi := range dm.Files {
		f := &dm.Files[fi]
		ranges = append(ranges, snapshotinv.StepRange{From: f.Range[0], To: f.Range[1]})
	}
	return ranges.Normalize()
}

// FilesAtTrust returns only the files at or above the given trust level.
func (dm *DomainManifest) FilesAtTrust(minTrust snapshotinv.TrustLevel) []DomainFileEntry {
	var result []DomainFileEntry
	for fi := range dm.Files {
		f := &dm.Files[fi]
		t, err := snapshotinv.ParseTrustLevel(f.Trust)
		if err != nil {
			continue
		}
		if t.Satisfies(minTrust) {
			result = append(result, *f)
		}
	}
	return result
}

// ChainTomlV2ToItems flattens a V2 manifest to a (Name, Hash) item
// list — the format snapshotsync.CheckOwnAdvertisement and
// snapshotsync.ValidateAdvertisement consume. Used by external
// wiring code (which can import both downloader and snapshotsync) to
// run producer-side self-checks via the ManifestSelfCheckFn callback
// on RollingV2Publisher, sidestepping the import cycle that prevents
// downloader from depending on snapshotsync directly.
//
// All file kinds are included: Blocks + Meta + Salt (flat maps),
// Caplin (typed list), and Domains (kv + history + idx flattened to
// individual (Name, Hash) pairs). Entries with empty hash are
// skipped — they're not advertisable in any meaningful sense.
//
// PendingReplacement entries ARE included — they need to be fetched
// (the fork follower needs the bytes), so the download-planning
// surface sees them. Use ChainTomlV2ToCanonicalItems for the
// canonical-promotion surface that filters them out.
//
// Output is NOT sorted — callers that need determinism (e.g.,
// hashing the flattened set for fingerprinting) should sort.
func ChainTomlV2ToItems(m *ChainTomlV2) snapcfg.PreverifiedItems {
	return chainTomlV2ToItems(m, false)
}

// ChainTomlV2ToCanonicalItems is the canonical-promotion variant of
// ChainTomlV2ToItems — it excludes entries flagged
// PendingReplacement=true (jagged-step files produced by a fork-from
// non-aligned cut). Quorum should not accumulate on transitional
// shapes; only the aligned-step files that replace them count toward
// canonical promotion.
//
// Meta / Salt entries are untyped flat maps with no
// PendingReplacement bit, so they pass through unchanged.
func ChainTomlV2ToCanonicalItems(m *ChainTomlV2) snapcfg.PreverifiedItems {
	return chainTomlV2ToItems(m, true)
}

// spec:Lookup.AcceptPolicy
//
// RefuseUnattested removes every entry whose role requires a vouching and that
// does not declare one, and reports the names it removed. A consumer runs it
// over a peer's manifest before planning any fetch, so an offer silent about
// the content check is refused exactly as an explicit refusal to vouch is.
func (m *ChainTomlV2) RefuseUnattested(inv *snapshotinv.Inventory) []string {
	if m == nil || inv == nil {
		return nil
	}
	refused := make(map[string]struct{})
	consider := func(role, name, declared string) {
		d := inv.RoleDisposition(role)
		if !d.RequireAttested {
			return
		}
		// An attestation this build cannot read is refused rather than
		// defaulted, so an unknown word never passes as a vouching.
		a, err := snapshotinv.ParseAttestation(declared)
		if err != nil || !d.VouchingSatisfied(a) {
			refused[name] = struct{}{}
		}
	}

	for bi := range m.Blocks {
		b := &m.Blocks[bi]
		consider(snapshotinv.RoleForName(b.Name), b.Name, b.Attestation)
	}
	for ci := range m.Caplin {
		c := &m.Caplin[ci]
		consider(snapshotinv.RoleForName(c.Name), c.Name, c.Attestation)
	}
	for domain, dm := range m.Domains {
		if dm == nil {
			continue
		}
		for fi := range dm.Files {
			f := &dm.Files[fi]
			consider(domain, f.Name, f.Attestation)
		}
	}

	return m.Withhold(refused)
}

// Withhold removes every entry whose name is in names, from each section an
// entry can appear in, and reports the names it removed. A producer uses it to
// stop offering a name it cannot deliver the agreed bytes for.
func (m *ChainTomlV2) Withhold(names map[string]struct{}) []string {
	if m == nil || len(names) == 0 {
		return nil
	}
	var removed []string
	drop := func(name string) bool {
		if _, ok := names[name]; !ok {
			return false
		}
		removed = append(removed, name)
		return true
	}

	blocks := m.Blocks[:0]
	for bi := range m.Blocks {
		b := &m.Blocks[bi]
		if !drop(b.Name) {
			blocks = append(blocks, *b)
		}
	}
	m.Blocks = blocks

	caplin := m.Caplin[:0]
	for ci := range m.Caplin {
		c := &m.Caplin[ci]
		if !drop(c.Name) {
			caplin = append(caplin, *c)
		}
	}
	m.Caplin = caplin

	for _, dm := range m.Domains {
		if dm == nil {
			continue
		}
		files := dm.Files[:0]
		for fi := range dm.Files {
			f := &dm.Files[fi]
			if !drop(f.Name) {
				files = append(files, *f)
			}
		}
		dm.Files = files
	}

	m.Meta = dropPlainEntries(m.Meta, drop)
	m.Salt = dropPlainEntries(m.Salt, drop)

	return removed
}

// AuxiliaryFileEntry claims derived data: produced from canonical inputs
// rather than being chain data itself. Reserved; see ChainTomlV2.Auxiliary.
type AuxiliaryFileEntry struct {
	Name string `toml:"name"`
	Hash string `toml:"hash"`
	// Root is the content root of the derived bytes (§4), when one is
	// recorded.
	Root string `toml:"root,omitempty"`
	Size uint64 `toml:"size,omitempty"`
	// Provenance is how a consumer decides whether to trust these bytes:
	// either it trusts the deriver, or it recomputes from the inputs.
	Provenance *Provenance `toml:"provenance,omitempty"`
}

// Provenance records how derived data was produced. The inputs are canonical
// and content-addressed, which is what makes the derivation checkable at all.
type Provenance struct {
	Inputs    []ProvenanceInput `toml:"inputs,omitempty"`
	Transform string            `toml:"transform,omitempty"`
	Version   string            `toml:"version,omitempty"`
	Deriver   string            `toml:"deriver,omitempty"`
}

// ProvenanceInput references a canonical artefact by name and content root.
type ProvenanceInput struct {
	Name string `toml:"name"`
	Root string `toml:"root"`
}

func chainTomlV2ToItems(m *ChainTomlV2, dropPendingReplacement bool) snapcfg.PreverifiedItems {
	if m == nil {
		return nil
	}
	var out snapcfg.PreverifiedItems
	for bi := range m.Blocks {
		b := &m.Blocks[bi]
		if b.Hash == "" {
			continue
		}
		if dropPendingReplacement && b.PendingReplacement {
			continue
		}
		out = append(out, preverified.Item{Name: b.Name, Hash: b.Hash})
	}
	for fi := range m.Meta {
		f := &m.Meta[fi]
		if f.Hash != "" {
			out = append(out, preverified.Item{Name: f.Name, Hash: f.Hash})
		}
	}
	for fi := range m.Salt {
		f := &m.Salt[fi]
		if f.Hash != "" {
			out = append(out, preverified.Item{Name: f.Name, Hash: f.Hash})
		}
	}
	for fi := range m.Caplin {
		f := &m.Caplin[fi]
		if f.Hash != "" {
			out = append(out, preverified.Item{Name: f.Name, Hash: f.Hash})
		}
	}
	for _, dm := range m.Domains {
		if dm == nil {
			continue
		}
		for fi := range dm.Files {
			f := &dm.Files[fi]
			if f.Hash == "" {
				continue
			}
			if dropPendingReplacement && f.PendingReplacement {
				continue
			}
			out = append(out, preverified.Item{Name: f.Name, Hash: f.Hash})
		}
	}
	return out
}

// plainEntry is a meta or salt file as the manifest names it.
func plainEntry(f *snapshotinv.FileEntry) PlainFileEntry {
	return PlainFileEntry{
		Name: f.Name,
		Hash: fmt.Sprintf("%x", f.TorrentHash),

		FileIdentity: FileIdentity{Root: f.ContentRoot, Size: manifestSize(f)},
	}
}

func sortPlainEntries(entries []PlainFileEntry) {
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
}

func dropPlainEntries(entries []PlainFileEntry, drop func(string) bool) []PlainFileEntry {
	kept := entries[:0]
	for ei := range entries {
		e := &entries[ei]
		if !drop(e.Name) {
			kept = append(kept, *e)
		}
	}
	return kept
}

// blockDA reads the DA block of a typed [[blocks]] table. The section decodes
// into an untyped value, so this stands in for the strict decode the rest of
// the manifest gets.
func blockDA(raw any) (*DABlock, error) {
	if raw == nil {
		return nil, nil
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("typed blocks entry: da is not a table (got %T)", raw)
	}
	da := &DABlock{}
	for key, v := range m {
		switch key {
		case "parity_root":
			da.ParityRoot, _ = v.(string)
		case "parity_size":
			da.ParitySize, _ = tomlToUint64(v)
		case "k":
			da.K, _ = tomlToUint64(v)
		case "m":
			da.M, _ = tomlToUint64(v)
		case "field":
			da.Field, _ = v.(string)
		case "proof_cid":
			da.ProofCID, _ = v.(string)
		case "proof_hash":
			da.ProofHash, _ = v.(string)
		default:
			return nil, fmt.Errorf("typed blocks entry: unknown da field %q", key)
		}
	}
	return da, nil
}

// describeTomlError names the keys a strict decode refused. The decoder's own
// message says only that something was unrecognised, and an unrecognised key
// is a fault to report: which one it was is the whole content of the report.
func describeTomlError(err error) string {
	var strict *toml.StrictMissingError
	if !errors.As(err, &strict) {
		return err.Error()
	}
	keys := make([]string, 0, len(strict.Errors))
	plainSection := 0
	for i := range strict.Errors {
		key := strict.Errors[i].Key()
		keys = append(keys, strings.Join(key, "."))
		if len(key) == 2 && (key[0] == "meta" || key[0] == "salt") {
			plainSection++
		}
	}
	if plainSection == len(keys) && plainSection > 0 {
		return fmt.Sprintf("writes meta/salt as tables of name = hash, which this version reads as entry lists: %s", strings.Join(keys, ", "))
	}
	return fmt.Sprintf("unknown field(s): %s", strings.Join(keys, ", "))
}

// anchorContradictsChain reports an entry whose published ProofRoot disagrees
// with the stateRoot the chain records for its block.
//
// A header this node does not have yet is not a disagreement: a consumer
// behind the claim's block cannot judge it, and treating "cannot check" as
// "wrong" would reject every claim during a fresh sync.
func anchorContradictsChain(f *DomainFileEntry, root [32]byte, headerRoot HeaderStateRootFn) (MismatchedAnchor, bool) {
	if headerRoot == nil {
		return MismatchedAnchor{}, false
	}
	chainRoot, err := headerRoot(f.AtBlock)
	if err != nil || chainRoot == root {
		return MismatchedAnchor{}, false
	}
	return MismatchedAnchor{
		Name:       f.Name,
		AtBlock:    f.AtBlock,
		Manifest:   root,
		ChainState: chainRoot,
	}, true
}

// FindMismatchedAnchors names every entry whose anchor contradicts this
// node's chain. It needs no file: the claim is about a block, and the chain
// already says what that block's state root is.
func FindMismatchedAnchors(m *ChainTomlV2, headerRoot HeaderStateRootFn) []MismatchedAnchor {
	if m == nil || headerRoot == nil {
		return nil
	}
	var out []MismatchedAnchor
	for _, dm := range m.Domains {
		if dm == nil {
			continue
		}
		for fi := range dm.Files {
			f := &dm.Files[fi]
			if f.ProofRoot == "" {
				continue
			}
			root, err := decodeHash32(f.ProofRoot)
			if err != nil {
				out = append(out, MismatchedAnchor{Name: f.Name, AtBlock: f.AtBlock})
				continue
			}
			if bad, ok := anchorContradictsChain(f, root, headerRoot); ok {
				out = append(out, bad)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
