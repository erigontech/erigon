package downloader

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
	"github.com/c2h5oh/datasize"
	"github.com/pelletier/go-toml/v2"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/p2p/enr"
)

// ParseChainToml parses chain.toml TOML bytes into a name -> hash map.
func ParseChainToml(tomlBytes []byte) (map[string]string, error) {
	var m map[string]string
	if err := toml.Unmarshal(tomlBytes, &m); err != nil {
		return nil, fmt.Errorf("parsing chain.toml: %w", err)
	}
	if m == nil {
		m = make(map[string]string)
	}
	return m, nil
}

// parseChainTomlAuto detects V1 vs V2 format and returns a flat
// name -> hash map either way. V2 step-header anchors (ProofRoot,
// AtBlock, AtTxNum, IsPartialBlock) are NOT carried through this map;
// they require an inventory-aware application path that takes a
// BlockReader so ProofRoot can be cross-checked against the local
// block header's stateRoot at advertise time. That path is the
// follow-up to this format-detection landing.
func parseChainTomlAuto(tomlBytes []byte) (map[string]string, error) {
	if DetectVersion(tomlBytes) >= ChainTomlV2Version {
		manifest, err := ParseV2(tomlBytes)
		if err != nil {
			return nil, err
		}
		return flattenV2Manifest(manifest), nil
	}
	return ParseChainToml(tomlBytes)
}

// flattenV2Manifest collects every file in a V2 manifest into a single
// name -> hash map, the shape the legacy merge path consumes. Step
// anchors are dropped — see parseChainTomlAuto for the rationale.
func flattenV2Manifest(m *ChainTomlV2) map[string]string {
	out := make(map[string]string, len(m.Blocks)+len(m.Meta)+len(m.Salt)+len(m.Caplin))
	for bi := range m.Blocks {
		b := &m.Blocks[bi]
		out[b.Name] = b.Hash
	}
	for fi := range m.Meta {
		f := &m.Meta[fi]
		out[f.Name] = f.Hash
	}
	for fi := range m.Salt {
		f := &m.Salt[fi]
		out[f.Name] = f.Hash
	}
	for _, dm := range m.Domains {
		for fi := range dm.Files {
			f := &dm.Files[fi]
			out[f.Name] = f.Hash
		}
	}
	for ci := range m.Caplin {
		c := &m.Caplin[ci]
		out[c.Name] = c.Hash
	}
	return out
}

// BuildTomlFromMap produces deterministic TOML bytes from a name -> hash map.
// Output is sorted by key, matching the format of GenerateChainToml.
func BuildTomlFromMap(m map[string]string) []byte {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var buf strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&buf, "%q = %q\n", k, m[k])
	}
	return []byte(buf.String())
}

// MergeChainToml merges discovered entries into existing. Existing entries win on
// conflict (same key). Returns the merged map and the count of genuinely new entries.
func MergeChainToml(existing, discovered map[string]string) (merged map[string]string, newCount int) {
	merged = make(map[string]string, len(existing)+len(discovered))
	maps.Copy(merged, existing)
	for k, v := range discovered {
		if _, exists := merged[k]; !exists {
			merged[k] = v
			newCount++
		}
	}
	return merged, newCount
}

// RetiredClassification reports the fate of a chain.toml entry that
// the publisher has dropped on republish.
//
// MergedOut entries had their step coverage absorbed into a larger
// file in the new manifest — same Type, range superset. The download
// manager should cancel the in-flight torrent-add for these and let
// the new merged file's torrent-add (which fires from the standard
// "applied new entries" path) take over.
//
// Removed entries have no range-superset in the new manifest. The
// publisher genuinely retracted them; the download manager must drop
// any in-flight torrent-add and not retry.
//
// Quarantine policy: validation failures on retired entries (either
// class) MUST NOT escalate the failure count — the file's chain.toml
// basis has been retracted. The caller is responsible for skipping
// quarantine on these names.
type RetiredClassification struct {
	MergedOut []string
	Removed   []string
}

// ClassifyRetiredEntries returns the classification of entries that
// appear in old but not in new (retired by the publisher's republish).
// Entries that exist in both, or only in new, are not part of the
// classification.
//
// Algorithm: for each retired entry, parse its name into (Type, From,
// To). Search new for an entry with the same Type whose range
// [from, to) is a superset (from <= retired.From AND to >= retired.To).
// If found: merged-out. If not: removed. Entries whose names don't
// parse cleanly (e.g. salt files, config files) are conservatively
// classified as Removed — without range info we can't claim a merge.
//
// Pure function; caller wires the classification into the download
// manager (cancel obsolete torrent-adds) and quarantine policy.
func ClassifyRetiredEntries(old, new map[string]string) RetiredClassification {
	type rangeKey struct {
		from uint64
		to   uint64
	}
	// Keyed on TypeString (e.g. "accounts", "commitment", "bodies") —
	// the parsed snaptype.Type is nil for E3 state files because their
	// type names aren't in the E2 ParseEnum registry, so it can't tell
	// "accounts" apart from "commitment" by Type alone.
	newByType := make(map[string][]rangeKey, len(new))
	for name := range new {
		typ, from, to, ok := snaptype.ParseRange(name)
		if !ok {
			continue
		}
		newByType[typ] = append(newByType[typ], rangeKey{from, to})
	}

	var result RetiredClassification
	for name := range old {
		if _, stillThere := new[name]; stillThere {
			continue
		}
		typ, from, to, ok := snaptype.ParseRange(name)
		if !ok {
			result.Removed = append(result.Removed, name)
			continue
		}
		merged := false
		for _, candidate := range newByType[typ] {
			if candidate.from <= from && candidate.to >= to {
				merged = true
				break
			}
		}
		if merged {
			result.MergedOut = append(result.MergedOut, name)
		} else {
			result.Removed = append(result.Removed, name)
		}
	}
	sort.Strings(result.MergedOut)
	sort.Strings(result.Removed)
	return result
}

// CompareChainToml compares local and discovered chain.toml maps.
// Returns counts of matching, new (in discovered but not local), and mismatched entries.
// mismatches contains filenames where the hash differs.
func CompareChainToml(local, discovered map[string]string) (matching, newEntries int, mismatches []string) {
	for k, dHash := range discovered {
		lHash, exists := local[k]
		if !exists {
			newEntries++
			continue
		}
		if lHash == dHash {
			matching++
		} else {
			mismatches = append(mismatches, k)
		}
	}
	sort.Strings(mismatches)
	return
}

const maxChainTomlSize = int64(16 * datasize.MB)

type cachedChainToml struct {
	infoHash metainfo.Hash
	data     []byte
}

type chainTomlStorage struct {
	storage.ClientImplCloser
	rejected chan error
}

// The library opens storage before closing GotInfo, so validate before opening any files.
func (s chainTomlStorage) OpenTorrent(ctx context.Context, info *metainfo.Info, hash metainfo.Hash) (storage.TorrentImpl, error) {
	if err := validateChainTomlInfo(info); err != nil {
		// Rejected metadata leaves GotInfo open, so notify the downloader directly.
		select {
		case s.rejected <- err:
		default:
		}
		return storage.TorrentImpl{}, err
	}
	return s.ClientImplCloser.OpenTorrent(ctx, info, hash)
}

func validateChainTomlInfo(info *metainfo.Info) error {
	if info == nil {
		return fmt.Errorf("chain.toml torrent info missing")
	}
	// Manifests use v1; v2 file lengths live in the file tree instead of info.Length.
	if info.HasV2() {
		return fmt.Errorf("chain.toml torrent uses v2 metadata, expected v1")
	}
	if len(info.Files) != 0 {
		return fmt.Errorf("chain.toml torrent is multi-file (%d files), expected single file", len(info.Files))
	}
	if name := info.BestName(); name != ChainTomlFileName {
		return fmt.Errorf("chain.toml torrent names %q, expected %q", name, ChainTomlFileName)
	}
	if info.Length < 0 {
		return fmt.Errorf("invalid chain.toml torrent length: %d", info.Length)
	}
	if info.Length > maxChainTomlSize {
		return fmt.Errorf("chain.toml exceeds size limit of %d bytes", maxChainTomlSize)
	}
	// GeneratePieces loops indefinitely for a zero or negative piece length.
	if info.PieceLength <= 0 {
		return fmt.Errorf("invalid chain.toml torrent piece length: %d", info.PieceLength)
	}
	return nil
}

func (d *Downloader) downloadChainToml(ctx context.Context, peer *ChainTomlPeer) ([]byte, error) {
	d.chainTomlTorrentLock.Lock()
	defer d.chainTomlTorrentLock.Unlock()
	infoHash := peer.ChainToml.InfoHash
	if cached := d.chainTomlCache; cached != nil && cached.infoHash == infoHash {
		return cached.data, nil
	}
	data, err := DownloadChainTomlByInfoHash(ctx, d.torrentClient, infoHash, d.snapDir(), d.cfg.Dirs.Tmp, peer)
	if err != nil {
		return nil, err
	}
	if _, err := ParseChainToml(data); err != nil {
		return nil, err
	}
	d.chainTomlCache = &cachedChainToml{infoHash: infoHash, data: data}
	return data, nil
}

// DownloadChainTomlByInfoHash downloads chain.toml into temporary storage or verifies a completed local copy.
// It drops only torrents it creates and rejects incomplete existing torrents.
// The caller must clear tmpDir on startup to remove downloads left by a crash.
// A non-nil peer is used only for new torrents, if its ENR advertises a BitTorrent endpoint.
func DownloadChainTomlByInfoHash(ctx context.Context, client *torrent.Client, infoHash metainfo.Hash, snapDir, tmpDir string, peer *ChainTomlPeer) ([]byte, error) {
	downloadDir, err := os.MkdirTemp(tmpDir, ".chaintoml-download-")
	if err != nil {
		return nil, fmt.Errorf("creating chain.toml download directory: %w", err)
	}
	defer func() {
		if cleanupErr := dir.RemoveAll(downloadDir); cleanupErr != nil {
			log.Warn("[chaintoml] failed to remove download directory", "path", downloadDir, "err", cleanupErr)
		}
	}()
	store := chainTomlStorage{
		ClientImplCloser: storage.NewFileOpts(storage.NewFileClientOpts{ClientBaseDir: downloadDir}),
		rejected:         make(chan error, 1),
	}
	defer store.Close()

	t, added := client.AddTorrentOpt(torrent.AddTorrentOpts{InfoHash: infoHash, Storage: store})
	if added {
		defer t.Drop()
	} else if !t.Complete().Bool() {
		// AddTorrentOpt keeps the original storage, so we cannot safely resume an existing torrent.
		return nil, fmt.Errorf("requested torrent already exists and is incomplete")
	}

	if added && peer != nil {
		addTorrentPeerFromENR(t, peer)
	}

	// Bound network waits so an unresponsive peer does not stall discovery.
	dlCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	select {
	case <-t.GotInfo():
	case metadataErr := <-store.rejected:
		return nil, metadataErr
	case <-dlCtx.Done():
		return nil, fmt.Errorf("waiting for chain.toml torrent info: %w", dlCtx.Err())
	}

	// Validate the torrent's metainfo — a malicious peer could advertise an
	// info-hash whose torrent is a multi-file bundle or names a file that
	// isn't a chain.toml artefact. Reject both. Accept legacy V1 flat
	// "chain.toml" and V2 per-node "chain.v2.<enr-fp>.<genID>.toml"; the
	// former is what pre-V2 publishers emit, the latter what
	// RollingV2Publisher writes.
	info := t.Info()
	if metadataErr := validateChainTomlInfo(info); metadataErr != nil {
		return nil, metadataErr
	}
	metadata := t.Metainfo()
	if metadata.HashInfoBytes() != infoHash {
		return nil, fmt.Errorf("chain.toml metadata does not match advertised info hash")
	}
	if !isAcceptedChainTomlName(info.Name) {
		return nil, fmt.Errorf("manifest torrent names %q, expected chain.v2.<enr-fp>.<genID>.toml", info.Name)
	}

	t.DownloadAll()
	if added {
		select {
		case <-t.Complete().On():
		case <-dlCtx.Done():
			return nil, fmt.Errorf("downloading chain.toml torrent: %w", dlCtx.Err())
		}
	}

	// Read the downloaded file at its actual name — V1 writes to chain.toml,
	// V2 to chain.v2.<enr-fp>.<genID>.toml, and info.Name is the basename the
	// torrent client wrote.
	filePath := filepath.Join(snapDir, info.Name)
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("reading downloaded chain.toml: %w", err)
	}
	if int64(len(data)) != info.Length {
		return nil, fmt.Errorf("chain.toml does not match torrent length")
	}
	if !added {
		// The local file may have changed since the torrent was marked complete.
		// Verify the bytes we return, since a separate file read could see different contents.
		pieces, hashErr := metainfo.GeneratePieces(bytes.NewReader(data), info.PieceLength, nil)
		if hashErr != nil {
			return nil, fmt.Errorf("hashing local chain.toml: %w", hashErr)
		}
		if !bytes.Equal(pieces, info.Pieces) {
			return nil, fmt.Errorf("chain.toml does not match torrent pieces")
		}
	}

	return data, nil
}

// addTorrentPeerFromENR adds the peer using the IP and BitTorrent port advertised in its ENR.
// isAcceptedChainTomlName reports whether a torrent's info.Name is a manifest
// generation. Kept as a pure function so name-match logic is unit-testable
// without standing up a torrent client.
func isAcceptedChainTomlName(name string) bool {
	return chainTomlV2NameRE.MatchString(name)
}

// hasAnyLocalSnapshot reports whether snapDir contains at least one
// snapshot artefact — a .seg block file, a .kv/.v state file, a salt
// file, or a meta file. Used to distinguish "cold-start with nothing on
// disk yet" from "already-syncing with local files present" when
// deciding whether a 0-newCount peer-manifest apply is enough to
// signal manifestReady.
func (d *Downloader) hasAnyLocalSnapshot() bool {
	entries, err := os.ReadDir(d.snapDir())
	if err != nil {
		return false
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		n := e.Name()
		if strings.HasSuffix(n, ".seg") || strings.HasSuffix(n, ".kv") ||
			strings.HasSuffix(n, ".v") || strings.HasSuffix(n, ".ef") ||
			strings.HasPrefix(n, "salt-") || strings.HasPrefix(n, "erigondb.") {
			return true
		}
	}
	return false
}

// addTorrentPeerFromENR extracts the BT port and IP from a peer's ENR record
// and adds them as a direct torrent peer. The IP defaults to the node's
// advertised IP if not separately specified.
func addTorrentPeerFromENR(t *torrent.Torrent, peer *ChainTomlPeer) {
	var bt enr.BT
	if err := peer.Node.Record().Load(&bt); err != nil {
		return // peer doesn't advertise a BT port
	}
	if bt == 0 {
		return
	}

	ip := peer.Node.IP()
	if ip == nil {
		return
	}

	t.AddPeers([]torrent.PeerInfo{{
		Addr:    ipPortAddr{IP: ip, Port: int(bt)},
		Trusted: true,
	}})
}

// ipPortAddr implements net.Addr for use with torrent.PeerInfo.
type ipPortAddr struct {
	IP   net.IP
	Port int
}

func (a ipPortAddr) Network() string { return "tcp" }
func (a ipPortAddr) String() string {
	return net.JoinHostPort(a.IP.String(), strconv.Itoa(a.Port))
}

// deriveBlockTipFromMap returns the highest contiguous block whose
// headers + bodies + transactions are all present in the chain.toml
// entry set. Mirrors snapshotsync.DeriveManifestTips's block-tip
// computation, inlined here to avoid the snapshotsync → downloader
// import cycle. CL entries (caplin/, beaconblocks, blobsidecars,
// blocksidecars) and state-domain entries are excluded — block tip
// is purely about EL .seg files.
//
// Returns 0 when the map has no qualifying entries (empty registry
// or only CL/state data). Used as the gate input for discovery
// filtering: discovered entries whose FromBlock <= tip overlap our
// local coverage and are rejected.
//
// Uses snaptype.ParseRange — block types register their enums in
// freezeblocks's init() which isn't a dependency of downloader, so
// ParseFileName returns ok=false here even though From/To/TypeString
// parse cleanly. ParseRange exposes those range-only fields without
// requiring the enum registration.
// deriveBlockTipFromDisk returns the local block tip from the .seg
// files actually present in snapDir, using the same complete-triple
// rule as deriveBlockTipFromMap.
//
// chain.toml cannot serve as this input even though it is our own file:
// the bootstrap-preverified merge folds registry entries into it and
// ApplyDiscoveredChainToml writes merged peer content back to it, so a
// tip read from there can be raised by an external manifest — and the
// filter it gates then stops rejecting anything.
func deriveBlockTipFromDisk(snapDir string) uint64 {
	if snapDir == "" {
		return 0
	}
	cov := snaptype.BuildLocalCoverageIndex(snapDir)
	maxTo := map[string]uint64{}
	for k, ranges := range cov {
		if k.Subdir != "" || k.Ext != ".seg" {
			continue
		}
		switch k.TypeStr {
		case "headers", "bodies", "transactions":
		default:
			continue
		}
		for _, r := range ranges {
			if r.To > maxTo[k.TypeStr] {
				maxTo[k.TypeStr] = r.To
			}
		}
	}
	if len(maxTo) < 3 {
		return 0
	}
	tip := maxTo["headers"]
	tip = min(tip, maxTo["bodies"])
	tip = min(tip, maxTo["transactions"])
	if tip == 0 {
		return 0
	}
	return tip - 1
}

// isCLDataName mirrors snapshotsync.isCLData inline (avoid import
// cycle). Three substring patterns plus the BlobSidecarSlot accessor's
// counterintuitive K-not-B spelling.
func isCLDataName(name string) bool {
	if strings.HasPrefix(name, "caplin/") {
		return true
	}
	if strings.Contains(name, "beaconblocks") {
		return true
	}
	if strings.Contains(name, "blobsidecars") {
		return true
	}
	if strings.Contains(name, "blocksidecars") {
		return true
	}
	return false
}

// filterDiscoveredByLocalTip removes discovered entries whose block
// range starts at or below our local processed tip. Such entries would
// either duplicate or overlap with what we have already published and
// would re-introduce files we may have intentionally swept post-unwind.
//
// When localTip == 0 the node is at cold-start (no local block files
// in our chain.toml yet); the filter is a pass-through so bootstrap
// can ingest the full peer manifest unconstrained.
//
// Non-block entries (state-domain, meta, salt, CL) pass through
// unconditionally — they're addressed by different filtering paths.
func filterDiscoveredByLocalTip(discovered map[string]string, localTip uint64) map[string]string {
	if localTip == 0 {
		return discovered
	}
	out := make(map[string]string, len(discovered))
	for name, hash := range discovered {
		if entryWithinLocalTip(name, localTip) {
			out[name] = hash
		}
	}
	return out
}

// entryWithinLocalTip reports whether an external manifest entry
// describes blocks at or below our local processed tip. Entries above
// it describe blocks WE HAVEN'T LOCALLY ADVANCED PAST — either we
// haven't reached them (cold-start partway), or we just unwound past
// them. In both cases our own forward exec + retire will produce those
// snapshots, so taking an external file for the same blocks creates
// overlapping-file state that violates the maximality invariant, and
// re-advertising its name claims a file that is not on disk.
//
// Callers must treat localTip == 0 as a pass-through: with no complete
// local block set there is no tip to compare against, and gating on it
// would leave a fresh node unable to bootstrap.
//
// Only block files are gated. CL data, state-domain entries (addressed
// by the state-tip filter at a different layer), and meta/salt/config
// entries pass through, as does any name whose range cannot be parsed —
// an unknown shape is passed rather than silently dropped.
func entryWithinLocalTip(name string, localTip uint64) bool {
	if isCLDataName(name) {
		return true
	}
	if strings.HasPrefix(name, "domain/") ||
		strings.HasPrefix(name, "history/") ||
		strings.HasPrefix(name, "idx/") ||
		strings.HasPrefix(name, "accessor/") {
		return true
	}
	if !strings.HasSuffix(name, ".seg") && !strings.HasSuffix(name, ".idx") {
		return true
	}
	// Block types aren't registered in downloader's process so
	// ParseRange is the right helper.
	_, _, to, ok := snaptype.ParseRange(name)
	if !ok {
		return true
	}
	return to > 0 && to <= localTip+1
}

// ApplyDiscoveredChainToml integrates discovered chain.toml entries into
// the registry. Behaviour depends on bootstrapFromPreverified:
//
//   - bootstrap=true: merges discovered into existing-from-preverified
//     (existing wins on conflict). Used by bootstrap publishers — the
//     published manifest = preverified ∪ local files ∪ discovered.
//   - bootstrap=false: REPLACES existing with discovered. preverified
//     is ignored — V2 nodes use peer-discovered manifest as the sole
//     source of truth, per
//     docs/plans/20260502-app-integration-completion.md §5b.
//
// Returns the count of newly-added entries (relative to the previous
// registry state) plus a RetiredClassification of entries that
// disappeared between the previous registry and the new merged set
// (publisher-republish-after-merge case). Caller is responsible for
// dropping torrent-adds for the retired names.
func ApplyDiscoveredChainToml(networkName string, discoveredToml []byte, snapDir string, bootstrapFromPreverified bool) (map[string]string, int, RetiredClassification, error) {
	var retired RetiredClassification
	discovered, err := parseChainTomlAuto(discoveredToml)
	if err != nil {
		return nil, 0, retired, err
	}

	current := make(map[string]string)
	if cfg, known := snapcfg.KnownCfg(networkName); known {
		for _, item := range cfg.Preverified.Items {
			current[item.Name] = item.Hash
		}
	}

	// Filter discovered entries by our LOCAL processed tip before
	// merging. Peer chain.tomls reflect the peer's state, which may
	// still include files we've intentionally swept (e.g. post mode-B
	// unwind). Accepting them would re-introduce the swept files via
	// the downloader's swarm fetch and produce overlapping-file state
	// that violates the maximality invariant. With tip > 0, we reject
	// any block entry whose FromBlock is at or below our local tip —
	// those overlap with what we've already published. Cold start
	// (tip == 0) is a pass-through so initial bootstrap works.
	//
	// The tip comes from disk, not from chain.toml: this function writes
	// merged peer content back to that file and the bootstrap-preverified
	// merge folds registry entries into it, so reading the tip from there
	// would let an external manifest raise our own tip and turn this
	// filter into a pass-through.
	if localTip := deriveBlockTipFromDisk(snapDir); localTip > 0 {
		before := len(discovered)
		discovered = filterDiscoveredByLocalTip(discovered, localTip)
		if dropped := before - len(discovered); dropped > 0 {
			_ = dropped // logged at the call-site once SetLogger plumbing lands
		}
	}
	// Local-overrides-external: drop any discovered entry whose
	// [From, To) range is subsumed by a locally-held wider file of
	// the same class (subdir + typeString + ext). Mode-B/C/D regen
	// produces truncated .kv files (v1.1-accounts.272-280 →
	// v1.1-accounts.272-278); retire produces merged wider forms
	// (v1.1-003400-003500-headers.seg subsumes ten v1.1-003400-003401
	// through v1.1-003499-003500 entries). Peer chain.tomls that
	// still advertise the narrower forms must not survive the merge —
	// otherwise our chain.toml republishes files we can't serve.
	// Uses the shared snaptype.LocalCoverageIndex so bootstrap-merge
	// (mergeBootstrapPreverified) and discovery-merge stay in lockstep.
	if snapDir != "" && len(discovered) > 0 {
		cov := snaptype.BuildLocalCoverageIndex(snapDir)
		for name := range discovered {
			if cov.Covers(name) {
				delete(discovered, name)
			}
		}
	}

	var merged map[string]string
	var newCount int

	if bootstrapFromPreverified {
		// Bootstrap mode: preverified is the merge base; discovered adds.
		merged, newCount = MergeChainToml(current, discovered)
	} else {
		// V2-only mode: discovered IS the registry. preverified ignored.
		merged = discovered
		for k, v := range discovered {
			if existing, ok := current[k]; !ok || existing != v {
				newCount++
			}
		}
	}

	retired = ClassifyRetiredEntries(current, merged)

	if newCount == 0 && bootstrapFromPreverified && len(retired.MergedOut) == 0 && len(retired.Removed) == 0 {
		// Bootstrap mode preserves the optimisation — nothing changed.
		return merged, 0, retired, nil
	}

	if err := snapcfg.SetToml(networkName, BuildTomlFromMap(merged), false); err != nil {
		return nil, 0, retired, fmt.Errorf("set %s toml: %w", networkName, err)
	}
	return merged, newCount, retired, nil
}

// chainTomlDiscoveryLoop is the background loop that discovers chain.toml from P2P peers.
// It operates in two modes:
//   - Acquiring mode: merges discovered entries into the preverified registry (before initial sync)
//   - Verify mode: compares discovered entries against local manifest (after initial sync)
func (d *Downloader) chainTomlDiscoveryLoop(ctx context.Context, networkName string) {
	// Initial delay to let P2P establish connections.
	// Tightened from 30s to 5s after the forced discv5-ping-on-connect
	// fix made ENR delivery sub-second; a longer wait here was just
	// dominant-loop latency for the V2 startup case.
	select {
	case <-ctx.Done():
		return
	case <-time.After(5 * time.Second):
	}

	// Re-publish existing chain.toml ENR entry now that P2P is likely running.
	// This is needed because the ENR updater is set before P2P servers start,
	// so any early PublishLocalChainToml call would be a no-op.
	if pubErr := d.PublishLocalChainToml(); pubErr != nil {
		d.logger.Debug("[chaintoml] no existing chain.toml to re-publish", "err", pubErr)
	} else {
		// Say what was advertised, not that something was. This publish
		// usually runs before the torrent client has registered anything, so
		// a bare success here reads as "peers can find us" when the ENR entry
		// was never written.
		d.logger.Info("[chaintoml] startup publish", "servable", d.servableCount())
	}

	// 10s ticker (was 30s) — chain.toml discovery is now the dominant
	// startup phase for V2 consumers, so freshness-checking cadence
	// should match the seconds-scale latency we now expect end-to-end.
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		// The startup publishes above both run before the torrent client has
		// registered a bootstrapped set, so the node would otherwise advertise
		// nothing until it built a file of its own.
		d.republishOnServableGrowth()

		d.lock.RLock()
		fn := d.nodeSourceFn
		d.lock.RUnlock()

		var ns NodeSource
		if fn != nil {
			ns = fn()
		}
		if ns == nil {
			d.logger.Debug("[chaintoml] node source not yet available, waiting...")
		}
		if ns != nil {
			cfg, known := snapcfg.KnownCfg(networkName)
			if known && cfg.Local {
				// VERIFY MODE: initial sync done, just compare
				d.verifyChainToml(ctx, networkName, ns)
			} else {
				// ACQUIRING MODE: merge discovered entries into registry
				d.acquireChainToml(ctx, networkName, ns)
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// acquireChainToml discovers the best chain.toml from peers, downloads it, and merges
// new entries into the preverified registry.
func (d *Downloader) acquireChainToml(ctx context.Context, networkName string, ns NodeSource) {
	allNodes := ns.AllNodes()
	var withManifest int
	for _, node := range allNodes {
		var ct enr.Manifest
		if err := node.Record().Load(&ct); err == nil {
			withManifest++
			d.logger.Debug("[chaintoml] found manifest entry", "node", node.ID().TerminalString(), "authoritativeTx", ct.AuthoritativeBlocks, "knownTx", ct.KnownBlocks)
		}
	}
	d.logger.Info("[chaintoml] scanning peers for manifest ENR entry", "peers", len(allNodes), "withManifest", withManifest)

	best := DiscoverChainToml(ns)
	if best == nil {
		d.logger.Info("[chaintoml] no peers with a manifest ENR entry")
		return
	}

	d.logger.Info("[chaintoml] discovered peer chain.toml",
		"authoritativeTx", best.ChainToml.AuthoritativeBlocks,
		"knownTx", best.ChainToml.KnownBlocks,
		"infoHash", hex.EncodeToString(best.ChainToml.InfoHash[:]))

	// Fire the production hook so manifest_exchange (subscribed to
	// sentry.PeerConnected on the shared bus) can fetch the peer's V2
	// manifest. The manifest ENR entry is now confirmed populated
	// for this peer — re-publishing PeerConnected here gives
	// manifest_exchange the up-to-date ENR view it didn't have when
	// the original PeerConnected event fired (peer's discv5 ENR
	// hadn't propagated manifest yet).
	//
	// When the hook is set, manifest_exchange owns the chain.toml fetch
	// end-to-end (fetch → parse → orchestrator). Running the legacy
	// torrent download below as well would collide on the torrent
	// client (anacrolix keys torrents by infohash; the two paths step
	// on each other's storage) and produce no useful result — so we
	// stop here and let manifest_exchange + the flow orchestrator drive
	// download.
	d.lock.RLock()
	hook := d.onPeerWithChainTomlDiscovered
	d.lock.RUnlock()
	if hook != nil {
		hook(best)
		return
	}

	tomlBytes, dlErr := DownloadChainTomlByInfoHash(ctx, d.torrentClient, best.ChainToml.InfoHash, d.snapDir(), d.cfg.Dirs.Tmp, best)
	if dlErr != nil {
		d.logger.Warn("[chaintoml] failed to download chain.toml", "err", dlErr)
		return
	}

	_, newCount, retired, err := ApplyDiscoveredChainToml(networkName, tomlBytes, d.snapDir(), d.cfg.BootstrapFromPreverified)
	if err != nil {
		d.logger.Warn("[chaintoml] failed to apply chain.toml", "err", err)
		return
	}

	// Drop torrent-adds for entries the publisher retired since the
	// previous manifest. Without this the consumer keeps retrying
	// 404s on files that no longer exist on the publisher.
	dropped := len(retired.MergedOut) + len(retired.Removed)
	for _, names := range [][]string{retired.MergedOut, retired.Removed} {
		for _, name := range names {
			d.DropTorrentByName(name)
		}
	}
	if dropped > 0 {
		d.logger.Info("[chaintoml] retired entries dropped",
			"mergedOut", len(retired.MergedOut), "removed", len(retired.Removed))
	}

	if newCount > 0 {
		d.logger.Info("[chaintoml] applied discovered entries", "new", newCount)
	} else {
		d.logger.Debug("[chaintoml] no new entries from peer")
	}

	// Signal that the P2P manifest is ready so the snapshot stage can proceed.
	// A successful discovery+download+apply cycle that adds 0 new entries is
	// legitimate when the follower already has a local set: either the peer's
	// manifest is empty or its entries are fully merged. In both cases the
	// follower can proceed with whatever files it already holds.
	//
	// The "0 new AND 0 local" case is different: the follower has no files
	// AND the peer's manifest didn't add any. Closing here would let OtterSync
	// run with an empty file set and downstream stages crash (observed:
	// "salt not found on ReloadSalt" on a cold-start fork follower whose
	// initiator's manifest happened to apply as 0 new entries). Wait for the
	// next tick and try another peer instead.
	if d.manifestReady != nil && (newCount > 0 || d.hasAnyLocalSnapshot()) {
		firstClose := false
		select {
		case <-d.manifestReady:
			// already closed
		default:
			close(d.manifestReady)
			firstClose = true
		}
		// Fire the bus-bridge hook exactly once per lifetime, matching
		// the channel-close semantics. Read the hook under the lock to
		// pair with SetOnManifestDiscoveryComplete; invoke outside the
		// lock so a slow subscriber on the bus doesn't stall the
		// chain.toml consumer loop.
		if firstClose {
			d.lock.RLock()
			hook := d.onManifestDiscoveryComplete
			d.lock.RUnlock()
			if hook != nil {
				hook()
			}
		}
	}
}

// verifyChainToml discovers chain.toml from peers and compares against the local manifest.
// Logs agreement, new entries, and hash mismatches without modifying the local state.
func (d *Downloader) verifyChainToml(ctx context.Context, networkName string, ns NodeSource) {
	// When manifest_exchange is wired (hook set), the legacy
	// fetch-and-compare path is redundant: manifest_exchange + the
	// cryptographic-loop validators cover correctness, and running the
	// torrent download here would collide on the torrent client. Skip.
	d.lock.RLock()
	hookSet := d.onPeerWithChainTomlDiscovered != nil
	d.lock.RUnlock()
	if hookSet {
		return
	}

	best := DiscoverChainToml(ns)
	if best == nil {
		d.logger.Debug("[chaintoml] verify: no peers with manifest ENR entry")
		return
	}

	tomlBytes, err := d.downloadChainToml(ctx, best)
	if err != nil {
		d.logger.Warn("[chaintoml] verify: failed to download chain.toml", "err", err)
		return
	}

	discovered, err := ParseChainToml(tomlBytes)
	if err != nil {
		d.logger.Warn("[chaintoml] verify: failed to parse chain.toml", "err", err)
		return
	}

	// Build local map from current preverified registry
	local := make(map[string]string)
	if cfg, known := snapcfg.KnownCfg(networkName); known {
		for _, item := range cfg.Preverified.Items {
			local[item.Name] = item.Hash
		}
	}

	matching, newEntries, mismatches := CompareChainToml(local, discovered)

	if len(mismatches) > 0 {
		for _, name := range mismatches {
			d.logger.Warn("[chaintoml] hash mismatch",
				"file", name,
				"local", local[name],
				"peer", discovered[name])
		}
	}
	if newEntries > 0 {
		d.logger.Log(log.LvlInfo, "[chaintoml] peer has new entries not in local manifest", "count", newEntries)
	}
	if matching > 0 {
		d.logger.Debug("[chaintoml] peer agrees on entries", "count", matching)
	}
}
