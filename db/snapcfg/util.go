// Copyright 2024 The Erigon Authors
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

package snapcfg

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pelletier/go-toml/v2"
	"github.com/tidwall/btree"

	"github.com/erigontech/erigon/db/preverified"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/state/statecfg"
	ver "github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain/networkname"
)

type (
	PreverifiedItems = preverified.SortedItems
	PreverifiedItem  = preverified.Item
)

var snapshotGitBranchEnv = dbg.EnvString("SNAPS_GIT_BRANCH", "")

func snapshotGitBranch() string {
	switch {
	case snapshotGitBranchEnv != "":
		return snapshotGitBranchEnv
	case statecfg.ExperimentalCommitmentV3:
		return ver.CommitmentV3SnapshotGitBranch
	}
	return ver.DefaultSnapshotGitBranch
}

// knownChains is the set of chain names with a preverified-hash source. It is
// the authoritative answer for KnownCfg's (_, known bool) return. Immutable.
var knownChains = map[string]struct{}{
	networkname.Mainnet:  {},
	networkname.Sepolia:  {},
	networkname.Gnosis:   {},
	networkname.Chiado:   {},
	networkname.Hoodi:    {},
	networkname.Bloatnet: {},
}

type preverifiedRegistry struct {
	mu     sync.RWMutex
	raw    map[string][]byte      // raw TOML bytes loaded at runtime (fetched or local)
	data   map[string]Preverified // parsed view of raw
	cached map[string]*Cfg
}

var registry = &preverifiedRegistry{
	raw:    make(map[string][]byte),
	data:   make(map[string]Preverified),
	cached: make(map[string]*Cfg),
}

func (r *preverifiedRegistry) Get(networkName string) (*Cfg, bool) {
	_, knownOk := knownChains[networkName]

	r.mu.RLock()
	if cfg, ok := r.cached[networkName]; ok {
		r.mu.RUnlock()
		return cfg, true
	}
	pv, dataOk := r.data[networkName]
	r.mu.RUnlock()

	if !knownOk && !dataOk {
		return newCfg(networkName, Preverified{}), false
	}

	// pv is the zero Preverified{} when the chain is known but hashes haven't been loaded yet.
	// That's expected during the brief window between registry init and LoadRemotePreverified/SetToml;
	// callers in that window only consult the `known` boolean.
	cfg := newCfg(networkName, pv.Typed(knownTypes[networkName]))

	r.mu.Lock()
	// Double-check after acquiring write lock
	if existing, ok := r.cached[networkName]; ok {
		r.mu.Unlock()
		return existing, true
	}
	r.cached[networkName] = cfg
	r.mu.Unlock()

	return cfg, true
}

func (r *preverifiedRegistry) Set(networkName string, pv Preverified, raw []byte) {
	r.mu.Lock()
	r.data[networkName] = pv
	if raw != nil {
		r.raw[networkName] = raw
	}
	delete(r.cached, networkName) // Invalidate cache atomically
	r.mu.Unlock()
}

type Preverified struct {
	Local bool
	// These should be sorted by Name.
	Items PreverifiedItems
}

// keepNewest stores item under key unless an entry with an equal or newer version is already there.
func keepNewest(best *btree.Map[string, PreverifiedItem], kept *btree.Map[string, snaptype.Version], key string, item PreverifiedItem, v snaptype.Version) (stored bool) {
	if current, ok := kept.Get(key); ok && !current.Less(v) {
		return false
	}
	best.Set(key, item)
	kept.Set(key, v)
	return true
}

const maxLoggedDroppedNames = 16

// typeFilterDrops groups why Typed did not keep a preverified item. Only an unparsable
// name is a defect: a manifest naming types this binary has no reader for, or shipping
// several versions of one file, is the filter working.
type typeFilterDrops struct {
	unreadable      int // no snapshot type in this binary reads the file
	superseded      int // a newer version of the same file was kept
	outOfWindow     int // version outside the type's supported range
	unparsable      int
	unparsableNames []string
}

func (d *typeFilterDrops) unparsableItem(name string) {
	d.unparsable++
	if len(d.unparsableNames) < maxLoggedDroppedNames {
		d.unparsableNames = append(d.unparsableNames, name)
	}
}

func (d *typeFilterDrops) unregistered(name string, parsed snaptype.FileInfo) bool {
	if parsed.Type != nil {
		return false
	}
	if parsed.TypeString == "" && registeredTypeToken(name, parsed.Ext) {
		d.unparsableItem(name)
	} else {
		d.unreadable++
	}
	return true
}

func registeredTypeToken(name, ext string) bool {
	_, afterVersion, _ := strings.Cut(filepath.Base(name), "-")
	afterVersion = strings.TrimSuffix(afterVersion, ext)
	if dot := strings.IndexByte(afterVersion, '.'); dot >= 0 {
		if _, registered := snaptype.ParseEnum(afterVersion[:dot]); registered {
			return true
		}
		if dash := strings.IndexByte(afterVersion, '-'); dash < 0 || dot < dash {
			return false
		}
	}
	_, afterFrom, _ := strings.Cut(afterVersion, "-")
	_, typeToken, _ := strings.Cut(afterFrom, "-")
	for ext := filepath.Ext(typeToken); ext != "" && !strings.Contains(ext, "-"); ext = filepath.Ext(typeToken) {
		typeToken = strings.TrimSuffix(typeToken, ext)
	}
	_, registered := snaptype.ParseEnum(typeToken)
	return registered
}

// droppedNames returns the names in all that kept no longer contains, capped at
// limit, along with the total dropped count.
func droppedNames(all, kept []PreverifiedItem, limit int) (names []string, dropped int) {
	keptNames := make(map[string]struct{}, len(kept))
	for _, item := range kept {
		keptNames[item.Name] = struct{}{}
	}
	for _, item := range all {
		if _, ok := keptNames[item.Name]; ok {
			continue
		}
		dropped++
		if len(names) < limit {
			names = append(names, item.Name)
		}
	}
	return names, dropped
}

func (p Preverified) Typed(types []snaptype.Type) Preverified {
	versioned, drops := p.typed(types)
	if drops.unparsable > 0 {
		log.Root().Warn("Preverified list has entries the type filter could not parse",
			"count", drops.unparsable, "names", strings.Join(drops.unparsableNames, ","))
	}
	if drops.outOfWindow > 0 {
		log.Root().Info("Preverified list has entries outside the versions this binary supports",
			"count", drops.outOfWindow)
	}
	if len(p.Items) != len(versioned) {
		names, dropped := droppedNames(p.Items, versioned, maxLoggedDroppedNames)
		log.Root().Debug("Preverified list reduced after applying type filter",
			"from", len(p.Items), "to", len(versioned), "dropped", dropped,
			"unreadable", drops.unreadable, "superseded", drops.superseded,
			"outOfWindow", drops.outOfWindow, "unparsable", drops.unparsable,
			"names", strings.Join(names, ","))
	} else {
		log.Root().Debug("Preverified list has same len after applying type filter", "len", len(p.Items))
	}
	p.Items = versioned
	return p
}

func spellsRegisteredName(t snaptype.Type, name string) bool {
	if name == t.Name() {
		return true
	}
	for _, idx := range t.Indexes() {
		if name == idx.Name {
			return true
		}
	}
	return false
}

func (p Preverified) typed(types []snaptype.Type) ([]PreverifiedItem, typeFilterDrops) {
	var bestVersions btree.Map[string, PreverifiedItem]
	var keptVersions btree.Map[string, snaptype.Version]
	var drops typeFilterDrops

	for _, p := range p.Items {
		if strings.HasPrefix(p.Name, "salt") && strings.HasSuffix(p.Name, "txt") {
			bestVersions.Set(p.Name, p)
			continue
		}
		if p.Name == "erigondb.toml" {
			bestVersions.Set(p.Name, p)
			continue
		}

		v, name, ok := strings.Cut(p.Name, "-")
		if !ok {
			drops.unparsableItem(p.Name)
			continue
		}

		if strings.HasPrefix(p.Name, datadir.SnapCaplinDir+"/") {
			caplinFile, _, _ := snaptype.ParseFileName(datadir.SnapCaplinDir, filepath.Base(p.Name))
			if drops.unregistered(p.Name, caplinFile) {
				continue
			}

			caplinVersion, err := ver.ParseVersion(strings.TrimPrefix(v, datadir.SnapCaplinDir+"/"))
			if err != nil {
				drops.unparsableItem(p.Name)
				continue
			}
			// One window for every caplin file, taken from BeaconBlocks: an .idx carries
			// its .seg's data version, so filtering them apart would drop an index whose
			// segment was kept. The per-type windows are identical today.
			versions := snaptype.BeaconBlocks.Versions()
			if caplinVersion.Less(versions.MinSupported) || versions.Current.Less(caplinVersion) {
				drops.outOfWindow++
				continue
			}
			if !keepNewest(&bestVersions, &keptVersions, datadir.SnapCaplinDir+"/"+name, p, caplinVersion) {
				drops.superseded++
			}
			continue
		}

		var preferredVersion, minVersion snaptype.Version

		countSep := 0
		var lastSep, dot int
		for i := range name {
			if name[i] == '-' {
				countSep++
				lastSep = i
			}
			if name[i] == '.' {
				dot = i
			}
		}

		if countSep < 2 {
			if strings.HasPrefix(p.Name, "domain") || strings.HasPrefix(p.Name, "history") || strings.HasPrefix(p.Name, "idx") || strings.HasPrefix(p.Name, "accessor") {
				bestVersions.Set(p.Name, p)
				continue
			}
			drops.unparsableItem(p.Name)
			continue
		}
		parsed, _, _ := snaptype.ParseFileName("", p.Name)
		if drops.unregistered(p.Name, parsed) {
			continue
		}
		if dot < lastSep || !strings.HasSuffix(p.Name, "-"+parsed.TypeString+parsed.Ext) || !spellsRegisteredName(parsed.Type, parsed.TypeString) {
			drops.unparsableItem(p.Name)
			continue
		}

		typeName := parsed.Type.Name()
		include := false
		idxIndex := 0
		if strings.Contains(name, "transactions-to-block") { // transactions-to-block should just be "transactions" type
			idxIndex = 1
		}

		for _, typ := range types {
			if typeName == typ.Name() {
				var versions ver.Versions
				if strings.HasSuffix(p.Name, "idx") {
					indexes := typ.Indexes()
					if idxIndex >= len(indexes) {
						break
					}
					versions = indexes[idxIndex].Version
				} else {
					versions = typ.Versions()
				}
				preferredVersion = versions.Current
				minVersion = versions.MinSupported
				include = true
				break
			}
		}

		if !include {
			drops.unreadable++
			continue
		}

		version, err := ver.ParseVersion(v)
		if err != nil {
			drops.unparsableItem(p.Name)
			continue
		}

		if version.Less(minVersion) || preferredVersion.Less(version) {
			drops.outOfWindow++
			continue
		}

		if !keepNewest(&bestVersions, &keptVersions, name, p, version) {
			drops.superseded++
		}
	}

	var versioned []PreverifiedItem

	// Scanning this can introduce an unexpected order to preverified items as it's not keyed on the
	// item name.
	bestVersions.Scan(func(key string, value PreverifiedItem) bool {
		versioned = append(versioned, value)
		return true
	})
	slices.SortFunc(versioned, func(i, j PreverifiedItem) int {
		return strings.Compare(i.Name, j.Name)
	})
	return versioned, drops
}

func (p Preverified) MaxBlock(version ver.Version) (uint64, error) {
	_max := uint64(0)
	for _, p := range p.Items {
		_, fileName := filepath.Split(p.Name)
		ext := filepath.Ext(fileName)
		if ext != ".seg" {
			continue
		}

		to, err := ExtractBlockFromName(fileName[:len(fileName)-len(ext)], version)
		if err != nil {
			if errors.Is(err, errWrongVersion) {
				continue
			}
			return 0, err
		}

		if _max < to {
			_max = to
		}

	}
	if _max == 0 { // to prevent underflow
		return 0, nil
	}

	return _max*1_000 - 1, nil
}

var errWrongVersion = errors.New("wrong version")

func ExtractBlockFromName(name string, v ver.Version) (block uint64, err error) {
	i := 0
	for i < len(name) && name[i] != '-' {
		i++
	}

	version, err := ver.ParseVersion(name[:i])
	if err != nil {
		return 0, err
	}

	if !v.IsZero() && v != version {
		return 0, errWrongVersion
	}

	i++

	for i < len(name) && name[i] != '-' { // skipping parts[1]
		i++
	}

	i++
	start := i
	if start > len(name)-1 {
		return 0, errors.New("invalid name")
	}

	for i < len(name) && name[i] != '-' {
		i++
	}

	end := min(i, len(name))

	block, err = strconv.ParseUint(name[start:end], 10, 64)
	if err != nil {
		return 0, err
	}

	return block, nil
}

func fromToml(in []byte) (PreverifiedItems, error) {
	var outMap map[string]string
	if err := toml.Unmarshal(in, &outMap); err != nil {
		return nil, err
	}
	return preverified.ItemsFromMap(outMap), nil
}

func newCfg(networkName string, preverified Preverified) *Cfg {
	maxBlockNum, _ := preverified.MaxBlock(ver.ZeroVersion)
	cfg := &Cfg{
		ExpectBlocks: maxBlockNum,
		Preverified:  preverified,
		networkName:  networkName,
		Local:        preverified.Local,
	}
	cfg.PreverifiedParsed = make([]*snaptype.FileInfo, len(preverified.Items))
	for i, p := range cfg.Preverified.Items {
		// TODO: Pack these into a single array, or consider inlining them into PreverifiedParsed?
		info, _, ok := snaptype.ParseFileName("", p.Name)
		if !ok {
			continue
		}
		cfg.PreverifiedParsed[i] = &info
	}
	return cfg
}

type Cfg struct {
	ExpectBlocks      uint64
	Preverified       Preverified          // immutable
	PreverifiedParsed []*snaptype.FileInfo // Preverified field after `snaptype.ParseFileName("", p.Name)`
	// The preverified list were loaded from local storage. That means they were committed after an
	// initial sync completed successfully.
	Local       bool
	networkName string

	// BlockAlignedBoundaries makes chooseSegmentEnd return literal
	// block coordinates instead of rounding down to the nearest
	// Erigon2MinSegmentSize (1000) boundary. Defaults to false →
	// legacy 1k-rounded boundaries (the convention every existing
	// preverified.toml uses). When true, retire emits files whose
	// To is the actual block requested, eliminating partial-block
	// straddles by construction. See
	// memory/block-slot-aligned-storage-model-2026-05-24.
	BlockAlignedBoundaries bool
}

func isCaplinState(t snaptype.Enum) bool {
	return t >= snaptype.MinCaplinStateEnum && t < snaptype.MaxCaplinEnum
}

// Seedable - can seed it over Bittorrent network to other nodes
func (c Cfg) Seedable(info snaptype.FileInfo) bool {
	const oldCaplinStateMergeLimit = 1_000_000
	t := info.Type.Enum()
	return info.Len() == c.MergeLimit(t, info.From) || isCaplinState(t) && info.Len() == oldCaplinStateMergeLimit
}

// IsFrozen - can't be merged to bigger files
func (c Cfg) IsFrozen(info snaptype.FileInfo) bool {
	mergeLimit := c.MergeLimit(info.Type.Enum(), info.From)
	return info.To-info.From >= mergeLimit
}

func (c Cfg) MergeLimit(t snaptype.Enum, fromBlock uint64) uint64 {
	// Caplin entries are skipped below and no core entry can match a caplin enum, so the
	// scan is a no-op for these types — and IsFrozen calls this per segment opened.
	if snaptype.IsCaplinType(t) {
		switch {
		case t == snaptype.CaplinEnums.BeaconBlocks:
			return snaptype.Erigon2MergeLimit
		case isCaplinState(t):
			return snaptype.CaplinStateMergeLimit
		default:
			return snaptype.CaplinMergeLimit
		}
	}

	hasType := t == snaptype.MinCoreEnum

	for _, info := range c.PreverifiedParsed {
		if info == nil {
			continue
		}
		if strings.HasPrefix(info.Name(), datadir.SnapCaplinDir+"/") {
			continue
		}
		if info.Type == nil {
			continue
		}

		if info.Ext != ".seg" || (t != snaptype.Unknown && t != info.Type.Enum()) {
			continue
		}

		hasType = true

		if fromBlock < info.From || fromBlock >= info.To {
			continue
		}

		if info.Len() == snaptype.Erigon2MergeLimit ||
			info.Len() == snaptype.Erigon2OldMergeLimit {
			return info.Len()
		}

		break
	}

	// This should only get called the first time a new type is added and created - as it will
	// not have previous history to check against

	if hasType {
		return snaptype.Erigon2MergeLimit
	}

	return c.MergeLimit(snaptype.MinCoreEnum, fromBlock)
}

func RegisterKnownTypes(networkName string, types []snaptype.Type) {
	knownTypes[networkName] = types
}

var knownTypes = map[string][]snaptype.Type{}

func MergeLimitFromCfg(cfg *Cfg, snapType snaptype.Enum, fromBlock uint64) uint64 {
	return cfg.MergeLimit(snapType, fromBlock)
}

var (
	oldMergeSteps         = append([]uint64{snaptype.Erigon2OldMergeLimit}, snaptype.MergeSteps...)
	caplinStateMergeSteps = []uint64{snaptype.CaplinStateMergeLimit}
)

func MergeStepsFromCfg(cfg *Cfg, snapType snaptype.Enum, fromBlock uint64) []uint64 {
	if isCaplinState(snapType) {
		return caplinStateMergeSteps
	}
	if MergeLimitFromCfg(cfg, snapType, fromBlock) == snaptype.Erigon2OldMergeLimit {
		return oldMergeSteps
	}
	return snaptype.MergeSteps
}

// KnownCfg return list of preverified hashes for given network, but apply whiteList filter if it's not empty
func KnownCfg(networkName string) (*Cfg, bool) {
	return registry.Get(networkName)
}

// KnownCfgOrDevnet returns the known config for networkName, falling back to
// the Mainnet config when the network is not recognised.
func KnownCfgOrDevnet(networkName string) *Cfg {
	if cfg, ok := registry.Get(networkName); ok {
		return cfg
	}
	cfg, _ := registry.Get(networkname.Dev)
	return cfg
}

// EmbeddedWebseeds holds the webseeds of the default snapshot branch. Webseeds falls back to it
// when the branch the manifest comes from has no usable webseed/<chain>.toml.
var EmbeddedWebseeds = map[string][]string{
	networkname.Mainnet:  {"v1:https://erigon36-v1-snapshots-mainnet.erigon.network"},
	networkname.Sepolia:  {"v1:https://erigon36-v1-snapshots-sepolia.erigon.network"},
	networkname.Gnosis:   {"v1:https://erigon36-v1-snapshots-gnosis.erigon.network"},
	networkname.Chiado:   {"v1:https://erigon36-v1-snapshots-chiado.erigon.network"},
	networkname.Hoodi:    {"v1:https://erigon36-v1-snapshots-hoodi.erigon.network"},
	networkname.Bloatnet: {"v1:https://erigon36-v1-snapshots-bloatnet.erigon.network"},
}

// BranchWebseeds returns only the mirrors the snapshot branch publishes, and
// an error when that list cannot be had. Webseeds folds these in with the
// compiled-in mirrors and reports no error, which is right for a caller
// deciding what to offer now and wrong for one deciding whether to ask again.
func BranchWebseeds(ctx context.Context, chain string) ([]string, error) {
	branch := snapshotGitBranch()
	if branch == ver.DefaultSnapshotGitBranch {
		return EmbeddedWebseeds[chain], nil // the embedded list is this branch's
	}
	ctx, cancel := context.WithTimeout(ctx, webseedsFetchTimeout)
	defer cancel()
	named, err := branchWebseeds(ctx, branch, chain)
	if err != nil {
		return nil, fmt.Errorf("webseed list of snapshot branch %q for chain %q: %w", branch, chain, err)
	}
	return slices.Sorted(maps.Values(named)), nil
}

// Webseeds returns every HTTP mirror known for a chain: the compiled-in ones
// and, when the snapshot branch publishes its own list, that branch's too.
//
// A mirror holds files named by infohash, so which mirrors exist is not a
// property of the branch a hash list came from, and a caller tries them all
// and keeps whichever answer the infohash matches. Selecting by branch instead
// of accumulating would make an unreadable list something to substitute for,
// and substituting the wrong generation's bucket is far worse than offering
// one mirror fewer.
func Webseeds(ctx context.Context, chain string) ([]string, bool) {
	known, ok := EmbeddedWebseeds[chain]
	branch := snapshotGitBranch()
	if branch == ver.DefaultSnapshotGitBranch { // the embedded list is the default branch's
		return known, ok
	}
	ctx, cancel := context.WithTimeout(ctx, webseedsFetchTimeout)
	defer cancel()
	named, err := branchWebseeds(ctx, branch, chain)
	if err != nil {
		log.Warn("[snapshots] snapshot branch publishes no usable webseed list, using the mirrors this build knows", "branch", branch, "chain", chain, "err", err, "known", known)
		return known, ok
	}
	all := slices.Sorted(maps.Values(named))
	for _, w := range known {
		if !slices.Contains(all, w) {
			all = append(all, w)
		}
	}
	return all, len(all) > 0
}

// branchWebseeds fetches and validates a branch's webseed list, retrying while
// the failure is one a retry could clear.
func branchWebseeds(ctx context.Context, branch, chain string) (map[string]string, error) {
	for attempt := 0; ; attempt++ {
		b, err := fetchWebseeds(ctx, branch, chain)
		if err == nil {
			return parseWebseeds(b)
		}
		var status *httpStatusError
		if attempt+1 >= webseedsFetchAttempts || !errors.As(err, &status) || !status.transient() {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(err, ctx.Err())
		case <-time.After(webseedsRetryDelay << attempt):
		}
	}
}

func parseWebseeds(b []byte) (map[string]string, error) {
	var named map[string]string
	if err := toml.Unmarshal(b, &named); err != nil {
		return nil, err
	}
	if len(named) == 0 {
		return nil, errors.New("the file lists no webseeds")
	}
	if err := validWebseeds(named); err != nil {
		return nil, err
	}
	return named, nil
}

var fetchWebseeds = func(ctx context.Context, branch, chain string) ([]byte, error) {
	return fetchSnapshotFile(ctx, WebseedTomlGitHubURL(branch, chain), false)
}

// webseedsFetchTimeout bounds the fetch and its retries: they run on every startup, even when preverified.toml makes the manifest fetch unnecessary.
const (
	webseedsFetchTimeout  = 20 * time.Second
	webseedsFetchAttempts = 3
	webseedsRetryDelay    = 250 * time.Millisecond
)

func validWebseeds(named map[string]string) error {
	for _, w := range named {
		s, err := WebseedToUrl(w)
		if err != nil {
			return err
		}
		if u, err := url.Parse(s); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return fmt.Errorf("webseed %q is not an HTTP(S) URL with a host", w)
		}
	}
	return nil
}

// EmbeddedTrustRoots holds the compiled-in default snapshot-distribution
// trust root for each chain — the authority a consumer's UCAN gate
// verifies peer Authority UCANs against, shipped in the binary like
// chain config. The value is a --snapshot.trust-roots spec string (see
// snapshotauth.ParseTrustRoots): a comma-separated list of
// enr:/did:key:/hex-pubkey roots.
//
// Every chain currently ships blank, so every deployment must pass
// --snapshot.trust-roots; a did:web:erigon.network root is expected here once
// the network DID is published (docs/plans/20260504-publisher-did-ucan.md).
// Blank is not trust-everyone: ResolveTrustRoots refuses it, because a node
// that verifies no credential counts no vote and silently never promotes
// anything.
var EmbeddedTrustRoots = map[string]string{
	networkname.Mainnet:  "",
	networkname.Sepolia:  "",
	networkname.Gnosis:   "",
	networkname.Chiado:   "",
	networkname.Hoodi:    "",
	networkname.Bloatnet: "",
}

// GetEmbeddedTrustRoots returns the compiled-in trust-root spec for a chain.
// Missing chains and blank values both mean the binary pins nothing, which
// ResolveTrustRoots turns into a configuration error rather than a default.
func GetEmbeddedTrustRoots(chain string) string {
	return EmbeddedTrustRoots[chain]
}

// ResolveTrustRoots returns the trust-root spec a node verifies publisher
// credentials against: the operator's override when given, otherwise the
// chain's embedded root.
//
// Having neither is an error, not a default. A node with no root verifies no
// credential, so no advertisement ever counts as a vote and the canonical
// view never grows past its pinned genesis — a silent stall that looks like
// a network problem.
func ResolveTrustRoots(chain, override string) (spec string, err error) {
	spec = strings.TrimSpace(override)
	if spec == "" {
		spec = strings.TrimSpace(GetEmbeddedTrustRoots(chain))
	}
	if strings.EqualFold(spec, "any") {
		return "", fmt.Errorf("--snapshot.trust-roots=any is no longer accepted: it made every peer " +
			"its own authority, so the quorum counted sybils. Name the publisher you trust instead")
	}
	if spec == "" {
		return "", fmt.Errorf("no snapshot trust root for chain %q: this binary pins none, "+
			"so pass --snapshot.trust-roots=<enr:/did:scid:/did:key:/hex-pubkey> for the publisher "+
			"you trust", chain)
	}
	return spec, nil
}

// QuorumConfig parameterises the consumer-computed canonical quorum
// view (docs/plans/20260520-chaintoml-ucan-flow-spec.md, Layer 1). An
// entry (name, hash) is promoted to canonical once observed in
// Q = max(QFloor, ceil(F * N_authorised)) distinct trust-verified
// publisher advertisements, where N_authorised is the number of
// distinct trust-verified UCAN issuers the consumer has observed.
//
// It is carried as chain config so the policy has one source. That
// source is expected to move to the chain's archive contract, so
// nothing downstream may hard-code these values.
type QuorumConfig struct {
	// F is the fraction of observed authorised publishers an entry must
	// appear in to be promoted.
	F float64
	// QFloor is the absolute minimum quorum — below it no entry is ever
	// promoted, so one buggy node can never self-promote.
	QFloor int
}

// DefaultQuorumConfig is the quorum policy for every chain not present in
// EmbeddedQuorumConfig. F=0.5 degrades gracefully: small swarms use the
// floor, large swarms the fraction. A floor of three keeps one operator
// running a pair of nodes from promoting on its own; a single-publisher test
// swarm lowers it with --snapshot.quorum.
var DefaultQuorumConfig = QuorumConfig{F: 0.5, QFloor: 3}

// EmbeddedQuorumConfig holds per-chain quorum overrides. Chains absent
// from the map use DefaultQuorumConfig. A single-node dev chain has no
// swarm to agree with it, so it carries an explicit floor of one rather
// than inheriting a production floor it can never reach.
var EmbeddedQuorumConfig = map[string]QuorumConfig{
	networkname.Dev: {F: 0.5, QFloor: 1},
}

// QuorumConfigFor returns the quorum policy for a chain.
func QuorumConfigFor(chain string) QuorumConfig {
	if c, ok := EmbeddedQuorumConfig[chain]; ok {
		return c
	}
	return DefaultQuorumConfig
}

// GenesisFileName is the pinned canonical genesis (v0) artefact a node
// records into its snapshot directory via `erigon snapshots genesis`.
// Its presence is the signal that the node anchors its canonical view
// on a pinned v0 (docs/plans/20260520-chaintoml-ucan-flow-spec.md,
// Layer 2); absence means legacy static-preverified behaviour.
const GenesisFileName = "canonical.v0.toml"

// ParsePreverifiedItems parses preverified.toml bytes (a name→hash
// TOML map) into sorted items, returning an error rather than
// panicking — used by the genesis subcommand to validate an operator-
// supplied source file.
func ParsePreverifiedItems(data []byte) (PreverifiedItems, error) {
	var outMap map[string]string
	if err := toml.Unmarshal(data, &outMap); err != nil {
		return nil, err
	}
	return preverified.ItemsFromMap(outMap), nil
}

// WritePinnedGenesis records items as the pinned canonical genesis v0
// at <snapDir>/canonical.v0.toml. Used by the genesis subcommand;
// pinning is a deliberate, segregated act, not a runtime flag.
func WritePinnedGenesis(snapDir string, items PreverifiedItems) error {
	out := make(map[string]string, len(items))
	for _, it := range items {
		out[it.Name] = it.Hash
	}
	data, err := toml.Marshal(out)
	if err != nil {
		return fmt.Errorf("marshal genesis: %w", err)
	}
	path := filepath.Join(snapDir, GenesisFileName)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}

// LoadPinnedGenesis reads the pinned canonical genesis v0 from
// <snapDir>/canonical.v0.toml. present reports whether the file
// exists; when false the node has not pinned a genesis and falls back
// to legacy static-preverified behaviour.
func LoadPinnedGenesis(snapDir string) (items PreverifiedItems, present bool, err error) {
	path := filepath.Join(snapDir, GenesisFileName)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read %s: %w", path, err)
	}
	var outMap map[string]string
	if err := toml.Unmarshal(data, &outMap); err != nil {
		return nil, false, fmt.Errorf("parse %s: %w", path, err)
	}
	return preverified.ItemsFromMap(outMap), true, nil
}

// EnsurePinnedGenesis returns the pinned canonical genesis v0, pinning the
// chain's preverified set on first call. A canonical view has to be anchored
// on a v0 that no later change to the shipped preverified set can move, so a
// datadir that has never pinned one gets it here. Chains with no preverified
// set must pin explicitly with `erigon snapshots genesis --location`.
func EnsurePinnedGenesis(snapDir, chain string) (PreverifiedItems, error) {
	items, present, err := LoadPinnedGenesis(snapDir)
	if err != nil {
		return nil, err
	}
	if present {
		return items, nil
	}
	cfg, known := KnownCfg(chain)
	if !known || cfg == nil || len(cfg.Preverified.Items) == 0 {
		return nil, fmt.Errorf("no preverified set for chain %q to pin as canonical genesis v0: "+
			"pin one with `erigon snapshots genesis --location <preverified.toml>`", chain)
	}
	items = cfg.Preverified.Items
	if err := WritePinnedGenesis(snapDir, items); err != nil {
		return nil, err
	}
	return items, nil
}

const RemotePreverifiedEnvKey = "ERIGON_REMOTE_PREVERIFIED"

// FetchChainToml fetches a single chain's TOML file from the snapshot CDN.
func FetchChainToml(ctx context.Context, source SnapshotSource, branch, chain string) ([]byte, error) {
	url := ChainTomlGitHubURL(branch, chain)
	if source == R2 {
		url = ChainTomlR2URL(branch, chain)
	}
	return fetchSnapshotFile(ctx, url, source == R2)
}

// fetchSnapshotFile GETs url, with the CDN headers when cloudflare is set.
func fetchSnapshotFile(ctx context.Context, url string, cloudflare bool) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}
	if cloudflare {
		InsertCloudflareHeaders(req)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, &httpStatusError{url: url, code: resp.StatusCode, status: resp.Status}
	}
	res, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if len(res) == 0 {
		return nil, fmt.Errorf("empty response from %s", url)
	}
	return res, nil
}

// HasPreverifiedOverride reports whether SNAPS_GIT_BRANCH or ERIGON_REMOTE_PREVERIFIED replaces the published snapshot list.
func HasPreverifiedOverride() bool {
	return snapshotGitBranchEnv != "" || os.Getenv(RemotePreverifiedEnvKey) != ""
}

// LoadRemotePreverified fetches and loads snapshot hashes for a single chain.
//
// forceChainTomlURL, when non-empty, replaces the default R2/GitHub fetch with
// a single HTTP GET to that exact URL. There is no fallback — if the URL fetch
// fails the function returns the error and the registry is not modified. The
// ERIGON_REMOTE_PREVERIFIED env var (local-file override) still takes
// precedence over both forceChainTomlURL and the default path.
func LoadRemotePreverified(ctx context.Context, chainName string, forceChainTomlURL string) error {
	var hashes []byte
	switch {
	case os.Getenv(RemotePreverifiedEnvKey) != "":
		path := os.Getenv(RemotePreverifiedEnvKey)
		log.Info("Loading local preverified override file", "file", path)

		b, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("reading remote preverified override file: %w", err)
		}
		hashes = b
	case forceChainTomlURL != "":
		log.Info("Loading snapshot hashes from forced URL", "chain", chainName, "url", forceChainTomlURL)

		b, err := fetchSnapshotFile(ctx, forceChainTomlURL, false)
		if err != nil {
			return fmt.Errorf("fetching forced chain.toml URL %q: %w", forceChainTomlURL, err)
		}
		hashes = b
	default:
		log.Info("Loading remote snapshot hashes", "chain", chainName)

		branch := snapshotGitBranch()
		var err error
		hashes, err = FetchChainToml(ctx, R2, branch, chainName)
		if err == nil {
			_, err = fromToml(hashes) // a CDN error page can come back with HTTP 200
		}
		if err != nil {
			log.Root().Warn("Failed to load snapshot hashes from R2; falling back to GitHub", "chain", chainName, "err", err)

			hashes, err = FetchChainToml(ctx, Github, branch, chainName)
			if err != nil {
				return err
			}
		}
	}

	items, err := fromToml(hashes)
	if err != nil {
		return fmt.Errorf("parse snapshot hashes of %s: %w", chainName, err)
	}
	registry.Set(chainName, Preverified{Items: items}, hashes)
	return nil
}

func SetToml(networkName string, toml []byte, local bool) error {
	if _, ok := knownChains[networkName]; !ok {
		return nil
	}
	items, err := fromToml(toml)
	if err != nil {
		return fmt.Errorf("parse snapshot hashes of %s: %w", networkName, err)
	}
	registry.Set(networkName, Preverified{Local: local, Items: items}, toml)
	return nil
}

func GetToml(networkName string) []byte {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	return registry.raw[networkName]
}

// Converts webseed value to URL. Mostly this is just stripping v1: for now, as nothing else is in
// active use.
func WebseedToUrl(s string) (_ string, err error) {
	after, ok := strings.CutPrefix(s, "v1:")
	if !ok {
		err = fmt.Errorf("unhandled webseed %q", s)
		return
	}
	return after, nil
}

// TrustPosture selects how a node trusts snapshot publishers while chains
// ship no root of their own.
type TrustPosture string

const (
	// TrustPostureAuto runs a chain in transition until its embedded root ships.
	TrustPostureAuto TrustPosture = "auto"
	// TrustPostureStrict always demands a root, as every chain will once roots ship.
	TrustPostureStrict TrustPosture = "strict"
)

// ParseTrustPosture reads --snapshot.trust; empty is strict.
func ParseTrustPosture(s string) (TrustPosture, error) {
	switch p := TrustPosture(strings.ToLower(strings.TrimSpace(s))); p {
	case "", TrustPostureStrict:
		return TrustPostureStrict, nil
	case TrustPostureAuto:
		return p, nil
	default:
		return "", fmt.Errorf("unknown snapshot trust posture %q: want %q or %q", s, TrustPostureAuto, TrustPostureStrict)
	}
}

// InTransition reports whether chain runs in the transition posture: a release
// ships its preverified set, which stands in for the root no release ships yet.
func InTransition(chain string, posture TrustPosture) bool {
	root, shipped := EmbeddedTrustRoots[chain]
	return posture == TrustPostureAuto && shipped && strings.TrimSpace(root) == ""
}

// WithholdPublicTrackers reads --torrent.trackers.public. A public tracker
// holds no grant and learns every info-hash we hold, so auto trusts one only
// in transition, where the swarm is the public one.
func WithholdPublicTrackers(mode, chain string, posture TrustPosture, swarmAuth bool) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "auto":
		return swarmAuth || !InTransition(chain, posture), nil
	case "trust":
		if swarmAuth {
			return true, fmt.Errorf("--torrent.trackers.public=trust contradicts --snapshot.swarm-auth: a closed swarm tells no outside tracker what it holds")
		}
		return false, nil
	case "off":
		return true, nil
	default:
		return true, fmt.Errorf("unknown --torrent.trackers.public %q: want auto, trust or off", mode)
	}
}

// PinnedGenesisFor is EnsurePinnedGenesis, except that in transition the pin
// follows the preverified set the running release ships: that set is the root
// the chain does not have yet.
func PinnedGenesisFor(snapDir, chain string, posture TrustPosture) (PreverifiedItems, error) {
	if !InTransition(chain, posture) {
		return EnsurePinnedGenesis(snapDir, chain)
	}
	cfg, known := KnownCfg(chain)
	if !known || cfg == nil || len(cfg.Preverified.Items) == 0 {
		return EnsurePinnedGenesis(snapDir, chain)
	}
	shipped := cfg.Preverified.Items
	pinned, present, err := LoadPinnedGenesis(snapDir)
	if err != nil {
		return nil, err
	}
	if present && sameItems(pinned, shipped) {
		return pinned, nil
	}
	if err := WritePinnedGenesis(snapDir, shipped); err != nil {
		return nil, err
	}
	return shipped, nil
}

func sameItems(a, b PreverifiedItems) bool {
	if len(a) != len(b) {
		return false
	}
	byName := make(map[string]string, len(a))
	for _, it := range a {
		byName[it.Name] = it.Hash
	}
	for _, it := range b {
		if h, ok := byName[it.Name]; !ok || h != it.Hash {
			return false
		}
	}
	return true
}
