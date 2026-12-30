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
}

// Seedable - can seed it over Bittorrent network to other nodes
func (c Cfg) Seedable(info snaptype.FileInfo) bool {
	mergeLimit := c.MergeLimit(info.Type.Enum(), info.From)
	return info.To-info.From == mergeLimit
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
		case t >= snaptype.MinCaplinStateEnum:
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
	switch MergeLimitFromCfg(cfg, snapType, fromBlock) {
	case snaptype.Erigon2OldMergeLimit:
		return oldMergeSteps
	case snaptype.CaplinStateMergeLimit:
		return caplinStateMergeSteps
	}

	return snaptype.MergeSteps
}

// KnownCfg return list of preverified hashes for given network, but apply whiteList filter if it's not empty
func KnownCfg(networkName string) (*Cfg, bool) {
	return registry.Get(networkName)
}

// HasPublishedSnapshots reports whether the chain has a published snapshot source.
func HasPublishedSnapshots(networkName string) bool {
	_, ok := knownChains[networkName]
	return ok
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

// Webseeds returns the webseeds of the snapshot branch the manifest comes from.
func Webseeds(ctx context.Context, chain string) ([]string, bool) {
	embedded, ok := EmbeddedWebseeds[chain]
	branch := snapshotGitBranch()
	if branch == ver.DefaultSnapshotGitBranch { // the embedded list is the default branch's
		return embedded, ok
	}
	ctx, cancel := context.WithTimeout(ctx, webseedsFetchTimeout)
	defer cancel()
	b, err := fetchWebseeds(ctx, branch, chain)
	var named map[string]string
	if err == nil {
		err = toml.Unmarshal(b, &named)
	}
	if err == nil && len(named) == 0 {
		err = errors.New("the file lists no webseeds")
	}
	if err == nil {
		err = validWebseeds(named)
	}
	if err == nil {
		return slices.Sorted(maps.Values(named)), true
	}
	log.Warn("[snapshots] cannot use the webseed list of the snapshot branch", "branch", branch, "chain", chain, "err", err, "embedded", embedded)
	return embedded, ok
}

var fetchWebseeds = func(ctx context.Context, branch, chain string) ([]byte, error) {
	return fetchSnapshotFile(ctx, WebseedTomlGitHubURL(branch, chain), false)
}

// webseedsFetchTimeout bounds the fetch: it runs on every startup, even when preverified.toml makes the manifest fetch unnecessary.
const webseedsFetchTimeout = 10 * time.Second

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
		return nil, fmt.Errorf("failed to fetch %q: status code %d %s", url, resp.StatusCode, resp.Status)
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
	if len(registry.data[networkName].Items) == 0 {
		return nil
	}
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
