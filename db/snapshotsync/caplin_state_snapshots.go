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

package snapshotsync

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/bits"
	"path"
	"path/filepath"
	"runtime/debug"
	"slices"
	"sort"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/node/ethconfig"
)

func BeaconSimpleIdx(ctx context.Context, sn snaptype.FileInfo, salt uint32, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) (err error) {
	num := make([]byte, binary.MaxVarintLen64)
	cfg := recsplit.RecSplitArgs{
		Enums:      true,
		BucketSize: recsplit.DefaultBucketSize,
		LeafSize:   recsplit.DefaultLeafSize,
		TmpDir:     tmpDir,
		Salt:       &salt,
		BaseDataID: sn.From,
	}
	if err := snaptype.BuildIndex(ctx, sn, version.Versions{
		Current:      sn.Version,
		MinSupported: sn.Version,
	}, cfg, log.LvlDebug, p, func(idx *recsplit.RecSplit, i, offset uint64, word []byte) error {
		if i%20_000 == 0 {
			logger.Log(lvl, "Generating idx for "+sn.Type.Name(), "progress", i)
		}
		p.Processed.Add(1)
		n := binary.PutUvarint(num, i)
		if err := idx.AddKey(num[:n], offset); err != nil {
			return err
		}
		return nil
	}, logger); err != nil {
		return fmt.Errorf("idx: %w", err)
	}

	return nil
}

func getKvGetterForStateTable(db kv.RoDB, tableName string) KeyValueGetter {
	return func(slot uint64) ([]byte, []byte, error) {
		return stateTableRow(context.Background(), db, tableName, slot)
	}
}

func stateTableRow(ctx context.Context, db kv.RoDB, table string, slot uint64) ([]byte, []byte, error) {
	key := base_encoding.Encode64ToBytes4(slot)
	var value []byte
	if err := db.View(ctx, func(tx kv.Tx) error {
		v, err := tx.GetOne(table, key)
		value = bytes.Clone(v)
		return err
	}); err != nil {
		return nil, nil, err
	}
	return key, value, nil
}

// PQRegistrationsRowRequired reports whether the PQRegistrations table must have a row at the slot: the Heze fork slot
// and every dump slot from it, each as a full row. The fork row is the baseline for reads between the fork and the next dump slot.
func PQRegistrationsRowRequired(cfg *clparams.BeaconChainConfig, slot uint64) bool {
	hezeForkSlot := forkSlot(cfg, cfg.HezeForkEpoch)
	return slot == hezeForkSlot || slot%clparams.SlotsPerDump == 0 && slot >= hezeForkSlot
}

func forkSlot(cfg *clparams.BeaconChainConfig, forkEpoch uint64) uint64 {
	if hi, lo := bits.Mul64(forkEpoch, cfg.SlotsPerEpoch); hi == 0 {
		return lo
	}
	return math.MaxUint64
}

func requireEpochRows(cfg *clparams.BeaconChainConfig, table string, firstSlot uint64, wordLen int, getter KeyValueGetter) KeyValueGetter {
	return func(slot uint64) ([]byte, []byte, error) {
		key, value, err := getter(slot)
		if err != nil {
			return nil, nil, err
		}
		if cfg != nil && slot%cfg.SlotsPerEpoch == 0 && slot >= firstSlot && len(value) == 0 {
			return nil, nil, fmt.Errorf("%w: %s slot %d", errIncompleteStateRange, table, slot)
		}
		if wordLen != 0 && len(value) != 0 && len(value) != wordLen {
			return nil, nil, fmt.Errorf("%s slot %d: expected %d bytes, got %d", table, slot, wordLen, len(value))
		}
		return key, value, nil
	}
}

// CheckPQRegistrationsRow verifies that the row is a readable full row if PQRegistrationsRowRequired needs one at the slot,
// and a readable or empty row otherwise. A nil cfg disables the check.
func CheckPQRegistrationsRow(cfg *clparams.BeaconChainConfig, slot uint64, row []byte) error {
	if cfg == nil {
		return nil
	}
	if PQRegistrationsRowRequired(cfg, slot) {
		if err := base_encoding.CheckFullPQRegistrationsRow(row, cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit); err != nil {
			return fmt.Errorf("missing readable full row at slot %d: %w", slot, err)
		}
		return nil
	}
	if err := base_encoding.CheckPQRegistrationsRow(row, cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit); err != nil {
		return fmt.Errorf("unreadable row at slot %d: %w", slot, err)
	}
	return nil
}

func requirePQRegistrationsRows(cfg *clparams.BeaconChainConfig, getter KeyValueGetter) KeyValueGetter {
	return func(slot uint64) ([]byte, []byte, error) {
		key, value, err := getter(slot)
		if err != nil {
			return nil, nil, err
		}
		if err := checkStoredPQRegistrationsRow(cfg, slot, value); err != nil {
			return nil, nil, err
		}
		return key, value, nil
	}
}

func checkStoredPQRegistrationsRow(cfg *clparams.BeaconChainConfig, slot uint64, row []byte) error {
	if len(row) == 0 && cfg != nil && PQRegistrationsRowRequired(cfg, slot) {
		return fmt.Errorf("%w: %w: %s slot %d", errIncompleteStateRange, errMissingPQRegistrationsRow, kv.PQRegistrations, slot)
	}
	if err := CheckPQRegistrationsRow(cfg, slot, row); err != nil {
		return fmt.Errorf("%w: %s: %w", errIncompleteStateRange, kv.PQRegistrations, err)
	}
	return nil
}

func checkedStateGetter(cfg *clparams.BeaconChainConfig, table string, getter KeyValueGetter) KeyValueGetter {
	switch table {
	case kv.PQRegistrations:
		return requirePQRegistrationsRows(cfg, getter)
	case kv.PtcWindowEpochTable:
		if cfg != nil {
			return requireEpochRows(cfg, table, forkSlot(cfg, cfg.GloasForkEpoch), 0, getter)
		}
	case kv.RandaoMixes:
		var first uint64
		if cfg != nil {
			first = cfg.RoundSlotToEpoch(cfg.GenesisSlot)
		}
		return requireEpochRows(cfg, table, first, length.Hash, getter)
	}
	return getter
}

func MakeCaplinStateSnapshotsTypes(db kv.RoDB, cfg *clparams.BeaconChainConfig) SnapshotTypes {
	var gloasForkSlot, hezeForkSlot uint64
	if cfg != nil {
		gloasForkSlot = forkSlot(cfg, cfg.GloasForkEpoch)
		hezeForkSlot = forkSlot(cfg, cfg.HezeForkEpoch)
	}
	types := SnapshotTypes{
		db: db,
		KeyValueGetters: map[string]KeyValueGetter{
			kv.ValidatorEffectiveBalance:     getKvGetterForStateTable(db, kv.ValidatorEffectiveBalance),
			kv.ValidatorSlashings:            getKvGetterForStateTable(db, kv.ValidatorSlashings),
			kv.ValidatorBalance:              getKvGetterForStateTable(db, kv.ValidatorBalance),
			kv.StateEvents:                   getKvGetterForStateTable(db, kv.StateEvents),
			kv.ActiveValidatorIndicies:       getKvGetterForStateTable(db, kv.ActiveValidatorIndicies),
			kv.StateRoot:                     getKvGetterForStateTable(db, kv.StateRoot),
			kv.BlockRoot:                     getKvGetterForStateTable(db, kv.BlockRoot),
			kv.SlotData:                      getKvGetterForStateTable(db, kv.SlotData),
			kv.EpochData:                     getKvGetterForStateTable(db, kv.EpochData),
			kv.InactivityScores:              getKvGetterForStateTable(db, kv.InactivityScores),
			kv.NextSyncCommittee:             getKvGetterForStateTable(db, kv.NextSyncCommittee),
			kv.CurrentSyncCommittee:          getKvGetterForStateTable(db, kv.CurrentSyncCommittee),
			kv.Eth1DataVotes:                 getKvGetterForStateTable(db, kv.Eth1DataVotes),
			kv.IntraRandaoMixes:              getKvGetterForStateTable(db, kv.IntraRandaoMixes),
			kv.RandaoMixes:                   getKvGetterForStateTable(db, kv.RandaoMixes),
			kv.BalancesDump:                  getKvGetterForStateTable(db, kv.BalancesDump),
			kv.EffectiveBalancesDump:         getKvGetterForStateTable(db, kv.EffectiveBalancesDump),
			kv.PendingConsolidations:         getKvGetterForStateTable(db, kv.PendingConsolidations),
			kv.PendingPartialWithdrawals:     getKvGetterForStateTable(db, kv.PendingPartialWithdrawals),
			kv.PendingDeposits:               getKvGetterForStateTable(db, kv.PendingDeposits),
			kv.PendingConsolidationsDump:     getKvGetterForStateTable(db, kv.PendingConsolidationsDump),
			kv.PendingPartialWithdrawalsDump: getKvGetterForStateTable(db, kv.PendingPartialWithdrawalsDump),
			kv.PendingDepositsDump:           getKvGetterForStateTable(db, kv.PendingDepositsDump),
			// GLOAS (EIP-7732)
			kv.Builders:                          getKvGetterForStateTable(db, kv.Builders),
			kv.BuildersDump:                      getKvGetterForStateTable(db, kv.BuildersDump),
			kv.BuilderPendingWithdrawals:         getKvGetterForStateTable(db, kv.BuilderPendingWithdrawals),
			kv.BuilderPendingWithdrawalsDump:     getKvGetterForStateTable(db, kv.BuilderPendingWithdrawalsDump),
			kv.PayloadExpectedWithdrawals:        getKvGetterForStateTable(db, kv.PayloadExpectedWithdrawals),
			kv.PayloadExpectedWithdrawalsDump:    getKvGetterForStateTable(db, kv.PayloadExpectedWithdrawalsDump),
			kv.ExecutionPayloadAvailabilityTable: getKvGetterForStateTable(db, kv.ExecutionPayloadAvailabilityTable),
			kv.BuilderPendingPaymentsTable:       getKvGetterForStateTable(db, kv.BuilderPendingPaymentsTable),
			kv.LatestExecutionPayloadBidTable:    getKvGetterForStateTable(db, kv.LatestExecutionPayloadBidTable),
			kv.PtcWindowEpochTable:               getKvGetterForStateTable(db, kv.PtcWindowEpochTable),
			kv.PQRegistrations:                   getKvGetterForStateTable(db, kv.PQRegistrations),
		},
		Compression:   map[string]bool{},
		GloasForkSlot: gloasForkSlot,
		HezeForkSlot:  hezeForkSlot,
		Config:        cfg,
	}
	for table, getter := range types.KeyValueGetters {
		types.KeyValueGetters[table] = checkedStateGetter(cfg, table, getter)
	}
	return types
}

// value: chunked(ssz(SignedBeaconBlocks))
// slot       -> beacon_slot_segment_offset

type CaplinStateSnapshots struct {
	*BaseRoSnapshots

	snapshotTypes SnapshotTypes
	tmpdir        string
	typeEnums     map[string]snaptype.Enum
	mergeCursor   int
	mergeResume   [snaptype.MaxCaplinEnum]uint64
	indexFailed   map[string]time.Time
}

type KeyValueGetter func(numId uint64) ([]byte, []byte, error)

type SnapshotTypes struct {
	db              kv.RoDB
	KeyValueGetters map[string]KeyValueGetter
	Compression     map[string]bool
	GloasForkSlot   uint64
	HezeForkSlot    uint64
	// Config enables the PQRegistrations replay and the ValidatorEffectiveBalance row check when a range is dumped. Nil disables both.
	Config *clparams.BeaconChainConfig
}

// NewCaplinStateSnapshots - opens all snapshots. But to simplify everything:
//   - it opens snapshots only on App start and immutable after
//   - all snapshots of given blocks range must exist - to make this blocks range available
//   - gaps are not allowed
//   - segment have [from:to) semantic
func NewCaplinStateSnapshots(cfg ethconfig.BlocksFreezing, dirs datadir.Dirs, snapshotTypes SnapshotTypes, logger log.Logger) *CaplinStateSnapshots {
	if cfg.ChainName == "" {
		log.Debug("[dbg] NewCaplinSnapshots created with empty ChainName", "stack", dbg.Stack())
	}

	types := make([]snaptype.Type, 0, len(snapshotTypes.KeyValueGetters))
	typeEnums := make(map[string]snaptype.Enum, len(snapshotTypes.KeyValueGetters))
	for name := range snapshotTypes.KeyValueGetters {
		enum, ok := snaptype.ParseEnum(name)
		if !ok || !snaptype.IsCaplinState(enum) {
			panic(fmt.Sprintf("caplin state snapshot type %q is not registered", name))
		}
		typ := enum.Type()
		if typ == nil {
			panic(fmt.Sprintf("caplin state snapshot type %q has no registered type", name))
		}
		types = append(types, typ)
		typeEnums[name] = enum
	}
	if len(types) == 0 {
		panic("caplin state snapshot KeyValueGetters is empty")
	}
	slices.SortFunc(types, func(a, b snaptype.Type) int { return cmp.Compare(a.Enum(), b.Enum()) })

	sn := &CaplinStateSnapshots{
		BaseRoSnapshots: NewBaseRoSnapshots(cfg, dirs.SnapCaplin, types, types[0], false, logger),
		snapshotTypes:   snapshotTypes,
		tmpdir:          dirs.Tmp,
		typeEnums:       typeEnums,
	}
	sn.keepUnindexedlyCovered = true
	for _, typ := range types {
		sn.SetIndexBuilder(typ, snaptype.IndexBuilderFunc(simpleIdx))
	}
	return sn
}

func (s *CaplinStateSnapshots) GloasForkSlot() uint64 {
	return s.snapshotTypes.GloasForkSlot
}

func (s *CaplinStateSnapshots) HezeForkSlot() uint64 {
	return s.snapshotTypes.HezeForkSlot
}

// SegFileNames walks dirty rather than visible segments: its caller announces freshly
// dumped files to the seeder, and the visible set is truncated at the first gap, which a
// partially-filled dump legitimately produces. Visible-backed, everything after a hole is
// created and then never seeded.
func (s *CaplinStateSnapshots) SegFileNames(from, to uint64) []string {
	var res []string

	for _, typ := range s.Types() {
		s.WalkDirtySegments(typ.Enum(), func(seg *DirtySegment) bool {
			if seg.from >= to || seg.to <= from || !seg.IsIndexed() {
				return true
			}
			if name := seg.FileName(); name != "" {
				res = append(res, filepath.Join(s.Dir(), name))
			}
			return true
		})
	}
	return res
}

func (s *CaplinStateSnapshots) BlocksAvailable() uint64 {
	return min(s.SegmentsMax(), s.IndicesMax())
}

// Close and RemoveOverlaps re-declare the nil guard rather than inheriting it: the base is
// embedded by pointer, so reaching it to run a promoted method dereferences a nil receiver
// before the base's own check. `seg retire` holds a nil on any chain without a beacon config.
func (s *CaplinStateSnapshots) Close() {
	if s == nil {
		return
	}
	s.BaseRoSnapshots.Close()
}

// RemoveOverlaps re-keys the base's dir-relative names to what the downloader registered.
func (s *CaplinStateSnapshots) RemoveOverlaps(onDelete func(l []string) error) error {
	if s == nil {
		return nil
	}
	if onDelete != nil {
		notify := onDelete
		onDelete = func(l []string) error { return notify(downloaderKeys(l)) }
	}
	return s.BaseRoSnapshots.RemoveOverlaps(onDelete)
}

func downloaderKeys(names []string) []string {
	keys := make([]string, len(names))
	for i, name := range names {
		keys[i] = name
		if !filepath.IsAbs(name) {
			keys[i] = path.Join(datadir.SnapCaplinDir, filepath.ToSlash(name))
		}
	}
	return keys
}

func (s *CaplinStateSnapshots) IndicesMax() uint64 {
	if s == nil {
		return 0
	}
	// One generation for every type: VisibleSegmentsMaxTo loads per call, so a publish
	// landing mid-loop mixes two and can report a floor no single generation supports.
	vis := s.visible.Load()
	minTo := uint64(math.MaxUint64)
	for _, typ := range s.Types() {
		segs := vis.segments[typ.Enum()]
		var to uint64
		if len(segs) != 0 {
			to = segs[len(segs)-1].to
		}
		switch typ.Enum() {
		case snaptype.PtcWindowEpoch.Enum():
			to = max(to, s.snapshotTypes.GloasForkSlot)
		case snaptype.PQRegistrations.Enum():
			to = max(to, s.snapshotTypes.HezeForkSlot)
		}
		if to == 0 {
			return 0
		}
		minTo = min(minTo, to)
	}
	if minTo == math.MaxUint64 {
		return 0
	}
	return minTo - 1
}

func (s *CaplinStateSnapshots) LogStat(str string) {
	s.logger.Info(fmt.Sprintf("[snapshots:%s] Stat", str),
		"blocks", common.PrettyExact(s.SegmentsMax()+1), "indices", common.PrettyExact(s.IndicesMax()+1))
}

func (s *CaplinStateSnapshots) TypeNames() []string {
	names := make([]string, 0, len(s.snapshotTypes.KeyValueGetters))
	for name := range s.snapshotTypes.KeyValueGetters {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (s *CaplinStateSnapshots) visibleRangesForType(name string) []Range {
	enum, ok := s.typeEnums[name]
	if !ok {
		return nil
	}
	segs := s.visible.Load().segments[enum]
	ranges := make([]Range, 0, len(segs))
	for _, seg := range segs {
		ranges = append(ranges, seg.Range)
	}
	return ranges
}

func (s *CaplinStateSnapshots) coveredRangesForType(name string) []Range {
	enum, ok := s.typeEnums[name]
	if !ok {
		return nil
	}

	var ranges []Range
	// WalkDirtySegments holds dirtyLock.RLock during the callback; copy metadata
	// only and do not open, close, or republish files here.
	s.WalkDirtySegments(enum, func(segment *DirtySegment) bool {
		if segment.IsIndexed() || !hasWrongWordCount(segment) {
			ranges = append(ranges, segment.Range)
		}
		return true
	})
	return ranges
}

func hasWrongWordCount(segment *DirtySegment) bool {
	return uint64(segment.Count()) != segment.to-segment.from
}

// ContiguousCoverageEnd returns the end of the unbroken visible-segment run that
// starts at slot 0 for the given type, or 0 when coverage is not rooted at genesis.
func (s *CaplinStateSnapshots) ContiguousCoverageEnd(typeName string) uint64 {
	ranges := s.visibleRangesForType(typeName)
	slices.SortFunc(ranges, func(a, b Range) int { return cmp.Compare(a.from, b.from) })
	var end uint64
	for _, r := range ranges {
		if r.from > end {
			break
		}
		if r.to > end {
			end = r.to
		}
	}
	return end
}

type CaplinStateView struct {
	s      *CaplinStateSnapshots
	view   *View
	closed bool
}

func (s *CaplinStateSnapshots) View() *CaplinStateView {
	if s == nil {
		return nil
	}
	return &CaplinStateView{s: s, view: s.BaseRoSnapshots.View()}
}

func (v *CaplinStateView) Close() {
	if v == nil {
		return
	}
	if v.closed {
		return
	}
	v.view.Close()
	v.view = nil
	v.s = nil
	v.closed = true
}

func (v *CaplinStateView) VisibleSegments(tbl string) VisibleSegments {
	// if v.s == nil || v.s.visible[tbl] == nil {
	// 	return nil
	// }
	// return v.s.visible[tbl]
	if v.s == nil || v.view == nil {
		return nil
	}
	if enum, ok := v.s.typeEnums[tbl]; ok {
		return v.view.Segments(enum.Type())
	}
	return nil
}

func (v *CaplinStateView) VisibleSegment(slot uint64, tbl string) (*VisibleSegment, bool) {
	for _, seg := range v.VisibleSegments(tbl) {
		if !(slot >= seg.from && slot < seg.to) {
			continue
		}
		return seg, true
	}
	return nil, false
}

func CaplinStateWordRule(table string, syncCommitteeSize uint64) (fixedLength int, dense bool) {
	switch table {
	case kv.BlockRoot, kv.StateRoot:
		return length.Hash, true
	case kv.IntraRandaoMixes, kv.RandaoMixes:
		return length.Hash, false
	case kv.Eth1DataVotes:
		return 8 + 2*length.Hash, false
	case kv.NextSyncCommittee, kv.CurrentSyncCommittee:
		if syncCommitteeSize == 0 {
			return 0, false
		}
		return int((syncCommitteeSize + 1) * 48), false
	default:
		return 0, false
	}
}

// errIncompleteStateRange signals that a state table has a missing or unreadable
// row in the range being dumped: a missing required row (every block/state root, and
// required slots of sparse tables) or a malformed PQ registrations row. The range must
// not be frozen yet.
var errIncompleteStateRange = errors.New("state range not fully reconstructed")

var (
	errDropStateFile     = errors.New("cannot drop state file")
	errStateRangeRefused = errors.New("cannot write state range")
)

// errMissingPQRegistrationsRow marks an empty row at a slot that requires a full row.
var errMissingPQRegistrationsRow = errors.New("missing full row")

func dumpCaplinState(ctx context.Context, snapName string, kvGetter KeyValueGetter, fromSlot, toSlot uint64, salt uint32, dirs datadir.Dirs, workers int, lvl log.Lvl, logger log.Logger, compress bool, beforeWrite func(snaptype.FileInfo) (bool, error)) error {
	tmpDir, snapDir := dirs.Tmp, dirs.SnapCaplin

	segName, err := caplinStateFileName(snapName, fromSlot, toSlot)
	if err != nil {
		return err
	}
	f, _, ok := snaptype.ParseFileName(snapDir, segName)
	if !ok || f.Type == nil {
		return fmt.Errorf("invalid caplin state snapshot filename %q", segName)
	}
	if f.From != fromSlot || f.To != toSlot {
		return fmt.Errorf("%w: caplin state snapshot filename %q does not match the range %d-%d", errStateRangeRefused, segName, fromSlot, toSlot)
	}

	compressCfg := seg.DefaultCfg
	compressCfg.Workers = workers
	sn, err := seg.NewCompressor(ctx, "Snapshots "+snapName, f.Path, tmpDir, compressCfg, lvl, logger)
	if err != nil {
		return err
	}
	defer sn.Close()

	wordLength, dense := CaplinStateWordRule(snapName, 0)

	// Generate .seg file, which is just the list of beacon blocks.
	for i := fromSlot; i < toSlot; i++ {
		// read root.
		_, dump, err := kvGetter(i)
		if err != nil {
			return err
		}
		if dense && len(dump) != wordLength {
			// An empty entry is a not-yet-reconstructed slot (retry later); a
			// non-empty entry of the wrong length is corruption (surface it).
			if len(dump) != 0 {
				return fmt.Errorf("%s slot %d: corrupt root, %d bytes (want %d)", snapName, i, len(dump), length.Hash)
			}
			return fmt.Errorf("%w: %s slot %d", errIncompleteStateRange, snapName, i)
		}
		if i%20_000 == 0 {
			logger.Log(lvl, "Dumping "+snapName, "progress", i)
		}
		if compress {
			if err := sn.AddWord(dump); err != nil {
				return err
			}
		} else {
			if err := sn.AddUncompressedWord(dump); err != nil {
				return err
			}
		}
	}
	if beforeWrite != nil {
		if write, err := beforeWrite(f); err != nil || !write {
			return err
		}
	}
	if err := sn.Compress(); err != nil {
		return err
	}
	// Generate .idx file, which is the slot => offset mapping.
	p := &background.Progress{}

	return simpleIdx(ctx, f, salt, nil, tmpDir, p, lvl, logger)
}

func simpleIdx(ctx context.Context, sn snaptype.FileInfo, salt uint32, _ *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) (err error) {
	num := make([]byte, binary.MaxVarintLen64)
	cfg := recsplit.RecSplitArgs{
		Enums:      true,
		BucketSize: recsplit.DefaultBucketSize,
		LeafSize:   recsplit.DefaultLeafSize,
		TmpDir:     tmpDir,
		Salt:       &salt,
		BaseDataID: sn.From,
	}
	if err := snaptype.BuildOffsetIndex(ctx, sn, cfg, log.LvlDebug, p, func(idx *recsplit.RecSplit, i, offset uint64) error {
		if i%20_000 == 0 {
			logger.Log(lvl, "Generating idx for "+sn.Name(), "progress", i)
		}
		p.Processed.Add(1)
		n := binary.PutUvarint(num, i)
		if err := idx.AddKey(num[:n], offset); err != nil {
			return err
		}
		return nil
	}, logger); err != nil {
		return fmt.Errorf("idx: %w", err)
	}

	return nil
}

func caplinStateFileName(snapName string, fromSlot, toSlot uint64) (string, error) {
	enum, ok := snaptype.ParseEnum(snapName)
	if !ok || !snaptype.IsCaplinState(enum) {
		return "", fmt.Errorf("unknown caplin state snapshot type %q", snapName)
	}
	typ := enum.Type()
	if typ == nil {
		return "", fmt.Errorf("unknown caplin state snapshot type %q", snapName)
	}
	return typ.FileName(version.ZeroVersion, fromSlot, toSlot), nil
}

type caplinStateDumpJob struct {
	name     string
	from, to uint64
}

type stateDumpBatch struct {
	from, to uint64
	words    [128][]byte
	buf      []byte
}

func (b *stateDumpBatch) read(ctx context.Context, db kv.RoDB, table string, from, to uint64) error {
	const maxBytes = 1 << 20
	b.from = from
	b.to = min(to, from+uint64(len(b.words)))
	clear(b.words[:])
	b.buf = b.buf[:0]
	return db.View(ctx, func(tx kv.Tx) error {
		c, err := tx.Cursor(table)
		if err != nil {
			return err
		}
		defer c.Close()
		last := base_encoding.Encode64ToBytes4(b.to - 1)
		for k, v, err := c.Seek(base_encoding.Encode64ToBytes4(from)); ; k, v, err = c.Next() {
			if err != nil {
				return err
			}
			if k == nil || bytes.Compare(k, last) > 0 {
				return nil
			}
			if len(k) != 4 {
				continue
			}
			slot := base_encoding.Decode64FromBytes4(k)
			if slot > from && len(v) > maxBytes-len(b.buf) {
				b.to = slot
				return nil
			}
			start := len(b.buf)
			b.buf = append(b.buf, v...)
			b.words[slot-from] = b.buf[start:len(b.buf):len(b.buf)]
		}
	})
}

func (types SnapshotTypes) dumpGetter(ctx context.Context, table string, from, to uint64) KeyValueGetter {
	getter := types.KeyValueGetters[table]
	if getter == nil || types.db == nil {
		return getter
	}
	to = min(to, math.MaxUint32+1)
	batch := stateDumpBatch{from: from}
	return checkedStateGetter(types.Config, table, func(slot uint64) ([]byte, []byte, error) {
		if slot < batch.from || slot >= to {
			return stateTableRow(ctx, types.db, table, slot)
		}
		if slot >= batch.to {
			if err := batch.read(ctx, types.db, table, slot, to); err != nil {
				return nil, nil, err
			}
		}
		return nil, batch.words[slot-batch.from], nil
	})
}

// missingRanges returns the sub-ranges of [0, toSlot) not covered by `covered`
// (the type's existing segment ranges, sorted by `from`).
func missingRanges(covered []Range, toSlot uint64) []Range {
	var missing []Range
	var cur uint64
	for _, r := range covered {
		if r.from > cur {
			gapEnd := min(r.from, toSlot)
			missing = append(missing, Range{from: cur, to: gapEnd})
		}
		cur = max(cur, r.to)
		if cur >= toSlot {
			return missing
		}
	}
	if cur < toSlot {
		missing = append(missing, Range{from: cur, to: toSlot})
	}
	return missing
}

func planStateDump(coverage map[string][]Range, toSlot, blocksPerFile uint64) []caplinStateDumpJob {
	toSlot = (toSlot / blocksPerFile) * blocksPerFile

	names := make([]string, 0, len(coverage))
	for name := range coverage {
		names = append(names, name)
	}
	sort.Strings(names)

	jobs := make([]caplinStateDumpJob, 0)
	for _, name := range names {
		for _, gap := range missingRanges(coverage[name], toSlot) {
			for from := gap.from; from < gap.to; {
				end := min(from-from%blocksPerFile+blocksPerFile, gap.to)
				jobs = append(jobs, caplinStateDumpJob{name: name, from: from, to: end})
				from = end
			}
		}
	}
	return jobs
}

const failedIndexRetryInterval = time.Hour

func (s *CaplinStateSnapshots) indexSegmentsForDump(ctx context.Context, lvl log.Lvl, logger log.Logger) error {
	var unindexed []*DirtySegment
	failed := s.indexFailed
	s.indexFailed = map[string]time.Time{}
	for _, typ := range s.Types() {
		s.WalkDirtySegments(typ.Enum(), func(segment *DirtySegment) bool {
			switch {
			case segment.IsIndexed():
			case hasWrongWordCount(segment):
				logger.Warn("[Caplin] state segment has a wrong word count, not indexing it", "file", segment.FileName(), "words", segment.Count(), "want", segment.to-segment.from)
			case time.Since(failed[segment.FileName()]) < failedIndexRetryInterval:
				s.indexFailed[segment.FileName()] = failed[segment.FileName()]
			default:
				unindexed = append(unindexed, segment)
			}
			return true
		})
	}

	for _, segment := range unindexed {
		info, _, ok := snaptype.ParseFileName(s.Dir(), segment.FileName())
		if !ok {
			continue
		}
		err := segment.Type().BuildIndexes(ctx, info, s.IndexBuilder(segment.Type()), nil, s.tmpdir, &background.Progress{}, lvl, logger)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			s.indexFailed[segment.FileName()] = time.Now()
			logger.Warn("[Caplin] state index build failed, keeping the file and dumping the other ranges", "file", segment.FileName(), "err", err)
		}
	}
	if len(unindexed) > 0 {
		s.OptimisticalyOpenFolder()
	}
	return nil
}

// DumpCaplinState must not run concurrently with RemoveOverlaps, which sweeps its own .tmp files in
// the output directory. Both run on loopStates; parallelising the dump breaks that.
func (s *CaplinStateSnapshots) DumpCaplinState(ctx context.Context, toSlot, blocksPerFile uint64, salt uint32, dirs datadir.Dirs, workers int, lvl log.Lvl, logger log.Logger) error {
	return s.DumpCaplinStateWithDelete(ctx, toSlot, blocksPerFile, salt, dirs, workers, lvl, logger, nil)
}

func (s *CaplinStateSnapshots) DumpCaplinStateWithDelete(ctx context.Context, toSlot, blocksPerFile uint64, salt uint32, dirs datadir.Dirs, workers int, lvl log.Lvl, logger log.Logger, onDelete func(context.Context, []string) error) error {
	if err := s.indexSegmentsForDump(ctx, lvl, logger); err != nil {
		return err
	}
	coverage := make(map[string][]Range, len(s.snapshotTypes.KeyValueGetters))
	for name := range s.snapshotTypes.KeyValueGetters {
		coverage[name] = s.coveredRangesForType(name)
	}

	jobs := planStateDump(coverage, toSlot, blocksPerFile)
	for i := 0; i < len(jobs); i++ {
		job := jobs[i]
		logger.Log(lvl, "Dumping "+job.name, "from", job.from, "to", job.to)
		err := s.dumpCaplinStateJob(ctx, job, salt, dirs, workers, lvl, logger, onDelete)
		if err != nil {
			if errors.Is(err, errStateRangeRefused) && ctx.Err() == nil {
				logger.Warn("[Caplin] skipping remaining state dump ranges", "type", job.name, "from", job.from, "to", job.to, "err", err)
				for i+1 < len(jobs) && jobs[i+1].name == job.name {
					i++
				}
				continue
			}
			if errors.Is(err, errDropStateFile) && ctx.Err() == nil {
				logger.Warn("[Caplin] skipping state dump range", "type", job.name, "from", job.from, "to", job.to, "err", err)
				continue
			}
			if errors.Is(err, errIncompleteStateRange) || errors.Is(err, ErrMissingWord) {
				if cancelErr := ctx.Err(); cancelErr != nil {
					return cancelErr
				}
				msg := "[Caplin] skipping incomplete state range, will retry after reconstruction"
				if errors.Is(err, ErrMissingWord) {
					msg = "[Caplin] skipping state range, a segment that it needs is damaged: replace the segment and its index, then restart"
				}
				logger.Warn(msg, "type", job.name, "from", job.from, "to", job.to, "err", err)
				continue
			}
			return err
		}
	}
	return nil
}

func (s *CaplinStateSnapshots) dumpCaplinStateJob(ctx context.Context, job caplinStateDumpJob, salt uint32, dirs datadir.Dirs, workers int, lvl log.Lvl, logger log.Logger, onDelete func(context.Context, []string) error) error {
	getter := s.snapshotTypes.dumpGetter(ctx, job.name, job.from, job.to)
	if job.name == kv.PQRegistrations && s.snapshotTypes.Config != nil {
		rows := s.segmentFirstPQRegistrationsRows(getter)
		replay := NewPQRegistrationsReplay(s.snapshotTypes.Config)
		if err := replay.Prime(func(slot uint64) ([]byte, error) {
			_, row, err := rows(slot)
			return row, err
		}, job.from); err != nil {
			return err
		}
		getter = replayPQRegistrationsRows(replay, getter, rows, job.to)
	}
	if job.name == kv.ValidatorEffectiveBalance {
		view := s.View()
		defer view.Close()
		slotData := s.snapshotTypes.dumpGetter(ctx, kv.SlotData, job.from, job.to)
		getter = s.requireEffectiveBalanceRows(view, getter, slotData)
	}
	beforeWrite := func(f snaptype.FileInfo) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return s.prepareStateOutput(ctx, f, onDelete)
	}
	return dumpCaplinState(ctx, job.name, getter, job.from, job.to, salt, dirs, workers, lvl, logger, s.snapshotTypes.Compression[job.name], beforeWrite)
}

func (s *CaplinStateSnapshots) prepareStateOutput(ctx context.Context, f snaptype.FileInfo, onDelete func(context.Context, []string) error) (bool, error) {
	s.dirtyLock.RLock()
	sn, exists := FindOpenSegment(s.dirty[f.Type.Enum()], f.Name())
	keep := exists && (sn.IsIndexed() || !hasWrongWordCount(sn))
	s.dirtyLock.RUnlock()
	if keep {
		return false, nil
	}
	if onDelete != nil {
		if err := onDelete(ctx, downloaderKeys([]string{f.Name()})); err != nil {
			return false, fmt.Errorf("%w %s: %w", errDropStateFile, f.Name(), err)
		}
	}
	if err := dir.RemoveFile(f.Path + ".torrent"); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return false, fmt.Errorf("%w: %w", errStateRangeRefused, err)
	}
	if exists {
		s.dirtyLock.Lock()
		s.dirty[f.Type.Enum()].Delete(sn)
		sn.close()
		s.dirtyLock.Unlock()
	}
	return true, nil
}

func (s *CaplinStateSnapshots) MergeCaplinState(ctx context.Context, onMerge func([]string) error, onDelete func(context.Context, []string) error) error {
	var deleteInputs func(context.Context, []string) error
	if onDelete != nil {
		deleteInputs = func(ctx context.Context, l []string) error { return onDelete(ctx, downloaderKeys(l)) }
	}
	merger := NewMerger(s.tmpdir, 1, log.LvlDebug, nil, &chain.Config{}, s.logger)
	merger.keepCovered = true

	types := s.Types()
	for i := range types {
		at := (s.mergeCursor + i) % len(types)
		typ := types[at]
		ranges := merger.FindMergeRanges(s.visibleRangesForType(typ.Name()), typ.Enum())
		next := max(slices.IndexFunc(ranges, func(r Range) bool { return r.from >= s.mergeResume[typ.Enum()] }), 0)
		for _, r := range slices.Concat(ranges[next:], ranges[:next]) {
			if s.crossesCompleteFile(typ.Enum(), r) {
				continue
			}
			if err := s.checkMergeInputs(merger, typ, r); err != nil {
				s.logger.Warn("[snapshots] caplin state range not merged", "err", err)
				continue
			}
			write, err := s.prepareStateOutput(ctx, typ.FileInfo(s.Dir(), r.from, r.to), onDelete)
			if err == nil && !write {
				continue
			}
			s.mergeCursor = at + 1
			if err == nil {
				merger.uncompressed = !s.snapshotTypes.Compression[typ.Name()]
				err = merger.Merge(ctx, s.BaseRoSnapshots, []snaptype.Type{typ}, []Range{r}, s.Dir(), true, onMerge, deleteInputs)
			}
			if err != nil {
				s.mergeResume[typ.Enum()] = r.to
				return fmt.Errorf("%s %d-%d: %w", typ.Name(), r.from, r.to, err)
			}
			return nil
		}
	}
	return nil
}

func (s *CaplinStateSnapshots) crossesCompleteFile(typ snaptype.Enum, r Range) bool {
	s.dirtyLock.RLock()
	defer s.dirtyLock.RUnlock()
	_, found := findOpenSegment(s.dirty[typ], func(sn *DirtySegment) bool {
		crosses := sn.from < r.from && r.from < sn.to && sn.to < r.to ||
			r.from < sn.from && sn.from < r.to && r.to < sn.to
		return crosses && !hasWrongWordCount(sn)
	})
	return found
}

func (s *CaplinStateSnapshots) checkMergeInputs(merger *Merger, typ snaptype.Type, r Range) error {
	view := s.BaseRoSnapshots.View()
	defer view.Close()
	files := merger.filesByRangeOfType(view, r.from, r.to, typ)
	for _, sn := range files {
		if hasWrongWordCount(sn) {
			return fmt.Errorf("%s holds %d words, want %d", sn.FileName(), sn.Count(), sn.to-sn.from)
		}
	}
	return nil
}

// segmentFirstPQRegistrationsRows reads a slot from the indexed snapshot file that covers it, and from the table
// where no file does. Files after a missing range are read too: they become visible once the range is filled, so
// they decide the chain. Snapshot rows get the same checks as table rows.
func (s *CaplinStateSnapshots) segmentFirstPQRegistrationsRows(tableRows KeyValueGetter) KeyValueGetter {
	return func(slot uint64) ([]byte, []byte, error) {
		row, ok, err := s.indexedSegmentRow(kv.PQRegistrations, slot)
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			return tableRows(slot)
		}
		if err := checkStoredPQRegistrationsRow(s.snapshotTypes.Config, slot, row); err != nil {
			return nil, nil, err
		}
		return nil, row, nil
	}
}

func (s *CaplinStateSnapshots) indexedSegmentRow(tbl string, slot uint64) ([]byte, bool, error) {
	enum, ok := s.typeEnums[tbl]
	if !ok {
		return nil, false, nil
	}
	s.dirtyLock.RLock()
	defer s.dirtyLock.RUnlock()
	for _, segment := range buildVisibleSegments(s.dirty[enum], s.mergedFilesNotInEveryType()) {
		if slot >= segment.from && slot < segment.to {
			row, err := segment.Get(slot)
			return row, true, err
		}
	}
	return nil, false, nil
}

func (s *CaplinStateSnapshots) BuildMissingIndices(ctx context.Context, logger log.Logger) error {
	if s == nil {
		return nil
	}
	return s.IndexMissed(ctx, "caplin state", s.tmpdir, nil, logger)
}

func (s *CaplinStateSnapshots) Get(tbl string, slot uint64) ([]byte, error) {
	defer func() {
		if rec := recover(); rec != nil {
			panic(fmt.Sprintf("Get(%s, %d), %s, %s\n", tbl, slot, rec, debug.Stack()))
		}
	}()

	view := s.View()
	defer view.Close()

	seg, ok := view.VisibleSegment(slot, tbl)
	if !ok {
		return nil, nil
	}

	return seg.Get(slot)
}
