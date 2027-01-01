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

package snaptype

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
)

type (
	Version  = version.Version
	Versions = version.Versions
)

type FirstKeyGetter func(ctx context.Context) uint64

type BlockHashResolver interface {
	CanonicalHash(ctx context.Context, tx kv.Getter, blockHeight uint64) (h common.Hash, ok bool, err error)
}

type RangeExtractor interface {
	Extract(ctx context.Context, blockFrom, blockTo uint64, firstKey FirstKeyGetter, db kv.RoDB, chainConfig *chain.Config, collect func([]byte) error, workers int, lvl log.Lvl, logger log.Logger, hashResolver BlockHashResolver) (uint64, error)
}

type RangeExtractorFunc func(ctx context.Context, blockFrom, blockTo uint64, firstKey FirstKeyGetter, db kv.RoDB, chainConfig *chain.Config, collect func([]byte) error, workers int, lvl log.Lvl, logger log.Logger, hashResolver BlockHashResolver) (uint64, error)

func (f RangeExtractorFunc) Extract(ctx context.Context, blockFrom, blockTo uint64, firstKey FirstKeyGetter, db kv.RoDB, chainConfig *chain.Config, collect func([]byte) error, workers int, lvl log.Lvl, logger log.Logger, hashResolver BlockHashResolver) (uint64, error) {
	return f(ctx, blockFrom, blockTo, firstKey, db, chainConfig, collect, workers, lvl, logger, hashResolver)
}

type IndexBuilder interface {
	Build(ctx context.Context, info FileInfo, salt uint32, chainConfig *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error
}

type IndexBuilderFunc func(ctx context.Context, info FileInfo, salt uint32, chainConfig *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error

func (f IndexBuilderFunc) Build(ctx context.Context, info FileInfo, salt uint32, chainConfig *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error {
	return f(ctx, info, salt, chainConfig, tmpDir, p, lvl, logger)
}

var (
	saltMap  = map[string]uint32{}
	saltLock sync.RWMutex
)

func LoadSalt(baseDir string, autoCreate bool, logger log.Logger) (*uint32, error) {
	return loadSalt(baseDir, autoCreate, false, logger)
}

// LoadSaltNoFsync is LoadSalt with autoCreate, for tests: a new salt file is not fsynced.
func LoadSaltNoFsync(baseDir string, logger log.Logger) (*uint32, error) {
	return loadSalt(baseDir, true, true, logger)
}

func loadSalt(baseDir string, autoCreate, noFsync bool, logger log.Logger) (*uint32, error) {
	// issue: https://github.com/erigontech/erigon/issues/14300
	// NOTE: The salt value from this is read after snapshot stage AND the value is not
	// cached before snapshot stage (which downloads salt-blocks.txt too), and therefore
	// we're good as far as the above issue is concerned.
	fpath := filepath.Join(baseDir, "salt-blocks.txt")
	exists, err := dir.FileExist(fpath)
	if err != nil {
		return nil, err
	}

	var saltBytes []byte
	if exists {
		if saltBytes, err = os.ReadFile(fpath); err != nil {
			return nil, err
		}
		// WriteFileWithFsync truncates before writing, so an interrupted write leaves a
		// wrong-sized file behind. It carries no usable salt, so treat it as missing.
		if exists = len(saltBytes) == 4; !exists {
			logger.Warn("discarding malformed snaptype salt file, accessors built under the previous salt no longer match", "file", fpath, "len", len(saltBytes))
		}
	}

	if !exists {
		if !autoCreate {
			logger.Debug("snaptype salt file not found + autocreate disabled")
			return nil, nil
		}
		dir.MustExist(baseDir)

		saltBytes = make([]byte, 4)
		binary.BigEndian.PutUint32(saltBytes, randUint32())
		writeFile := dir.WriteFileWithFsync
		if noFsync {
			writeFile = os.WriteFile
		}
		if err := writeFile(fpath, saltBytes, os.ModePerm); err != nil {
			return nil, err
		}
	}

	salt := binary.BigEndian.Uint32(saltBytes)
	return &salt, nil
}

// ErrSaltNotFound reports that the salt file is absent and this caller may not
// create one. During bootstrap it arrives as a file of its own, so a caller
// that races it can retry rather than treat the failure as final.
var ErrSaltNotFound = errors.New("salt not found in GetIndexSalt")

// GetIndicesSalt - try read salt for all indices from DB. Or fall-back to new salt creation.
// if db is Read-Only (for example remote RPCDaemon or utilities) - we will not create new indices -
// and existing indices have salt in metadata.
func GetIndexSalt(baseDir string, logger log.Logger) (uint32, error) {
	saltLock.RLock()
	salt, ok := saltMap[baseDir]
	saltLock.RUnlock()
	if ok {
		return salt, nil
	}

	saltp, err := LoadSalt(baseDir, false, logger)
	if err != nil {
		return 0, err
	}
	if saltp == nil {
		logger.Error("salt not found", "stack", dbg.Stack())
		return 0, ErrSaltNotFound
	}
	salt = *saltp

	saltLock.Lock()
	saltMap[baseDir] = salt
	saltLock.Unlock()

	return salt, nil
}

type Index struct {
	Name    string
	Offset  int
	Version Versions
}

var CaplinIndexes = struct {
	BeaconBlockSlot,
	BlobSidecarSlot Index
}{
	BeaconBlockSlot: Index{Name: "beaconblocks", Version: version.V1_1_standart},
	BlobSidecarSlot: Index{Name: "blocksidecars", Version: version.V1_1_standart},
}

func (i Index) HasFile(info FileInfo, dirEntries []string, logger log.Logger) bool {
	dir := info.Dir()
	// segment, err := seg.NewDecompressor(info.Path)

	// if err != nil {
	// 	return false
	// }

	// defer segment.Close()

	if !slices.Contains(dirEntries, filepath.Base(info.Path)) {
		logger.Debug("[ind] HasFile: seg file didn't found", "path", info.Path, "dir", dir)
		return false
	}

	fNameMask := IdxFileMask(info.From, info.To, i.Name)
	fPath, fileVer, ok, err := version.MatchVersionedFile(fNameMask, dirEntries, dir)
	if err != nil {
		logger.Debug("[ind] HasFile: files by pattern didn't found", "f", fNameMask, "dir", dir, "err", err)
		return false
	}

	if !ok {
		_, fName := filepath.Split(fPath)
		logger.Debug("[ind] HasFile: file does not exists", "f", fName)
		return false
	}
	// file ver 1.2.4 and i.ver 1.2.3 should be okay
	if fileVer.Major != i.Version.Current.Major {
		if !fileVer.Less(i.Version.MinSupported) {
			i.Version.Current = fileVer
		} else {
			panic("FileVersion is too low, try to rm idx files")
			//return false
		}
	}

	idx, err := recsplit.OpenIndex(fPath)
	if err != nil {
		logger.Debug("[ind] HasFile: opening index", "path", fPath, "err", err)
		return false
	}

	idx.Close()
	return true // idx.ModTime().After(segment.ModTime())
}

type Type interface {
	Enum() Enum
	Versions() Versions
	Name() string
	FileName(version Version, from uint64, to uint64) string
	FileInfo(dir string, from uint64, to uint64) FileInfo
	FileInfoByMask(dir string, from uint64, to uint64) FileInfo
	IdxFileName(version Version, from uint64, to uint64, index ...Index) string
	IdxFileNames(from uint64, to uint64) []string
	Indexes() []Index
	HasIndexFiles(info FileInfo, dirEntries []string, logger log.Logger) bool
	BuildIndexes(ctx context.Context, info FileInfo, indexBuilder IndexBuilder, chainConfig *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error
	BuildIndexesWithSalt(ctx context.Context, info FileInfo, salt uint32, indexBuilder IndexBuilder, chainConfig *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error
	ExtractRange(ctx context.Context, info FileInfo, rangeExtractor RangeExtractor, indexBuilder IndexBuilder, firstKeyGetter FirstKeyGetter, db kv.RoDB, chainConfig *chain.Config, tmpDir string, workers int, lvl log.Lvl, logger log.Logger, hashResolver BlockHashResolver) (uint64, error)

	RangeExtractor() RangeExtractor
}

type SnapType struct {
	enum           Enum
	name           string
	versions       Versions
	indexes        []Index
	indexBuilder   IndexBuilder
	rangeExtractor RangeExtractor
}

// These are raw maps with no mutex protection becuase they are
// expected to be written to once during program initialization
// and them be readonly
var (
	registeredTypes = map[Enum]Type{}
	namedTypes      = map[string]Type{}
)

func RegisterType(enum Enum, name string, versions Versions, rangeExtractor RangeExtractor, indexes []Index, indexBuilder IndexBuilder) Type {
	if enum >= MinCaplinEnum && enum < MaxCaplinEnum {
		panic(fmt.Sprintf("snaptype: enum %d is in the caplin range, cannot register %q", enum, name))
	}
	return register(enum, name, versions, rangeExtractor, indexes, indexBuilder)
}

func RegisterCaplinType(enum Enum, name string, versions Versions, rangeExtractor RangeExtractor, indexes []Index, indexBuilder IndexBuilder) Type {
	if enum < MinCaplinEnum || enum >= MaxCaplinEnum {
		panic(fmt.Sprintf("snaptype: enum %d for %q outside caplin range [%d, %d)", enum, name, MinCaplinEnum, MaxCaplinEnum))
	}
	return register(enum, name, versions, rangeExtractor, indexes, indexBuilder)
}

func register(enum Enum, name string, versions Versions, rangeExtractor RangeExtractor, indexes []Index, indexBuilder IndexBuilder) Type {
	if prev, taken := registeredTypes[enum]; taken {
		panic(fmt.Sprintf("snaptype: enum %d already registered as %q, cannot register %q", enum, prev.Name(), name))
	}
	if prev, taken := namedTypes[strings.ToLower(name)]; taken {
		panic(fmt.Sprintf("snaptype: name %q already registered at enum %d", name, prev.Enum()))
	}
	// Runtime file slices are sized by MaxEnum and indexed by enum, so an
	// out-of-range registration must fail here, not on first slice access.
	if enum < MinCoreEnum || enum >= MaxEnum {
		panic(fmt.Sprintf("snaptype: enum %d for %q outside [%d, %d)", enum, name, MinCoreEnum, MaxEnum))
	}

	t := SnapType{
		enum: enum, name: name, versions: versions, indexes: indexes, rangeExtractor: rangeExtractor, indexBuilder: indexBuilder,
	}

	registeredTypes[enum] = t
	namedTypes[strings.ToLower(name)] = t

	for _, index := range indexes {
		if _, ok := namedTypes[strings.ToLower(index.Name)]; !ok {
			namedTypes[strings.ToLower(index.Name)] = t
		}
	}

	return t
}

func (s SnapType) Enum() Enum {
	return s.enum
}

func (s SnapType) Versions() Versions {
	return s.versions
}

func (s SnapType) Name() string {
	return s.name
}

func (s SnapType) String() string {
	return s.Name()
}

func (s SnapType) RangeExtractor() RangeExtractor {
	return s.rangeExtractor
}

func (s SnapType) FileName(version Version, from uint64, to uint64) string {
	if version.Major == 0 && version.Minor == 0 {
		version = s.versions.Current
	}

	if namedAsV4(s.enum, from, to) {
		return SegmentFileNameV4(version, from, to, s.enum)
	}

	return SegmentFileName(version, from, to, s.enum)
}

func (s SnapType) FileMask(from uint64, to uint64) string {
	return SegmentFileMask(from, to, s.enum)
}

func (s SnapType) FileInfo(dir string, from uint64, to uint64) FileInfo {
	f, _, _ := ParseFileName(dir, s.FileName(s.versions.Current, from, to))
	return f
}

// FileInfoV4 mirrors FileInfo but emits the 7-digit raw-block v4
// naming (%07d-%07d). Used by block-side unwind emit and retire tail
// emission under the two-v4-then-merge lifecycle. The returned
// FileInfo's From/To are the raw block coordinates supplied by the
// caller — parsed back through ParseFileName's dual-mode literal
// branch.
func (s SnapType) FileInfoV4(dir string, from uint64, to uint64) FileInfo {
	f, _, _ := ParseFileName(dir, SegmentFileNameV4(s.versions.Current, from, to, s.enum))
	return f
}

func (s SnapType) FileInfoByMask(dir string, from uint64, to uint64) FileInfo {
	fName, _, ok, err := version.FindFilesWithVersionsByPattern(filepath.Join(dir, s.FileMask(from, to)))
	if err != nil {
		log.Debug("[snaptype] file mask error", "err", err, "fName", s.FileName(s.versions.Current, from, to))
		return FileInfo{}
	}
	if !ok {
		return FileInfo{}
	}

	f, _, _ := ParseFileName("", fName)
	return f
}

func (s SnapType) ExtractRange(ctx context.Context, info FileInfo, rangeExtractor RangeExtractor, indexBuilder IndexBuilder, firstKeyGetter FirstKeyGetter, db kv.RoDB, chainConfig *chain.Config, tmpDir string, workers int, lvl log.Lvl, logger log.Logger, hashResolver BlockHashResolver) (uint64, error) {
	if rangeExtractor == nil {
		rangeExtractor = s.rangeExtractor
	}
	return ExtractRange(ctx, info, rangeExtractor, indexBuilder, firstKeyGetter, db, chainConfig, tmpDir, workers, lvl, logger, hashResolver)
}

func (s SnapType) Indexes() []Index {
	return s.indexes
}

// namedAsV4 reports whether these endpoints need the v4 name, which spells the
// raw block numbers where the step-divided name would round them off. Only a
// range at least Erigon2MinSegmentSize wide is divided, so a narrower one
// already keeps its endpoints and must keep the one spelling FileName gives it:
// a second spelling for the same range is a file the openers do not find.
//
// Caplin files are excluded: their ranges are small and rarely 1000-aligned, so
// the alignment test says nothing about them, and v4 is a block-side lifecycle.
func namedAsV4(enum Enum, from, to uint64) bool {
	if IsCaplinType(enum) {
		return false
	}
	if to-from < Erigon2MinSegmentSize {
		return false
	}
	return from%Erigon2MinSegmentSize != 0 || to%Erigon2MinSegmentSize != 0
}

func (s SnapType) BuildIndexes(ctx context.Context, info FileInfo, indexBuilder IndexBuilder, chainConfig *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error {
	var salt uint32
	if !IsCaplinType(s.enum) {
		var err error
		if salt, err = GetIndexSalt(info.Dir(), logger); err != nil {
			return err
		}
	}

	return s.BuildIndexesWithSalt(ctx, info, salt, indexBuilder, chainConfig, tmpDir, p, lvl, logger)
}

// BuildIndexesWithSalt takes the salt instead of reading it from the file's
// own directory, so a producer can build a generation somewhere the datadir's
// salt file does not live - staging it before it is promoted, say.
func (s SnapType) BuildIndexesWithSalt(ctx context.Context, info FileInfo, salt uint32, indexBuilder IndexBuilder, chainConfig *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error {
	if indexBuilder == nil {
		indexBuilder = s.indexBuilder
	}

	return indexBuilder.Build(ctx, info, salt, chainConfig, tmpDir, p, lvl, logger)
}

func (s SnapType) HasIndexFiles(info FileInfo, dirEntries []string, logger log.Logger) bool {
	for _, index := range s.indexes {
		if !index.HasFile(info, dirEntries, logger) {
			return false
		}
	}

	return true
}

func (s SnapType) IdxFileNames(from uint64, to uint64) []string {
	v4 := namedAsV4(s.enum, from, to)
	fileNames := make([]string, len(s.indexes))
	for i, index := range s.indexes {
		if v4 {
			fileNames[i] = IdxFileNameV4(index.Version.Current, from, to, index.Name)
		} else {
			fileNames[i] = IdxFileName(index.Version.Current, from, to, index.Name)
		}
	}

	return fileNames
}

func (s SnapType) IdxFileName(ver version.Version, from uint64, to uint64, index ...Index) string {
	if len(index) == 0 {
		if len(s.indexes) == 0 {
			return ""
		}

		index = []Index{s.indexes[0]}
	} else {
		i := index[0]
		found := slices.Contains(s.indexes, i)

		if !found {
			return ""
		}
	}

	if namedAsV4(s.enum, from, to) {
		return IdxFileNameV4(ver, from, to, index[0].Name)
	}
	return IdxFileName(ver, from, to, index[0].Name)
}

func ParseFileType(s string) (Type, bool) {
	enum, ok := ParseEnum(s)

	if !ok {
		return nil, false
	}

	return enum.Type(), true
}

type Enum int

const Unknown Enum = 0

type Enums struct {
	Unknown Enum
}

const (
	MinCoreEnum   = 1
	MaxCaplinEnum = 50 // exclusive upper bound of the caplin enum range
	MinCaplinEnum = 10
)

// MinCaplinStateEnum is the first beacon-state type; BeaconBlocks and BlobSidecars occupy
// the two slots below it, so a new caplin block type must go here, not at a free tail slot.
const MinCaplinStateEnum = MinCaplinEnum + 2

const MaxEnum = 54

var CaplinEnums = struct {
	Enums
	BeaconBlocks,
	BlobSidecars Enum
}{
	Enums:        Enums{},
	BeaconBlocks: MinCaplinEnum,
	BlobSidecars: MinCaplinEnum + 1,
}

func (e Enum) String() string {
	if t, ok := registeredTypes[e]; ok {
		return t.Name()
	}

	panic(fmt.Sprintf("unknown file type: %d", e))
}

func (e Enum) Type() Type {
	return registeredTypes[e]
}

func (e Enum) FileName(from uint64, to uint64) string {
	return SegmentFileName(e.Type().Versions().Current, from, to, e)
}

func (e Enum) FileInfo(dir string, from uint64, to uint64) FileInfo {
	f, _, _ := ParseFileName(dir, e.FileName(from, to))
	return f
}

func (e Enum) HasIndexFiles(info FileInfo, dirEntries []string, logger log.Logger) bool {
	return e.Type().HasIndexFiles(info, dirEntries, logger)
}

func (e Enum) BuildIndexes(ctx context.Context, info FileInfo, indexBuilder IndexBuilder, chainConfig *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error {
	return e.Type().BuildIndexes(ctx, info, indexBuilder, chainConfig, tmpDir, p, lvl, logger)
}

func (e Enum) BuildIndexesWithSalt(ctx context.Context, info FileInfo, salt uint32, indexBuilder IndexBuilder, chainConfig *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error {
	return e.Type().BuildIndexesWithSalt(ctx, info, salt, indexBuilder, chainConfig, tmpDir, p, lvl, logger)
}

func ParseEnum(s string) (Enum, bool) {
	s = strings.ToLower(s)
	if t, ok := namedTypes[s]; ok {
		return t.Enum(), true
	}
	return Enums{}.Unknown, false
}

// Idx - iterate over segment and building .idx file
// buildIndexSaltRetryLimit bounds the collision retry. A collision between two
// distinct keys clears on a fresh salt, so a handful of attempts is generous;
// byte-identical keys collide under every salt, and retrying those forever
// turns a file holding duplicate keys into a silent hang rather than a fault.
const buildIndexSaltRetryLimit = 8

func BuildIndex(ctx context.Context, info FileInfo, indexVersion version.Versions, cfg recsplit.RecSplitArgs, lvl log.Lvl, p *background.Progress, walker func(idx *recsplit.RecSplit, i, offset uint64, word []byte) error, logger log.Logger) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("index panic: at=%s, %v, %s", info.Name(), rec, dbg.Stack())
		}
	}()

	fPathMask, err := version.ReplaceVersionWithMask(info.Path)
	if err != nil {
		return fmt.Errorf("[build index] can't replace with mask in file %s: %w", info.Name(), err)
	}
	fPath, fileVer, ok, err := version.FindFilesWithVersionsByPattern(fPathMask)
	if err != nil {
		_, fName := filepath.Split(fPath)
		return fmt.Errorf("build index err %w fname %s", err, fName)
	}
	if !ok {
		_, fName := filepath.Split(fPath)
		return fmt.Errorf("build index err %w fname %s", os.ErrNotExist, fName)
	}
	info.Version = fileVer
	info.Path = fPath

	d, err := seg.NewDecompressor(info.Path)
	if err != nil {
		return fmt.Errorf("can't open %s for indexing: %w", info.Name(), err)
	}
	defer d.Close()

	cfg.KeyCount = d.Count()
	idxVer := indexVersion.Current
	cfg.IndexFile = filepath.Join(info.Dir(), info.Type.IdxFileName(idxVer, info.From, info.To))
	versionOfRs := version.DataStructureVersion(0)
	if !idxVer.Eq(version.V1_0) { // inner version=1 incompatible with .efi v1.0
		versionOfRs = recsplit.ExistenceFilterVersion
	}
	cfg.Version = versionOfRs
	rs, err := recsplit.NewRecSplit(cfg, logger)
	if err != nil {
		return err
	}
	defer rs.Close()
	rs.LogLvl(lvl)

	defer d.MadvSequential().DisableReadAhead()

	for attempt := 0; ; attempt++ {
		rs.SetProgress(p)
		g := d.MakeGetter()
		var i, offset, nextPos uint64
		word := make([]byte, 0, 4096)

		for g.HasNext() {
			word, nextPos = g.Next(word[:0])
			if err := walker(rs, i, offset, word); err != nil {
				return err
			}
			i++
			offset = nextPos

			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
		}

		if err = rs.Build(ctx); err != nil {
			if errors.Is(err, recsplit.ErrCollision) {
				if attempt >= buildIndexSaltRetryLimit {
					return fmt.Errorf("%s: %d salt retries all collided: %w; the file holds duplicate keys, which no salt resolves",
						info.Name(), attempt+1, err)
				}
				logger.Info("Building recsplit. Collision happened. It's ok. Restarting with another salt...", "err", err)
				if err := rs.ResetNextSalt(); err != nil {
					return err
				}
				continue
			}
			return err
		}

		return nil
	}
}

func BuildIndexWithSnapName(ctx context.Context, info FileInfo, cfg recsplit.RecSplitArgs, lvl log.Lvl, p *background.Progress, walker func(idx *recsplit.RecSplit, i, offset uint64, word []byte) error, logger log.Logger) error {
	word := make([]byte, 0, 4096)
	return buildIndexWithSnapName(ctx, info, cfg, lvl, p, logger, func(idx *recsplit.RecSplit, g *seg.Getter, i, offset uint64) (uint64, error) {
		var next uint64
		word, next = g.Next(word[:0])
		return next, walker(idx, i, offset, word)
	})
}

func BuildOffsetIndex(ctx context.Context, info FileInfo, cfg recsplit.RecSplitArgs, lvl log.Lvl, p *background.Progress, walker func(idx *recsplit.RecSplit, i, offset uint64) error, logger log.Logger) error {
	return buildIndexWithSnapName(ctx, info, cfg, lvl, p, logger, func(idx *recsplit.RecSplit, g *seg.Getter, i, offset uint64) (uint64, error) {
		next, size := g.Skip()
		if size < 0 || next <= offset || next > uint64(g.DataLen()) {
			return 0, fmt.Errorf("%s: invalid word %d, length %d, offsets %d-%d, data size %d", info.Name(), i, size, offset, next, g.DataLen())
		}
		return next, walker(idx, i, offset)
	})
}

func buildIndexWithSnapName(ctx context.Context, info FileInfo, cfg recsplit.RecSplitArgs, lvl log.Lvl, p *background.Progress, logger log.Logger, walk func(idx *recsplit.RecSplit, g *seg.Getter, i, offset uint64) (uint64, error)) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("index panic: at=%s, %v, %s", info.Name(), rec, dbg.Stack())
		}
	}()

	d, err := seg.NewDecompressor(info.Path)
	if err != nil {
		return fmt.Errorf("can't open %s for indexing: %w", info.Name(), err)
	}
	defer d.Close()

	cfg.KeyCount = d.Count()
	idxName := IdxFileName(info.Version, info.From, info.To, info.CaplinTypeString)
	if namedAsV4(info.Type.Enum(), info.From, info.To) {
		idxName = IdxFileNameV4(info.Version, info.From, info.To, info.CaplinTypeString)
	}
	cfg.IndexFile = filepath.Join(info.Dir(), idxName)
	rs, err := recsplit.NewRecSplit(cfg, logger)
	if err != nil {
		return err
	}
	defer rs.Close()
	rs.LogLvl(lvl)

	defer d.MadvSequential().DisableReadAhead()

	for attempt := 0; ; attempt++ {
		rs.SetProgress(p)
		g := d.MakeGetter()
		var i, offset uint64

		for g.HasNext() {
			offset, err = walk(rs, g, i, offset)
			if err != nil {
				return err
			}
			i++

			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
		}

		if err = rs.Build(ctx); err != nil {
			if errors.Is(err, recsplit.ErrCollision) {
				if attempt >= buildIndexSaltRetryLimit {
					return fmt.Errorf("%s: %d salt retries all collided: %w; the file holds duplicate keys, which no salt resolves",
						info.Name(), attempt+1, err)
				}
				logger.Info("Building recsplit. Collision happened. It's ok. Restarting with another salt...", "err", err)
				if err := rs.ResetNextSalt(); err != nil {
					return err
				}
				continue
			}
			return err
		}

		return nil
	}
}

func ExtractRange(ctx context.Context, f FileInfo, extractor RangeExtractor, indexBuilder IndexBuilder, firstKey FirstKeyGetter, chainDB kv.RoDB, chainConfig *chain.Config, tmpDir string, workers int, lvl log.Lvl, logger log.Logger, hashResolver BlockHashResolver) (uint64, error) {
	var lastKeyValue uint64

	sn, err := seg.NewCompressor(ctx, "Snapshot "+f.Type.Name(), f.Path, tmpDir, seg.DefaultCfg, lvl, logger)
	if err != nil {
		return lastKeyValue, err
	}
	defer sn.Close()

	lastKeyValue, err = extractor.Extract(ctx, f.From, f.To, firstKey, chainDB, chainConfig, func(v []byte) error {
		return sn.AddWord(v)
	}, workers, lvl, logger, hashResolver)
	if err != nil {
		return lastKeyValue, fmt.Errorf("ExtractRange: %w", err)
	}

	ext := filepath.Ext(f.Name())
	logger.Log(lvl, "[snapshots] Compression start", "file", f.Name()[:len(f.Name())-len(ext)], "workers", sn.WorkersAmount())

	if err := sn.Compress(); err != nil {
		return lastKeyValue, fmt.Errorf("compress: %w", err)
	}

	p := &background.Progress{}

	logger.Info("[accessor-origin] building an accessor", "site", "snaptype.ExtractRange", "file", f.Name())
	if err := f.Type.BuildIndexes(ctx, f, indexBuilder, chainConfig, tmpDir, p, lvl, logger); err != nil {
		return lastKeyValue, err
	}

	return lastKeyValue, nil
}

func randUint32() uint32 {
	var buf [4]byte
	_, err := rand.Read(buf[:])
	if err != nil {
		panic(err)
	}
	return binary.LittleEndian.Uint32(buf[:])
}
