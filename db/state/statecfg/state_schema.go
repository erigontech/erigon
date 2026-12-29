package statecfg

import (
	"fmt"
	"io/fs"
	"path/filepath"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
)

const (
	Headers                = "headers"
	Bodies                 = "bodies"
	Transactions           = "transactions"
	HeadersIdx             = "headers"
	BodiesIdx              = "bodies"
	TransactionsIdx        = "transactions"
	TransactionsToBlockIdx = "transactions-to-block"
)

// AggSetters interface - allow break deps to `state` package and keep all biz-logic in current package
type AggSetters interface {
	RegisterDomain(cfg DomainCfg, salt *uint32, dirs datadir.Dirs, logger log.Logger) error
	RegisterII(cfg InvIdxCfg, salt *uint32, dirs datadir.Dirs, logger log.Logger) error
	AddDependencyBtwnDomains(dependency kv.Domain, dependent kv.Domain)
	KeepRecentTxnsOfHistoriesWithDisabledSnapshots(recentTxs uint64)
}

func Configure(Schema SchemaGen, a AggSetters, dirs datadir.Dirs, salt *uint32, logger log.Logger) error { //nolint:gocritic
	if err := a.RegisterDomain(Schema.GetDomainCfg(kv.AccountsDomain), salt, dirs, logger); err != nil {
		return err
	}
	if err := a.RegisterDomain(Schema.GetDomainCfg(kv.StorageDomain), salt, dirs, logger); err != nil {
		return err
	}
	if err := a.RegisterDomain(Schema.GetDomainCfg(kv.CodeDomain), salt, dirs, logger); err != nil {
		return err
	}
	if err := a.RegisterDomain(Schema.GetDomainCfg(kv.CommitmentDomain), salt, dirs, logger); err != nil {
		return err
	}
	if ExperimentalHexBinCommitment {
		if err := a.RegisterDomain(Schema.GetDomainCfg(kv.CommitmentBinDomain), salt, dirs, logger); err != nil {
			return err
		}
	}
	if err := a.RegisterDomain(Schema.GetDomainCfg(kv.ReceiptDomain), salt, dirs, logger); err != nil {
		return err
	}
	if err := a.RegisterDomain(Schema.GetDomainCfg(kv.RCacheDomain), salt, dirs, logger); err != nil {
		return err
	}
	if err := a.RegisterII(Schema.GetIICfg(kv.LogAddrIdx), salt, dirs, logger); err != nil {
		return err
	}
	if err := a.RegisterII(Schema.GetIICfg(kv.LogTopicIdx), salt, dirs, logger); err != nil {
		return err
	}
	if err := a.RegisterII(Schema.GetIICfg(kv.TracesFromIdx), salt, dirs, logger); err != nil {
		return err
	}
	if err := a.RegisterII(Schema.GetIICfg(kv.TracesToIdx), salt, dirs, logger); err != nil {
		return err
	}

	for _, pair := range DomainDependencies() {
		a.AddDependencyBtwnDomains(pair[0], pair[1])
	}

	a.KeepRecentTxnsOfHistoriesWithDisabledSnapshots(100_000) // ~1k blocks of history
	return nil
}

func DomainDependencies() [2][2]kv.Domain {
	return [2][2]kv.Domain{{kv.AccountsDomain, kv.CommitmentDomain}, {kv.StorageDomain, kv.CommitmentDomain}}
}

const MaxNonFuriousDirtySpacePerTx = 64 * datasize.MB

var dbgCommBtIndex = dbg.EnvBool("AGG_COMMITMENT_BT", false)

func init() {
	if dbgCommBtIndex {
		Schema.CommitmentDomain.Accessors = AccessorBTree | AccessorExistence
	}
	InitSchemas()
	legacyCommitmentDomain = Schema.CommitmentDomain
	if ExperimentalCommitmentV3 {
		EnableCommitmentV3Records(&Schema.CommitmentDomain)
	}
}

var legacyCommitmentDomain DomainCfg

func SetCommitmentV3(on bool) (restore func()) {
	schema, v3 := Schema, ExperimentalCommitmentV3
	ExperimentalCommitmentV3 = on
	SetCommitmentFileVersions(on, on)
	return func() { Schema, ExperimentalCommitmentV3 = schema, v3 }
}

type SchemaGen struct {
	AccountsDomain        DomainCfg
	StorageDomain         DomainCfg
	CodeDomain            DomainCfg
	CommitmentDomain      DomainCfg
	CommitmentBinDomain   DomainCfg
	ReceiptDomain         DomainCfg
	RCacheDomain          DomainCfg
	LogAddrIdx            InvIdxCfg
	LogTopicIdx           InvIdxCfg
	TracesFromIdx         InvIdxCfg
	TracesToIdx           InvIdxCfg
	HeadersBlock          BlockDataFilesCfg
	TransactionsBlock     BlockDataFilesCfg
	BodiesBlock           BlockDataFilesCfg
	TxnHash2BlockNumBlock BlockIdxFilesCfg
}

func (s *SchemaGen) GetVersioned(name string) (Versioned, error) {
	switch name {
	case kv.AccountsDomain.String(), kv.StorageDomain.String(), kv.CodeDomain.String(), kv.CommitmentDomain.String(), kv.CommitmentBinDomain.String(), kv.ReceiptDomain.String(), kv.RCacheDomain.String():
		domain, err := kv.String2Domain(name)
		if err != nil {
			return nil, err
		}
		return s.GetDomainCfg(domain), nil
	case kv.LogTopicIdx.String(), kv.LogAddrIdx.String(), kv.TracesFromIdx.String(), kv.TracesToIdx.String():
		ii, err := kv.String2InvertedIdx(name)
		if err != nil {
			return nil, err
		}
		return s.GetIICfg(ii), nil
	case Bodies, Headers, Transactions:
		return s.GetBlockDataFilesCfg(name), nil
	case TransactionsToBlockIdx:
		return s.GetBlockIdxFilesCfg(name), nil
	default:
		return nil, fmt.Errorf("unknown schema version '%s'", name)
	}
}

func (s *SchemaGen) GetDomainCfg(name kv.Domain) DomainCfg {
	var v DomainCfg
	switch name {
	case kv.AccountsDomain:
		v = s.AccountsDomain
	case kv.StorageDomain:
		v = s.StorageDomain
	case kv.CodeDomain:
		v = s.CodeDomain
	case kv.CommitmentDomain:
		v = s.CommitmentDomain
	case kv.CommitmentBinDomain:
		v = s.CommitmentBinDomain
	case kv.ReceiptDomain:
		v = s.ReceiptDomain
	case kv.RCacheDomain:
		v = s.RCacheDomain
	default:
		v = DomainCfg{}
	}
	return v
}

func (s *SchemaGen) GetIICfg(name kv.InvertedIdx) InvIdxCfg {
	var v InvIdxCfg
	switch name {
	case kv.LogAddrIdx:
		v = s.LogAddrIdx
	case kv.LogTopicIdx:
		v = s.LogTopicIdx
	case kv.TracesFromIdx:
		v = s.TracesFromIdx
	case kv.TracesToIdx:
		v = s.TracesToIdx
	default:
		v = InvIdxCfg{}
	}
	return v
}

func (s *SchemaGen) GetBlockDataFilesCfg(name string) BlockDataFilesCfg {
	var v BlockDataFilesCfg
	switch name {
	case Bodies:
		v = s.BodiesBlock
	case Transactions:
		v = s.TransactionsBlock
	case Headers:
		v = s.HeadersBlock
	default:
	}
	return v
}

func (s *SchemaGen) GetBlockIdxFilesCfg(name string) BlockIdxFilesCfg {
	var v BlockIdxFilesCfg
	switch name {
	case TransactionsToBlockIdx:
		v = s.TxnHash2BlockNumBlock
	default:
	}
	return v
}

// commitmentKVWriteVersion stamps v2.1 on referenced commitment files (matching main's referenced
// default) and v2.2 on plain ones; the read ceiling (DataKV.Current = v2.2) accepts both.
func commitmentKVWriteVersion(c *DomainCfg) version.Version {
	if c.CommitmentV3Records {
		return version.V3_0
	}
	if c.ReferencesInCommitmentBranches {
		return version.V2_1
	}
	return version.V2_2
}

const DefaultCommitmentV3 = true

var ExperimentalCommitmentV3 = dbg.EnvBool("COMMITMENT_V3", DefaultCommitmentV3)

const MixedCommitmentAdvice = "roll the conversion back with `integration commitment convert --restore`, " +
	"or run `erigon seg reset` and restart erigon to download v3 files from the seeders"

// ExperimentalBinCommitment selects the EIP-8297 binary commitment trie
// (commitment.ModeDirect + VariantBinPatriciaTrie). A whole-datadir property:
// persisted to erigondb.toml on first start and adopted from it on later
// starts, so a flagless restart of a bin datadir stays bin.
var ExperimentalBinCommitment = dbg.EnvBool("COMMITMENT_BIN", false)

var ExperimentalHexBinCommitment = dbg.EnvBool("COMMITMENT_HEX_BIN", false)

// BinCommitmentHash names H for the binary trie ("keccak" or "blake3", empty
// meaning keccak). Persisted and adopted exactly like ExperimentalBinCommitment:
// roots are incomparable across a change, so a datadir keeps the hash it was
// built with.
var BinCommitmentHash = dbg.EnvString("COMMITMENT_BIN_HASH", "")

var Schema = SchemaGen{
	AccountsDomain: DomainCfg{
		Name: kv.AccountsDomain, ValuesTable: kv.TblAccountVals,
		CompressCfg: DomainCompressCfg, Compression: seg.CompressNone,

		Accessors: AccessorBTree | AccessorExistence,

		Hist: HistCfg{
			ValuesTable:   kv.TblAccountHistoryVals,
			CompressorCfg: seg.DefaultCfg.WithValuesOnCompressedPage(64), Compression: seg.CompressNone,
			Accessors: AccessorHashMap,

			HistoryLargeValues: false,
			HistoryIdx:         kv.AccountsHistoryIdx,

			IiCfg: InvIdxCfg{
				Enabled:      true,
				FilenameBase: kv.AccountsDomain.String(), KeysTable: kv.TblAccountHistoryKeys, ValuesTable: kv.TblAccountIdx,
				CompressorCfg: seg.DefaultCfg,
				Accessors:     AccessorHashMap,
			},
		},
	},
	StorageDomain: DomainCfg{
		Name: kv.StorageDomain, ValuesTable: kv.TblStorageVals,
		CompressCfg: DomainCompressCfg, Compression: seg.CompressKeys,

		Accessors: AccessorBTree | AccessorExistence,

		Hist: HistCfg{
			ValuesTable:   kv.TblStorageHistoryVals,
			CompressorCfg: seg.DefaultCfg, Compression: seg.CompressNone,
			Accessors: AccessorHashMap,

			HistoryLargeValues: false,
			HistoryIdx:         kv.StorageHistoryIdx,

			IiCfg: InvIdxCfg{
				Enabled:      true,
				FilenameBase: kv.StorageDomain.String(), KeysTable: kv.TblStorageHistoryKeys, ValuesTable: kv.TblStorageIdx,
				CompressorCfg: seg.DefaultCfg,
				Accessors:     AccessorHashMap,
			},
		},
	},
	CodeDomain: DomainCfg{
		Name: kv.CodeDomain, ValuesTable: kv.TblCodeVals,
		CompressCfg: DomainCompressCfg, Compression: seg.CompressVals, // compressing Code with keys doesn't show any benefits. Compression of values shows 4x ratio on eth-mainnet and 2.5x ratio on bor-mainnet

		Accessors:   AccessorBTree | AccessorExistence,
		LargeValues: true,

		Hist: HistCfg{
			ValuesTable:   kv.TblCodeHistoryVals,
			CompressorCfg: seg.DefaultCfg, Compression: seg.CompressKeys | seg.CompressVals,
			Accessors: AccessorHashMap,

			HistoryLargeValues: true,
			HistoryIdx:         kv.CodeHistoryIdx,

			IiCfg: InvIdxCfg{
				Enabled:      true,
				FilenameBase: kv.CodeDomain.String(), KeysTable: kv.TblCodeHistoryKeys, ValuesTable: kv.TblCodeIdx,
				CompressorCfg: seg.DefaultCfg,
				Accessors:     AccessorHashMap,
			},
		},
	},
	CommitmentDomain: DomainCfg{
		Name: kv.CommitmentDomain, ValuesTable: kv.TblCommitmentVals,
		CompressCfg: DomainCompressCfg, Compression: seg.CompressKeys,

		Accessors:                      AccessorHashMap,
		ReferencesInCommitmentBranches: config3.DefaultReferencesInCommitmentBranches, // when true, keys are replaced in values during merge once file range reaches threshold
		KVWriteVersion:                 commitmentKVWriteVersion,

		Hist: HistCfg{
			ValuesTable:   kv.TblCommitmentHistoryVals,
			CompressorCfg: HistoryCompressCfg.WithValuesOnCompressedPage(64), Compression: seg.CompressNone, // seg.CompressKeys | seg.CompressVals,
			HistoryIdx: kv.CommitmentHistoryIdx,
			Accessors:  AccessorHashMap,

			HistoryLargeValues:            false,
			HistoryValuesOnCompressedPage: 64,

			SnapshotsDisabled: true,
			HistoryDisabled:   true,

			IiCfg: InvIdxCfg{
				Enabled:      true,
				FilenameBase: kv.CommitmentDomain.String(), KeysTable: kv.TblCommitmentHistoryKeys, ValuesTable: kv.TblCommitmentIdx,
				CompressorCfg: seg.DefaultCfg,
				Accessors:     AccessorHashMap,
			},
		},
	},
	CommitmentBinDomain: DomainCfg{
		Name: kv.CommitmentBinDomain, ValuesTable: kv.TblCommitmentBinVals,
		CompressCfg: DomainCompressCfg, Compression: seg.CompressKeys,

		Accessors:                      AccessorHashMap,
		ReferencesInCommitmentBranches: false,

		Hist: HistCfg{
			ValuesTable:   kv.TblCommitmentBinHistoryVals,
			CompressorCfg: HistoryCompressCfg.WithValuesOnCompressedPage(64), Compression: seg.CompressNone,
			HistoryIdx: kv.CommitmentBinHistoryIdx,
			Accessors:  AccessorHashMap,

			HistoryLargeValues:            false,
			HistoryValuesOnCompressedPage: 64,

			SnapshotsDisabled: true,
			HistoryDisabled:   true,

			IiCfg: InvIdxCfg{
				Enabled:      true,
				FilenameBase: kv.CommitmentBinDomain.String(), KeysTable: kv.TblCommitmentBinHistoryKeys, ValuesTable: kv.TblCommitmentBinIdx,
				CompressorCfg: seg.DefaultCfg,
				Accessors:     AccessorHashMap,
			},
		},
	},
	ReceiptDomain: DomainCfg{
		Name: kv.ReceiptDomain, ValuesTable: kv.TblReceiptVals,
		CompressCfg: seg.DefaultCfg, Compression: seg.CompressNone,
		LargeValues: false,

		Accessors: AccessorBTree | AccessorExistence,

		Hist: HistCfg{
			ValuesTable:   kv.TblReceiptHistoryVals,
			CompressorCfg: seg.DefaultCfg, Compression: seg.CompressNone,
			Accessors: AccessorHashMap,

			HistoryLargeValues: false,
			HistoryIdx:         kv.ReceiptHistoryIdx,

			IiCfg: InvIdxCfg{
				Enabled:      true,
				FilenameBase: kv.ReceiptDomain.String(), KeysTable: kv.TblReceiptHistoryKeys, ValuesTable: kv.TblReceiptIdx,
				CompressorCfg: seg.DefaultCfg,
				Accessors:     AccessorHashMap,
			},
		},
	},
	RCacheDomain: DomainCfg{
		Name: kv.RCacheDomain, ValuesTable: kv.TblRCacheVals,
		LargeValues: true,

		Accessors:   AccessorHashMap,
		CompressCfg: DomainCompressCfg, Compression: seg.CompressNone, // seg.CompressKeys | seg.CompressVals,

		Hist: HistCfg{
			ValuesTable:   kv.TblRCacheHistoryVals,
			CompressorCfg: seg.Cfg{ValuesOnCompressedPage: 16}, Compression: seg.CompressNone, // seg.CompressKeys | seg.CompressVals,
			Accessors: AccessorHashMap,

			HistoryLargeValues: true,
			HistoryIdx:         kv.RCacheHistoryIdx,

			SnapshotsDisabled:             true,
			HistoryValuesOnCompressedPage: 16,

			IiCfg: InvIdxCfg{
				Enabled:      false, // rcache domain is opt-in via EnableHistoricalRCache
				FilenameBase: kv.RCacheDomain.String(), KeysTable: kv.TblRCacheHistoryKeys, ValuesTable: kv.TblRCacheIdx,
				CompressorCfg: seg.DefaultCfg,
				Accessors:     AccessorHashMap,
			},
		},
	},

	LogAddrIdx: InvIdxCfg{
		Enabled:      true,
		FilenameBase: kv.FileLogAddressIdx, KeysTable: kv.TblLogAddressKeys, ValuesTable: kv.TblLogAddressIdx,

		Compression: seg.CompressNone,
		Name:        kv.LogAddrIdx,
		Accessors:   AccessorHashMap,
	},
	LogTopicIdx: InvIdxCfg{
		Enabled:      true,
		FilenameBase: kv.FileLogTopicsIdx, KeysTable: kv.TblLogTopicsKeys, ValuesTable: kv.TblLogTopicsIdx,

		Compression: seg.CompressNone,
		Name:        kv.LogTopicIdx,
		Accessors:   AccessorHashMap,
	},
	TracesFromIdx: InvIdxCfg{
		Enabled:      true,
		FilenameBase: kv.FileTracesFromIdx, KeysTable: kv.TblTracesFromKeys, ValuesTable: kv.TblTracesFromIdx,

		Compression: seg.CompressNone,
		Name:        kv.TracesFromIdx,
		Accessors:   AccessorHashMap,
	},
	TracesToIdx: InvIdxCfg{
		Enabled:      true,
		FilenameBase: kv.FileTracesToIdx, KeysTable: kv.TblTracesToKeys, ValuesTable: kv.TblTracesToIdx,

		Compression: seg.CompressNone,
		Name:        kv.TracesToIdx,
		Accessors:   AccessorHashMap,
	},
}

const CommitmentV3Accessors = AccessorBTree | AccessorExistence

func EnableCommitmentV3Records(c *DomainCfg) {
	c.CommitmentV3Records = true
	c.Accessors = CommitmentV3Accessors
	c.FileVersion.DataKV = version.Versions{Current: version.V3_0, MinSupported: version.V3_0}
	c.FileVersion.AccessorBT = version.Versions{Current: version.V2_0, MinSupported: version.V1_0}
	c.FileVersion.AccessorKVEI = version.Versions{Current: version.V1_2, MinSupported: version.V1_0}
	c.Hist.FileVersion.DataV = version.Versions{Current: version.V3_0, MinSupported: version.V3_0}
}

func ConfigureCommitmentV3Records(enabled bool) {
	SetCommitmentV3(enabled)
}

func DisableCommitmentV3Records(c *DomainCfg) {
	c.CommitmentV3Records = false
	c.Accessors = legacyCommitmentDomain.Accessors
	c.FileVersion = legacyCommitmentDomain.FileVersion
	c.Hist.FileVersion.DataV = legacyCommitmentDomain.Hist.FileVersion.DataV
}

func SetCommitmentFileVersions(domainV3, historyV3 bool) {
	cfg := Schema.CommitmentDomain
	d, h := legacyCommitmentDomain, legacyCommitmentDomain
	if domainV3 {
		EnableCommitmentV3Records(&d)
	}
	if historyV3 {
		EnableCommitmentV3Records(&h)
	}
	cfg.CommitmentV3Records, cfg.Accessors, cfg.FileVersion = d.CommitmentV3Records, d.Accessors, d.FileVersion
	cfg.Hist.FileVersion.DataV = h.Hist.FileVersion.DataV
	Schema.CommitmentDomain = cfg
}

func EnableHistoricalCommitment() {
	for _, cfg := range []*DomainCfg{&Schema.CommitmentDomain, &Schema.CommitmentBinDomain} {
		cfg.Hist.HistoryDisabled = false
		cfg.Hist.SnapshotsDisabled = false
	}
}

/*
  - v1.0 -> v2.0  is a breaking change. It causes a change in interpretation of "logFirstIdx" stored in receipt domain.
  - We wanted backwards compatibility however, so that was done with if checks, See `ReceiptStoresFirstLogIdx`
  - This brings problem that data coming from v1.0 vs v2.0 is interpreted by app in different ways,
    and so the version needs to be floated up to the application.
  - So to simplify matters, we need to do- v1.0 files, if it appears, must appear alone (no v2.0 etc.)
  - This function updates current version to v1.1  (to differentiate file created from 3.0 vs 3.1 erigon)
    issue: https://github.com/erigontech/erigon/issues/16293

Use this before creating aggregator.
*/
func AdjustReceiptCurrentVersionIfNeeded(dirs datadir.Dirs, logger log.Logger) error {
	found := false
	return filepath.WalkDir(dirs.SnapDomain, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if found {
			return nil
		}
		if entry.IsDir() {
			return nil
		}

		name := entry.Name()
		res, isE3Seedable, ok := snaptype.ParseFileName(path, name)
		if !isE3Seedable {
			return nil
		}
		if !ok {
			return fmt.Errorf("[adjust_receipt] couldn't parse: %s at %s", name, path)
		}

		if res.TypeString != "receipt" || res.Ext != ".kv" {
			return nil
		}

		found = true

		if res.Version.Cmp(version.V2_0) >= 0 {
			return nil
		}

		logger.Info("adjusting receipt current version to v1.1")

		// else v1.0 -- need to adjust version
		Schema.ReceiptDomain.FileVersion.DataKV = version.V1_1_standart
		Schema.ReceiptDomain.Hist.FileVersion.DataV = version.V1_1_standart

		return nil
	})
}

var DomainCompressCfg = seg.Cfg{
	MinPatternScore:      1000,
	DictReducerSoftLimit: 2000000,
	MinPatternLen:        20,
	MaxPatternLen:        128,
	SamplingFactor:       1,
	MaxDictPatterns:      64 * 1024,
	Workers:              1,
}

var HistoryCompressCfg = seg.Cfg{
	MinPatternScore:      4000,
	DictReducerSoftLimit: 2000000,
	MinPatternLen:        20,
	MaxPatternLen:        128,
	SamplingFactor:       1,
	MaxDictPatterns:      64 * 1024,
	Workers:              1,
}

func EnableHistoricalRCache() {
	cfg := Schema.RCacheDomain
	cfg.Hist.IiCfg.Enabled = true
	cfg.Hist.HistoryDisabled = false
	cfg.Hist.SnapshotsDisabled = false
	Schema.RCacheDomain = cfg
}

var SchemeMinSupportedVersions = map[string]map[string]snaptype.Version{}
