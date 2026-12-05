package snapcfg

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/btree"

	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
)

var testTransactions = snaptype.RegisterType(snaptype.MinCoreEnum+3, "transactions", version.V1_0_standart, nil,
	[]snaptype.Index{
		{Name: "transactions", Version: version.V1_0_standart},
		{Name: "transactions-to-block", Version: version.Versions{Current: version.V2_0, MinSupported: version.V2_0}, Offset: 1},
	}, nil)

func TestTypedPicksTheSecondTransactionIndexWindow(t *testing.T) {
	const toBlock = "v2.0-000000-000500-transactions-to-block.idx"
	names := make([]string, 0, 1)
	for _, item := range (Preverified{Items: PreverifiedItems{
		{Name: toBlock, Hash: "to-block"},
		{Name: "v2.0-000000-000500-transactions.idx", Hash: "outside-first-window"},
	}}).Typed([]snaptype.Type{testTransactions}).Items {
		names = append(names, item.Name)
	}
	require.Equal(t, []string{toBlock}, names)
}

func typedNames(t *testing.T, items PreverifiedItems) []string {
	t.Helper()
	typed := Preverified{Items: items}.Typed(snaptype.CaplinSnapshotTypes)
	names := make([]string, 0, len(typed.Items))
	for _, item := range typed.Items {
		names = append(names, item.Name)
	}
	return names
}

func TestTypedCaplinVersionWindow(t *testing.T) {
	names := typedNames(t, PreverifiedItems{
		{Name: "caplin/v0.5-000000-000100-BlockRoot.seg", Hash: "below-min"},
		{Name: "caplin/v1.1-000000-000100-BlockRoot.seg", Hash: "in-window"},
		{Name: "caplin/v9.9-000000-000100-BlockRoot.seg", Hash: "above-preferred"},
	})
	require.Equal(t, []string{"caplin/v1.1-000000-000100-BlockRoot.seg"}, names)
}

func TestTypedCaplinUsesRegisteredTypes(t *testing.T) {
	items := PreverifiedItems{
		{Name: "caplin/v1.1-000000-000100-BlockProposers.seg", Hash: "unknown"},
		{Name: "caplin/v1.1-000000-000100-BlockRoot.seg", Hash: "block-root"},
		{Name: "caplin/v1.1-000000-000100-PendingDeposits.seg", Hash: "pending-deposits"},
	}

	typed := Preverified{Items: items}.Typed(nil)
	require.Equal(t, PreverifiedItems{
		{Name: "caplin/v1.1-000000-000100-BlockRoot.seg", Hash: "block-root"},
		{Name: "caplin/v1.1-000000-000100-PendingDeposits.seg", Hash: "pending-deposits"},
	}, typed.Items)
}

func TestTypedCaplinKeepsNewestPerName(t *testing.T) {
	names := typedNames(t, PreverifiedItems{
		{Name: "caplin/v1.0-000000-000100-BlockRoot.seg", Hash: "old"},
		{Name: "caplin/v1.0-000100-000200-BlockRoot.seg", Hash: "other-range"},
		{Name: "caplin/v1.1-000000-000100-BlockRoot.seg", Hash: "new"},
	})
	require.Equal(t, []string{
		"caplin/v1.0-000100-000200-BlockRoot.seg",
		"caplin/v1.1-000000-000100-BlockRoot.seg",
	}, names)
}

// Accessors under caplin/ share the data-type version window, unlike the typed path
// which picks the index version.
func TestTypedCaplinAppliesWindowToIndexes(t *testing.T) {
	names := typedNames(t, PreverifiedItems{
		{Name: "caplin/v0.5-000000-000100-BlockRoot.idx", Hash: "below-min"},
		{Name: "caplin/v1.1-000000-000100-BlockRoot.idx", Hash: "in-window"},
		{Name: "caplin/v9.9-000000-000100-BlockRoot.idx", Hash: "above-preferred"},
	})
	require.Equal(t, []string{"caplin/v1.1-000000-000100-BlockRoot.idx"}, names)
}

func TestTypedCaplinDropsUnparseableVersion(t *testing.T) {
	names := typedNames(t, PreverifiedItems{
		{Name: "caplin/salt-blocks.txt", Hash: "no-version"},
		{Name: "caplin/v1.1-000000-000100-BlockRoot.seg", Hash: "in-window"},
	})
	require.Equal(t, []string{"caplin/v1.1-000000-000100-BlockRoot.seg"}, names)
}

func TestTypedReportsUnparsableCaplinVersion(t *testing.T) {
	const name = "caplin/archive/v1.1-000000-000100-BlockRoot.seg"
	kept, drops := Preverified{Items: PreverifiedItems{{Name: name, Hash: "nested"}}}.typed(snaptype.CaplinSnapshotTypes)
	require.Empty(t, kept)
	require.Equal(t, []string{name}, drops.unparsableNames)
}

func TestDroppedNamesReportsUnparseableCaplinEntry(t *testing.T) {
	items := PreverifiedItems{
		{Name: "caplin/salt-blocks.txt", Hash: "no-version"},
		{Name: "caplin/v1.1-000000-000100-BlockRoot.seg", Hash: "in-window"},
	}
	typed := Preverified{Items: items}.Typed(snaptype.CaplinSnapshotTypes)

	names, total := droppedNames(items, typed.Items, maxLoggedDroppedNames)
	require.Equal(t, 1, total)
	require.Equal(t, []string{"caplin/salt-blocks.txt"}, names)
}

func TestDroppedNamesCapsEnumeration(t *testing.T) {
	items := PreverifiedItems{
		{Name: "caplin/bad1-000000-000100-BlockRoot.seg"},
		{Name: "caplin/bad2-000000-000100-BlockRoot.seg"},
		{Name: "caplin/bad3-000000-000100-BlockRoot.seg"},
		{Name: "caplin/v1.1-000000-000100-BlockRoot.seg"},
	}
	typed := Preverified{Items: items}.Typed(snaptype.CaplinSnapshotTypes)

	names, total := droppedNames(items, typed.Items, 2)
	require.Equal(t, 3, total)
	require.Equal(t, []string{
		"caplin/bad1-000000-000100-BlockRoot.seg",
		"caplin/bad2-000000-000100-BlockRoot.seg",
	}, names)
}

// keepNewest is shared by the caplin and the generic branch, and it compares the
// versions it was given rather than re-deriving them from the stored item's name.
func TestKeepNewestPrefersHigherVersion(t *testing.T) {
	var best btree.Map[string, PreverifiedItem]
	var kept btree.Map[string, snaptype.Version]
	older := PreverifiedItem{Name: "v1.0-000000-000100-headers.seg", Hash: "old"}
	newer := PreverifiedItem{Name: "v1.1-000000-000100-headers.seg", Hash: "new"}

	keepNewest(&best, &kept, "000000-000100-headers.seg", older, version.V1_0)
	keepNewest(&best, &kept, "000000-000100-headers.seg", newer, version.V1_1)
	got, ok := best.Get("000000-000100-headers.seg")
	require.True(t, ok)
	require.Equal(t, newer, got)

	keepNewest(&best, &kept, "000000-000100-headers.seg", older, version.V1_0)
	got, _ = best.Get("000000-000100-headers.seg")
	require.Equal(t, newer, got, "an older version must not displace the one already stored")
}

func TestTypedKeepsCaplinTypedEntries(t *testing.T) {
	items := PreverifiedItems{
		{Name: "v1.1-000000-000100-beaconblocks.idx", Hash: "a"},
		{Name: "v1.1-000000-000100-beaconblocks.seg", Hash: "b"},
		{Name: "v1.1-000000-000100-blobsidecars.idx", Hash: "c"},
		{Name: "v1.1-000000-000100-blobsidecars.seg", Hash: "d"},
	}
	typed := Preverified{Items: items}.Typed(snaptype.CaplinSnapshotTypes)
	require.Equal(t, items, typed.Items)
}

func TestTypedKeepsRegisteredBlobIndexOnly(t *testing.T) {
	items := PreverifiedItems{
		{Name: "v1.1-000000-000050-blocksidecars.idx"},
		{Name: "v1.1-000000-000050-blocksidecars-extra.idx"},
	}

	typed := Preverified{Items: items}.Typed(snaptype.CaplinSnapshotTypes)
	require.Equal(t, PreverifiedItems{{Name: "v1.1-000000-000050-blocksidecars.idx"}}, typed.Items)
}

func TestNameToParts(t *testing.T) {
	type args struct {
		name string
		v    snaptype.Version
	}
	tests := []struct {
		name      string
		args      args
		wantBlock uint64
		wantErr   bool
	}{
		{
			"happy pass",
			args{
				name: "v1.0-asd-12-d",
				v:    version.ZeroVersion,
			},
			12,
			false,
		},
		{
			"happy pass with version",
			args{
				name: "v2.0-asd-12-d",
				v:    version.V2_0,
			},
			12,
			false,
		},
		{
			"happy pass && block in the end",
			args{
				name: "v1.0-asd-12",
				v:    version.ZeroVersion,
			},
			12,
			false,
		},
		{
			"version mismatch",
			args{
				name: "v1.0-asd-12",
				v:    version.V2_0,
			},
			0,
			true,
		},
		{
			"block parse error",
			args{
				name: "v1.0-asd-dd12",
				v:    version.ZeroVersion,
			},
			0,
			true,
		},
		{
			"bad name",
			args{
				name: "v1.0-dd12",
				v:    version.ZeroVersion,
			},
			0,
			true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotBlock, err := ExtractBlockFromName(tt.args.name, tt.args.v)
			if (err != nil) != tt.wantErr {
				t.Errorf("ExtractBlockFromName() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if gotBlock != tt.wantBlock {
				t.Errorf("ExtractBlockFromName() gotBlock = %v, want %v", gotBlock, tt.wantBlock)
			}
		})
	}
}

func TestMergeLimitCaplinTypesSkipPreverifiedScan(t *testing.T) {
	cfg := newCfg("mainnet", Preverified{Items: PreverifiedItems{
		{Name: "v1.0-000000-000500-headers.seg"},
		{Name: "v1.0-000000-000500-bodies.seg"},
		{Name: "v1.0-000000-000500-transactions.seg"},
	}})
	require.NotEmpty(t, cfg.PreverifiedParsed, "the scan must have something to scan for this to mean anything")

	for _, typ := range append(snaptype.CaplinSnapshotTypes, snaptype.CaplinStateSnapshotTypes...) {
		e := typ.Enum()
		require.True(t, snaptype.IsCaplinType(e), typ.Name())
		want := uint64(snaptype.CaplinMergeLimit)
		if e == snaptype.CaplinEnums.BeaconBlocks {
			want = snaptype.Erigon2MergeLimit
		}
		require.Equal(t, want, cfg.MergeLimit(e, false, 0), typ.Name())
		require.Equal(t, want, cfg.MergeLimit(e, false, 1_000_000), typ.Name())
	}

	require.Equal(t, uint64(snaptype.Erigon2MergeLimit), cfg.MergeLimit(snaptype.MinCoreEnum, false, 0),
		"core types must still resolve through the preverified scan")
}

// An epoch name counts its range in 1,024-block units, so its upper bound decodes differently from a
// decimal one printing the same digits.
func TestMaxBlockDecodesEpochNames(t *testing.T) {
	decimal := Preverified{Items: []PreverifiedItem{{Name: "v1.1-000000-000500-headers.seg"}}}
	got, err := decimal.MaxBlock(version.ZeroVersion)
	require.NoError(t, err)
	require.Equal(t, uint64(499_999), got)

	epoch := Preverified{Items: []PreverifiedItem{
		{Name: "v1.1-000000-000512-headers-ep.seg"},
		{Name: "v1.1-000512-000576-headers-ep.seg"},
		{Name: "v1.1-000000-000512-headers-ep.idx"},
	}}
	got, err = epoch.MaxBlock(version.ZeroVersion)
	require.NoError(t, err)
	require.Equal(t, uint64(576*1024-1), got)
}

func TestTypedDropsNameWithoutExtensionAfterLastSeparator(t *testing.T) {
	for _, name := range []string{
		"v1.0-000000-000500-headers",
		"v1.0-a.b-c-d",
		"v1-000000-000500-beaconblocks",
	} {
		t.Run(name, func(t *testing.T) {
			var typed Preverified
			require.NotPanics(t, func() {
				typed = Preverified{Items: PreverifiedItems{{Name: name, Hash: "aa"}}}.Typed(snaptype.CaplinSnapshotTypes)
			})
			require.Empty(t, typed.Items)
		})
	}
}

func TestMergeLimitSkipsUnregisteredStateType(t *testing.T) {
	cfg := newCfg("mainnet", Preverified{Items: PreverifiedItems{
		{Name: "domain/v1.0-caplin.0-32.seg"},
	}})

	require.NotPanics(t, func() {
		require.Equal(t, uint64(snaptype.Erigon2MergeLimit), cfg.MergeLimit(snaptype.MinCoreEnum+1, false, 0))
	})
}

func TestSetTomlRejectsMalformedToml(t *testing.T) {
	require.Error(t, SetToml("mainnet", []byte("<html>not toml</html>"), false))
}

func TestTypedReportsUnparsableRegisteredTypeNames(t *testing.T) {
	items := PreverifiedItems{
		{Name: "v1.1-bad-000050-blobsidecars.seg", Hash: "bad-from"},
		{Name: "v1.1-00a000-000100-beaconblocks.seg", Hash: "bad-from-digits"},
		{Name: "v1.1-000000-000100-BEACONBLOCKS.seg", Hash: "upper-case"},
		{Name: "v1.1-000000-000100-beaconblocks.seg", Hash: "ok"},
	}
	kept, drops := Preverified{Items: items}.typed(snaptype.CaplinSnapshotTypes)
	require.Equal(t, []PreverifiedItem{{Name: "v1.1-000000-000100-beaconblocks.seg", Hash: "ok"}}, kept)
	require.Equal(t, []string{
		"v1.1-bad-000050-blobsidecars.seg",
		"v1.1-00a000-000100-beaconblocks.seg",
		"v1.1-000000-000100-BEACONBLOCKS.seg",
	}, drops.unparsableNames)
}

func TestTypedDropsRootEntryWithInnerExtension(t *testing.T) {
	names := typedNames(t, PreverifiedItems{
		{Name: "v1.1-000000-000100-beaconblocks.seg.torrent", Hash: "torrent"},
		{Name: "v1.1-000000-000100-beaconblocks.seg", Hash: "seg"},
	})
	require.Equal(t, []string{"v1.1-000000-000100-beaconblocks.seg"}, names)
}

func TestTypedCountsUnknownTypeWithRegisteredSuffixAsUnreadable(t *testing.T) {
	items := PreverifiedItems{
		{Name: "v1.1-000000-000100-future-beaconblocks.seg", Hash: "unknown"},
		{Name: "v1.1-000000-000100-BLOCKSIDECARS.idx", Hash: "misspelled"},
		{Name: "v1.1-000000-000100-TRANSACTIONS-TO-BLOCK.idx", Hash: "misspelled-index"},
	}
	kept, drops := Preverified{Items: items}.typed(snaptype.CaplinSnapshotTypes)
	require.Empty(t, kept)
	require.Equal(t, 1, drops.unreadable)
	require.Equal(t, []string{
		"v1.1-000000-000100-BLOCKSIDECARS.idx",
		"v1.1-000000-000100-TRANSACTIONS-TO-BLOCK.idx",
	}, drops.unparsableNames)
}

func TestTypedReportsMalformedRangeByWholeTypeName(t *testing.T) {
	items := PreverifiedItems{
		{Name: "v1.1-bad-000050-TRANSACTIONS-TO-BLOCK.idx", Hash: "registered-index"},
		{Name: "caplin/v1.1-bad-000050-BlockRoot.seg", Hash: "registered-caplin"},
		{Name: "v1.1-bad-000050-future-beaconblocks.seg", Hash: "unknown"},
		{Name: "v1.1-bad-000050-TRANSACTIONS-TO-BLOCK.idx.torrent", Hash: "registered-index-inner-extension"},
		{Name: "v1.1-bad-000050-BlockRoot.future-kind.seg", Hash: "unknown-hyphenated-inner-extension"},
		{Name: "caplin/v1.1-000000-000050-BlockRoot.future-kind.seg", Hash: "unknown-caplin-inner-extension"},
		{Name: "v1.1-bad-000050-future.seg-backup", Hash: "unknown-hyphenated-extension"},
		{Name: "v1.1-bad-000050-beaconblocks.seg-backup", Hash: "registered-hyphenated-extension"},
		{Name: "caplin/archive-old/v1.1-bad-000050-BlockRoot.seg", Hash: "registered-caplin-hyphenated-dir"},
		{Name: "caplin/v1.1-future.0-32.idx-beaconblocks", Hash: "unknown-caplin-state-name"},
		{Name: "v1.1-future.0-32.idx-beaconblocks", Hash: "unknown-state-name"},
		{Name: "v1.1-beaconblocks.0-32.idx-backup", Hash: "registered-state-name-hyphenated-extension"},
		{Name: "caplin/v1.1-future.0-18446744073709551616.idx-beaconblocks", Hash: "unknown-caplin-state-name-overflow"},
		{Name: "v1.1-future.0-18446744073709551616.idx-beaconblocks", Hash: "unknown-state-name-overflow"},
		{Name: "caplin/v1.1-future.0-32.idx-beaconblocks.seg", Hash: "unknown-caplin-state-name-with-extension"},
		{Name: "caplin/v1.1-future.0-18446744073709551616.idx-beaconblocks.seg", Hash: "unknown-caplin-state-name-overflow-with-extension"},
		{Name: "v1.1-future.0-18446744073709551616.idx-beaconblocks.seg", Hash: "unknown-state-name-overflow-with-extension"},
		{Name: "v1.1-bad-000050-beaconblocks.seg-backup/", Hash: "unknown-trailing-slash"},
		{Name: "v1.1-000000-000050-beaconblocks.seg-backup/", Hash: "unknown-trailing-slash-valid-range"},
	}
	kept, drops := Preverified{Items: items}.typed(snaptype.CaplinSnapshotTypes)
	require.Empty(t, kept)
	require.Equal(t, 13, drops.unreadable)
	require.Equal(t, 6, drops.unparsable)
	require.Equal(t, []string{
		"v1.1-bad-000050-TRANSACTIONS-TO-BLOCK.idx",
		"caplin/v1.1-bad-000050-BlockRoot.seg",
		"v1.1-bad-000050-TRANSACTIONS-TO-BLOCK.idx.torrent",
		"v1.1-bad-000050-beaconblocks.seg-backup",
		"caplin/archive-old/v1.1-bad-000050-BlockRoot.seg",
		"v1.1-beaconblocks.0-32.idx-backup",
	}, drops.unparsableNames)
}

func TestTypedReportsMalformedStateRanges(t *testing.T) {
	for _, name := range []string{
		"caplin/v1.1-BlockRoot.bad-32.seg",
		"caplin/v1.1-BlockRoot.0--32.seg",
		"caplin/v1.1-BlockRoot.032.seg",
		"caplin/v1.1-BlockRoot.0---32.seg",
		"caplin/v1.1-BlockRoot.0-18446744073709551616.idx",
		"v1.1-BlockRoot.0-18446744073709551616.idx-backup",
		"v1.1-beaconblocks.0-18446744073709551616.idx-backup",
		"v1.1-transactions-to-block.0-18446744073709551616.idx",
	} {
		t.Run(name, func(t *testing.T) {
			kept, drops := Preverified{Items: PreverifiedItems{{Name: name}}}.typed(snaptype.CaplinSnapshotTypes)
			require.Empty(t, kept)
			require.Equal(t, []string{name}, drops.unparsableNames)
			require.Equal(t, 1, drops.unparsable)
			require.Zero(t, drops.unreadable)
		})
	}
}
