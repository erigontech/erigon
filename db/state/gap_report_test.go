package state

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// The members either side of a hole are present and whole. A report naming them
// sends the reader to files that are not the problem; what settles it is the
// absent range and, for each file on disk that intersects it, why it was refused.
func TestGapReport_NamesTheAbsentRangeAndWhyTheFileWasRefused(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	all := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), all)
	generateCommitmentFile(t, agg.Dirs(), all)
	generateStandaloneIIFiles(t, agg.Dirs(), all)
	// The middle values file keeps its data and loses its btree accessor, so it
	// is on disk and cannot be read.
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapDomain, "v1.0-accounts.1-2.bt")))
	require.NoError(t, agg.OpenFolder(db))

	d := agg.d[kv.AccountsDomain]
	at := agg.BeginFilesRo()
	defer at.Close()

	report := gapReport(d.dirtyFiles, d.Accessors, nil, 3*alignStepSize, at.d[kv.AccountsDomain].files)
	require.NotEmpty(t, report, "a truncated list must say why it stops")
	require.Contains(t, report, "coverage stops at 10", "where coverage reaches, not the file that bounds it")
	require.Contains(t, report, "accounts.1-2.kv", "the file that would have continued it")
	require.Contains(t, report, "btindex", "why it was refused")
}

// A whole list has nothing to report.
func TestGapReport_SaysNothingAboutAContiguousList(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	all := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), all)
	generateCommitmentFile(t, agg.Dirs(), all)
	generateStandaloneIIFiles(t, agg.Dirs(), all)
	require.NoError(t, agg.OpenFolder(db))

	d := agg.d[kv.AccountsDomain]
	at := agg.BeginFilesRo()
	defer at.Close()

	require.Empty(t, gapReport(d.dirtyFiles, d.Accessors, nil, 3*alignStepSize, at.d[kv.AccountsDomain].files))
}

// The cap is already the consequence of whichever list cut it. A list whose own
// files are whole and simply reach above the cap has nothing wrong with it, and a
// report naming it is the fault the rule forbids.
func TestGapReport_SaysNothingAboutAListThatIsOnlyBehindTheCap(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	all := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), all)
	generateCommitmentFile(t, agg.Dirs(), all)
	generateStandaloneIIFiles(t, agg.Dirs(), all)
	require.NoError(t, agg.OpenFolder(db))

	d := agg.d[kv.AccountsDomain]
	at := agg.BeginFilesRo()
	defer at.Close()

	// Whole files, read under a cap one step below their end.
	visible := visibleFiles{}
	for _, f := range at.d[kv.AccountsDomain].files {
		if f.endTxNum <= 2*alignStepSize {
			visible = append(visible, f)
		}
	}
	require.Empty(t, gapReport(d.dirtyFiles, d.Accessors, nil, 2*alignStepSize, visible),
		"behind the cap is not holed")
}

// A file inside the range the node already covers, which it cannot read and
// which nothing wider supersedes, is the state no waiting fixes: the merge
// planner reads dirtyFiles and will rebuild the range, and the idle reconcile
// retires only what a visible file covers, so neither touches it. The coverage
// report is silent here by design — coverage does not stop — so this needs its
// own answer.
func TestUnusableReport_NamesAFileInsideCoverageThatCannotBeRead(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	all := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), all)
	generateCommitmentFile(t, agg.Dirs(), all)
	generateStandaloneIIFiles(t, agg.Dirs(), all)
	// A wider cover of a range the narrow files already hold, landed without
	// the accessor that would let it be read.
	cover := []testFileRange{{0, 2}}
	generateStateFiles(t, agg.Dirs(), cover)
	generateCommitmentFile(t, agg.Dirs(), cover)
	generateStandaloneIIFiles(t, agg.Dirs(), cover)
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapDomain, "v1.0-accounts.0-2.bt")))
	require.NoError(t, agg.OpenFolder(db))

	d := agg.d[kv.AccountsDomain]
	at := agg.BeginFilesRo()
	defer at.Close()
	visible := at.d[kv.AccountsDomain].files

	require.Empty(t, gapReport(d.dirtyFiles, d.Accessors, nil, 3*alignStepSize, visible),
		"coverage is whole: the gap report has nothing to say, which is why this case went unseen")

	// OpenFolder's own recompute was this file's first sighting.
	report := unusableReport(d.dirtyFiles, d.Accessors, nil, visible)
	require.Contains(t, report, "accounts.0-2.kv", "the file the node holds and cannot use")
	require.Contains(t, report, "btindex", "why it cannot be read")
}

// A file a wider one supersedes is unreadable on purpose, and one above the
// coverage end is simply not reached yet. Neither is this report's business.
func TestUnusableReport_SaysNothingAboutASupersededOrUnreachedFile(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	all := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), all)
	generateCommitmentFile(t, agg.Dirs(), all)
	generateStandaloneIIFiles(t, agg.Dirs(), all)
	// {0,2} covers {0,1} and {1,2}, and is readable, so those two are
	// superseded rather than broken.
	cover := []testFileRange{{0, 2}}
	generateStateFiles(t, agg.Dirs(), cover)
	generateCommitmentFile(t, agg.Dirs(), cover)
	generateStandaloneIIFiles(t, agg.Dirs(), cover)
	require.NoError(t, agg.OpenFolder(db))

	d := agg.d[kv.AccountsDomain]
	at := agg.BeginFilesRo()
	defer at.Close()

	require.Empty(t, unusableReport(d.dirtyFiles, d.Accessors, nil, at.d[kv.AccountsDomain].files))
}

// An accessor still being built is unreadable in exactly the way a stranded
// file is, so the first sighting must say nothing and the file must drop out
// again once it becomes readable.
func TestUnusableReport_StaysSilentOnAFirstSighting(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	all := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), all)
	generateCommitmentFile(t, agg.Dirs(), all)
	generateStandaloneIIFiles(t, agg.Dirs(), all)
	cover := []testFileRange{{0, 2}}
	generateStateFiles(t, agg.Dirs(), cover)
	generateCommitmentFile(t, agg.Dirs(), cover)
	generateStandaloneIIFiles(t, agg.Dirs(), cover)
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapDomain, "v1.0-accounts.0-2.bt")))
	require.NoError(t, agg.OpenFolder(db))

	d := agg.d[kv.AccountsDomain]
	at := agg.BeginFilesRo()
	defer at.Close()
	visible := at.d[kv.AccountsDomain].files

	d.dirtyFiles.Scan(func(item *FilesItem) bool {
		item.unusableSeen.Store(false)
		return true
	})

	require.Empty(t, unusableReport(d.dirtyFiles, d.Accessors, nil, visible),
		"a file seen unusable once may simply be waiting for the accessor being built for it")
	require.Contains(t, unusableReport(d.dirtyFiles, d.Accessors, nil, visible),
		"accounts.0-2.kv", "unusable across two recomputes is a condition, not a moment")
}
