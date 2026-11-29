package state

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/state/statecfg"
)

const gapStepSize = 10

var (
	gapKey  = []byte("key1") // changes at 5, 19, 25 and lastTxNum
	gapKey2 = []byte("key2") // changes at 3 and 25
)

// fillGapDomain writes gapKey and gapKey2, then builds files for the first buildSteps steps and,
// if prune, removes their rows from the DB.
func fillGapDomain(t *testing.T, db kv.RwDB, d *Domain, buildSteps int, prune bool, lastTxNum uint64) {
	t.Helper()
	tx := mdbxtest.BeginRw(t, db)
	dt := d.beginForTests()
	w := dt.NewWriter(db)
	put := func(k []byte, txNum uint64, v, prev string) {
		require.NoError(t, w.PutWithPrev(k, []byte(v), txNum, []byte(prev)))
	}
	put(gapKey2, 3, "w3", "")
	put(gapKey, 5, "v5", "")
	put(gapKey, 19, "v19", "v5")
	put(gapKey, 25, "v25", "v19")
	put(gapKey2, 25, "w25", "w3")
	put(gapKey, lastTxNum, "v30", "v25")
	require.NoError(t, w.Flush(t.Context(), tx))
	w.Close()
	dt.Close()
	for step := range buildSteps {
		collateAndMergeOnce(t, d, tx, kv.Step(step), prune)
	}
	require.NoError(t, tx.Commit())
}

// gapView opens d with its values files visible up to domainEnd and its history files up to historyEnd.
func gapView(d *Domain, domainEnd, historyEnd uint64) *DomainRoTx {
	dv, _, _ := d.calcVisibleFiles(domainEnd)
	hv, hiv := d.History.calcVisibleFiles(historyEnd)
	dt := &DomainRoTx{}
	d.initFilesRo(dt, &HistoryRoTx{}, &InvertedIndexRoTx{}, dv, hv, hiv)
	return dt
}

type gapRead struct {
	key   []byte
	txNum uint64
	want  string // "" means a miss
}

func requireGapReads(t *testing.T, read func(k []byte, txNum uint64) ([]byte, bool, error), reads []gapRead) {
	t.Helper()
	for _, r := range reads {
		v, ok, err := read(r.key, r.txNum)
		require.NoError(t, err)
		if r.want == "" {
			assert.Falsef(t, ok, "%s at %d: want a miss, got %q", r.key, r.txNum, v)
			continue
		}
		if assert.Truef(t, ok, "%s at %d: want %q, got a miss", r.key, r.txNum, r.want) {
			assert.Equalf(t, r.want, string(v), "%s at %d", r.key, r.txNum)
		}
	}
}

// History files end at 20; the values files and the first DB row are at 30.
func TestHistorySeekMissesInFilesDBGap(t *testing.T) {
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, gapStepSize)
	fillGapDomain(t, db, d, 3, true, 30)
	dt := gapView(d, 30, 20)
	defer dt.Close()
	tx := beginRo(t, db)

	requireGapReads(t, func(k []byte, txNum uint64) ([]byte, bool, error) { return dt.ht.HistorySeek(k, txNum, tx) }, []gapRead{
		{gapKey, 19, "v5"},
		{gapKey, 20, ""},
		{gapKey, 29, ""},
		{gapKey, 30, "v25"},
		{gapKey2, 19, ""},
	})
}

func TestDomainGetAsOfMissesInFilesDBGap(t *testing.T) {
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, gapStepSize)
	fillGapDomain(t, db, d, 3, true, 30)
	dt := gapView(d, 30, 20)
	defer dt.Close()
	tx := beginRo(t, db)

	requireGapReads(t, func(k []byte, txNum uint64) ([]byte, bool, error) { return dt.GetAsOf(k, txNum, tx) }, []gapRead{
		{gapKey, 19, "v5"},
		{gapKey, 20, ""},
		{gapKey, 29, ""},
		{gapKey, 30, "v25"},
		{gapKey, 31, "v30"},
		{gapKey2, 19, ""},
		{gapKey2, 20, ""},
		{gapKey2, 29, ""},
		{gapKey2, 30, "w25"},
	})
}

func TestAggregatorGetAsOfCommitmentMissesInFilesDBGap(t *testing.T) {
	for _, v3 := range []bool{false, true} {
		t.Run(map[bool]string{false: "legacy", true: "v3records"}[v3], func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(v3))
			schema := statecfg.Schema
			statecfg.EnableHistoricalCommitment()
			t.Cleanup(func() { statecfg.Schema = schema })

			db, agg := testDbAndAggregatorv3(t, gapStepSize)
			d := agg.d[kv.CommitmentDomain]
			require.Equal(t, v3, d.CommitmentV3Records)
			fillGapDomain(t, db, d, 3, true, 30)

			at := agg.BeginFilesRo()
			defer at.Close()
			at.d[kv.CommitmentDomain].Close()
			at.d[kv.CommitmentDomain] = gapView(d, 30, 20)
			tx := beginRo(t, db)

			requireGapReads(t, func(k []byte, txNum uint64) ([]byte, bool, error) {
				return at.GetAsOf(kv.CommitmentDomain, k, txNum, tx)
			}, []gapRead{
				{gapKey, 19, "v5"},
				{gapKey, 20, ""},
				{gapKey, 29, ""},
				{gapKey, 30, "v25"},
				{gapKey, 31, "v30"},
				{gapKey2, 19, ""},
				{gapKey2, 20, ""},
				{gapKey2, 30, "w25"},
			})
		})
	}
}

// The DB holds every change after the values files end at 30, so its first row at 32 does not start a gap.
func TestDomainGetAsOfAnswersBeforeFirstDBRow(t *testing.T) {
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, gapStepSize)
	fillGapDomain(t, db, d, 3, true, 32)
	dt := gapView(d, 30, 20)
	defer dt.Close()
	tx := beginRo(t, db)

	requireGapReads(t, func(k []byte, txNum uint64) ([]byte, bool, error) { return dt.GetAsOf(k, txNum, tx) }, []gapRead{
		{gapKey, 29, ""},
		{gapKey, 30, "v25"},
		{gapKey, 31, "v25"},
		{gapKey, 33, "v30"},
		{gapKey2, 30, "w25"},
	})
}

// Every txNum is in the files or the DB, so each read gives the real value.
func TestHistoryReadsWithoutFilesDBGap(t *testing.T) {
	reads := []gapRead{
		{gapKey, 19, "v5"},
		{gapKey, 20, "v19"},
		{gapKey, 29, "v25"},
		{gapKey, 30, "v25"},
		{gapKey, 31, "v30"},
		{gapKey2, 19, "w3"},
		{gapKey2, 20, "w3"},
		{gapKey2, 29, "w25"},
		{gapKey2, 30, "w25"},
	}
	for _, c := range []struct {
		name                  string
		buildSteps            int
		prune                 bool
		domainEnd, historyEnd uint64
	}{
		{"db only", 0, true, 0, 0},
		{"files and db", 3, true, 30, 30},
		{"files only", 4, true, 40, 40},
		{"history files end early but the db keeps the rows", 3, false, 30, 20},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, gapStepSize)
			fillGapDomain(t, db, d, c.buildSteps, c.prune, 30)
			dt := gapView(d, c.domainEnd, c.historyEnd)
			defer dt.Close()
			tx := beginRo(t, db)

			requireGapReads(t, func(k []byte, txNum uint64) ([]byte, bool, error) { return dt.GetAsOf(k, txNum, tx) }, reads)
			v, ok, err := dt.GetAsOf(gapKey, 0, tx)
			require.NoError(t, err)
			require.False(t, ok, "%q", v)

			for _, r := range reads {
				v, ok, err := dt.ht.HistorySeek(r.key, r.txNum, tx)
				require.NoError(t, err)
				latest, _, _, err := dt.GetLatest(r.key, tx)
				require.NoError(t, err)
				if !ok {
					v = latest // no change at or after txNum: the value is the latest one
				}
				require.Equalf(t, r.want, string(v), "%s at %d", r.key, r.txNum)
			}
		})
	}
}
