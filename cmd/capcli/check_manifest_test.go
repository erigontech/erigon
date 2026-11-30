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

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
)

func TestCaplinCheckManifestReportsIssues(t *testing.T) {
	manifest := writeCaplinCheckManifest(t, slices.Concat(
		manifestPair(snaptype.BeaconBlocks, 0, 10_000), manifestPair(snaptype.BeaconBlocks, 9_000, 20_000),
		manifestPair(snaptype.BlobSidecars, 0, 10_000), manifestPair(snaptype.BlobSidecars, 20_000, 30_000),
		manifestPair(snaptype.StateRoot, 0, 100_000), manifestPair(snaptype.StateEvents, 0, 100_000),
		manifestPair(snaptype.EpochData, 0, 90_000),
		[]string{"caplin/v1.1-000000-000100-BlockProposers.seg"},
	))

	var output bytes.Buffer
	app := &cli.Command{Name: "capcli", Commands: commands(), Writer: &output, ErrWriter: &output}
	err := app.Run(t.Context(), []string{"capcli", "seg", "check-manifest", manifest})
	require.Error(t, err)
	require.Equal(t, "manifest "+manifest+"\n"+
		"family        table      files largest span\n"+
		"beacon_blocks -          4     "+snaptype.BeaconBlocks.FileName(version.V1_1, 9_000, 20_000)+" 11000\n"+
		"blob_sidecars -          4     "+snaptype.BlobSidecars.FileName(version.V1_1, 0, 10_000)+" 10000\n"+
		"beacon_state  EpochData  2     "+snaptype.EpochData.FileName(version.V1_1, 0, 90_000)+" 90000\n"+
		"beacon_state  StateEvents 2     "+snaptype.StateEvents.FileName(version.V1_1, 0, 100_000)+" 100000\n"+
		"beacon_state  StateRoot  2     "+snaptype.StateRoot.FileName(version.V1_1, 0, 100_000)+" 100000\n"+
		"gaps\n"+
		"  blob_sidecars 10000..20000\n"+
		"overlaps\n"+
		"  beacon_blocks 9000..10000\n"+
		"state table differences\n"+
		"  EpochData end 90000, common end 100000; boundaries 0..90000, common 0..100000\n"+
		"unregistered\n"+
		"  caplin/v1.1-000000-000100-BlockProposers.seg\n"+
		"invalid\n", output.String())

	var jsonOutput bytes.Buffer
	jsonApp := &cli.Command{Name: "capcli", Commands: commands(), Writer: &jsonOutput, ErrWriter: &jsonOutput}
	err = jsonApp.Run(t.Context(), []string{"capcli", "seg", "check-manifest", manifest, "--json"})
	require.Error(t, err)
	var report map[string]any
	require.NoError(t, json.Unmarshal(jsonOutput.Bytes(), &report))
	require.Len(t, report["gaps"], 1)
	require.Len(t, report["overlaps"], 1)
	require.Len(t, report["unregistered"], 1)
	require.Len(t, report["state_table_differences"], 1)
}

func TestCaplinCheckManifestClean(t *testing.T) {
	manifest := writeCaplinCheckManifest(t, slices.Concat(
		manifestPair(snaptype.BeaconBlocks, 0, 10_000), manifestPair(snaptype.BeaconBlocks, 10_000, 20_000),
		manifestPair(snaptype.BlobSidecars, 10_000, 20_000),
		manifestPair(snaptype.StateRoot, 0, 10_000), manifestPair(snaptype.EpochData, 0, 10_000),
		manifestPair(snaptype.StateEvents, 0, 10_000),
	))

	var output bytes.Buffer
	app := &cli.Command{Name: "capcli", Commands: commands(), Writer: &output, ErrWriter: &output}
	require.NoError(t, app.Run(t.Context(), []string{"capcli", "seg", "check-manifest", manifest}))
	require.Contains(t, output.String(), "valid\n")
}

func TestCaplinCheckManifestDifferentStateEndFails(t *testing.T) {
	manifest := writeCaplinCheckManifest(t, slices.Concat(
		manifestPair(snaptype.BeaconBlocks, 0, 10_000), manifestPair(snaptype.BlobSidecars, 0, 10_000),
		manifestPair(snaptype.StateRoot, 0, 100_000), manifestPair(snaptype.StateEvents, 0, 100_000),
		manifestPair(snaptype.EpochData, 0, 90_000),
	))

	var output bytes.Buffer
	app := &cli.Command{Name: "capcli", Commands: commands(), Writer: &output, ErrWriter: &output}
	err := app.Run(t.Context(), []string{"capcli", "seg", "check-manifest", manifest})
	require.Error(t, err)
	require.Contains(t, output.String(), "EpochData end 90000, common end 100000")
	require.Contains(t, output.String(), "invalid\n")
}

func writeCaplinCheckManifest(t *testing.T, names []string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "manifest.toml")
	data := make([]byte, 0, len(names)*80)
	for i, name := range names {
		data = fmt.Appendf(data, "'%s' = '%040d'\n", name, i+1)
	}
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}

func runManifestReview(t *testing.T, names ...string) (caplinManifestReport, error) {
	t.Helper()
	var output bytes.Buffer
	app := &cli.Command{Name: "capcli", Commands: commands(), Writer: &output}
	err := app.Run(t.Context(), []string{"capcli", "seg", "check-manifest", writeCaplinCheckManifest(t, names), "--json"})
	var report caplinManifestReport
	require.NoError(t, json.Unmarshal(output.Bytes(), &report))
	return report, err
}

func TestManifestNestedCoverage(t *testing.T) {
	report, err := runManifestReview(t, slices.Concat(
		manifestPair(snaptype.BeaconBlocks, 0, 100), manifestPair(snaptype.BeaconBlocks, 20, 30),
		manifestPair(snaptype.BeaconBlocks, 50, 125), manifestPair(snaptype.StateEvents, 0, 100),
	)...)
	want := []caplinManifestRange{
		{Family: "beacon_blocks", From: 20, To: 30},
		{Family: "beacon_blocks", From: 50, To: 100},
	}
	if err == nil || len(report.Gaps) != 0 || !slices.Equal(report.Overlaps, want) {
		t.Fatalf("continuous blocks: gaps=%v overlaps=%v err=%v", report.Gaps, report.Overlaps, err)
	}
}

func TestManifestDuplicateBoundaries(t *testing.T) {
	report, err := runManifestReview(t, slices.Concat(
		manifestPair(snaptype.BeaconBlocks, 0, 100), manifestPair(snaptype.StateEvents, 0, 100),
		manifestPair(snaptype.StateRoot, 0, 100), []string{snaptype.StateRoot.FileName(version.V1_0, 0, 100)},
	)...)
	require.NoError(t, err)
	require.Len(t, report.Overlaps, 1)
	if len(report.StateTableDifferences) != 0 {
		t.Fatalf("same boundaries: differences=%v", report.StateTableDifferences)
	}
}

func TestManifestCommonEnd(t *testing.T) {
	report, err := runManifestReview(t, slices.Concat(
		manifestPair(snaptype.BeaconBlocks, 0, 200), manifestPair(snaptype.PtcWindowTable, 0, 100),
		manifestPair(snaptype.StateRoot, 0, 200),
		manifestPair(snaptype.StateEvents, 0, 150), manifestPair(snaptype.StateEvents, 150, 200),
	)...)
	require.Error(t, err)
	var shortTables []string
	for _, diff := range report.StateTableDifferences {
		if diff.End != diff.CommonEnd {
			shortTables = append(shortTables, fmt.Sprintf("%s=%d (common %d)", diff.Table, diff.End, diff.CommonEnd))
		}
	}
	if !slices.Equal(shortTables, []string{"PtcWindow=100 (common 200)"}) {
		t.Fatalf("end outliers=%v", shortTables)
	}
}

func TestManifestIndexOnlyTable(t *testing.T) {
	report, err := runManifestReview(t, slices.Concat(
		manifestPair(snaptype.BeaconBlocks, 0, 100), manifestPair(snaptype.StateEvents, 0, 100),
		[]string{snaptype.StateRoot.IdxFileName(version.V1_1, 0, 100)},
	)...)
	require.Len(t, report.Groups, 3)
	if err == nil || len(report.StateTableDifferences) == 0 {
		t.Fatalf("StateRoot has no segment: end differences=%v err=%v", report.StateTableDifferences, err)
	}
}

func TestManifestTorrentCount(t *testing.T) {
	stateFiles := manifestPair(snaptype.StateEvents, 0, 100)
	report, err := runManifestReview(t, slices.Concat(manifestPair(snaptype.BeaconBlocks, 0, 100), stateFiles, []string{stateFiles[0] + ".torrent"})...)
	require.NoError(t, err)
	require.Len(t, report.Groups, 2)
	if got := report.Groups[1].Files; got != 2 {
		t.Fatalf("segment and index: want 2 snapshot files, got %d", got)
	}
}

func TestManifestReversedRange(t *testing.T) {
	report, _ := runManifestReview(t,
		snaptype.StateRoot.FileName(version.V1_1, 0, 100),
		"v1.1-000000110-000000100-StateRoot.seg",
	)
	require.Len(t, report.Groups, 1)
	if got := report.Groups[0].LargestSpan; got != 100 {
		t.Fatalf("largest valid span: want 100, got %d", got)
	}
}

func TestManifestRegisteredELType(t *testing.T) {
	const name = "v1.0-000000-000100-headers.seg"
	info, _, ok := snaptype.ParseFileName("", name)
	require.True(t, ok)
	require.NotNil(t, info.Type)
	report, err := runManifestReview(t, slices.Concat(
		manifestPair(snaptype.BeaconBlocks, 0, 100), manifestPair(snaptype.StateEvents, 0, 100),
		[]string{name, "bad-name", "caplin/v1.1-000000-000100-BlockProposers.seg"},
	)...)
	require.NoError(t, err)
	if slices.Contains(report.Unregistered, name) {
		t.Fatalf("registered type %s listed as unregistered", info.Type.Name())
	}
}

func manifestPair(typ snaptype.SnapType, from, to uint64) []string {
	return []string{typ.FileName(version.V1_1, from, to), typ.IdxFileName(version.V1_1, from, to)}
}

func TestManifestMissingPrefix(t *testing.T) {
	for _, tt := range []struct {
		name  string
		files []string
		gap   caplinManifestRange
	}{
		{"blocks", slices.Concat(manifestPair(snaptype.BeaconBlocks, 10, 100), manifestPair(snaptype.StateEvents, 0, 100)), caplinManifestRange{Family: "beacon_blocks", To: 10}},
		{"state events", slices.Concat(manifestPair(snaptype.BeaconBlocks, 0, 100), manifestPair(snaptype.StateEvents, 10, 100)), caplinManifestRange{Family: "beacon_state", Table: "StateEvents", To: 10}},
		{"state table", slices.Concat(manifestPair(snaptype.BeaconBlocks, 0, 100), manifestPair(snaptype.StateEvents, 0, 100), manifestPair(snaptype.StateRoot, 10, 100)), caplinManifestRange{Family: "beacon_state", Table: "StateRoot", To: 10}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			report, err := runManifestReview(t, tt.files...)
			require.Error(t, err)
			require.Equal(t, []caplinManifestRange{tt.gap}, report.Gaps)
		})
	}
}

func TestManifestMissingRequiredCoverage(t *testing.T) {
	for _, tt := range []struct {
		name    string
		files   []string
		missing string
	}{
		{"empty", nil, "beacon_blocks\n  StateEvents"},
		{"EL only", []string{"v1.0-000000-000100-headers.seg", "erigondb.toml"}, "beacon_blocks\n  StateEvents"},
		{"no blocks", manifestPair(snaptype.StateEvents, 0, 100), "beacon_blocks"},
		{"no state events", slices.Concat(manifestPair(snaptype.BeaconBlocks, 0, 100), manifestPair(snaptype.StateRoot, 0, 100)), "StateEvents"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var output bytes.Buffer
			app := &cli.Command{Name: "capcli", Commands: commands(), Writer: &output}
			err := app.Run(t.Context(), []string{"capcli", "seg", "check-manifest", writeCaplinCheckManifest(t, tt.files)})
			require.Error(t, err)
			require.Contains(t, output.String(), "missing required coverage\n  "+tt.missing+"\n")
		})
	}
}

func TestManifestDifferentStateBoundaries(t *testing.T) {
	report, err := runManifestReview(t, slices.Concat(
		manifestPair(snaptype.BeaconBlocks, 0, 100),
		manifestPair(snaptype.StateEvents, 0, 20), manifestPair(snaptype.StateEvents, 20, 100),
		manifestPair(snaptype.StateRoot, 0, 50), manifestPair(snaptype.StateRoot, 50, 100),
	)...)
	require.NoError(t, err)
	require.Equal(t, []caplinManifestStateDifference{{
		Table: "StateRoot", End: 100, CommonEnd: 100,
		Boundaries: []string{"0..50", "50..100"}, CommonBoundary: []string{"0..20", "20..100"},
	}}, report.StateTableDifferences)
}

func TestManifestUnpairedFiles(t *testing.T) {
	blocks := manifestPair(snaptype.BeaconBlocks, 0, 100)
	for _, tt := range []struct {
		name string
		file string
	}{
		{"segment without index", snaptype.BeaconBlocks.FileName(version.V1_1, 100, 200)},
		{"orphan index", snaptype.BeaconBlocks.IdxFileName(version.V1_1, 100, 200)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			manifest := writeCaplinCheckManifest(t, slices.Concat(blocks, manifestPair(snaptype.StateEvents, 0, 100), []string{tt.file}))
			var output bytes.Buffer
			app := &cli.Command{Name: "capcli", Commands: commands(), Writer: &output}
			err := app.Run(t.Context(), []string{"capcli", "seg", "check-manifest", manifest})
			require.Error(t, err)
			require.Contains(t, output.String(), "unpaired files\n  "+tt.file+"\n")
		})
	}
}

func TestManifestIgnoresNonCaplinFiles(t *testing.T) {
	report, err := runManifestReview(t, slices.Concat(
		manifestPair(snaptype.BeaconBlocks, 0, 100), manifestPair(snaptype.StateEvents, 0, 100),
		[]string{"erigondb.toml", "bad-name", "v1.0-000000-000100-headers.seg", "caplin/v1.1-000000-000100-BlockProposers.seg"},
	)...)
	require.NoError(t, err)
	require.Equal(t, []string{"caplin/v1.1-000000-000100-BlockProposers.seg"}, report.Unregistered)
}

func TestManifestPartialOverlapInvalid(t *testing.T) {
	report, err := runManifestReview(t, slices.Concat(
		manifestPair(snaptype.BeaconBlocks, 0, 100), manifestPair(snaptype.BeaconBlocks, 50, 150),
		manifestPair(snaptype.StateEvents, 0, 150),
	)...)
	require.Len(t, report.Overlaps, 1)
	require.Error(t, err)
}
