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
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
)

type caplinManifestGroup struct {
	Family      string `json:"family"`
	Table       string `json:"table,omitempty"`
	Files       int    `json:"files"`
	LargestFile string `json:"largest_file"`
	LargestSpan uint64 `json:"largest_span"`
	ranges      []snapshotsync.CaplinRange
}

type caplinManifestGroupKey struct {
	family snapshotsync.CaplinFileFamily
	table  string
}

type caplinManifestPairKey struct {
	dir       string
	indexName string
	span      snapshotsync.CaplinRange
	isIndex   bool
}

type caplinManifestRange struct {
	Family string `json:"family"`
	Table  string `json:"table,omitempty"`
	From   uint64 `json:"from"`
	To     uint64 `json:"to"`
}

type caplinManifestStateDifference struct {
	Table          string   `json:"table"`
	End            uint64   `json:"end"`
	CommonEnd      uint64   `json:"common_end"`
	Boundaries     []string `json:"boundaries"`
	CommonBoundary []string `json:"common_boundaries"`
}

type caplinManifestReport struct {
	Groups                []caplinManifestGroup           `json:"groups"`
	Gaps                  []caplinManifestRange           `json:"gaps"`
	Overlaps              []caplinManifestRange           `json:"overlaps"`
	Malformed             []caplinManifestRange           `json:"malformed"`
	StateTableDifferences []caplinManifestStateDifference `json:"state_table_differences"`
	Unregistered          []string                        `json:"unregistered"`
	Unpaired              []string                        `json:"unpaired"`
	MissingRequired       []string                        `json:"missing_required"`
	partialOverlap        bool
}

func caplinCheckManifestCommand() *cli.Command {
	return &cli.Command{
		Name:        "check-manifest",
		Usage:       "check a Caplin snapshot manifest; reads the TOML only without the datadir lock",
		Description: "Reads and checks the supplied Caplin manifest for gaps, overlaps, state-table differences, and unregistered files. It does not open or change a datadir and does not take a lock.",
		ArgsUsage:   "<toml>",
		Flags:       []cli.Flag{&cli.BoolFlag{Name: "json", Usage: "write JSON"}},
		Action:      runCaplinCheckManifest,
	}
}

func runCaplinCheckManifest(_ context.Context, cmd *cli.Command) error {
	if cmd.Args().Len() != 1 {
		return errors.New("caplin seg check-manifest requires one TOML file")
	}
	path := cmd.Args().First()
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read manifest: %w", err)
	}
	items, err := snapcfg.ParseToml(data)
	if err != nil {
		return fmt.Errorf("parse manifest: %w", err)
	}
	report := checkCaplinManifest(items)
	writer := cmd.Writer
	if cmd.Bool("json") {
		if err := json.NewEncoder(writer).Encode(report); err != nil {
			return err
		}
	} else {
		formatCaplinManifestReport(writer, path, report)
	}
	if report.invalid() {
		return errors.New("invalid Caplin manifest")
	}
	return nil
}

func checkCaplinManifest(items snapcfg.PreverifiedItems) caplinManifestReport {
	report := caplinManifestReport{
		Groups:                make([]caplinManifestGroup, 0),
		Gaps:                  make([]caplinManifestRange, 0),
		Overlaps:              make([]caplinManifestRange, 0),
		Malformed:             make([]caplinManifestRange, 0),
		StateTableDifferences: make([]caplinManifestStateDifference, 0),
		Unregistered:          make([]string, 0),
		Unpaired:              make([]string, 0),
		MissingRequired:       make([]string, 0),
	}
	groups := make(map[caplinManifestGroupKey]*caplinManifestGroup)
	pairs := make(map[caplinManifestPairKey][]string)
	for _, item := range items {
		info, _, _ := snaptype.ParseFileName("", item.Name)
		if info.Ext != ".seg" && info.Ext != ".idx" {
			continue
		}
		file, ok := snapshotsync.CaplinFileInfo(item.Name, info)
		isIndex := info.Ext == ".idx"
		if !ok || info.Type == nil && !isIndex {
			if info.Type == nil && strings.HasPrefix(item.Name, "caplin/") {
				report.Unregistered = append(report.Unregistered, item.Name)
			}
			continue
		}
		family := caplinManifestFamily(file.Family)
		table := ""
		if file.Family == snapshotsync.CaplinStates {
			table = info.Type.Name()
		}
		if file.From >= file.To {
			report.Malformed = append(report.Malformed, caplinManifestRange{Family: family, Table: table, From: file.From, To: file.To})
			continue
		}
		fileRange := snapshotsync.CaplinRange{From: file.From, To: file.To}
		pair := caplinManifestPairKey{dir: info.Dir(), indexName: info.TypeString, span: fileRange, isIndex: isIndex}
		if !isIndex {
			pair.indexName = info.Type.Indexes()[0].Name
		}
		pairs[pair] = append(pairs[pair], item.Name)
		key := caplinManifestGroupKey{family: file.Family, table: table}
		group := groups[key]
		if group == nil {
			group = &caplinManifestGroup{Family: family, Table: table}
			groups[key] = group
		}
		group.Files++
		if !isIndex {
			group.ranges = append(group.ranges, fileRange)
			span := file.To - file.From
			if group.LargestFile == "" || span > group.LargestSpan || span == group.LargestSpan && item.Name < group.LargestFile {
				group.LargestFile = item.Name
				group.LargestSpan = span
			}
		} else if group.LargestFile == "" {
			group.LargestFile = item.Name
		}
	}
	slices.SortFunc(report.Unregistered, cmp.Compare)
	for pair, names := range pairs {
		pair.isIndex = !pair.isIndex
		if _, ok := pairs[pair]; !ok {
			report.Unpaired = append(report.Unpaired, names...)
		}
	}
	slices.Sort(report.Unpaired)
	for _, key := range []caplinManifestGroupKey{
		{family: snapshotsync.CaplinBlocks},
		{family: snapshotsync.CaplinStates, table: snaptype.StateEvents.Name()},
	} {
		if group := groups[key]; group == nil || len(group.ranges) == 0 {
			report.MissingRequired = append(report.MissingRequired, cmp.Or(key.table, caplinManifestFamily(key.family)))
		}
	}

	groupKeys := slices.SortedFunc(maps.Keys(groups), func(a, b caplinManifestGroupKey) int {
		return cmp.Or(cmp.Compare(a.family, b.family), cmp.Compare(a.table, b.table))
	})
	stateGroups := make([]caplinManifestGroup, 0)
	for _, key := range groupKeys {
		group := *groups[key]
		scan := snapshotsync.ScanCaplinRanges(group.ranges)
		if key.family != snapshotsync.CaplinSidecars && len(scan.Covered) != 0 && scan.Covered[0].From != 0 {
			report.Gaps = append(report.Gaps, caplinManifestRange{Family: group.Family, Table: group.Table, To: scan.Covered[0].From})
		}
		for _, gap := range scan.Gaps {
			report.Gaps = append(report.Gaps, caplinManifestRange{Family: group.Family, Table: group.Table, From: gap.From, To: gap.To})
		}
		for _, overlap := range scan.Overlaps {
			report.Overlaps = append(report.Overlaps, caplinManifestRange{Family: group.Family, Table: group.Table, From: overlap.From, To: overlap.To})
		}
		sorted := slices.Clone(group.ranges)
		slices.SortFunc(sorted, func(a, b snapshotsync.CaplinRange) int {
			return cmp.Or(cmp.Compare(a.From, b.From), cmp.Compare(a.To, b.To))
		})
		if len(snapshotsync.ScanCaplinRanges(slices.Compact(sorted)).Overlaps) != 0 {
			report.partialOverlap = true
		}
		if group.Family == "beacon_state" {
			stateGroups = append(stateGroups, group)
		}
		report.Groups = append(report.Groups, group)
	}
	stateDifferences(&report, stateGroups)
	return report
}

func caplinManifestFamily(family snapshotsync.CaplinFileFamily) string {
	switch family {
	case snapshotsync.CaplinBlocks:
		return "beacon_blocks"
	case snapshotsync.CaplinSidecars:
		return "blob_sidecars"
	default:
		return "beacon_state"
	}
}

func stateDifferences(report *caplinManifestReport, groups []caplinManifestGroup) {
	if len(groups) < 2 {
		return
	}
	ends := make(map[uint64]int)
	groupEnds := make(map[string]uint64, len(groups))
	groupBoundaries := make(map[string][]string, len(groups))
	for _, group := range groups {
		slices.SortFunc(group.ranges, func(a, b snapshotsync.CaplinRange) int {
			return cmp.Or(cmp.Compare(a.From, b.From), cmp.Compare(a.To, b.To))
		})
		parts := make([]string, 0, len(group.ranges))
		end := uint64(0)
		for i, item := range group.ranges {
			if i > 0 && item == group.ranges[i-1] {
				continue
			}
			parts = append(parts, fmt.Sprintf("%d..%d", item.From, item.To))
			end = max(end, item.To)
		}
		ends[end]++
		groupEnds[group.Table] = end
		groupBoundaries[group.Table] = parts
	}
	commonEnd := uint64(0)
	commonEndCount := 0
	for end, count := range ends {
		if count > commonEndCount || count == commonEndCount && end > commonEnd {
			commonEnd = end
			commonEndCount = count
		}
	}
	signatures := make(map[string]int)
	var commonBoundary string
	commonParts := []string{}
	commonCount := 0
	for _, group := range groups {
		if groupEnds[group.Table] != commonEnd {
			continue
		}
		value := strings.Join(groupBoundaries[group.Table], ",")
		signatures[value]++
		count := signatures[value]
		if commonCount == 0 || count > commonCount || count == commonCount && value < commonBoundary {
			commonBoundary, commonCount, commonParts = value, count, groupBoundaries[group.Table]
		}
	}
	for _, group := range groups {
		end := groupEnds[group.Table]
		boundaries := groupBoundaries[group.Table]
		if end == commonEnd && strings.Join(boundaries, ",") == commonBoundary {
			continue
		}
		report.StateTableDifferences = append(report.StateTableDifferences, caplinManifestStateDifference{
			Table:          group.Table,
			End:            end,
			CommonEnd:      commonEnd,
			Boundaries:     boundaries,
			CommonBoundary: commonParts,
		})
	}
	slices.SortFunc(report.StateTableDifferences, func(a, b caplinManifestStateDifference) int { return cmp.Compare(a.Table, b.Table) })
}

func (r caplinManifestReport) invalid() bool {
	if len(r.Gaps) != 0 || r.partialOverlap || len(r.Malformed) != 0 || len(r.Unpaired) != 0 || len(r.MissingRequired) != 0 {
		return true
	}
	for _, difference := range r.StateTableDifferences {
		if difference.End != difference.CommonEnd {
			return true
		}
	}
	return false
}

func formatCaplinManifestReport(writer io.Writer, path string, report caplinManifestReport) {
	fmt.Fprintf(writer, "manifest %s\n", path)
	fmt.Fprintln(writer, "family        table      files largest span")
	for _, group := range report.Groups {
		fmt.Fprintf(writer, "%-13s %-10s %d     %s %d\n", group.Family, cmp.Or(group.Table, "-"), group.Files, group.LargestFile, group.LargestSpan)
	}
	formatCaplinManifestRanges(writer, "gaps", report.Gaps)
	formatCaplinManifestRanges(writer, "overlaps", report.Overlaps)
	if len(report.Malformed) != 0 {
		formatCaplinManifestRanges(writer, "malformed", report.Malformed)
	}
	fmt.Fprintln(writer, "state table differences")
	if len(report.StateTableDifferences) == 0 {
		fmt.Fprintln(writer, "  none")
	} else {
		for _, difference := range report.StateTableDifferences {
			fmt.Fprintf(writer, "  %s end %d, common end %d; boundaries %s, common %s\n", difference.Table, difference.End, difference.CommonEnd, strings.Join(difference.Boundaries, ","), strings.Join(difference.CommonBoundary, ","))
		}
	}
	fmt.Fprintln(writer, "unregistered")
	if len(report.Unregistered) == 0 {
		fmt.Fprintln(writer, "  none")
	} else {
		for _, name := range report.Unregistered {
			fmt.Fprintf(writer, "  %s\n", name)
		}
	}
	if len(report.Unpaired) != 0 {
		fmt.Fprintln(writer, "unpaired files\n  "+strings.Join(report.Unpaired, "\n  "))
	}
	if len(report.MissingRequired) != 0 {
		fmt.Fprintln(writer, "missing required coverage\n  "+strings.Join(report.MissingRequired, "\n  "))
	}
	if report.invalid() {
		fmt.Fprintln(writer, "invalid")
	} else {
		fmt.Fprintln(writer, "valid")
	}
}

func formatCaplinManifestRanges(writer io.Writer, label string, ranges []caplinManifestRange) {
	fmt.Fprintln(writer, label)
	if len(ranges) == 0 {
		fmt.Fprintln(writer, "  none")
		return
	}
	for _, item := range ranges {
		if item.Table == "" {
			fmt.Fprintf(writer, "  %s %d..%d\n", item.Family, item.From, item.To)
		} else {
			fmt.Fprintf(writer, "  %s %s %d..%d\n", item.Family, item.Table, item.From, item.To)
		}
	}
}
