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

package harness

import (
	"context"
	"time"

	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state"
	storagecomp "github.com/erigontech/erigon/node/components/storage"
)

// mockAggregator stands in for db/state.Aggregator below the storage
// Provider. Its accessor builds are no-op-success so the real Provider
// lifecycle can run against synthetic harness fixtures that a real E3
// index build would reject.
type mockAggregator struct{}

var _ storagecomp.StateAggregator = mockAggregator{}

func (mockAggregator) Files() []string          { return nil }
func (mockAggregator) OpenFolder(kv.RoDB) error { return nil }
func (mockAggregator) BuildMissedAccessors(context.Context, kv.RoDB, int, ...kv.BuildAccessorsOption) error {
	return nil
}
func (mockAggregator) LockCollation()   {}
func (mockAggregator) UnlockCollation() {}
func (mockAggregator) StepSize() uint64 { return 0 }
func (mockAggregator) WipeWritableShadowPast(context.Context, kv.TemporalRwTx, uint64) error {
	return nil
}
func (mockAggregator) DomainCompression(kv.Domain) seg.FileCompression { return seg.CompressNone }
func (mockAggregator) DisableDomain(kv.Domain)                         {}
func (mockAggregator) HistoryCompressions(kv.Domain) (seg.FileCompression, seg.FileCompression) {
	return seg.CompressNone, seg.CompressNone
}
func (mockAggregator) Unwind(uint64)            {}
func (mockAggregator) SetUnwindInProgress(bool) {}
func (mockAggregator) WaitForBuildAndMergeQuiescence(time.Duration) error {
	return nil
}
func (mockAggregator) DomainKVFilePathV4(kv.Domain, uint64, uint64) string { return "" }
func (mockAggregator) DomainKVFilePath(kv.Domain, kv.Step, kv.Step) string { return "" }
func (mockAggregator) BuildKVAccessors(context.Context, kv.Domain, string, string) (state.StagedAccessors, error) {
	return nil, nil
}
func (mockAggregator) HistoryFilePathV4(kv.Domain, uint64, uint64) string { return "" }
func (mockAggregator) EFFilePathV4(kv.Domain, uint64, uint64) string      { return "" }
func (mockAggregator) BuildHistoryAccessors(context.Context, kv.Domain, string, string, string) error {
	return nil
}

func (mockAggregator) BuildIndexAccessors(context.Context, kv.Domain, string, string) error {
	return nil
}

// noopDBEventNotifier is the harness stand-in for shards.Events — the
// Provider only forwards OnNewSnapshot through it, which the harness has
// no consumer for.
type noopDBEventNotifier struct{}

var _ dbservices.DBEventNotifier = noopDBEventNotifier{}

func (noopDBEventNotifier) OnNewSnapshot() {}
