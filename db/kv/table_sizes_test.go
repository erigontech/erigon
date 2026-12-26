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

package kv

import (
	"testing"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"
)

const tableSizeTestLabel Label = "test-table-sizes"

func tableSizeMetric(t *testing.T, table string) float64 {
	t.Helper()
	return dbTableSizeBytes.WithLabelValues(string(tableSizeTestLabel), table).GetValue()
}

func TestReportTableSizesUpdatesMetricsBelowThreshold(t *testing.T) {
	dbTableSizeBytes.Reset()
	t.Cleanup(dbTableSizeBytes.Reset)

	mib := (1 * datasize.MB).Bytes()
	tests := []struct {
		name string
		size uint64
	}{
		{"above threshold", 8 * mib},
		{"below threshold", mib / 2},
		{"zero", 0},
		{"grows back above threshold", 2 * mib},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reportTableSizes(tableSizeTestLabel, []TableSize{{Name: "SmallTable", Size: tt.size}}, false)
			require.Equal(t, float64(tt.size), tableSizeMetric(t, "SmallTable"))
		})
	}
}

func TestReportTableSizesLogThreshold(t *testing.T) {
	dbTableSizeBytes.Reset()
	t.Cleanup(dbTableSizeBytes.Reset)

	mib := (1 * datasize.MB).Bytes()
	got := reportTableSizes(tableSizeTestLabel, []TableSize{
		{Name: "BigTable", Size: 2 * mib},
		{Name: "SmallTable", Size: mib / 2},
	}, true)
	require.Contains(t, got, "BigTable")
	require.NotContains(t, got, "SmallTable")
}
