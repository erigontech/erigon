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

package attester

import (
	"fmt"
	"sync"

	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/diagnostics/metrics"
)

type attesterMetrics struct {
	// valid counts the windows every gate passed in shadow mode.
	validated, valid, signed, banned metrics.Counter
	// replay times each block's execution, finalize a settlement's gates,
	// L1 reads and signature.
	replay, finalize metrics.Summary
}

var loadMetrics = sync.OnceValue(func() *attesterMetrics {
	return &attesterMetrics{
		validated: metrics.GetOrCreateCounter("eez_attester_blocks_validated_total"),
		valid:     metrics.GetOrCreateCounter("eez_attester_windows_validated_total"),
		banned:    metrics.GetOrCreateCounter("eez_attester_clients_banned_total"),
		signed:    metrics.GetOrCreateCounter("eez_attester_windows_signed_total"),
		replay:    metrics.GetOrCreateSummary("eez_attester_block_seconds"),
		finalize:  metrics.GetOrCreateSummary("eez_attester_finalize_seconds"),
	}
})

// rejections counts the requests rejected with code, but the refusals of
// normal operation.
func rejections(code codes.Code) metrics.Counter {
	return metrics.GetOrCreateCounter(fmt.Sprintf(`eez_attester_rejections_total{code=%q}`, code))
}
