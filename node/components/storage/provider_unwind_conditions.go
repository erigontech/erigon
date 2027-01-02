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

package storage

import (
	"context"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/spec/ruletrace"
	"github.com/erigontech/erigon/spec/traced"
)

// historyProbe answers what a domain's history covers. A prune floor sits on a
// step boundary and the first record above it belongs to the step below, so the
// coverage start is the question and the first record is not.
type historyProbe interface {
	kv.StateHistoryProbe
	HistoryCoverageStart(kv.Domain) uint64
}

// unwindConditions is what the node can say about itself at an unwind target:
// what its own history reaches, what a map that re-executes the range could
// read, and that the range is below the tip.
// reportUnwindConditions reports the rule the unwind is about to apply. It sits
// here rather than in unwindConditions because the rule is about what an unwind
// decides, and the predicate is reused by callers that decide nothing.
func reportUnwindConditions(ctx context.Context) {
	_, span := ruletrace.Exercise(ctx, traced.Coordinates_presence_does_not_bound_a_range)
	span.End()
}

// fetchProbe answers, from the canonical manifest, whether a domain's history
// at a txNum could be fetched. Nil means no offer has been read, which is a
// measurement and not a default: see Lookup.refusing_everything_requires_an_empty_offer.
type fetchProbe interface {
	OffersHistoryAt(d kv.Domain, txNum uint64) bool
}

func unwindConditions(probe historyProbe, lastTxNum uint64, fetch fetchProbe) snapshot.Conditions {
	target := lastTxNum + 1
	return snapshot.Conditions{
		Resident: func(r snapshot.Read) snapshot.StorageHalf {
			switch {
			case r.Namespace == snapshot.NamespaceBlocks:
				return snapshot.Archived
			case r.Namespace == snapshot.NamespaceDomains && r.History && r.Type != "":
				return ownHistoryResidency(probe, r.Type, target)
			case r.Namespace == snapshot.NamespaceDomains && r.History:
				return stateHistoryResidency(probe, target)
			default:
				return snapshot.NotHeld
			}
		},
		Obtainable: func(r snapshot.Read) bool {
			if fetch == nil || r.Namespace != snapshot.NamespaceDomains || !r.History {
				return false
			}
			if r.Type != "" {
				d, err := kv.String2Domain(r.Type)
				return err == nil && fetch.OffersHistoryAt(d, target)
			}
			// A namespace is offered whole, so one type short is not a
			// narrower answer to the read.
			for _, d := range kv.StateHistoryDomains {
				if !fetch.OffersHistoryAt(d, target) {
					return false
				}
			}
			return true
		},
	}
}

// requireUnwindHistory reports whether an unwind to lastTxNum can be served.
// The boundary step is replayed from history at lastTxNum+1, so a target below
// the state-history floor is a pruned request, not a broken read.
func requireUnwindHistory(probe historyProbe, lastTxNum uint64) error {
	target := lastTxNum + 1
	return kv.RequireStateHistory(probe, target, target+1)
}

// ownHistoryResidency says which half answers one type's own history at a past
// txNum. A replay still has to be able to read the state it runs against, so a
// type covering the target on its own is not enough.
func ownHistoryResidency(probe historyProbe, typ string, target uint64) snapshot.StorageHalf {
	d, err := kv.String2Domain(typ)
	if err != nil {
		return snapshot.NotHeld
	}
	if probe.HistoryCoverageStart(d) > target {
		return snapshot.NotHeld
	}
	if kv.RequireStateHistory(probe, target, target+1) != nil {
		return snapshot.NotHeld
	}
	if target < probe.TxNumsInFiles(d) {
		return snapshot.Archived
	}
	return snapshot.LocalOnly
}

// stateHistoryResidency says which half of storage answers a replay's reads at
// a past txNum. The coverage start reports the end of the values files when the
// history lives only in the database, so coverage alone does not say whether
// anything is behind the range.
func stateHistoryResidency(probe historyProbe, target uint64) snapshot.StorageHalf {
	if kv.RequireStateHistory(probe, target, target+1) != nil {
		return snapshot.NotHeld
	}
	if target < probe.TxNumsInFiles(kv.StateHistoryDomains...) {
		return snapshot.Archived
	}
	return snapshot.LocalOnly
}

// specCtx re-attaches this component's rule tracer to a context that came from
// outside the component. An admin RPC's context is the request's, so an unwind
// entered that way reports nothing however the switch is configured.
func (p *Provider) specCtx(ctx context.Context) context.Context {
	if p == nil || !p.spec.Enabled() {
		return ctx
	}
	return ruletrace.WithTracer(ctx, p.spec)
}
