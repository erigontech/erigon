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
	"fmt"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/spec/ruletrace"
	"github.com/erigontech/erigon/spec/traced"
)

// spec:Lookup.Recourse
// spec:Lookup.recourse
// spec:Lookup.only_an_optional_namespace_may_be_disabled
// spec:Lookup.a_private_holding_is_an_advertise_horizon_of_zero
//
// withdrawNamespaces takes a namespace out of the offer and out of production.
// It runs before the files go, so a consumer is never left holding a name whose
// supplier has already dropped it.
func (p *Provider) withdrawNamespaces(namespaces []string) {
	if len(namespaces) == 0 || p.Inventory == nil {
		return
	}
	for _, ns := range namespaces {
		d := p.Inventory.Disposition(ns)
		d.Advertise = snapshot.NoHorizon
		d.Produce = snapshot.NoHorizon
		p.Inventory.SetDisposition(ns, d)
		if p.logger != nil {
			p.logger.Warn("[storage] namespace turned off: its invalidated range can be neither produced nor obtained",
				"namespace", ns)
		}
	}
}

// spec:Lookup.Recourse
// spec:Lookup.recourse
//
// stopProducing turns off the domains a disabled namespace carries. Withdrawing
// the offer stops peers asking; this stops the node writing, without which it
// would go on filling above the cut and rebuild the shape the cut left.
func (p *Provider) stopProducing(namespaces []string) {
	if len(namespaces) == 0 || p.Aggregator == nil {
		return
	}
	for _, ns := range namespaces {
		for _, typ := range snapshot.TypesOfNamespace(ns) {
			domain, err := kv.String2Domain(typ)
			if err != nil {
				continue
			}
			p.Aggregator.DisableDomain(domain)
		}
	}
}

// spec:Lookup.Recourse
// spec:Lookup.recourse
//
// persistNamespacesOff records the refusal in the datadir, before the files it
// refuses go. A restart finds the range no more recoverable than this one did,
// so the configuration that asked for the namespace must not get it back.
func (p *Provider) persistNamespacesOff(ctx context.Context, namespaces []string) error {
	if len(namespaces) == 0 || p.ChainDB == nil {
		return nil
	}
	ctx, span := ruletrace.Exercise(ctx, traced.Lookup_Recourse)
	defer span.End()
	ctx, recourse := ruletrace.Exercise(ctx, traced.Lookup_recourse)
	defer recourse.End()
	return p.ChainDB.Update(ctx, func(tx kv.RwTx) error {
		for _, ns := range namespaces {
			if err := kvcfg.SnapNamespaceOff(ns).ForceWrite(tx, true); err != nil {
				return fmt.Errorf("persist namespace %s off: %w", ns, err)
			}
		}
		return nil
	})
}
