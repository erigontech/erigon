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

package manifest_exchange

import (
	"fmt"
	"strings"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/node/components/cidstore"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
)

// TrustConfigFor builds the consumer trust gate from a trust-root spec (the compiled-in default
// of chain when spec is empty). A gate without a root verifies no credential, so no advertisement
// would ever count as a vote; that is refused here rather than left to stall, except in transition,
// where the shipped preverified set is canonical without votes and the gate is nil.
func TrustConfigFor(chain, spec string, posture snapcfg.TrustPosture, identityLogDir, ratchetPath, documentDir string, fetcher SidecarFetcher, cutBlock uint64) (*TrustConfig, error) {
	transition := snapcfg.InTransition(chain, posture)
	trustSpec, err := snapcfg.ResolveTrustRoots(chain, spec)
	if err != nil {
		if transition && strings.TrimSpace(spec) == "" {
			return nil, nil
		}
		return nil, err
	}
	roots, err := snapshotauth.ParseTrustRoots(trustSpec)
	if err != nil {
		return nil, fmt.Errorf("parsing snapshot trust roots: %w", err)
	}
	if len(roots) == 0 {
		return nil, fmt.Errorf("snapshot trust roots %q name no root", trustSpec)
	}
	var logs snapshotauth.LogResolver
	if identityLogDir != "" {
		logs = snapshotauth.DirLogResolver(identityLogDir)
	}
	// A did:scid root names a log, not a key: refuse when it cannot be had, rather than turn every
	// peer away one by one.
	resolved, err := snapshotauth.ResolveTrustRoots(roots, logs)
	if err != nil {
		return nil, fmt.Errorf("resolving snapshot trust roots: %w", err)
	}
	// A replayed older bundle would present a delegation its issuer has since rotated away from.
	// The ratchet outlives the process because so does the rotation.
	ratchet, err := snapshotauth.LoadLogRatchet(ratchetPath)
	if err != nil {
		return nil, err
	}
	err = snapshotauth.SeedFloors(ratchet, resolved)
	if err != nil {
		return nil, err
	}
	// Sidecars named by content are kept here, so a delegation or a log is
	// fetched once ever rather than once per peer that refers it.
	var documents *cidstore.Store
	if documentDir != "" {
		documents, err = cidstore.New(documentDir)
		if err != nil {
			return nil, fmt.Errorf("snapshot document store: %w", err)
		}
	}
	return &TrustConfig{
		Verifier:        snapshotauth.NewVerifier(resolved),
		Documents:       documents,
		Fetcher:         fetcher,
		RequiredCommand: snapshotauth.CommandAdvertise,
		ServeCommand:    snapshotauth.CommandActivateSnapshot,
		TrackCommand:    snapshotauth.CommandActivateTrack,
		CutBlock:        cutBlock,
		Ratchet:         ratchet,
		Transition:      transition,
	}, nil
}

// transitionalOffer is the entries an advertisement holds out of the quorum
// count: what the fetch surface names minus what the counting surface does.
// They stay out of the count so the swarm does not latch onto a shape a retire
// supersedes, which is the same reason the count cannot decide whether they may
// be fetched.
func transitionalOffer(adv *downloader.ChainTomlV2) snapcfg.PreverifiedItems {
	counted := make(map[string]struct{})
	for _, it := range downloader.ChainTomlV2ToCanonicalItems(adv) {
		counted[it.Name] = struct{}{}
	}
	var out snapcfg.PreverifiedItems
	for _, it := range downloader.ChainTomlV2ToItems(adv) {
		if _, ok := counted[it.Name]; !ok {
			out = append(out, it)
		}
	}
	return out
}

// CanonicalValidator filters each peer manifest to its entries the ledger holds canonical, after
// counting it as a vote when its issuer was verified. A manifest with nothing canonical is
// rejected whole.
//
// Canonicality is what the swarm says about a name, so the vote is counted before this node
// applies its own accept policy: refusing an offer whose content check nobody declared is a
// local decision and must not change what the ledger records others claiming.
func CanonicalValidator(view *snapshotsync.CanonicalView, inv *snapshotinv.Inventory, logger log.Logger) func(issuer []byte, adv *downloader.ChainTomlV2) *downloader.ChainTomlV2 {
	return func(issuer []byte, adv *downloader.ChainTomlV2) *downloader.ChainTomlV2 {
		advItems := downloader.ChainTomlV2ToItems(adv)
		var transitional snapcfg.PreverifiedItems
		if len(issuer) > 0 {
			// The transitional exemption below follows from being held out of the count, so it
			// belongs to an issuer whose vote would have been counted and to no other.
			transitional = transitionalOffer(adv)
			// Quorum accumulates only on non-transitional entries — jagged-step files from a
			// fork-from non-aligned cut (PendingReplacement=true) must not lock the swarm onto a
			// shape that a subsequent retire will supersede.
			view.Observe(issuer, downloader.ChainTomlV2ToCanonicalItems(adv), time.Now())
		}
		validItems := snapshotsync.ValidateAdvertisement(advItems, []snapcfg.PreverifiedItems{view.Canonical()})
		validSet := make(map[string]string, len(validItems))
		for _, it := range validItems {
			validSet[it.Name] = it.Hash
		}
		for _, it := range transitional {
			validSet[it.Name] = it.Hash
		}
		if dropped := len(advItems) - len(validSet); dropped > 0 {
			seen, required := view.Quorum()
			logger.Info("[canonical-view] peer advertisement filtered",
				"kept", len(validSet), "dropped", dropped, "issuers", seen, "quorum", required)
		}
		if len(validItems) == 0 {
			return nil
		}
		filtered := filterManifest(adv, validSet)
		if refused := filtered.RefuseUnattested(inv); len(refused) > 0 {
			logger.Info("[canonical-view] peer advertisement refused unattested entries",
				"refused", len(refused))
		}
		return filtered
	}
}

// filterManifest keeps the (name, hash) entries of adv that valid holds, in their sections. The
// orchestrator plans from the flat sets; coverage is kept as advertised.
func filterManifest(adv *downloader.ChainTomlV2, valid map[string]string) *downloader.ChainTomlV2 {
	out := &downloader.ChainTomlV2{
		Version:           downloader.ChainTomlV2Version,
		AuthorityUCANHash: adv.AuthorityUCANHash,
	}
	for bi := range adv.Blocks {
		b := &adv.Blocks[bi]
		if vh, ok := valid[b.Name]; ok && vh == b.Hash {
			out.Blocks = append(out.Blocks, *b)
		}
	}
	for fi := range adv.Meta {
		f := &adv.Meta[fi]
		if vh, ok := valid[f.Name]; ok && vh == f.Hash {
			out.Meta = append(out.Meta, *f)
		}
	}
	for fi := range adv.Salt {
		f := &adv.Salt[fi]
		if vh, ok := valid[f.Name]; ok && vh == f.Hash {
			out.Salt = append(out.Salt, *f)
		}
	}
	for fi := range adv.Caplin {
		f := &adv.Caplin[fi]
		if vh, ok := valid[f.Name]; ok && vh == f.Hash {
			out.Caplin = append(out.Caplin, *f)
		}
	}
	for domain, dm := range adv.Domains {
		if dm == nil {
			continue
		}
		var keep []downloader.DomainFileEntry
		for fi := range dm.Files {
			f := &dm.Files[fi]
			if vh, ok := valid[f.Name]; ok && vh == f.Hash {
				keep = append(keep, *f)
			}
		}
		if len(keep) > 0 {
			if out.Domains == nil {
				out.Domains = map[string]*downloader.DomainManifest{}
			}
			out.Domains[domain] = &downloader.DomainManifest{Coverage: dm.Coverage, Files: keep}
		}
	}
	return out
}
