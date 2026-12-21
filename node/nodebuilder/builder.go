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

// Package nodebuilder is the central component registry for an Erigon node.
//
// Components are extracted from backend.go incrementally and registered here.
// The builder provides:
//   - A single field in the Ethereum struct instead of N individual provider fields
//   - A clear inventory of what has been componentized vs what remains in backend.go
//
// Build ordering:
//  1. BuildDownloader — torrent client, gRPC proxy
//  2. BuildStorage — DB references, file-change callbacks, block retirement
//
// Components are configured and initialized in backend.go (deps differ per component),
// but the builder owns allocation and provides a single access point.
package nodebuilder

import (
	"context"
	"fmt"
	"net/http"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/node/app"
	"github.com/erigontech/erigon/node/app/component"
	downloadercomp "github.com/erigontech/erigon/node/components/downloader"
	storagecomp "github.com/erigontech/erigon/node/components/storage"
	"github.com/erigontech/erigon/node/ethconfig"
)

// Registered is what the registry can ask of every member whatever its
// provider type. A member answers these only by being built by
// node/app/component: registration under a name confers none of them.
// See spec/lean/Composition/Faculties.lean.
type Registered interface {
	Id() app.Id
	Name() string
	Context() context.Context
}

// Builder holds all extracted node component providers.
// Fields are added here as components graduate from backend.go.
type Builder struct {
	Downloader *downloadercomp.Provider
	Storage    *storagecomp.Provider

	downloader component.Component[downloadercomp.Provider]
	storage    component.Component[storagecomp.Provider]
}

// New allocates a Builder with all providers pre-initialized.
func New(ctx context.Context) (*Builder, error) {
	downloader, err := component.NewComponent[downloadercomp.Provider](ctx,
		component.WithProvider(&downloadercomp.Provider{}),
		component.WithId("downloader"))
	if err != nil {
		return nil, fmt.Errorf("downloader component: %w", err)
	}
	storage, err := component.NewComponent[storagecomp.Provider](ctx,
		component.WithProvider(&storagecomp.Provider{}),
		component.WithId("storage"))
	if err != nil {
		return nil, fmt.Errorf("storage component: %w", err)
	}
	b := &Builder{
		Downloader: downloader.Provider(),
		Storage:    storage.Provider(),
		downloader: downloader,
		storage:    storage,
	}
	if err := assertDistinctIds(b.Registered()); err != nil {
		return nil, err
	}
	return b, nil
}

// assertDistinctIds refuses a registry whose members cannot be told apart. An
// id that two members share answers for neither, and the default id is derived
// from the part of a provider type every member has in common, so a collision
// is the easy mistake rather than the exotic one.
func assertDistinctIds(members []Registered) error {
	holder := make(map[string]string, len(members))
	for _, m := range members {
		if m.Id() == nil {
			return fmt.Errorf("component %s has no id", m.Name())
		}
		id := m.Id().String()
		if other, taken := holder[id]; taken {
			return fmt.Errorf("component id %q is held by both %s and %s", id, other, m.Name())
		}
		holder[id] = m.Name()
	}
	return nil
}

// Registered returns the registry's members in build order.
func (b *Builder) Registered() []Registered {
	return []Registered{b.downloader, b.storage}
}

// BuildDownloader configures and initializes the downloader component.
func (b *Builder) BuildDownloader(ctx context.Context, dlCfg *downloadercfg.Cfg, snapCfg ethconfig.BlocksFreezing, dirs datadir.Dirs, logger log.Logger, debugMux *http.ServeMux) error {
	b.Downloader.Configure(dlCfg, snapCfg, dirs, logger, debugMux)
	return b.Downloader.Initialize(ctx)
}

// BuildStorage initializes the storage component.
// Must be called after BuildDownloader (needs DownloaderClient for file-change callbacks)
// and after SetUpBlockReader (needs ChainDB, BlockReader, etc.).
func (b *Builder) BuildStorage(deps storagecomp.Deps) error {
	deps.Ctx = b.storage.Context()
	return b.Storage.Initialize(deps)
}
