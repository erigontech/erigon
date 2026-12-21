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

package nodebuilder

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/app/component"
	downloadercomp "github.com/erigontech/erigon/node/components/downloader"
)

// Two members sharing an id answer for neither, so the registry refuses to
// build rather than leaving the ambiguity for a reader to discover.
func TestAssertDistinctIdsRefusesASharedId(t *testing.T) {
	ctx := context.Background()
	first, err := component.NewComponent[downloadercomp.Provider](ctx,
		component.WithProvider(&downloadercomp.Provider{}),
		component.WithId("collides"))
	require.NoError(t, err)
	second, err := component.NewComponent[downloadercomp.Provider](ctx,
		component.WithProvider(&downloadercomp.Provider{}),
		component.WithId("collides"))
	require.NoError(t, err)

	err = assertDistinctIds([]Registered{first, second})
	require.Error(t, err, "a shared id must stop the build")
	require.Contains(t, err.Error(), first.Id().String(), "the error names the id held twice")
}
