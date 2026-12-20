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

package nodebuilder_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/nodebuilder"
	"github.com/erigontech/erigon/spec/ruletrace"
)

// Every provider the registry hands a name to has to have been built by the
// component framework, because that is the only thing that confers an id, a
// context and a rule tracer. A hand-allocated provider registered under a name
// reports nothing, and nothing distinguishes that from a component with
// nothing to report.
func TestEveryRegisteredProviderIsFrameworkBuilt(t *testing.T) {
	b, err := nodebuilder.New(context.Background())
	require.NoError(t, err)

	members := b.Registered()
	require.Len(t, members, 2, "the registry's two providers")

	seen := map[string]string{}
	for _, m := range members {
		require.NotNil(t, m.Id(), "%s has an id", m.Name())
		require.Equal(t, m.Name(), ruletrace.FromContext(m.Context()).Component(),
			"%s's context carries a tracer built for it", m.Name())

		id := m.Id().String()
		require.NotContains(t, seen, id,
			"%s's id %q is already held by %s", m.Name(), id, seen[id])
		seen[id] = m.Name()
	}
}
