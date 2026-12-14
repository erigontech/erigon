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

package validation

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

type contentCheck struct{ Validator }

func (contentCheck) ChecksContent() {}

// Passing a chain of structural checks establishes integrity and vouches for
// nothing, which a producer has to be able to say rather than stay silent:
// silence is what an old producer offers, and the two are not the same claim.
func TestChainAttests_AStructuralChainVouchesForNothing(t *testing.T) {
	t.Parallel()

	require.Equal(t, snapshot.AttestationUnvouched, Chain{}.Attests(),
		"a chain that checked nothing still declares that it does not vouch")
	require.Equal(t, snapshot.AttestationUnvouched,
		Chain{NameNotEmpty{}, RangeOrdering{}, ContentNotEmpty{}}.Attests())
}

// A chain holding a check of what the bytes mean earns a vouching when it
// passes.
func TestChainAttests_AContentCheckEarnsAVouching(t *testing.T) {
	t.Parallel()

	require.Equal(t, snapshot.AttestationVouched,
		Chain{NameNotEmpty{}, contentCheck{NameNotEmpty{}}}.Attests())
}
