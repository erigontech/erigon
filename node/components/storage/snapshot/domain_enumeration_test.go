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

package snapshot

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
)

// A domain the node may archive is a domain this package names. Whether a
// node holds its files is a configuration question; the enumeration answers
// a naming question and must not turn an absent domain into an unknown role.
func TestAllDomainsNamesEveryStateDomain(t *testing.T) {
	for i := range int(kv.DomainLen) {
		d := kv.Domain(i)
		got := domainFromTypeString(d.String())
		require.NotEmpty(t, got, "kv domain %s maps to no snapshot.Domain", d)
		require.Contains(t, AllDomains, got, "snapshot.Domain %q is not in AllDomains", got)
	}
}

func TestPopulateFromNamePlacesAnOptionalDomain(t *testing.T) {
	for _, name := range []string{
		"v2.0-rcache.396-397.kv",
		"v3.0-rcache.398-399.v",
		"v1.0-rcache.0-2048.ef",
	} {
		entry := &FileEntry{Name: name}
		PopulateFromName(entry)
		require.Equal(t, DomainRCache, entry.Domain, "name %s", name)
		require.NotZero(t, entry.ToStep, "name %s", name)
	}
}
