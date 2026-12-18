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

package app

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewNamedDomainConcurrentSameName(t *testing.T) {
	name := "overlapping-registration"
	started := make(chan struct{})
	release := make(chan struct{})
	blocking := withFeature[domain[int]](func(*domain[int]) {
		close(started)
		<-release
	})

	var first Domain
	var firstErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		first, firstErr = NewNamedDomain[int](name, blocking)
	}()

	<-started
	second, err := NewNamedDomain[int](name)
	close(release)
	<-done
	require.NoError(t, err)
	require.NoError(t, firstErr)
	t.Cleanup(func() {
		resolvedDomainsLock.Lock()
		defer resolvedDomainsLock.Unlock()
		delete(resolvedDomains, second.Id())
	})
	require.Same(t, second, first)
	require.Same(t, second, second.Id().Domain())
}

func TestNewNamedDomainEmptyName(t *testing.T) {
	d, err := NewNamedDomain[int]("")
	require.NoError(t, err)
	require.Empty(t, d.Id().String())
	text, err := d.MarshalText()
	require.NoError(t, err)
	require.Empty(t, text)
}
