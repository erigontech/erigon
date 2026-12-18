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
	"time"

	"github.com/stretchr/testify/require"
)

func removeTestDomain(d Domain) {
	resolvedDomainsLock.Lock()
	defer resolvedDomainsLock.Unlock()
	delete(resolvedDomains, d.Id())
}

func TestNewNamedDomainConcurrentSameName(t *testing.T) {
	name := "overlapping-registration"
	started := make(chan struct{})
	release := make(chan struct{})
	blocking := withFeature[domain[int]](func(*domain[int]) {
		close(started)
		select {
		case <-release:
		case <-time.After(5 * time.Second):
			t.Error("second registration blocked during feature setup")
		}
	})

	var first Domain
	var firstErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		first, firstErr = NewNamedDomain[int](name, blocking)
	}()

	select {
	case <-started:
	case <-done:
		t.Fatal("first registration returned before feature setup")
	}
	second, err := NewNamedDomain[int](name)
	close(release)
	<-done
	require.NoError(t, err)
	t.Cleanup(func() { removeTestDomain(second) })
	require.NoError(t, firstErr)
	require.Same(t, second, first)
	require.Same(t, second, second.Id().Domain())
}

func TestNewNamedDomainShortNames(t *testing.T) {
	for _, name := range []string{"", "\x00", "\x01", "\x01a", "\x01ab", "\x08abc", "\x08abcdefgh", "\x09abc"} {
		d, err := NewNamedDomain[int](name)
		require.NoError(t, err)
		t.Cleanup(func() { removeTestDomain(d) })
		require.Equal(t, name, d.Id().String())
		text, err := d.MarshalText()
		require.NoError(t, err)
		require.Equal(t, name, string(text))
	}
}

func TestNewNamedDomainDistinctFromNumeric(t *testing.T) {
	numeric, err := NewDomain[int]()
	require.NoError(t, err)
	t.Cleanup(func() { removeTestDomain(numeric) })

	named, err := NewNamedDomain[int](string(numeric.Id().asBytes()))
	require.NoError(t, err)
	t.Cleanup(func() { removeTestDomain(named) })
	require.NotEqual(t, numeric.Id(), named.Id())
	require.Same(t, numeric, numeric.Id().Domain())
	require.Same(t, named, named.Id().Domain())
}
