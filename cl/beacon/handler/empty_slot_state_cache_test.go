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

package handler

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

func TestEmptySlotStateCache(t *testing.T) {
	key := emptySlot{slot: 10, parentSlot: 9}
	other := emptySlot{slot: 12, parentSlot: 9}
	counted := func(builds *int) func() (*state.CachingBeaconState, error) {
		return func() (*state.CachingBeaconState, error) {
			*builds++
			return &state.CachingBeaconState{}, nil
		}
	}

	t.Run("keeps the state of the slot requested last", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, builds := newEmptySlotStateCache(), 0
			first, err := c.get(t.Context(), key, counted(&builds))
			require.NoError(t, err)
			again, err := c.get(t.Context(), key, counted(&builds))
			require.NoError(t, err)
			require.Same(t, first, again)
			require.Equal(t, 1, builds)

			_, err = c.get(t.Context(), other, counted(&builds))
			require.NoError(t, err)
			_, err = c.get(t.Context(), key, counted(&builds))
			require.NoError(t, err)
			require.Equal(t, 3, builds)
		})
	})

	t.Run("drops the state when it is not used for the TTL", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, builds := newEmptySlotStateCache(), 0
			for range 3 {
				_, err := c.get(t.Context(), key, counted(&builds))
				require.NoError(t, err)
				time.Sleep(emptySlotStateTTL - time.Second)
			}
			require.Equal(t, 1, builds)

			time.Sleep(2 * time.Second)
			synctest.Wait()
			_, err := c.get(t.Context(), key, counted(&builds))
			require.NoError(t, err)
			require.Equal(t, 2, builds)
		})
	})

	t.Run("a late expiry does not drop a state used since", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, builds := newEmptySlotStateCache(), 0
			_, err := c.get(t.Context(), key, counted(&builds))
			require.NoError(t, err)
			time.Sleep(emptySlotStateTTL - time.Second)
			_, err = c.get(t.Context(), key, counted(&builds))
			require.NoError(t, err)

			c.drop()
			_, err = c.get(t.Context(), key, counted(&builds))
			require.NoError(t, err)
			require.Equal(t, 1, builds)
		})
	})

	t.Run("keeps the root of the kept state", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, builds, hashes := newEmptySlotStateCache(), 0, 0
			hash := func(root common.Hash) func() (common.Hash, error) {
				return func() (common.Hash, error) {
					hashes++
					return root, nil
				}
			}
			first, err := c.get(t.Context(), key, counted(&builds))
			require.NoError(t, err)
			for range 2 {
				root, err := c.stateRoot(t.Context(), first, hash(common.Hash{1}))
				require.NoError(t, err)
				require.Equal(t, common.Hash{1}, root)
			}
			require.Equal(t, 1, hashes)

			second, err := c.get(t.Context(), other, counted(&builds))
			require.NoError(t, err)
			root, err := c.stateRoot(t.Context(), second, hash(common.Hash{2}))
			require.NoError(t, err)
			require.Equal(t, common.Hash{2}, root)
			// The first state is not kept any more, and neither is its root.
			root, err = c.stateRoot(t.Context(), first, hash(common.Hash{1}))
			require.NoError(t, err)
			require.Equal(t, common.Hash{1}, root)
			root, err = c.stateRoot(t.Context(), second, hash(common.Hash{3}))
			require.NoError(t, err)
			require.Equal(t, common.Hash{2}, root)
			require.Equal(t, 3, hashes)

			failure := errors.New("no root")
			third, err := c.get(t.Context(), key, counted(&builds))
			require.NoError(t, err)
			_, err = c.stateRoot(t.Context(), third, func() (common.Hash, error) { return common.Hash{}, failure })
			require.ErrorIs(t, err, failure)
			root, err = c.stateRoot(t.Context(), third, hash(common.Hash{4}))
			require.NoError(t, err)
			require.Equal(t, common.Hash{4}, root)
		})
	})

	t.Run("does not keep a failed build", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, builds := newEmptySlotStateCache(), 0
			failure := errors.New("no state")
			_, err := c.get(t.Context(), key, func() (*state.CachingBeaconState, error) { return nil, failure })
			require.ErrorIs(t, err, failure)
			_, err = c.get(t.Context(), key, counted(&builds))
			require.NoError(t, err)
			require.Equal(t, 1, builds)
		})
	})

	t.Run("builds one state at a time", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, builds := newEmptySlotStateCache(), 0
			release := make(chan struct{})
			built := make(chan *state.CachingBeaconState, 1)
			go func() {
				st, _ := c.get(t.Context(), key, func() (*state.CachingBeaconState, error) {
					<-release
					return counted(&builds)()
				})
				built <- st
			}()
			synctest.Wait()

			ctx, cancel := context.WithCancel(t.Context())
			cancelled := make(chan error, 1)
			go func() {
				_, err := c.get(ctx, other, counted(&builds))
				cancelled <- err
			}()
			waited := make(chan *state.CachingBeaconState, 1)
			go func() {
				st, _ := c.get(t.Context(), key, counted(&builds))
				waited <- st
			}()
			synctest.Wait()
			require.Zero(t, builds)

			cancel()
			require.ErrorIs(t, <-cancelled, context.Canceled)
			close(release)
			require.Same(t, <-built, <-waited)
			require.Equal(t, 1, builds)
		})
	})
}
