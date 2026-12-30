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

package eth2

import (
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

func TestSignatureChecksRunInTheBackgroundOnlyWhenSafe(t *testing.T) {
	for _, test := range []struct {
		name       string
		disabled   bool
		version    clparams.StateVersion
		change     func(*cltypes.BeaconBody)
		background bool
	}{
		{name: "gloas", version: clparams.GloasVersion, background: true},
		{name: "missing lists", version: clparams.GloasVersion, background: true, change: func(b *cltypes.BeaconBody) {
			b.VoluntaryExits, b.ExecutionChanges = nil, nil
		}},
		{name: "not enabled", disabled: true, version: clparams.GloasVersion},
		{name: "before gloas", version: clparams.FuluVersion},
		{name: "voluntary exit", version: clparams.GloasVersion, change: func(b *cltypes.BeaconBody) {
			b.VoluntaryExits.Append(&cltypes.SignedVoluntaryExit{})
		}},
		{name: "execution change", version: clparams.GloasVersion, change: func(b *cltypes.BeaconBody) {
			b.ExecutionChanges.Append(&cltypes.SignedBLSToExecutionChange{})
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			s := state.New(&cfg)
			s.SetVersion(test.version)
			block := cltypes.NewBeaconBlock(&cfg, test.version)
			if test.change != nil {
				test.change(block.Body)
			}
			imp := &impl{BackgroundSignatureChecks: !test.disabled}
			imp.BeginSignatureChecks(s, block)

			failed := errors.New("bad signature")
			err := imp.CheckSignatures(func() error { return failed })
			if test.background {
				require.NoError(t, err)
				require.ErrorIs(t, imp.WaitSignatureChecks(), failed)
			} else {
				require.ErrorIs(t, err, failed)
				require.NoError(t, imp.WaitSignatureChecks())
			}
		})
	}
}

func TestWaitSignatureChecksReturnsFirstStartedErrorAfterAllFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		imp := &impl{inBackground: true}
		first := errors.New("started first")
		var finished atomic.Int32
		for _, check := range []struct {
			duration time.Duration
			err      error
		}{{time.Second, first}, {0, errors.New("finished first")}, {2 * time.Second, nil}} {
			require.NoError(t, imp.CheckSignatures(func() error {
				time.Sleep(check.duration)
				finished.Add(1)
				return check.err
			}))
		}
		require.Equal(t, first, imp.WaitSignatureChecks())
		require.EqualValues(t, 3, finished.Load())
	})
}
