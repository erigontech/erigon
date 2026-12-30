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

package fork_graph

import (
	"bytes"
	"io"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

func applyPatch(t *testing.T, base, patch []byte) []byte {
	t.Helper()
	rest := bytes.NewReader(base)
	out, err := io.ReadAll(&patchReader{base: rest, patch: bytes.NewReader(patch)})
	require.NoError(t, err)
	require.Zero(t, rest.Len(), "base bytes left over")
	return out
}

func requirePatchRoundTrip(t *testing.T, base, next *state.CachingBeaconState) []byte {
	t.Helper()
	var spans stateSpans
	require.NoError(t, base.EncodeSSZTo(&spans))
	baseSSZ, err := base.EncodeSSZ(nil)
	require.NoError(t, err)
	want, err := next.EncodeSSZ(nil)
	require.NoError(t, err)

	var patch bytes.Buffer
	p := &patchWriter{w: &patch, base: &spans}
	require.NoError(t, next.EncodeSSZTo(p))
	require.NoError(t, p.close())

	require.True(t, bytes.Equal(want, applyPatch(t, baseSSZ, patch.Bytes())), "base + patch differs from EncodeSSZ")
	return patch.Bytes()
}

func TestStatePatchRoundTripPerFork(t *testing.T) {
	heze := copyState(t, tests.GetGloasFixture("empty_epoch_transition", false, 0).PreState)
	require.NoError(t, heze.UpgradeToHeze())
	heze.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: 1})
	heze.GetBuilderPQRegistrations().Append(&solid.BuilderPQRegistration{Slot: 1})
	for _, tc := range append(streamTestStates(t), namedState{"heze", heze}) {
		t.Run(tc.name, func(t *testing.T) {
			base := copyState(t, tc.state)
			if !base.Version().IsHezeLineage() {
				require.NoError(t, base.AddEth1DataVote(cltypes.NewEth1Data()))
			}
			next := copyState(t, base)
			require.NoError(t, next.SetValidatorBalance(1, 1234))
			require.NoError(t, next.SetEffectiveBalanceForValidatorAtIndex(2, 1234))
			if next.Version() >= clparams.AltairVersion {
				next.SetEpochParticipationForValidatorIndex(true, 3, 7)
				next.AddPreviousEpochParticipationFlags(1)
				next.AddCurrentEpochParticipationFlags(1)
				next.AddInactivityScore(5)
			}
			require.NoError(t, next.AddValidator(shareTestValidator(1<<40), 32_000_000_000))
			next.AddHistoricalRoot(common.Hash{1})
			next.ResetEth1DataVotes()
			if next.Version().IsHezeLineage() {
				next.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: 2})
				next.GetBuilderPQRegistrations().Append(&solid.BuilderPQRegistration{Slot: 2})
			}

			requirePatchRoundTrip(t, base, next)
			requirePatchRoundTrip(t, next, base)
		})
	}
}

func TestStatePatchRandomBytes(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	random := func() []byte {
		b := make([]byte, []int{0, 1, rng.Intn(patchStep), patchStep, rng.Intn(5 * patchStep)}[rng.Intn(5)])
		rng.Read(b)
		return b
	}
	mutate := func(b []byte) []byte {
		out := bytes.Clone(b)
		switch rng.Intn(5) {
		case 0:
			for range rng.Intn(4) {
				if len(out) > 0 {
					out[rng.Intn(len(out))] ^= 0xff
				}
			}
		case 1:
			out = append(out, random()...)
		case 2:
			out = out[:rng.Intn(len(out)+1)]
		case 3:
			out = nil
		}
		return out
	}
	mutateList := func(in [][]byte) (out [][]byte) {
		for _, b := range in {
			out = append(out, mutate(b))
		}
		return out
	}
	for round := range 2000 {
		base := stateSpans{fields: [][]byte{random(), random(), random()}}
		for range rng.Intn(4) {
			chunk := random()
			for len(chunk) == 0 {
				chunk = random()
			}
			base.chunks = append(base.chunks, chunk)
		}
		fields, chunks := mutateList(base.fields), mutateList(base.chunks)
		switch rng.Intn(3) {
		case 0:
			chunks = append(chunks, random())
		case 1:
			chunks = chunks[:rng.Intn(len(chunks)+1)]
		}

		var patch bytes.Buffer
		p := &patchWriter{w: &patch, base: &base}
		write := func(w io.Writer, b []byte) {
			_, err := w.Write(b)
			require.NoError(t, err)
		}
		write(p, fields[0])
		for _, chunk := range chunks {
			write(patchChunks{p}, chunk)
		}
		require.NoError(t, p.finishChunks())
		write(p, fields[1])
		write(p, fields[2])
		require.NoError(t, p.close())

		join := func(s stateSpans) []byte {
			return bytes.Join(append(append([][]byte{s.fields[0]}, s.chunks...), s.fields[1:]...), nil)
		}
		want := join(stateSpans{fields: fields, chunks: chunks})
		require.True(t, bytes.Equal(want, applyPatch(t, join(base), patch.Bytes())), "round %d", round)
	}
}

func TestStatePatchIsSmall(t *testing.T) {
	base := streamCorruptionState(t, &clparams.MainnetBeaconConfig, 100_000)
	next := copyState(t, base)
	for _, i := range []int{10, 50_000, 99_000} {
		require.NoError(t, next.SetValidatorBalance(i, 1))
		require.NoError(t, next.SetEffectiveBalanceForValidatorAtIndex(i, 1))
	}
	require.NoError(t, next.AddValidator(shareTestValidator(1<<40), 32_000_000_000))
	next.AddPreviousEpochParticipationFlags(1)
	next.AddCurrentEpochParticipationFlags(1)
	next.AddInactivityScore(5)

	patch := requirePatchRoundTrip(t, base, next)

	require.Less(t, len(patch), 32*patchStep)
}
