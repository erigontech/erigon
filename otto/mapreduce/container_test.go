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

package mapreduce

import (
	"bytes"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestContainerIsPinnedByDigest(t *testing.T) {
	_, err := Container{Image: "example/map:latest"}.Identity()
	require.ErrorContains(t, err, "digest", "a tag is a mutable alias, so it cannot name a map")

	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	byRepo, err := Container{Image: "example/map@" + digest}.Identity()
	require.NoError(t, err)
	byID, err := Container{Image: digest}.Identity()
	require.NoError(t, err)
	require.Equal(t, byRepo, byID, "the digest is the map, whatever repository it is pulled from")
	withArgs, err := Container{Image: digest, Args: []string{"other"}}.Identity()
	require.NoError(t, err)
	require.NotEqual(t, byID, withArgs)
}

func TestContainerRunsAMapWithoutNetwork(t *testing.T) {
	image := testMapImage(t)
	dir := t.TempDir()

	partition := countStream(t, []string{"swap"}, []int64{1})
	path, err := Map(t.Context(), Container{Image: image, Args: []string{testMapArg, "copy"}}, Range{From: 0, To: 10}, bytes.NewReader(partition), dir)
	require.NoError(t, err)
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, partition, got)

	_, err = Map(t.Context(), Container{Image: image, Args: []string{testMapArg, "dial"}}, Range{From: 10, To: 20}, strings.NewReader("partition"), dir)
	require.ErrorContains(t, err, "network is unreachable", "a map that can call out produces a partial nobody else can verify")
}
