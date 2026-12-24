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

package metrics

import (
	"fmt"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestParseTagsRoundTrip(t *testing.T) {
	for _, value := range []string{
		"abc", "", `a"b`, `a\b`, "a\nb", "a,b=c", "\u4e2d\u6587",
		"a\tb", "a\rb", "\x00", "\u00a0", "\u200b", "\xff", `\q`,
	} {
		input := fmt.Sprintf("label=%q", value)
		t.Run(input, func(t *testing.T) {
			labels, err := parseTags(input)
			require.NoError(t, err)
			require.Equal(t, prometheus.Labels{"label": value}, labels)
		})
	}
}

func TestParseTagsMultipleLabels(t *testing.T) {
	labels, err := parseTags(`label="a\\\"b\n",  other="tail\\", literal="\\n"`)
	require.NoError(t, err)
	require.Equal(t, prometheus.Labels{"label": "a\\\"b\n", "other": `tail\`, "literal": `\n`}, labels)
}

func TestParseTagsInvalidValue(t *testing.T) {
	for _, input := range []string{`label="abc`, `label="abc\`, `label="abc\"`, `label="\q"`} {
		t.Run(input, func(t *testing.T) {
			_, err := parseTags(input)
			require.Error(t, err)
		})
	}
}
