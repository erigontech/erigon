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
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestParseTagsEscapedValues(t *testing.T) {
	tests := []struct {
		input string
		want  prometheus.Labels
	}{
		{`label="abc"`, prometheus.Labels{"label": "abc"}},
		{`label=""`, prometheus.Labels{"label": ""}},
		{`label="a\"b"`, prometheus.Labels{"label": `a"b`}},
		{`label="a\\b"`, prometheus.Labels{"label": `a\b`}},
		{`label="a\nb"`, prometheus.Labels{"label": "a\nb"}},
		{`label="a,b=c"`, prometheus.Labels{"label": "a,b=c"}},
		{"label=\"\u4e2d\u6587\"", prometheus.Labels{"label": "\u4e2d\u6587"}},
		{`label="a\tb\x00\q"`, prometheus.Labels{"label": `a\tb\x00\q`}},
		{
			`label="a\\\"b\n",  other="tail\\", literal="\\n"`,
			prometheus.Labels{"label": "a\\\"b\n", "other": `tail\`, "literal": `\n`},
		},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			labels, err := parseTags(tt.input)
			require.NoError(t, err)
			require.Equal(t, tt.want, labels)
		})
	}
}

func TestParseTagsUnterminatedValue(t *testing.T) {
	for _, input := range []string{`label="abc`, `label="abc\`, `label="abc\"`} {
		t.Run(input, func(t *testing.T) {
			_, err := parseTags(input)
			require.Error(t, err)
		})
	}
}
