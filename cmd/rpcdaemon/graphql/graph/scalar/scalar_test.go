// Copyright 2024 The Erigon Authors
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

package scalar_test

import (
	"bytes"
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/graphql/graph/scalar"
)

func TestMarshalUint64(t *testing.T) {
	tests := []struct {
		input uint64
		want  string
	}{
		{0, `"0x0"`},
		{2, `"0x2"`},
		{255, `"0xff"`},
		{1000, `"0x3e8"`},
		{^uint64(0), `"0xffffffffffffffff"`},
	}
	for _, tt := range tests {
		var buf bytes.Buffer
		scalar.MarshalUint64(tt.input).MarshalGQL(&buf)
		if got := buf.String(); got != tt.want {
			t.Errorf("MarshalUint64(%d) = %s, want %s", tt.input, got, tt.want)
		}
	}
}

func TestUnmarshalUint64(t *testing.T) {
	tests := []struct {
		name    string
		input   any
		want    uint64
		wantErr string
	}{
		{"hex string lowercase", "0x2", 2, ""},
		{"hex string uppercase", "0xFF", 255, ""},
		{"decimal string", "42", 42, ""},
		{"int64 positive", int64(10), 10, ""},
		{"json number", json.Number("18446744073709551615"), math.MaxUint64, ""},
		{"zero hex", "0x0", 0, ""},
		{"zero decimal", "0", 0, ""},
		{"negative int64", int64(-1), 0, "-1"},
		{"empty string", "", 0, `""`},
		{"invalid hex chars", "0xGG", 0, `invalid value "0xGG"`},
		{"hex string out of range", "0x10000000000000000", 0, `"0x10000000000000000"`},
		{"fractional string", "1.9", 0, `invalid value "1.9"`},
		{"whole float", float64(7), 0, "float 7"},
		{"fractional float", 100000.7, 0, "float 100000.7"},
		{"negative float", -1.5, 0, "float -1.5"},
		{"large float", 21000000.5, 0, "float 2.10000005e+07"},
		{"float out of range", 1e20, 0, "float 1e+20"},
		{"fractional json number", json.Number("1.9"), 0, `invalid value "1.9"`},
		{"whole json number with a fraction part", json.Number("7.0"), 0, `invalid value "7.0"`},
		{"bool", true, 0, "type Long: bool"},
		{"json number with an exponent", json.Number("1e3"), 0, `invalid value "1e3"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := scalar.UnmarshalUint64(tt.input)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestUnmarshalBigInt(t *testing.T) {
	tests := []struct {
		name    string
		input   any
		want    string
		wantErr bool
	}{
		{"string", "0x2", "0x2", false},
		{"int64", int64(10), "10", false},
		{"json number", json.Number("12345678901234567891"), "12345678901234567891", false},
		{"float64", float64(7), "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := scalar.UnmarshalBigInt(tt.input)
			if (err != nil) != tt.wantErr {
				t.Fatalf("UnmarshalBigInt(%v) error = %v, wantErr %v", tt.input, err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("UnmarshalBigInt(%v) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}
