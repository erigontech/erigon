// Copyright 2025 The go-ethereum Authors
// (original work)
// Copyright 2026 The Erigon Authors
// (modifications)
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

package tracetest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
)

func TestErc7562Tracer(t *testing.T) {
	files, err := dir.ReadDir(filepath.Join("testdata", "erc7562_tracer"))
	require.NoError(t, err)
	for _, file := range files {
		t.Run(camel(strings.TrimSuffix(file.Name(), ".json")), func(t *testing.T) {
			t.Parallel()
			blob, err := os.ReadFile(filepath.Join("testdata", "erc7562_tracer", file.Name()))
			require.NoError(t, err)
			test := new(testcase)
			require.NoError(t, json.Unmarshal(blob, test))
			_, res, _ := traceFixtureTx(t, "erc7562Tracer", test.Genesis, test.Context, test.Input, test.TracerConfig)
			want, err := json.Marshal(test.Result)
			require.NoError(t, err)
			require.JSONEq(t, string(want), string(res))
		})
	}
}
