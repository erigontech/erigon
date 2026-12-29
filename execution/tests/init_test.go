// Copyright 2017 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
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

package executiontests

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/erigontech/erigon/execution/tests/testutil"
)

var cornersDir = filepath.Join(".", "test-corners")

func TestMatcherWhitelist(t *testing.T) {
	dir := t.TempDir()
	fixture := []byte(`{"case":{"in":"VALID","out":"0x80"}}`)
	for _, name := range []string{"invalidRLPTest.json", "validRLPTest.json"} {
		if err := os.WriteFile(filepath.Join(dir, name), fixture, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	if err := os.Mkdir(filepath.Join(dir, "child"), 0o700); err != nil {
		t.Fatal(err)
	}

	tm := new(testutil.TestMatcher)
	tm.Whitelist("invalid*")
	sep := string(filepath.Separator)
	for _, root := range []string{dir, dir + sep, dir + sep + "child" + sep + ".."} {
		tm.Walk(t, root, func(t *testing.T, name string, test *testutil.RLPTest) {
			if name != "invalidRLPTest.json" {
				t.Fatalf("unexpected test: %s", name)
			}
		})
	}
}
