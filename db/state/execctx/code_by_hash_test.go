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

package execctx

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func TestCodeByHashFile(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	for _, mode := range []string{"bt", "kvi"} {
		t.Run(mode, func(t *testing.T) {
			dir, tmp := t.TempDir(), t.TempDir()
			in := filepath.Join(tmp, "code.kv")
			comp, err := seg.NewCompressor(context.Background(), "t", in, tmp, statecfg.DomainCompressCfg, log.LvlError, log.New())
			require.NoError(t, err)
			w := seg.NewWriter(comp, seg.CompressVals)
			var codes [][]byte
			for i := range 200 {
				code := bytes.Repeat([]byte{byte(i), 0x60, 0x00}, 100+i)
				codes = append(codes, code)
				_, err = w.Write([]byte{byte(i), 1, 2, 3})
				require.NoError(t, err)
				_, err = w.Write(code)
				require.NoError(t, err)
			}
			require.NoError(t, comp.Compress())
			comp.Close()
			out := filepath.Join(dir, "codehash.kv")
			run := func(args ...string) {
				cmd := exec.Command("go", append([]string{"run", "../../../cmd/codehashscan"}, args...)...)
				b, err := cmd.CombinedOutput()
				require.NoError(t, err, string(b))
			}
			run("build", out, tmp, "1", in)
			if mode == "kvi" {
				require.NoError(t, os.Remove(filepath.Join(dir, "codehash.bt")))
				run("kvi", out, tmp, "1")
			}
			codeByHashDir = dir
			f := (&codeByHashFile{}).open()
			require.NotNil(t, f)
			require.Equal(t, mode == "kvi", f.idx != nil)
			for _, code := range codes {
				h := crypto.Keccak256(code)
				v, ok := f.get(h, nil)
				require.True(t, ok)
				require.Equal(t, code, v)
				size, ok := f.size(h)
				require.True(t, ok)
				require.Equal(t, len(code), size)
			}
			_, ok := f.get(crypto.Keccak256([]byte("absent")), nil)
			require.False(t, ok)
		})
	}
}
