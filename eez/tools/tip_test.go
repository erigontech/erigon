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

package tools_test

import (
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/eez/internal/testfixtures"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/networks"
	"github.com/erigontech/erigon/eez/tools"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

// replayTip runs a tip check of spec against the endpoints' answers that
// `eez tip --record` wrote to path.
func replayTip(t *testing.T, spec chainspec.Spec, path string, settlements int) (*tools.TipResult, error) {
	t.Helper()
	eez.Register()
	rec, err := tools.LoadRecording(path)
	require.NoError(t, err)
	urls := map[string]string{}
	for _, name := range []string{"l1", "beacon", "reference"} {
		srv := httptest.NewServer(rec.Replay(name))
		t.Cleanup(srv.Close)
		urls[name] = srv.URL
	}
	logger := log.New()
	reader, err := l1.DialRPC(t.Context(), urls["l1"], logger)
	require.NoError(t, err)
	t.Cleanup(reader.Close)
	ref, err := tools.DialReference(t.Context(), urls["reference"], logger)
	require.NoError(t, err)
	t.Cleanup(ref.Close)
	return tools.Tip(t.Context(), tools.TipConfig{
		Chain:       spec.Config,
		L1:          reader,
		Blobs:       l1.NewBeacon(urls["beacon"]),
		Reference:   ref,
		Settlements: settlements,
		Logger:      logger,
	})
}

// TestTipV1 derives the newest settlement of 699169 as recorded on
// 2026-12-16, posted with operations version 0x01, and requires every
// block the network served.
func TestTipV1(t *testing.T) {
	r, err := replayTip(t, networks.Chiado699169, testfixtures.Path("rollupx", "chiado-699169", "tip-v1.json.zst"), 1)
	require.NoError(t, err)
	require.Equal(t, uint64(4216085), r.Start)
	require.Equal(t, uint64(4216235), r.Head)
	require.Equal(t, common.HexToHash("0x8e1295a9cc3fc4ba8618fb795a9662537c978b20cb4c329a7caabbd7a37c3831"), r.HeadHash)
}

// A reference URL may carry a key in its path; errors name only its scheme
// and host.
func TestReferenceRedactsURL(t *testing.T) {
	ref, err := tools.DialReference(t.Context(), "http://127.0.0.1:1/v1/secret-key", log.New())
	require.NoError(t, err)
	defer ref.Close()
	_, err = ref.Block(t.Context(), 1)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "secret-key")
}
