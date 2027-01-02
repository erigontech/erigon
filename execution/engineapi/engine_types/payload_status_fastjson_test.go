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

package engine_types

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func TestPayloadStatusMarshalFastJSONMatchesReflection(t *testing.T) {
	hash := common.HexToHash("0xabc")
	cases := map[string]*PayloadStatus{
		"nil":          nil,
		"syncing":      {Status: SyncingStatus},
		"valid":        {Status: ValidStatus, LatestValidHash: &hash},
		"invalid":      {Status: InvalidStatus, LatestValidHash: &common.Hash{}, ValidationError: NewStringifiedError(errors.New(`bad <block> & "hash" é`))},
		"nil error":    {Status: InvalidStatus, ValidationError: NewStringifiedError(nil)},
		"critical set": {Status: AcceptedStatus, CriticalError: errors.New("not written")},
	}
	for name, status := range cases {
		t.Run(name, func(t *testing.T) {
			want, err := json.Marshal(status)
			require.NoError(t, err)
			got, err := jsonstream.Marshal(status)
			require.NoError(t, err)
			require.Equal(t, string(want), string(got))
		})
	}
}
