package commands

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/engineapi/engine_types"
)

// A fork choice the node refused must not read as success. SYNCING and INVALID
// are the two answers a directed FCU is most likely to get, and the status it
// came back with decides whether anything was executed at all.
func TestFcuResult(t *testing.T) {
	status := func(s engine_types.EngineStatus, valErr *engine_types.StringifiedError) *engine_types.ForkChoiceUpdatedResponse {
		return &engine_types.ForkChoiceUpdatedResponse{PayloadStatus: &engine_types.PayloadStatus{Status: s, ValidationError: valErr}}
	}
	tests := []struct {
		name    string
		resp    *engine_types.ForkChoiceUpdatedResponse
		wantErr string
	}{
		{name: "valid is accepted", resp: status(engine_types.ValidStatus, nil)},
		{name: "syncing is reported", resp: status(engine_types.SyncingStatus, nil), wantErr: "SYNCING"},
		{name: "invalid is reported", resp: status(engine_types.InvalidStatus, nil), wantErr: "INVALID"},
		{name: "accepted is reported", resp: status(engine_types.AcceptedStatus, nil), wantErr: "ACCEPTED"},
		{
			name:    "validation error is named",
			resp:    status(engine_types.InvalidStatus, engine_types.NewStringifiedError(errors.New("wrong trie root"))),
			wantErr: "wrong trie root",
		},
		{name: "absent status is reported", resp: &engine_types.ForkChoiceUpdatedResponse{}, wantErr: "no payload status"},
		{name: "absent response is reported", resp: nil, wantErr: "no payload status"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := fcuResult(tt.resp)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
