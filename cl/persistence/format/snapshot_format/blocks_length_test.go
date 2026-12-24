package snapshot_format_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
)

func TestReadBlockRejectsOversizedLength(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	length := clparams.MaxChunkSize + 1
	reads := map[string]func(r *bytes.Reader) error{
		"block": func(r *bytes.Reader) error {
			_, err := snapshot_format.ReadBlockFromSnapshot(r, nil, cfg)
			return err
		},
		"header": func(r *bytes.Reader) error {
			_, _, _, err := snapshot_format.ReadBlockHeaderFromSnapshotWithExecutionData(r, cfg)
			return err
		},
		"body": func(r *bytes.Reader) error {
			_, err := snapshot_format.ReadBeaconBlockBodyFromSnapshot(r, cfg)
			return err
		},
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			body := bytes.Repeat([]byte{1}, 16)
			stored := binary.BigEndian.AppendUint64(make([]byte, 33, 64), length)
			r := bytes.NewReader(append(stored, body...))
			err := read(r)
			require.ErrorContains(t, err, fmt.Sprint(length))
			require.Equal(t, len(body), r.Len(), "body must stay unread")
		})
	}
}
