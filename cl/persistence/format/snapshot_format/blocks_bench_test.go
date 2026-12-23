package snapshot_format_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format/getters"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types"
)

type countingBodyFetcher struct {
	hash  common.Hash
	body  *types.RawBody
	calls int
}

func (f *countingBodyFetcher) GetBodiesByHashes(_ context.Context, hashes []common.Hash) ([]*types.RawBody, error) {
	f.calls++
	if len(hashes) != 1 || hashes[0] != f.hash {
		return nil, nil
	}
	return []*types.RawBody{f.body}, nil
}

func BenchmarkReadBlockFromSnapshotEngine(b *testing.B) {
	cfg := &clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.DenebVersion)
	require.NoError(b, utils.DecodeSSZSnappy(block, denebBlockSSZSnappy, int(clparams.DenebVersion)))
	frame := writeBlockFrame(b, block)
	payload := block.Block.Body.ExecutionPayload
	engine := &countingBodyFetcher{hash: payload.BlockHash, body: payload.Body()}
	reader := getters.NewExecutionEngineReader(b.Context(), engine)
	reader.SetBeaconChainConfig(cfg)
	for b.Loop() {
		if _, err := snapshot_format.ReadBlockFromSnapshot(bytes.NewReader(frame), reader, cfg); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(engine.calls)/float64(b.N), "fetches/op")
}

func BenchmarkReadBlockFromSnapshotLocal(b *testing.B) {
	block, reader, counts := localSnapshot(b, &clparams.MainnetBeaconConfig)
	frame := writeBlockFrame(b, block)
	for b.Loop() {
		if _, err := snapshot_format.ReadBlockFromSnapshot(bytes.NewReader(frame), reader, &clparams.MainnetBeaconConfig); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(counts.opens)/float64(b.N), "BeginRo/op")
	b.ReportMetric(float64(counts.reads)/float64(b.N), "fetches/op")
}
