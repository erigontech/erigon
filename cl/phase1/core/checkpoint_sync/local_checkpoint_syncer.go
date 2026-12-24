package checkpoint_sync

import (
	"context"
	"errors"
	"os"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/spf13/afero"
)

type LocalCheckpointSyncer struct {
	genesisState *state.CachingBeaconState
	dir          afero.Fs
}

// The local checkpoint syncer, loads a checkpoint from the local disk or uses the genesis state.
func NewLocalCheckpointSyncer(genesisState *state.CachingBeaconState, dir afero.Fs) CheckpointSyncer {
	return &LocalCheckpointSyncer{
		genesisState: genesisState,
		dir:          dir,
	}
}

func (l *LocalCheckpointSyncer) GetLatestBeaconState(ctx context.Context) (*state.CachingBeaconState, error) {
	// Resume from the node's own most-recently-finalized state (reorg-immune), or genesis when absent.
	expectedRoot := l.genesisState.GenesisValidatorsRoot()
	beaconState, err := readFinalizedState(l.dir, l.genesisState.BeaconConfig(), &expectedRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			log.Warn("Could not read local finalized state, starting sync from genesis.", "file", clparams.LatestFinalizedStateFileName, "err", err)
			return l.genesisState.Copy()
		}
		if errors.Is(err, ErrFinalizedGloasStateRootMissing) {
			log.Warn("Local finalized Gloas state predates state-root persistence, starting sync from genesis.")
			return l.genesisState.Copy()
		}
		return nil, err
	}
	return beaconState, nil
}
