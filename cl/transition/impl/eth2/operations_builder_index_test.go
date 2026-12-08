package eth2

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

func TestApplyWithdrawalsRejectsBuilderIndexPastInt(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := state.New(&cfg)
	s.SetVersion(clparams.GloasVersion)
	builders := solid.NewStaticListSSZ[*cltypes.Builder](int(cfg.BuilderRegistryLimit), new(cltypes.Builder).EncodingSizeSSZ())
	builders.Append(&cltypes.Builder{Version: cfg.PayloadBuilderVersion, Balance: 100, WithdrawableEpoch: cfg.FarFutureEpoch})
	s.SetBuilders(builders)
	withdrawals := solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), new(cltypes.Withdrawal).EncodingSizeSSZ())
	withdrawals.Append(&cltypes.Withdrawal{Validator: 1<<63 | clparams.BuilderIndexFlag, Amount: 1})

	require.ErrorContains(t, applyWithdrawals(s, withdrawals), "out of range")
	require.Equal(t, uint64(100), s.GetBuilders().Get(0).Balance)
}
