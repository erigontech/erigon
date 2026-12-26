package consensus_tests

import (
	"strconv"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/utils"
)

func addEpochValidator(t *testing.T, s *state.CachingBeaconState, v solid.Validator, balance uint64) {
	t.Helper()
	v.SetPublicKey([48]byte{47: byte(s.ValidatorLength() + 1)})
	v.SetEffectiveBalance(balance)
	v.SetExitEpoch(s.BeaconConfig().FarFutureEpoch)
	v.SetWithdrawableEpoch(s.BeaconConfig().FarFutureEpoch)
	require.NoError(t, s.AddValidator(v, balance))
	s.AddPreviousEpochParticipationFlags(0)
	s.AddCurrentEpochParticipationFlags(0)
	s.AddInactivityScore(0)
}

func stateFixtureFile(t *testing.T, s *state.CachingBeaconState) *fstest.MapFile {
	t.Helper()
	data, err := utils.EncodeSSZSnappy(s)
	require.NoError(t, err)
	return &fstest.MapFile{Data: data}
}

func useMinimalPreset(t *testing.T) {
	t.Helper()
	saved := clparams.MainnetBeaconConfig
	t.Cleanup(func() { clparams.MainnetBeaconConfig = saved })
	spectest.ApplyMinimalConfig(&clparams.MainnetBeaconConfig)
}

func TestMinimalDenebRegistryUpdates(t *testing.T) {
	useMinimalPreset(t)
	for active, limit := range map[int]int{32: 2, 96: 3, 160: 4} {
		t.Run(strconv.Itoa(active), func(t *testing.T) {
			t.Parallel()
			cfg := clparams.MainnetBeaconConfig
			s := state.New(&cfg)
			s.SetVersion(clparams.DenebVersion)
			s.SetLatestExecutionPayloadHeader(cltypes.NewEth1Header(clparams.DenebVersion))
			for i := range active + 5 {
				v := solid.NewValidator()
				if i >= active {
					v.SetActivationEpoch(cfg.FarFutureEpoch)
				}
				addEpochValidator(t, s, v, cfg.MaxEffectiveBalance)
			}
			root := fstest.MapFS{spectest.PreSsz: stateFixtureFile(t, s)}
			for i := range limit {
				require.NoError(t, s.SetActivationEpochForValidatorAtIndex(active+i, 5))
			}
			root[spectest.PostSsz] = stateFixtureFile(t, s)
			handler, err := TestFormats["epoch_processing"].GetHandler("registry_updates")
			require.NoError(t, err)
			require.NoError(t, handler.Run(t, root, spectest.TestCase{ConfigName: "minimal", ForkPhaseName: "deneb"}))
		})
	}
}

func TestMinimalElectraPendingDeposits(t *testing.T) {
	useMinimalPreset(t)
	for active, carry := range map[int]uint64{1: 64_000_000_000, 129: 128_000_000_000} {
		t.Run(strconv.Itoa(active), func(t *testing.T) {
			t.Parallel()
			cfg := clparams.MainnetBeaconConfig
			s := state.New(&cfg)
			s.SetVersion(clparams.ElectraVersion)
			s.SetLatestExecutionPayloadHeader(cltypes.NewEth1Header(clparams.ElectraVersion))
			for range active {
				addEpochValidator(t, s, solid.NewValidator(), cfg.MaxEffectiveBalance)
			}
			s.AppendPendingDeposit(&solid.PendingDeposit{PubKey: [48]byte{47: 1}, Amount: 129_000_000_000})
			root := fstest.MapFS{spectest.PreSsz: stateFixtureFile(t, s)}
			s.SetDepositBalanceToConsume(carry)
			root[spectest.PostSsz] = stateFixtureFile(t, s)
			handler, err := TestFormats["epoch_processing"].GetHandler("pending_deposits")
			require.NoError(t, err)
			require.NoError(t, handler.Run(t, root, spectest.TestCase{ConfigName: "minimal", ForkPhaseName: "electra"}))
		})
	}
}

func TestIzarEpochProcessing(t *testing.T) {
	for _, tc := range []struct {
		handler string
		preset  string
		config  string
		carry   uint64
	}{
		{"pending_deposits_churn", "minimal", "", 128_000_000_000},
		{"registry_updates", "minimal", "", 113_000_000_000},
		{"registry_updates", "minimal", "CHURN_LIMIT_QUOTIENT_GLOAS: 32\n", 48_000_000_000},
		{"registry_updates", "mainnet", "", 112_000_000_000},
		{"attesting_set_update", "mainnet", "", 0},
	} {
		t.Run(tc.handler+"/"+tc.preset, func(t *testing.T) {
			if tc.preset == "minimal" {
				useMinimalPreset(t)
			}
			cfg := clparams.MainnetBeaconConfig
			s := state.New(&cfg)
			s.SetVersion(clparams.IzarVersion)
			addEpochValidator(t, s, solid.NewValidatorPQ(), 2_048_000_000_000)
			addEpochValidator(t, s, solid.NewValidatorPQ(), 16_000_000_000)
			require.NoError(t, state.InitializeAttestingSets(s))
			if tc.handler == "pending_deposits_churn" {
				s.AppendPendingDeposit(&solid.PendingDeposit{PubKey: [48]byte{47: 1}, Amount: 129_000_000_000})
			}
			root := fstest.MapFS{spectest.PreSsz: stateFixtureFile(t, s)}
			switch tc.handler {
			case "pending_deposits_churn":
				s.SetDepositBalanceToConsume(tc.carry)
			case "registry_updates":
				require.NoError(t, s.SetExitEpochForValidatorAtIndex(1, 5))
				require.NoError(t, s.SetWithdrawableEpochForValidatorAtIndex(1, 261))
				s.SetEarliestExitEpoch(5)
				s.SetExitBalanceToConsume(tc.carry)
			case "attesting_set_update":
				sets := s.GetAttestingSets().Copy()
				sets.Set(2, solid.NewAttestingSet(2, solid.NewAttestingSetIndices(sets.Limit(), 0, 1), nil, 0))
				s.SetAttestingSets(sets)
			}
			root[spectest.PostSsz] = stateFixtureFile(t, s)
			if tc.config != "" {
				root["config.yaml"] = &fstest.MapFile{Data: []byte(tc.config)}
			}
			handler, err := TestFormats["epoch_processing"].GetHandler(tc.handler)
			require.NoError(t, err)
			c := spectest.TestCase{ConfigName: tc.preset, ForkPhaseName: "izar"}
			require.NoError(t, handler.Run(t, root, c))
		})
	}
}
