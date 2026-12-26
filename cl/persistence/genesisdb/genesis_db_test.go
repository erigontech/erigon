package genesisdb

import (
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

func newIzarGenesisConfig() clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	cfg.HezeForkEpoch = 0
	cfg.IzarForkEpoch = 0
	cfg.InitializeForkSchedule()
	return cfg
}

func newIzarGenesisState(t *testing.T, cfg *clparams.BeaconChainConfig) *state.CachingBeaconState {
	t.Helper()
	st := state.New(cfg)
	st.SetVersion(clparams.IzarVersion)
	izarVersion := utils.Uint32ToBytes4(uint32(cfg.IzarForkVersion))
	st.SetFork(&cltypes.Fork{
		PreviousVersion: izarVersion,
		CurrentVersion:  izarVersion,
		Epoch:           0,
	})

	for i := range 2 {
		v := solid.NewValidatorPQ()
		var pk common.Bytes40
		pk[0] = 0x10 + byte(i)
		pk[39] = 0xa0 + byte(i)
		var vrf common.Bytes40
		vrf[0] = 0x20 + byte(i)
		vrf[39] = 0xb0 + byte(i)
		addr := common.Address{0x30 + byte(i), 0x40}
		maxEB := uint64(64_000_000_000 + i*32_000_000_000)
		v.SetPublicKeyBytes(pk[:])
		v.SetVrfRoot(vrf)
		v.SetExecutionAddress(addr)
		v.SetMaxEffectiveBalance(maxEB)
		v.SetEffectiveBalance(maxEB)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, st.AddValidator(v, maxEB))
	}

	windowLen := int((2 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch)
	ptcSize := int(cfg.PtcSizeIzar)
	ptcWindow := solid.NewUint64VectorOfVectors(windowLen, ptcSize)
	for row := range windowLen {
		ptcWindow.Get(row).Set(0, uint64(row%2))
		ptcWindow.Get(row).Set(ptcSize-1, uint64((row+1)%2))
	}
	st.SetPtcWindow(ptcWindow)

	emptyRequestsRoot, err := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.IzarVersion).HashSSZ()
	require.NoError(t, err)
	bid := &cltypes.ExecutionPayloadBid{
		ParentBlockHash:       common.HexToHash("0x11"),
		BlockHash:             common.HexToHash("0x22"),
		GasLimit:              30_000_000,
		BlobKzgCommitments:    *solid.NewStaticProgressiveListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
		ExecutionRequestsRoot: emptyRequestsRoot,
	}
	st.SetLatestExecutionPayloadBid(bid)
	return st
}

func TestGenesisDBIzarRoundTrip(t *testing.T) {
	cfg := newIzarGenesisConfig()
	genesisState := newIzarGenesisState(t, &cfg)
	wantRoot, err := genesisState.HashSSZ()
	require.NoError(t, err)

	db := NewGenesisDB(&cfg, t.TempDir())
	require.NoError(t, db.Initialize(genesisState))
	initialized, err := db.IsInitialized()
	require.NoError(t, err)
	require.True(t, initialized)

	got, err := db.ReadGenesisState()
	require.NoError(t, err)
	require.Equal(t, clparams.IzarVersion, got.Version())
	gotRoot, err := got.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantRoot, gotRoot)

	require.Equal(t, genesisState.Fork(), got.Fork())
	require.Equal(t, genesisState.ValidatorLength(), got.ValidatorLength())
	for i := range genesisState.ValidatorLength() {
		wantV, err := genesisState.ValidatorForValidatorIndex(i)
		require.NoError(t, err)
		gotV, err := got.ValidatorForValidatorIndex(i)
		require.NoError(t, err)
		require.Equal(t, wantV.XMSSPublicKey(), gotV.XMSSPublicKey())
		require.Equal(t, wantV.VrfRoot(), gotV.VrfRoot())
		require.Equal(t, wantV.ExecutionAddress(), gotV.ExecutionAddress())
		require.Equal(t, wantV.MaxEffectiveBalance(), gotV.MaxEffectiveBalance())
	}

	require.Equal(t, genesisState.GetPtcWindow().Length(), got.GetPtcWindow().Length())
	for i := range genesisState.GetPtcWindow().Length() {
		wantRow := genesisState.GetPtcWindow().Get(i)
		gotRow := got.GetPtcWindow().Get(i)
		require.Equal(t, int(cfg.PtcSizeIzar), gotRow.Length())
		require.Equal(t, wantRow.Get(0), gotRow.Get(0))
		require.Equal(t, wantRow.Get(int(cfg.PtcSizeIzar)-1), gotRow.Get(int(cfg.PtcSizeIzar)-1))
	}

	wantBidEnc, err := genesisState.GetLatestExecutionPayloadBid().EncodeSSZ(nil)
	require.NoError(t, err)
	gotBidEnc, err := got.GetLatestExecutionPayloadBid().EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, wantBidEnc, gotBidEnc)
	wantBidRoot, err := genesisState.GetLatestExecutionPayloadBid().HashSSZ()
	require.NoError(t, err)
	gotBidRoot, err := got.GetLatestExecutionPayloadBid().HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantBidRoot, gotBidRoot)
	require.Equal(t, genesisState.GetLatestExecutionPayloadBid().ExecutionRequestsRoot, got.GetLatestExecutionPayloadBid().ExecutionRequestsRoot)
}

func requireStoredGenesis(t *testing.T, db *genesisDB, want []byte) {
	t.Helper()
	have, err := afero.ReadFile(db.fs, genesisStateFileName)
	require.NoError(t, err)
	require.Equal(t, want, have)
}

func TestGenesisDBInitializeComparesTheStoredIzarState(t *testing.T) {
	cfg := newIzarGenesisConfig()
	db := &genesisDB{fs: afero.NewMemMapFs(), beaconConfig: &cfg}
	genesisState := newIzarGenesisState(t, &cfg)
	require.NoError(t, db.Initialize(genesisState))
	stored, err := afero.ReadFile(db.fs, genesisStateFileName)
	require.NoError(t, err)

	require.NoError(t, db.Initialize(genesisState))
	other := newIzarGenesisState(t, &cfg)
	other.SetGenesisTime(7)
	require.ErrorContains(t, db.Initialize(other), "differs from the one stored")
	requireStoredGenesis(t, db, stored)
}

func TestGenesisDBKeepsADamagedIzarFile(t *testing.T) {
	cfg := newIzarGenesisConfig()
	db := &genesisDB{fs: afero.NewMemMapFs(), beaconConfig: &cfg}
	damaged := []byte{0xff, 0xff, 0xff}
	require.NoError(t, afero.WriteFile(db.fs, genesisStateFileName, damaged, 0o644))

	require.ErrorContains(t, db.Initialize(newIzarGenesisState(t, &cfg)), "delete it and start again")
	_, err := db.ReadGenesisState()
	require.ErrorContains(t, err, "delete it and start again")
	requireStoredGenesis(t, db, damaged)
}

func TestGenesisDBInitializeKeepsTheFirstStateBeforeIzar(t *testing.T) {
	cfg := newIzarGenesisConfig()
	cfg.IzarForkEpoch = cfg.FarFutureEpoch
	cfg.InitializeForkSchedule()
	db := &genesisDB{fs: afero.NewMemMapFs(), beaconConfig: &cfg}
	genesisState := state.New(&cfg)
	genesisState.SetVersion(clparams.HezeVersion)
	require.NoError(t, db.Initialize(genesisState))
	stored, err := afero.ReadFile(db.fs, genesisStateFileName)
	require.NoError(t, err)

	genesisState.SetGenesisTime(7)
	require.NoError(t, db.Initialize(genesisState))
	requireStoredGenesis(t, db, stored)
}
