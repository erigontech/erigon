package caplin1

import (
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/genesisdb"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/stretchr/testify/require"
)

func TestDevGenesisBeaconBodyUsesGloasStateBid(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	genesisState := state.New(&cfg)
	genesisState.SetVersion(clparams.GloasVersion)

	bid := &cltypes.ExecutionPayloadBid{
		ParentBlockHash:       common.HexToHash("0x01"),
		BlockHash:             common.HexToHash("0x02"),
		GasLimit:              30_000_000,
		BlobKzgCommitments:    *solid.NewStaticProgressiveListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
		ExecutionRequestsRoot: common.HexToHash("0x03"),
	}
	genesisState.SetLatestExecutionPayloadBid(bid)

	body := devGenesisBeaconBody(genesisState, &cfg)
	require.NotNil(t, body.SyncAggregate)
	require.Equal(t, bid, body.SignedExecutionPayloadBid.Message)

	expected := cltypes.NewBeaconBody(&cfg, clparams.GloasVersion)
	expected.SyncAggregate = cltypes.NewSyncAggregateWithSize(int(cfg.SyncCommitteeSize) / 8)
	expected.SignedExecutionPayloadBid.Message = bid
	expectedRoot, err := expected.HashSSZ()
	require.NoError(t, err)
	bodyRoot, err := body.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, expectedRoot, bodyRoot)
}

func TestDevGenesisBeaconBodyUsesPreGloasPayloadHeader(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	genesisState := state.New(&cfg)
	genesisState.SetVersion(clparams.FuluVersion)
	header := cltypes.NewEth1Header(clparams.FuluVersion)
	header.ParentHash = common.HexToHash("0x01")
	header.StateRoot = common.HexToHash("0x02")
	header.BlockHash = common.HexToHash("0x03")
	header.GasLimit = 30_000_000
	genesisState.SetLatestExecutionPayloadHeader(header)

	body := devGenesisBeaconBody(genesisState, &cfg)
	require.Equal(t, header.ParentHash, body.ExecutionPayload.ParentHash)
	require.Equal(t, header.StateRoot, body.ExecutionPayload.StateRoot)
	require.Equal(t, header.BlockHash, body.ExecutionPayload.BlockHash)
	require.Equal(t, header.GasLimit, body.ExecutionPayload.GasLimit)
	require.Nil(t, body.SignedExecutionPayloadBid)
}

func TestDevGenesisBeaconBodyToleratesMissingGloasBid(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	genesisState := state.New(&cfg)
	genesisState.SetVersion(clparams.GloasVersion)

	body := devGenesisBeaconBody(genesisState, &cfg)
	require.NotNil(t, body.SignedExecutionPayloadBid.Message)
	_, err := body.HashSSZ()
	require.NoError(t, err)
}

func TestDevGenesisBeaconBodyUsesGloasStateBidWhenDefaultBodyMatchesHeader(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	genesisState := state.New(&cfg)
	genesisState.SetVersion(clparams.GloasVersion)
	bid := &cltypes.ExecutionPayloadBid{
		BlockHash:          common.HexToHash("0x01"),
		BlobKzgCommitments: *solid.NewStaticProgressiveListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
	}
	genesisState.SetLatestExecutionPayloadBid(bid)

	expected := cltypes.NewBeaconBody(&cfg, clparams.GloasVersion)
	expected.SyncAggregate = cltypes.NewSyncAggregateWithSize(int(cfg.SyncCommitteeSize) / 8)
	expectedRoot, err := expected.HashSSZ()
	require.NoError(t, err)
	genesisState.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{BodyRoot: expectedRoot})

	body := devGenesisBeaconBody(genesisState, &cfg)
	bodyRoot, err := body.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, bid, body.SignedExecutionPayloadBid.Message)
	require.NotEqual(t, expectedRoot, bodyRoot)
}

func TestUpgradeGenesisStateToHeze(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	genesisState := state.New(&cfg)
	genesisState.SetVersion(clparams.GloasVersion)

	require.NoError(t, upgradeGenesisState(genesisState, clparams.GloasVersion, clparams.HezeVersion))
	require.Equal(t, clparams.HezeVersion, genesisState.Version())
}

func newRegisteredHezeState(t *testing.T, cfg *clparams.BeaconChainConfig) *state.CachingBeaconState {
	t.Helper()
	genesisState := state.New(cfg)
	genesisState.SetVersion(clparams.HezeVersion)
	registrations := solid.NewValidatorPQRegistrationList(cfg.ValidatorRegistryLimit)
	for i := range uint64(64) {
		validator := solid.NewValidatorFromParameters(common.Bytes48{0xa0, byte(i)}, common.Hash{}, cfg.MinActivationBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
		require.NoError(t, genesisState.AddValidator(validator, cfg.MinActivationBalance))
		registrations.Append(&solid.ValidatorPQRegistration{ValidatorIndex: i, PQData: common.Bytes80{0x10, byte(i)}, TargetIndex: i})
	}
	genesisState.SetValidatorPQRegistrations(registrations)
	return genesisState
}

func TestUpgradeGenesisStateToIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	genesisState := newRegisteredHezeState(t, &cfg)

	require.NoError(t, upgradeGenesisState(genesisState, clparams.HezeVersion, clparams.IzarVersion))
	require.Equal(t, clparams.IzarVersion, genesisState.Version())
	validator, err := genesisState.ValidatorForValidatorIndex(3)
	require.NoError(t, err)
	require.Equal(t, common.Bytes40{0x10, 3}, validator.XMSSPublicKey())
}

func TestUpgradeGenesisStateRejectsUnknownVersion(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	genesisState := state.New(&cfg)
	genesisState.SetVersion(clparams.HighestStateVersion)

	require.Error(t, upgradeGenesisState(genesisState, clparams.HighestStateVersion, clparams.HighestStateVersion+1))
}

func TestDevGenesisBeaconBodyIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	genesisState := state.New(&cfg)
	genesisState.SetVersion(clparams.IzarVersion)

	bid := &cltypes.ExecutionPayloadBid{
		ParentBlockHash:       common.HexToHash("0x01"),
		BlockHash:             common.HexToHash("0x02"),
		GasLimit:              30_000_000,
		BlobKzgCommitments:    *solid.NewStaticProgressiveListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
		ExecutionRequestsRoot: common.HexToHash("0x03"),
	}
	genesisState.SetLatestExecutionPayloadBid(bid)

	body := devGenesisBeaconBody(genesisState, &cfg)
	require.Nil(t, body.SyncAggregate)
	require.Equal(t, bid, body.SignedExecutionPayloadBid.Message)

	expected := cltypes.NewBeaconBody(&cfg, clparams.IzarVersion)
	expected.SignedExecutionPayloadBid.Message = bid
	expectedRoot, err := expected.HashSSZ()
	require.NoError(t, err)
	bodyRoot, err := body.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, expectedRoot, bodyRoot)
}

func TestWriteDevGenesisBeaconBlockIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	genesisState := state.New(&cfg)
	genesisState.SetVersion(clparams.IzarVersion)
	genesisHash := common.Hash{0x11}
	genesisState.SetLatestBlockHash(genesisHash)
	bid := genesisState.GetLatestExecutionPayloadBid()
	bid.ParentBlockHash = genesisHash
	genesisState.SetLatestExecutionPayloadBid(bid)

	expected := cltypes.NewBeaconBody(&cfg, clparams.IzarVersion)
	expected.SignedExecutionPayloadBid.Message = bid
	bodyRoot, err := expected.HashSSZ()
	require.NoError(t, err)
	genesisState.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{BodyRoot: bodyRoot})
	genesisRoot, err := genesisState.BlockRoot()
	require.NoError(t, err)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, writeDevGenesisBeaconBlock(t.Context(), genesisState, &cfg, db))

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	header, _, err := beacon_indicies.ReadSignedHeaderByBlockRoot(tx, genesisRoot)
	require.NoError(t, err)
	require.NotNil(t, header, "the izar genesis body must match the state's bid and be persisted")
	require.Equal(t, common.Hash(bodyRoot), header.Header.BodyRoot)
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, cfg.GenesisSlot)
	require.NoError(t, err)
	require.Equal(t, common.Hash(genesisRoot), canonicalRoot)
}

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

func TestLoadGenesisStateFromSSZIzar(t *testing.T) {
	cfg := newIzarGenesisConfig()
	genesisState := state.New(&cfg)
	genesisState.SetVersion(clparams.IzarVersion)
	izarVersion := utils.Uint32ToBytes4(uint32(cfg.IzarForkVersion))
	genesisState.SetFork(&cltypes.Fork{
		PreviousVersion: izarVersion,
		CurrentVersion:  izarVersion,
		Epoch:           0,
	})
	for i := range 2 {
		v := solid.NewValidatorPQ()
		var pk, vrf common.Bytes40
		pk[0] = 0x10 + byte(i)
		vrf[0] = 0x20 + byte(i)
		v.SetPublicKeyBytes(pk[:])
		v.SetVrfRoot(vrf)
		v.SetExecutionAddress(common.Address{0x30 + byte(i)})
		v.SetMaxEffectiveBalance(uint64(64_000_000_000 + i*32_000_000_000))
		v.SetEffectiveBalance(uint64(64_000_000_000 + i*32_000_000_000))
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, genesisState.AddValidator(v, v.EffectiveBalance()))
	}
	windowLen := int((2 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch)
	ptcSize := int(cfg.PtcSizeIzar)
	ptcWindow := solid.NewUint64VectorOfVectors(windowLen, ptcSize)
	ptcWindow.Get(0).Set(ptcSize-1, 1)
	genesisState.SetPtcWindow(ptcWindow)
	emptyRequestsRoot, err := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.IzarVersion).HashSSZ()
	require.NoError(t, err)
	bid := &cltypes.ExecutionPayloadBid{
		ParentBlockHash:       common.HexToHash("0x11"),
		BlockHash:             common.HexToHash("0x22"),
		GasLimit:              30_000_000,
		BlobKzgCommitments:    *solid.NewStaticProgressiveListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
		ExecutionRequestsRoot: emptyRequestsRoot,
	}
	genesisState.SetLatestExecutionPayloadBid(bid)

	wantRoot, err := genesisState.HashSSZ()
	require.NoError(t, err)
	enc, err := genesisState.EncodeSSZ(nil)
	require.NoError(t, err)

	got, err := loadGenesisStateFromSSZ(enc, &cfg)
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
	require.Equal(t, ptcSize, got.GetPtcWindow().Get(0).Length())
	require.Equal(t, uint64(1), got.GetPtcWindow().Get(0).Get(ptcSize-1))
	wantBidEnc, err := bid.EncodeSSZ(nil)
	require.NoError(t, err)
	gotBidEnc, err := got.GetLatestExecutionPayloadBid().EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, wantBidEnc, gotBidEnc)
	wantBidRoot, err := bid.HashSSZ()
	require.NoError(t, err)
	gotBidRoot, err := got.GetLatestExecutionPayloadBid().HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantBidRoot, gotBidRoot)
	require.Equal(t, common.Hash(emptyRequestsRoot), got.GetLatestExecutionPayloadBid().ExecutionRequestsRoot)
}

func TestLoadGenesisStateFromSSZPhase0UpgradesToIzar(t *testing.T) {
	cfg := newIzarGenesisConfig()
	genesisState := state.New(&cfg)
	genesisState.SetVersion(clparams.Phase0Version)
	phase0Version := utils.Uint32ToBytes4(uint32(cfg.GenesisForkVersion))
	genesisState.SetFork(&cltypes.Fork{
		PreviousVersion: phase0Version,
		CurrentVersion:  phase0Version,
		Epoch:           0,
	})
	for i := range int(cfg.SlotsPerEpoch) {
		ikm := [32]byte{byte(i + 1)}
		key, err := bls.NewPrivateKeyFromIKM(ikm[:])
		require.NoError(t, err)
		pk := common.Bytes48(bls.CompressPublicKey(key.PublicKey()))
		v := solid.NewValidatorFromParameters(pk, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
		require.NoError(t, genesisState.AddValidator(v, cfg.MaxEffectiveBalance))
	}

	enc, err := genesisState.EncodeSSZ(nil)
	require.NoError(t, err)

	_, err = loadGenesisStateFromSSZ(enc, &cfg)
	require.ErrorContains(t, err, "could not upgrade genesis state from phase0 to izar: UpgradeToIzar: ComputeProposerIndices: no unslashed validators")
}

func TestLoadGenesisStateFromSSZChecksTheIzarForkVersion(t *testing.T) {
	izarAtGenesis := newIzarGenesisConfig()
	izarLater := newIzarGenesisConfig()
	izarLater.IzarForkEpoch = 2
	izarLater.InitializeForkSchedule()
	izarUnscheduled := newIzarGenesisConfig()
	izarUnscheduled.IzarForkEpoch = izarUnscheduled.FarFutureEpoch
	izarUnscheduled.InitializeForkSchedule()
	gloasLatest := newIzarGenesisConfig()
	gloasLatest.HezeForkEpoch = gloasLatest.FarFutureEpoch
	gloasLatest.IzarForkEpoch = gloasLatest.FarFutureEpoch
	gloasLatest.InitializeForkSchedule()
	hezeVersion := common.Bytes4(utils.Uint32ToBytes4(uint32(izarAtGenesis.HezeForkVersion)))
	izarVersion := common.Bytes4(utils.Uint32ToBytes4(uint32(izarAtGenesis.IzarForkVersion)))
	unknownVersion := common.Bytes4{0xde, 0xad, 0xbe, 0xef}

	for _, tc := range []struct {
		name        string
		config      *clparams.BeaconChainConfig
		state       clparams.StateVersion
		forkVersion common.Bytes4
		wantErrors  []string
	}{
		{"unknown fork version", &izarAtGenesis, clparams.IzarVersion, unknownVersion, []string{"0xdeadbeef", "use the genesis state of this network or correct the fork versions"}},
		{"izar later", &izarLater, clparams.IzarVersion, izarVersion, []string{"does not have izar at genesis", "use the genesis state of this network or correct the fork epochs"}},
		{"izar unscheduled", &izarUnscheduled, clparams.IzarVersion, izarVersion, []string{"does not have izar at genesis", "use the genesis state of this network or correct the fork epochs"}},
		{"izar state with an unknown fork version, izar unscheduled", &izarUnscheduled, clparams.IzarVersion, unknownVersion, []string{"could not decode genesis state", "the config does not have its fork version 0xdeadbeef"}},
		{"unknown fork version before izar", &izarUnscheduled, clparams.HezeVersion, unknownVersion, nil},
		{"heze state, gloas is the latest fork at genesis", &gloasLatest, clparams.HezeVersion, hezeVersion, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			genesisState := state.New(tc.config)
			genesisState.SetVersion(tc.state)
			genesisState.SetFork(&cltypes.Fork{PreviousVersion: hezeVersion, CurrentVersion: tc.forkVersion})
			encoded, err := genesisState.EncodeSSZ(nil)
			require.NoError(t, err)

			_, err = loadGenesisStateFromSSZ(encoded, tc.config)
			if tc.wantErrors == nil {
				require.NoError(t, err)
			}
			for _, want := range tc.wantErrors {
				require.ErrorContains(t, err, want)
			}
		})
	}
}

func TestIzarGenesisUpgradedFromHezeMatchesTheStoredOneAfterRestart(t *testing.T) {
	cfg := newIzarGenesisConfig()
	genesisState := newRegisteredHezeState(t, &cfg)
	hezeVersion := utils.Uint32ToBytes4(uint32(cfg.HezeForkVersion))
	genesisState.SetFork(&cltypes.Fork{PreviousVersion: hezeVersion, CurrentVersion: hezeVersion})
	encoded, err := genesisState.EncodeSSZ(nil)
	require.NoError(t, err)

	db := genesisdb.NewGenesisDB(&cfg, t.TempDir())
	for range 2 {
		loaded, err := loadGenesisStateFromSSZ(encoded, &cfg)
		require.NoError(t, err)
		require.Equal(t, clparams.IzarVersion, loaded.Version())
		require.NoError(t, db.Initialize(loaded))
	}
}
