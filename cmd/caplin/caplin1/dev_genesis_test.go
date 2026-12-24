package caplin1

import (
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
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

func TestUpgradeGenesisStateToIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	genesisState := state.New(&cfg)
	genesisState.SetVersion(clparams.HezeVersion)
	registrations := solid.NewValidatorPQRegistrationList(cfg.ValidatorRegistryLimit)
	for i := range uint64(64) {
		validator := solid.NewValidatorFromParameters(common.Bytes48{0xa0, byte(i)}, common.Hash{}, cfg.MinActivationBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
		require.NoError(t, genesisState.AddValidator(validator, cfg.MinActivationBalance))
		registrations.Append(&solid.ValidatorPQRegistration{ValidatorIndex: i, PQData: common.Bytes80{0x10, byte(i)}, TargetIndex: i})
	}
	genesisState.SetValidatorPQRegistrations(registrations)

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
