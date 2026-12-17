package state_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	state2 "github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

func TestIsBuilderWithdrawalCredential(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig

	var creds common.Hash
	creds[0] = byte(cfg.BuilderWithdrawalPrefix)
	addr := common.HexToAddress("0xdeadbeef")
	copy(creds[12:], addr[:])

	require.True(t, state2.IsBuilderWithdrawalCredential(creds, &cfg))
}

func TestIsBuilderWithdrawalCredential_NotBuilder(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig

	for _, prefix := range []byte{0x00, 0x01, 0x02, 0x03, 0xFF} {
		var creds common.Hash
		creds[0] = prefix
		require.False(t, state2.IsBuilderWithdrawalCredential(creds, &cfg),
			"prefix 0x%02x must NOT be classified as builder credential", prefix)
	}
}

func TestGetProposerDependentRoot(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 32
	cfg.SlotsPerHistoricalRoot = 8192
	cfg.MinSeedLookahead = 1
	s := state2.New(&cfg)
	require.NoError(t, s.SetSlot(100))
	want := common.Hash{0x42}
	require.NoError(t, s.SetBlockRootAt(63, want))

	got, err := state2.GetProposerDependentRoot(s, 3)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestGetProposerDependentRootUsesGenesisRoot(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 32
	cfg.MinSeedLookahead = 1

	for _, version := range []clparams.StateVersion{clparams.ElectraVersion, clparams.FuluVersion, clparams.GloasVersion} {
		t.Run(version.String(), func(t *testing.T) {
			s := state2.New(&cfg)
			s.SetVersion(version)
			var genesisRoots [2]common.Hash
			for epoch := range genesisRoots {
				root, err := state2.GetProposerDependentRoot(s, uint64(epoch))
				require.NoError(t, err, "epoch %d", epoch)
				genesisRoots[epoch] = root
			}

			require.NoError(t, transition.DefaultMachine.ProcessSlots(s, 1))
			want, err := s.GetBlockRootAtSlot(0)
			require.NoError(t, err)
			for epoch, root := range genesisRoots {
				require.Equal(t, want, root, "epoch %d before slot processing", epoch)
				got, err := state2.GetProposerDependentRoot(s, uint64(epoch))
				require.NoError(t, err, "epoch %d", epoch)
				require.Equal(t, want, got, "epoch %d after slot processing", epoch)
			}
		})
	}
}

func TestApplyDepositForBuilder_NewBuilder_WithValidSignature(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig

	s := state2.New(&cfg)
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, 73)
	s.SetBuilders(builders)

	pubkey, creds, amount, sig := makeValidBuilderDeposit(t, &cfg)

	// Pre-conditions.
	require.Equal(t, byte(cfg.BuilderWithdrawalPrefix), creds[0])
	require.True(t, state2.IsBuilderWithdrawalCredential(creds, &cfg))

	slot := uint64(100)
	require.NoError(t, state2.ApplyDepositForBuilder(s, pubkey, creds, amount, sig, slot))

	// Post-condition: builder was added.
	newBuilders := s.GetBuilders()
	require.Equal(t, 1, newBuilders.Len(), "exactly one builder should be registered")

	b := newBuilders.Get(0)
	require.Equal(t, pubkey, b.Pubkey)
	require.Equal(t, cfg.PayloadBuilderVersion, b.Version)
	require.Equal(t, common.BytesToAddress(creds[12:]), b.ExecutionAddress)
	require.Equal(t, amount, b.Balance)
}

// TestApplyDepositForBuilder_TopUp verifies that depositing to an existing
// builder increases its balance instead of creating a duplicate.
func TestApplyDepositForBuilder_TopUp(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig

	s := state2.New(&cfg)
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, 73)

	feeRecipient := common.HexToAddress("0xaaaa")

	pubkey, creds, _, _ := makeValidBuilderDeposit(t, &cfg)
	builders.Append(&cltypes.Builder{
		Pubkey:            pubkey,
		Version:           creds[0],
		ExecutionAddress:  feeRecipient,
		Balance:           1e9,
		DepositEpoch:      0,
		WithdrawableEpoch: cfg.FarFutureEpoch,
	})
	s.SetBuilders(builders)

	topUpAmount := uint64(2e9)
	// Signature is not checked for existing builders — zero sig is fine.
	require.NoError(t, state2.ApplyDepositForBuilder(s, pubkey, creds, topUpAmount, common.Bytes96{}, 200))

	updatedBuilders := s.GetBuilders()
	require.Equal(t, 1, updatedBuilders.Len(), "no new builder should be created on top-up")
	require.Equal(t, uint64(1e9)+topUpAmount, updatedBuilders.Get(0).Balance)
}

func TestApplyDepositForBuilderTopUpSkipsNilBuilderEntries(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig

	s := state2.New(&cfg)
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, 73)

	pubkey, creds, _, _ := makeValidBuilderDeposit(t, &cfg)
	builders.Append(nil)
	builders.Append(&cltypes.Builder{
		Pubkey:            pubkey,
		Version:           creds[0],
		Balance:           1e9,
		WithdrawableEpoch: cfg.FarFutureEpoch,
	})
	s.SetBuilders(builders)

	require.NoError(t, state2.ApplyDepositForBuilder(s, pubkey, creds, 2e9, common.Bytes96{}, 200))

	require.Nil(t, s.GetBuilders().Get(0))
	require.Equal(t, uint64(3e9), s.GetBuilders().Get(1).Balance)
}

func TestApplyDepositForBuilderNewBuilderSkipsNilBuilderEntries(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig

	s := state2.New(&cfg)
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, 73)
	builders.Append(nil)
	s.SetBuilders(builders)

	pubkey, creds, amount, sig := makeValidBuilderDeposit(t, &cfg)

	require.NoError(t, state2.ApplyDepositForBuilder(s, pubkey, creds, amount, sig, 200))

	require.Nil(t, s.GetBuilders().Get(0))
	require.Equal(t, 2, s.GetBuilders().Len())
	require.Equal(t, pubkey, s.GetBuilders().Get(1).Pubkey)
	require.Equal(t, amount, s.GetBuilders().Get(1).Balance)
}

func TestIsBuilderPubkeySkipsNilBuilderEntries(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig

	s := state2.New(&cfg)
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, 73)
	pubkey := common.Bytes48{0x11}
	builders.Append(nil)
	builders.Append(&cltypes.Builder{Pubkey: pubkey})
	s.SetBuilders(builders)

	require.True(t, state2.IsBuilderPubkey(s, pubkey))
	require.False(t, state2.IsBuilderPubkey(s, common.Bytes48{0x22}))
}

// TestApplyDepositForBuilder_InvalidSignature_Ignored verifies that a new
// builder deposit with an invalid signature is silently ignored.
func TestApplyDepositForBuilder_InvalidSignature_Ignored(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig

	s := state2.New(&cfg)
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, 73)
	s.SetBuilders(builders)

	var (
		pubkey common.Bytes48
		creds  common.Hash
	)
	pubkey[0] = 0xAA
	creds[0] = 0x03

	require.NoError(t, state2.ApplyDepositForBuilder(s, pubkey, creds, 1e9, common.Bytes96{}, 0))

	require.Equal(t, 0, s.GetBuilders().Len(),
		"invalid signature should prevent builder registration")
}

func TestApplyBuilderDepositRequestRejectsValidatorDepositSignature(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := state2.New(&cfg)
	s.SetBuilders(solid.NewStaticListSSZ[*cltypes.Builder](64, 73))

	pubkey, creds, amount, sig := makeValidBuilderDeposit(t, &cfg)
	require.NoError(t, state2.ApplyBuilderDepositRequest(s, &solid.BuilderDepositRequest{
		PubKey:                pubkey,
		WithdrawalCredentials: creds,
		Amount:                amount,
		Signature:             sig,
	}))

	require.Equal(t, 0, s.GetBuilders().Len())
}

func TestAddBuilderToRegistryRejectsFullRegistry(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.BuilderRegistryLimit = 1
	s := state2.New(&cfg)
	builders := solid.NewStaticListSSZ[*cltypes.Builder](int(cfg.BuilderRegistryLimit), new(cltypes.Builder).EncodingSizeSSZ())
	builders.Append(&cltypes.Builder{
		Pubkey:            common.Bytes48{0x11},
		Version:           cfg.PayloadBuilderVersion,
		Balance:           1,
		WithdrawableEpoch: cfg.FarFutureEpoch,
	})
	s.SetBuilders(builders)

	err := state2.AddBuilderToRegistry(s, common.Bytes48{0x22}, cfg.PayloadBuilderVersion, common.Address{0x33}, 1, s.Slot())

	require.Error(t, err)
	require.Contains(t, err.Error(), "builder registry full")
	require.Equal(t, 1, s.GetBuilders().Len())
	require.Equal(t, common.Bytes48{0x11}, s.GetBuilders().Get(0).Pubkey)
}

func TestApplyBuilderDepositRequestTopUpSweptExitedBuilderResetsWithdrawableEpoch(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := state2.New(&cfg)
	require.NoError(t, s.SetSlot(cfg.SlotsPerEpoch*10))
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, 73)
	pubkey := common.Bytes48{0x11}
	builders.Append(&cltypes.Builder{
		Pubkey:            pubkey,
		Version:           cfg.PayloadBuilderVersion,
		Balance:           0,
		WithdrawableEpoch: 1,
	})
	s.SetBuilders(builders)

	require.NoError(t, state2.ApplyBuilderDepositRequest(s, &solid.BuilderDepositRequest{
		PubKey:                pubkey,
		WithdrawalCredentials: common.Hash{byte(cfg.BuilderWithdrawalPrefix)},
		Amount:                25,
	}))

	builder := s.GetBuilders().Get(0)
	require.Equal(t, uint64(25), builder.Balance)
	require.Equal(t, uint64(10)+cfg.MinBuilderWithdrawabilityDelay, builder.WithdrawableEpoch)
}

func TestApplyBuilderDepositRequestTopUpUnsweptExitedBuilderKeepsWithdrawableEpoch(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := state2.New(&cfg)
	require.NoError(t, s.SetSlot(cfg.SlotsPerEpoch*10))
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, 73)
	pubkey := common.Bytes48{0x11}
	builders.Append(&cltypes.Builder{
		Pubkey:            pubkey,
		Version:           cfg.PayloadBuilderVersion,
		Balance:           10,
		WithdrawableEpoch: 1,
	})
	s.SetBuilders(builders)

	require.NoError(t, state2.ApplyBuilderDepositRequest(s, &solid.BuilderDepositRequest{
		PubKey:                pubkey,
		WithdrawalCredentials: common.Hash{byte(cfg.BuilderWithdrawalPrefix)},
		Amount:                25,
	}))

	builder := s.GetBuilders().Get(0)
	require.Equal(t, uint64(35), builder.Balance)
	require.Equal(t, uint64(1), builder.WithdrawableEpoch)
}

func TestBuilderHelpersRejectHugeIndex(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := state2.New(&cfg)
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, 73)
	builders.Append(&cltypes.Builder{
		Balance:           cfg.MinDepositAmount,
		WithdrawableEpoch: cfg.FarFutureEpoch,
	})
	s.SetBuilders(builders)

	require.False(t, state2.IsActiveBuilder(s, math.MaxUint64))
	require.False(t, state2.CanBuilderCoverBid(s, math.MaxUint64, 1))
}

func TestApplyBuilderDepositRequestDoesNotOverflowBalance(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := state2.New(&cfg)
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, 73)
	pubkey := common.Bytes48{0x11}
	builders.Append(&cltypes.Builder{
		Pubkey:            pubkey,
		Version:           cfg.PayloadBuilderVersion,
		Balance:           math.MaxUint64,
		WithdrawableEpoch: cfg.FarFutureEpoch,
	})
	s.SetBuilders(builders)

	err := state2.ApplyBuilderDepositRequest(s, &solid.BuilderDepositRequest{
		PubKey:                pubkey,
		WithdrawalCredentials: common.Hash{byte(cfg.BuilderWithdrawalPrefix)},
		Amount:                1,
	})

	require.Error(t, err)
	require.Contains(t, err.Error(), "builder balance overflow")
	require.Equal(t, uint64(math.MaxUint64), s.GetBuilders().Get(0).Balance)
}

func TestBuilderBidCapacity(t *testing.T) {
	for _, test := range []struct {
		name               string
		balance            uint64
		minDepositAmount   uint64
		pendingWithdrawals uint64
		wantCapacity       uint64
		wantOK             bool
	}{
		{name: "exact minimum", balance: 10, minDepositAmount: 10, wantOK: true},
		{name: "below minimum", balance: 9, minDepositAmount: 10},
		{name: "available balance", balance: 30, minDepositAmount: 10, pendingWithdrawals: 5, wantCapacity: 15, wantOK: true},
		{name: "exact max", balance: math.MaxUint64, minDepositAmount: 1, wantCapacity: math.MaxUint64 - 1, wantOK: true},
		{name: "minimum and pending overflow", balance: math.MaxUint64, minDepositAmount: 2, pendingWithdrawals: math.MaxUint64 - 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			capacity, ok := state2.BuilderBidCapacity(test.balance, test.minDepositAmount, test.pendingWithdrawals)
			require.Equal(t, test.wantCapacity, capacity)
			require.Equal(t, test.wantOK, ok)
		})
	}
}

func TestCanBuilderCoverBidZeroCapacity(t *testing.T) {
	for _, test := range []struct {
		name               string
		balance            uint64
		pendingWithdrawals []uint64
		want               bool
	}{
		{name: "exact minimum", balance: clparams.MainnetBeaconConfig.MinDepositAmount, want: true},
		{name: "below minimum deposit", balance: 1},
		{name: "minimum plus pending overflows", balance: math.MaxUint64, pendingWithdrawals: []uint64{math.MaxUint64, 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			s := state2.New(&cfg)
			builders := solid.NewStaticListSSZ[*cltypes.Builder](1, new(cltypes.Builder).EncodingSizeSSZ())
			builders.Append(&cltypes.Builder{Balance: test.balance})
			s.SetBuilders(builders)
			withdrawals := solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](len(test.pendingWithdrawals), new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ())
			for _, amount := range test.pendingWithdrawals {
				withdrawals.Append(&cltypes.BuilderPendingWithdrawal{BuilderIndex: 0, Amount: amount})
			}
			s.SetBuilderPendingWithdrawals(withdrawals)

			require.Equal(t, test.want, state2.CanBuilderCoverBid(s, 0, 0))
		})
	}
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func makeValidBuilderDeposit(t *testing.T, cfg *clparams.BeaconChainConfig) (
	pubkey common.Bytes48,
	withdrawalCredentials common.Hash,
	amount uint64,
	signature common.Bytes96,
) {
	t.Helper()

	privKey, err := bls.GenerateKey()
	require.NoError(t, err)

	compressed := bls.CompressPublicKey(privKey.PublicKey())
	copy(pubkey[:], compressed)

	feeRecipient := common.HexToAddress("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")

	withdrawalCredentials[0] = byte(cfg.BuilderWithdrawalPrefix)
	copy(withdrawalCredentials[12:], feeRecipient[:])

	amount = cfg.MinDepositAmount // 1e9 Gwei

	// Compute deposit signing root matching IsValidDepositSignature.
	dd := &cltypes.DepositData{
		PubKey:                pubkey,
		WithdrawalCredentials: withdrawalCredentials,
		Amount:                amount,
	}

	msgHash, err := dd.MessageHash()
	require.NoError(t, err)

	domain, err := fork.ComputeDomain(
		cfg.DomainDeposit[:],
		utils.Uint32ToBytes4(uint32(cfg.GenesisForkVersion)),
		[32]byte{},
	)
	require.NoError(t, err)

	signingRoot := crypto.Sha256(msgHash[:], domain)

	sigObj := privKey.Sign(signingRoot[:])
	copy(signature[:], sigObj.Bytes())

	return pubkey, withdrawalCredentials, amount, signature
}

func TestInitiateBuilderExitIgnoresIndexPastInt(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := state2.New(&cfg)
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, 73)
	builders.Append(&cltypes.Builder{Version: cfg.PayloadBuilderVersion, WithdrawableEpoch: cfg.FarFutureEpoch})
	s.SetBuilders(builders)

	for _, index := range []uint64{1 << 63, math.MaxUint64} {
		s.InitiateBuilderExit(index)
	}
	require.Equal(t, cfg.FarFutureEpoch, s.GetBuilders().Get(0).WithdrawableEpoch)
}
