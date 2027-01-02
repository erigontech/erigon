package statechange

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

func signedPendingDeposit(t *testing.T, cfg *clparams.BeaconChainConfig, privateKey *bls.PrivateKey, prefix byte, amount uint64) *solid.PendingDeposit {
	t.Helper()
	if privateKey == nil {
		var err error
		privateKey, err = bls.GenerateKey()
		require.NoError(t, err)
	}
	d := &solid.PendingDeposit{Amount: amount}
	copy(d.PubKey[:], bls.CompressPublicKey(privateKey.PublicKey()))
	d.WithdrawalCredentials[0] = prefix
	message, err := (&cltypes.DepositData{
		PubKey:                d.PubKey,
		WithdrawalCredentials: d.WithdrawalCredentials,
		Amount:                d.Amount,
	}).MessageHash()
	require.NoError(t, err)
	domain, err := fork.ComputeDomain(cfg.DomainDeposit[:], utils.Uint32ToBytes4(uint32(cfg.GenesisForkVersion)), [32]byte{})
	require.NoError(t, err)
	signingRoot := crypto.Sha256(message[:], domain)
	copy(d.Signature[:], privateKey.Sign(signingRoot[:]).Bytes())
	return d
}

func mainnetConfigWithHezeAt(epoch uint64) *clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.HezeForkEpoch = epoch
	return &cfg
}

func TestProcessPendingDepositsBlsCredentialsForNewValidatorsFromHeze(t *testing.T) {
	cfg := mainnetConfigWithHezeAt(1)
	forkSlot := cfg.HezeForkEpoch * cfg.SlotsPerEpoch
	for _, test := range []struct {
		name           string
		version        clparams.StateVersion
		prefix         byte
		slot           uint64
		wantValidators int
	}{
		{"heze 0x00 from the fork slot", clparams.HezeVersion, byte(cfg.BLSWithdrawalPrefixByte), forkSlot, 0},
		{"heze 0x00 from the last slot before the fork", clparams.HezeVersion, byte(cfg.BLSWithdrawalPrefixByte), forkSlot - 1, 1},
		{"heze 0x01", clparams.HezeVersion, byte(cfg.ETH1AddressWithdrawalPrefixByte), forkSlot, 1},
		{"heze 0x02", clparams.HezeVersion, byte(cfg.CompoundingWithdrawalPrefix), forkSlot, 1},
		{"gloas 0x00", clparams.GloasVersion, byte(cfg.BLSWithdrawalPrefixByte), forkSlot - 1, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := newRewardsTestStateWithConfig(t, cfg, 64)
			upgradeTo(t, s, test.version)
			s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: cfg.HezeForkEpoch})
			before := s.ValidatorLength()
			deposits := solid.NewPendingDepositList(cfg)
			deposit := signedPendingDeposit(t, cfg, nil, test.prefix, cfg.MinActivationBalance)
			deposit.Slot = test.slot
			deposits.Append(deposit)
			s.SetPendingDeposits(deposits)

			require.NoError(t, ProcessPendingDeposits(s))
			require.Zero(t, s.GetPendingDeposits().Len())
			require.Equal(t, before+test.wantValidators, s.ValidatorLength())
		})
	}
}

func TestProcessPendingDepositsTopsUpExistingValidatorWithBlsCredentialsInHeze(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	s := newRewardsTestState(t, 64)
	upgradeTo(t, s, clparams.HezeVersion)
	validator := s.ValidatorSet().Get(5)
	creds := validator.WithdrawalCredentials()
	creds[0] = byte(cfg.BLSWithdrawalPrefixByte)
	require.NoError(t, s.SetWithdrawalCredentialForValidatorAtIndex(5, creds))
	balance, err := s.ValidatorBalance(5)
	require.NoError(t, err)

	deposits := solid.NewPendingDepositList(cfg)
	deposits.Append(&solid.PendingDeposit{
		PubKey:                validator.PublicKey(),
		WithdrawalCredentials: common.Hash(creds),
		Amount:                1_000_000_000,
	})
	s.SetPendingDeposits(deposits)

	require.NoError(t, ProcessPendingDeposits(s))
	after, err := s.ValidatorBalance(5)
	require.NoError(t, err)
	require.Equal(t, balance+1_000_000_000, after)
}

func TestProcessPendingDepositsSkippedBlsDepositsConsumeChurnInHeze(t *testing.T) {
	cfg := mainnetConfigWithHezeAt(0)
	s := newRewardsTestStateWithConfig(t, cfg, 64)
	upgradeTo(t, s, clparams.HezeVersion)
	churn := state.GetActivationChurnLimit(s)
	amount := churn * 2 / 5
	deposits := solid.NewPendingDepositList(cfg)
	var last *solid.PendingDeposit
	for range 3 {
		last = signedPendingDeposit(t, cfg, nil, byte(cfg.BLSWithdrawalPrefixByte), amount)
		deposits.Append(last)
	}
	s.SetPendingDeposits(deposits)
	before := s.ValidatorLength()

	require.NoError(t, ProcessPendingDeposits(s))
	require.Equal(t, before, s.ValidatorLength())
	require.Equal(t, 1, s.GetPendingDeposits().Len())
	require.Equal(t, last.PubKey, s.GetPendingDeposits().Get(0).PubKey)
	require.Equal(t, churn-2*amount, s.GetDepositBalanceToConsume())
}

func TestProcessPendingDepositsSamePubkeyTwiceInHeze(t *testing.T) {
	cfg := mainnetConfigWithHezeAt(0)
	bls0 := byte(cfg.BLSWithdrawalPrefixByte)
	eth1 := byte(cfg.ETH1AddressWithdrawalPrefixByte)
	for _, test := range []struct {
		name          string
		first, second byte
		wantBalance   uint64
	}{
		{"0x00 then 0x01", bls0, eth1, cfg.MinActivationBalance},
		{"0x01 then 0x00", eth1, bls0, 2 * cfg.MinActivationBalance},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := newRewardsTestStateWithConfig(t, cfg, 64)
			upgradeTo(t, s, clparams.HezeVersion)
			before := s.ValidatorLength()
			privateKey, err := bls.GenerateKey()
			require.NoError(t, err)
			first := signedPendingDeposit(t, cfg, privateKey, test.first, cfg.MinActivationBalance)
			second := signedPendingDeposit(t, cfg, privateKey, test.second, cfg.MinActivationBalance)
			deposits := solid.NewPendingDepositList(cfg)
			deposits.Append(first)
			deposits.Append(second)
			s.SetPendingDeposits(deposits)

			require.NoError(t, ProcessPendingDeposits(s))
			require.Zero(t, s.GetPendingDeposits().Len())
			require.Equal(t, before+1, s.ValidatorLength())
			index, ok := s.ValidatorIndexByPubkey(first.PubKey[:])
			require.True(t, ok)
			require.Equal(t, uint64(before), index)
			creds := s.ValidatorSet().Get(int(index)).WithdrawalCredentials()
			require.Equal(t, eth1, creds[0])
			balance, err := s.ValidatorBalance(int(index))
			require.NoError(t, err)
			require.Equal(t, test.wantBalance, balance)
		})
	}
}
