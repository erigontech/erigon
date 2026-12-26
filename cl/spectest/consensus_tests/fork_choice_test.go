// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package consensus_tests

import (
	"fmt"
	"os"
	"os/exec"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

const runForkChoiceHelperEnv = "RUN_FORK_CHOICE_HELPER"

func TestForkChoiceRunnerRunsStepsAfterPayloadInfo(t *testing.T) {
	requireForkChoiceFailsOnInvalidTick(t, "{}", "invalid on_tick is not supported")
}

func TestForkChoiceRunnerRefusesInvalidStepWithoutSignatureChecks(t *testing.T) {
	requireForkChoiceFailsOnInvalidTick(t, "{bls_setting: 2}", "an invalid step with bls_setting 2 is not supported")
}

func requireForkChoiceFailsOnInvalidTick(t *testing.T, meta, message string) {
	if os.Getenv(runForkChoiceHelperEnv) == "1" {
		runForkChoiceWithTrailingInvalidTick(t, meta)
		return
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), runForkChoiceHelperEnv+"=1")
	out, err := cmd.CombinedOutput()
	require.Error(t, err, string(out))
	require.Contains(t, string(out), message, string(out))
}

func runForkChoiceWithTrailingInvalidTick(t *testing.T, meta string) {
	genesis, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)
	anchor, err := utils.EncodeSSZSnappy(genesis)
	require.NoError(t, err)
	steps := `
- block_hash: '0x0000000000000000000000000000000000000000000000000000000000000001'
  payload_status: {status: SYNCING, latest_valid_hash: null, validation_error: null}
- tick: 1
  valid: false
`
	root := fstest.MapFS{
		"anchor_state.ssz_snappy": {Data: anchor},
		"meta.yaml":               {Data: []byte(meta)},
		"steps.yaml":              {Data: []byte(steps)},
	}
	c := spectest.TestCase{ForkPhaseName: "phase0"}
	require.NoError(t, (&ForkChoice{}).Run(t, root, c))
}

func TestForkChoiceRunnerChecksRepeatedAttesterSlashing(t *testing.T) {
	for _, slashed := range []bool{false, true} {
		t.Run(fmt.Sprintf("slashed=%t", slashed), func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			s := state.New(&cfg)
			key, err := bls.GenerateKey()
			require.NoError(t, err)
			v := solid.NewValidator()
			v.SetPublicKey([48]byte(bls.CompressPublicKey(key.PublicKey())))
			v.SetEffectiveBalance(cfg.MaxEffectiveBalance)
			v.SetSlashed(slashed)
			v.SetExitEpoch(cfg.FarFutureEpoch)
			v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
			require.NoError(t, s.AddValidator(v, cfg.MaxEffectiveBalance))

			domain, err := s.GetDomain(cfg.DomainBeaconAttester, 0)
			require.NoError(t, err)
			vote := func(blockRoot common.Hash) *cltypes.IndexedAttestation {
				att := cltypes.NewIndexedAttestation(clparams.Phase0Version)
				att.AttestingIndices.Append(0)
				att.Data = &solid.AttestationData{BeaconBlockRoot: blockRoot}
				root, err := fork.ComputeSigningRoot(att.Data, domain)
				require.NoError(t, err)
				copy(att.Signature[:], key.Sign(root[:]).Bytes())
				return att
			}
			slashing := &cltypes.AttesterSlashing{Attestation_1: vote(common.Hash{1}), Attestation_2: vote(common.Hash{2})}
			valid, err := utils.EncodeSSZSnappy(slashing)
			require.NoError(t, err)
			slashing.Attestation_2.Signature = slashing.Attestation_1.Signature
			badSignature, err := utils.EncodeSSZSnappy(slashing)
			require.NoError(t, err)

			steps := `
- {attester_slashing: valid, valid: true}
- {attester_slashing: valid, valid: true}
- {attester_slashing: bad_signature, valid: false}
`
			root := fstest.MapFS{
				"anchor_state.ssz_snappy":  stateFixtureFile(t, s),
				"valid.ssz_snappy":         {Data: valid},
				"bad_signature.ssz_snappy": {Data: badSignature},
				"steps.yaml":               {Data: []byte(steps)},
			}
			require.NoError(t, (&ForkChoice{}).Run(t, root, spectest.TestCase{ForkPhaseName: "phase0"}))

			root["config.yaml"] = &fstest.MapFile{Data: []byte("ATTESTER_SLASHINGS_DISABLED_EPOCH: 0\n")}
			require.NoError(t, (&ForkChoice{}).Run(t, root, spectest.TestCase{ForkPhaseName: "phase0"}))
		})
	}
}
