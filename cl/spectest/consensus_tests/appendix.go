// Copyright 2024 The Erigon Authors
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
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
)

var TestFormats = spectest.Appendix{}

func init() {
	// The UnimplementedHandler entries under fork_choice and networking are tracked in https://github.com/erigontech/erigon/issues/25698.
	TestFormats.Add("bls").
		With("aggregate_verify", &BlsAggregateVerify{}).
		With("aggregate", spectest.UnimplementedHandler).
		With("eth_aggregate_pubkeys", spectest.UnimplementedHandler).
		With("eth_fast_aggregate_verify", spectest.UnimplementedHandler).
		With("fast_aggregate_verify", spectest.UnimplementedHandler).
		With("sign", spectest.UnimplementedHandler).
		With("verify", spectest.UnimplementedHandler)
	TestFormats.Add("epoch_processing").
		With("effective_balance_updates", effectiveBalancesUpdateTest).
		With("eth1_data_reset", eth1DataResetTest).
		With("historical_roots_update", historicalRootsUpdateTest).
		With("inactivity_updates", inactivityUpdateTest).
		With("justification_and_finalization", justificationFinalizationTest).
		With("participation_flag_updates", participationFlagUpdatesTest).
		With("randao_mixes_reset", randaoMixesTest).
		With("registry_updates", registryUpdatesTest).
		With("rewards_and_penalties", rewardsAndPenaltiesTest).
		With("slashings", slashingsTest).
		With("slashings_reset", slashingsResetTest).
		With("participation_record_updates", participationRecordUpdatesTest).
		With("pending_deposits", pendingDepositTest).
		With("pending_consolidations", PendingConsolidationTest).
		With("proposer_lookahead", ProposerLookaheadTest).
		With("historical_summaries_update", historicalSummariesUpdateTest).
		With("builder_pending_payments", builderPendingPaymentsTest).
		With("pending_deposits_churn", pendingDepositTest).
		With("ptc_window", ptcWindowTest).
		With("attesting_set_update", NewEpochProcessing(statechange.ProcessAttestingSetUpdate))
	TestFormats.Add("finality").
		With("finality", FinalityFinality)
	TestFormats.Add("fork_choice").
		With("get_head", &ForkChoice{}).
		With("get_proposer_head", spectest.UnimplementedHandler).
		With("on_block", &ForkChoice{}).
		With("on_attestation", &ForkChoice{}).
		With("on_payload_attestation_message", &ForkChoice{}).
		With("payload_data_availability", &ForkChoice{}).
		With("payload_timeliness", &ForkChoice{}).
		With("on_merge_block", &ForkChoice{}).
		With("ex_ante", &ForkChoice{}).
		With("on_execution_payload_envelope", &ForkChoice{}).
		With("get_parent_payload_status", &ForkChoice{}).
		With("payload_boost", &ForkChoice{}).
		With("should_apply_proposer_boost", &ForkChoice{}).
		With("reorg", &ForkChoice{}).
		With("filter_node_tree_variants", &ForkChoice{}).
		With("withholding", &ForkChoice{}).
		With("deposit_with_reorg", &ForkChoice{})
	TestFormats.Add("fast_confirmation").
		With("basic", &ForkChoice{}).
		With("current_epoch", &ForkChoice{}).
		With("empty_slots", &ForkChoice{}).
		With("ffg", &ForkChoice{}).
		With("is_one_confirmed", &ForkChoice{}).
		With("previous_epoch", &ForkChoice{}).
		With("reconfirmation", &ForkChoice{}).
		With("restart_gu", &ForkChoice{}).
		With("revert_finality", &ForkChoice{}).
		With("variables", &ForkChoice{})
	TestFormats.Add("fork").
		With("fork", ForksFork)
	TestFormats.Add("genesis").
		With("validity", spectest.UnimplementedHandler).
		With("initialization", spectest.UnimplementedHandler)
	TestFormats.Add("kzg").
		With("", spectest.UnimplementedHandler)
	TestFormats.Add("light_client").
		WithFn("single_merkle_proof", LightClientBeaconBlockBodyExecutionMerkleProof)
	TestFormats.Add("merkle_proof").
		With("single_merkle_proof", Eip4844MerkleProof)
	TestFormats.Add("operations").
		WithFn("attestation", operationAttestationHandler).
		WithFn("attester_slashing", operationAttesterSlashingHandler).
		WithFn("proposer_slashing", operationProposerSlashingHandler).
		WithFn("block_header", operationBlockHeaderHandler).
		WithFn("deposit", operationDepositHandler).
		WithFn("voluntary_exit", operationVoluntaryExitHandler).
		WithFn("voluntary_exit_churn", operationVoluntaryExitHandler).
		WithFn("sync_aggregate", operationSyncAggregateHandler).
		WithFn("withdrawals", operationWithdrawalHandler).
		WithFn("bls_to_execution_change", operationSignedBlsChangeHandler).
		WithFn("consolidation_request", operationConsolidationRequestHandler).
		WithFn("deposit_request", operationDepositRequstHandler).
		WithFn("withdrawal_request", operationWithdrawalRequstHandler).
		WithFn("execution_payload", operationExecutionPayloadHandler).
		WithFn("execution_payload_bid", operationExecutionPayloadBidHandler).
		WithFn("payload_attestation", operationPayloadAttestationHandler).
		WithFn("parent_execution_payload", operationParentExecutionPayloadHandler).
		WithFn("builder_deposit_request", operationBuilderDepositRequestHandler).
		WithFn("builder_exit_request", operationBuilderExitRequestHandler).
		WithFn("validator_pq_registration_request", operationValidatorPQRegistrationRequestHandler).
		WithFn("builder_pq_registration_request", operationBuilderPQRegistrationRequestHandler).
		WithFn("randao", operationRandaoHandler)
	TestFormats.Add("random").
		With("random", SanityBlocks)
	TestFormats.Add("rewards").
		With("basic", &RewardsCore{}).
		With("random", &RewardsCore{}).
		With("leak", &RewardsCore{}).
		With("inactivity_scores", &RewardsCore{})
	TestFormats.Add("sanity").
		With("slots", SanitySlots).
		With("blocks", SanityBlocks)
	TestFormats.Add("shuffling").
		With("core", &ShufflingCore{})
	TestFormats.Add("ssz_generic").
		With("", spectest.UnimplementedHandler)
	TestFormats.Add("sync").
		With("optimistic", &ForkChoice{})
	TestFormats.Add("transition").
		With("core", &TransitionCore{})
	TestFormats.Add("networking").
		WithFn("compute_columns_for_custody_group", TestComputeColumnsForCustodyGroup).
		WithFn("get_custody_groups", TestGetCustodyGroups).
		WithFn("gossip_beacon_aggregate_and_proof", serviceGossipHandler).
		WithFn("gossip_beacon_attestation", serviceGossipHandler).
		WithFn("gossip_beacon_block", serviceGossipHandler).
		WithFn("gossip_blob_sidecar", serviceGossipHandler).
		WithFn("gossip_data_column_sidecar", serviceGossipHandler).
		WithFn("gossip_execution_payload_bid", serviceGossipHandler).
		WithFn("gossip_execution_payload_envelope", serviceGossipHandler).
		WithFn("gossip_partial_data_column_sidecar", serviceGossipHandler).
		WithFn("gossip_payload_attestation_message", serviceGossipHandler).
		WithFn("gossip_proposer_preferences", serviceGossipHandler).
		WithFn("gossip_voluntary_exit", serviceGossipHandler).
		WithFn("gossip_attester_slashing", gossipAttesterSlashingHandler).
		WithFn("gossip_bls_to_execution_change", gossipBLSToExecutionChangeHandler).
		WithFn("gossip_proposer_slashing", gossipProposerSlashingHandler).
		WithFn("gossip_sync_committee_message", gossipSyncCommitteeMessageHandler).
		WithFn("gossip_sync_committee_contribution_and_proof", gossipSyncContributionHandler)

	addSszTests()
}

func newSyncAggregate() *cltypes.SyncAggregate {
	return cltypes.NewSyncAggregateWithSize(int(clparams.MainnetBeaconConfig.SyncCommitteeSize) / 8)
}

func newContribution() *cltypes.Contribution {
	contribution := &cltypes.Contribution{}
	contribution.SetAggregationBitsSize(clparams.MainnetBeaconConfig.SyncCommitteeAggregationBitsSize())
	return contribution
}

func addSszTests() {
	TestFormats.Add("ssz_static").
		With("AggregateAndProof", getSSZStaticConsensusTest(&cltypes.AggregateAndProof{})).
		With("AttestationData", getSSZStaticConsensusTest(&solid.AttestationData{})).
		With("BeaconBlockHeader", getSSZStaticConsensusTest(&cltypes.BeaconBlockHeader{})).
		With("BeaconState", getSSZStaticConsensusTest(state.New(&clparams.MainnetBeaconConfig))).
		With("BlobIdentifier", getSSZStaticConsensusTest(&cltypes.BlobIdentifier{})).
		With("BlobSidecar", getSSZStaticConsensusTest(&cltypes.BlobSidecar{})).
		With("BLSToExecutionChange", getSSZStaticConsensusTest(&cltypes.BLSToExecutionChange{})).
		With("Checkpoint", getSSZStaticConsensusTest(&solid.Checkpoint{})).
		With("ContributionAndProof", sszStaticTestNewObjectByFunc(func(clparams.StateVersion) *cltypes.ContributionAndProof {
			return &cltypes.ContributionAndProof{Contribution: newContribution()}
		}, withTestJson())).
		With("Deposit", getSSZStaticConsensusTest(&cltypes.Deposit{})).
		With("DepositData", getSSZStaticConsensusTest(&cltypes.DepositData{})).
		//	With("DepositMessage", getSSZStaticConsensusTest(&cltypes.DepositMessage{})).
		// With("Eth1Block", getSSZStaticConsensusTest(&cltypes.Eth1Block{})).
		With("Eth1Data", getSSZStaticConsensusTest(&cltypes.Eth1Data{})).
		With("Fork", getSSZStaticConsensusTest(&cltypes.Fork{})).
		// With("ForkData", getSSZStaticConsensusTest(&cltypes.ForkData{})).
		// With("HistoricalBatch", getSSZStaticConsensusTest(&cltypes.HistoricalBatch{})).
		With("HistoricalSummary", getSSZStaticConsensusTest(&cltypes.HistoricalSummary{})).
		With("LightClientBootstrap", getSSZStaticConsensusTest(&cltypes.LightClientBootstrap{})).
		With("LightClientFinalityUpdate", getSSZStaticConsensusTest(&cltypes.LightClientFinalityUpdate{})).
		With("LightClientOptimisticUpdate", getSSZStaticConsensusTest(&cltypes.LightClientOptimisticUpdate{})).
		// With("LightClientUpdate", getSSZStaticConsensusTest(&cltypes.LightClientUpdate{})).
		With("PendingAttestation", getSSZStaticConsensusTest(&solid.PendingAttestation{})).
		//		With("PowBlock", getSSZStaticConsensusTest(&cltypes.PowBlock{})). Unimplemented
		With("ProposerSlashing", getSSZStaticConsensusTest(&cltypes.ProposerSlashing{})).
		With("SignedAggregateAndProof", getSSZStaticConsensusTest(&cltypes.SignedAggregateAndProof{})).
		With("SignedBeaconBlockHeader", getSSZStaticConsensusTest(&cltypes.SignedBeaconBlockHeader{})).
		// With("SignedBlobSidecar", getSSZStaticConsensusTest(&cltypes.SignedBlobSideCar{})).
		With("SignedBLSToExecutionChange", getSSZStaticConsensusTest(&cltypes.SignedBLSToExecutionChange{})).
		With("SignedContributionAndProof", sszStaticTestNewObjectByFunc(func(clparams.StateVersion) *cltypes.SignedContributionAndProof {
			return &cltypes.SignedContributionAndProof{Message: &cltypes.ContributionAndProof{Contribution: newContribution()}}
		}, withTestJson())).
		With("SignedVoluntaryExit", getSSZStaticConsensusTest(&cltypes.SignedVoluntaryExit{})).
		//	With("SigningData", getSSZStaticConsensusTest(&cltypes.SigningData{})). Not needed.
		With("SyncAggregate", sszStaticTestNewObjectByFunc(func(clparams.StateVersion) *cltypes.SyncAggregate {
			return newSyncAggregate()
		}, withTestJson())).
		With("SyncAggregatorSelectionData", getSSZStaticConsensusTest(&cltypes.SyncAggregatorSelectionData{})).
		With("SyncCommittee", sszStaticTestNewObjectByFunc(func(clparams.StateVersion) *solid.SyncCommittee {
			return solid.NewSyncCommitteeWithSize(int(clparams.MainnetBeaconConfig.SyncCommitteeSize))
		}, withTestJson())).
		//	With("SyncCommitteeMessage", getSSZStaticConsensusTest(&cltypes.SyncCommitteeMessage{})).
		With("Validator", sszStaticTestNewObjectByFunc(func(v clparams.StateVersion) solid.Validator {
			if v >= clparams.IzarVersion {
				return solid.NewValidatorPQ()
			}
			return solid.NewValidator()
		})).
		With("ExecutionPayloadHeader", sszStaticTestNewObjectByFunc(
			cltypes.NewEth1Header, withTestJson(),
		)).
		With("SyncCommitteeContribution", sszStaticTestNewObjectByFunc(func(clparams.StateVersion) *cltypes.Contribution {
			return newContribution()
		})).
		With("Withdrawal", sszStaticTestByEmptyObject(&cltypes.Withdrawal{}, withTestJson())).
		With("LightClientHeader", sszStaticTestNewObjectByFunc(
			cltypes.NewLightClientHeader, withTestJson(),
		)).
		With("LightClientUpdate", sszStaticTestNewObjectByFunc(
			func(v clparams.StateVersion) *cltypes.LightClientUpdate {
				return cltypes.NewLightClientUpdate(v, &clparams.MainnetBeaconConfig)
			}, withTestJson(),
		)).
		With("SignedBeaconBlock", sszStaticTestNewObjectByFunc(
			func(v clparams.StateVersion) *cltypes.SignedBeaconBlock {
				return cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, v)
			}, withTestJson(),
		)).
		With("ExecutionPayload", sszStaticTestNewObjectByFunc(
			func(v clparams.StateVersion) *cltypes.Eth1Block {
				return cltypes.NewEth1Block(v, &clparams.MainnetBeaconConfig)
			}, withTestJson(),
		)).
		With("ExecutionRequests", sszStaticTestNewObjectByFunc(
			func(v clparams.StateVersion) *cltypes.ExecutionRequests {
				return cltypes.NewExecutionRequestsWithVersion(&clparams.MainnetBeaconConfig, v)
			}, withTestJson(), runAfterVersion(clparams.ElectraVersion),
		)).
		With("IndexedAttestation", sszStaticTestNewObjectByFunc(
			func(v clparams.StateVersion) *cltypes.IndexedAttestation {
				return cltypes.NewIndexedAttestationWithConfig(v, &clparams.MainnetBeaconConfig)
			}, withTestJson(),
		)).
		With("BeaconBlock", sszStaticTestNewObjectByFunc(
			func(v clparams.StateVersion) *cltypes.BeaconBlock {
				return cltypes.NewBeaconBlock(&clparams.MainnetBeaconConfig, v)
			}, withTestJson(),
		)).
		With("AttesterSlashing", sszStaticTestNewObjectByFunc(
			func(v clparams.StateVersion) *cltypes.AttesterSlashing {
				slashing := cltypes.NewAttesterSlashing(v)
				slashing.SetVersionWithConfig(v, &clparams.MainnetBeaconConfig)
				return slashing
			}, withTestJson(),
		)).
		With("BeaconBlockBody", sszStaticTestNewObjectByFunc(
			func(v clparams.StateVersion) *cltypes.BeaconBody {
				return cltypes.NewBeaconBody(&clparams.MainnetBeaconConfig, v)
			}, withTestJson(),
		)).
		With("Attestation", sszStaticTestNewObjectByFunc(
			func(v clparams.StateVersion) *solid.Attestation {
				cfg := &clparams.MainnetBeaconConfig
				attestation := &solid.Attestation{
					AggregationBits: solid.NewBitList(0, int(cfg.MaxCommitteesPerSlot*cfg.MaxValidatorsPerCommittee)),
				}
				attestation.SetVersion(v)
				return attestation
			}, withTestJson(),
		)).
		With("SyncCommitteeMessage", sszStaticTestByEmptyObject(&cltypes.SyncCommitteeMessage{}, withTestJson())).
		With("VoluntaryExit", sszStaticTestByEmptyObject(&cltypes.VoluntaryExit{}, withTestJson())).
		With("SingleAttestation", sszStaticTestNewObjectByFunc(func(v clparams.StateVersion) *solid.SingleAttestation {
			attestation := &solid.SingleAttestation{}
			attestation.SetVersion(v)
			return attestation
		}, withTestJson(), runAfterVersion(clparams.ElectraVersion))).
		With("WithdrawalRequest", sszStaticTestByEmptyObject(&solid.WithdrawalRequest{}, runAfterVersion(clparams.ElectraVersion))).
		With("DepositRequest", sszStaticTestByEmptyObject(&solid.DepositRequest{}, withTestJson(), runAfterVersion(clparams.ElectraVersion))).
		With("ConsolidationRequest", sszStaticTestByEmptyObject(&solid.ConsolidationRequest{}, withTestJson(), runAfterVersion(clparams.ElectraVersion))).
		With("PendingConsolidation", sszStaticTestByEmptyObject(&solid.PendingConsolidation{}, runAfterVersion(clparams.ElectraVersion))).         // no need json test
		With("PendingDeposit", sszStaticTestByEmptyObject(&solid.PendingDeposit{}, runAfterVersion(clparams.ElectraVersion))).                     // no need json test
		With("PendingPartialWithdrawal", sszStaticTestByEmptyObject(&solid.PendingPartialWithdrawal{}, runAfterVersion(clparams.ElectraVersion))). // no need json test
		With("DataColumnsByRootIdentifier", sszStaticTestByEmptyObject(&cltypes.DataColumnsByRootIdentifier{}, runAfterVersion(clparams.FuluVersion))).
		With("MatrixEntry", sszStaticTestByEmptyObject(&cltypes.MatrixEntry{}, withTestJson(), runAfterVersion(clparams.FuluVersion))).
		With("DataColumnSidecar", sszStaticTestNewObjectByFunc(
			cltypes.NewDataColumnSidecarWithVersion, withTestJson(), runAfterVersion(clparams.FuluVersion),
		)).
		// [New in Fulu] Partial data column types
		With("PartialDataColumnHeader", sszStaticTestByEmptyObject(&cltypes.PartialDataColumnHeader{})).
		With("PartialDataColumnSidecar", sszStaticTestNewObjectByFunc(
			cltypes.NewPartialDataColumnSidecar, runAfterVersion(clparams.FuluVersion),
		)).
		With("PartialDataColumnPartsMetadata", sszStaticTestNewObjectByFunc(
			cltypes.NewPartialDataColumnPartsMetadata, runAfterVersion(clparams.FuluVersion),
		)).
		// [New in Gloas:EIP7732] GLOAS SSZ types
		With("Builder", sszStaticTestByEmptyObject(&cltypes.Builder{}, runAfterVersion(clparams.GloasVersion))).
		With("BuilderPendingPayment", sszStaticTestByEmptyObject(&cltypes.BuilderPendingPayment{
			Withdrawal: &cltypes.BuilderPendingWithdrawal{},
		}, runAfterVersion(clparams.GloasVersion))).
		With("BuilderPendingWithdrawal", sszStaticTestByEmptyObject(&cltypes.BuilderPendingWithdrawal{}, runAfterVersion(clparams.GloasVersion))).
		With("BuilderDepositRequest", sszStaticTestByEmptyObject(&solid.BuilderDepositRequest{}, runAfterVersion(clparams.GloasVersion))).
		With("BuilderExitRequest", sszStaticTestByEmptyObject(&solid.BuilderExitRequest{}, runAfterVersion(clparams.GloasVersion))).
		With("ValidatorPQRegistrationRequest", sszStaticTestByEmptyObject(&solid.ValidatorPQRegistrationRequest{}, withTestJson(), runAfterVersion(clparams.HezeVersion))).
		With("BuilderPQRegistrationRequest", sszStaticTestByEmptyObject(&solid.BuilderPQRegistrationRequest{}, withTestJson(), runAfterVersion(clparams.HezeVersion))).
		With("ValidatorPQRegistration", sszStaticTestByEmptyObject(&solid.ValidatorPQRegistration{}, withTestJson(), runAfterVersion(clparams.HezeVersion))).
		With("BuilderPQRegistration", sszStaticTestByEmptyObject(&solid.BuilderPQRegistration{}, withTestJson(), runAfterVersion(clparams.HezeVersion))).
		With("ExecutionPayloadBid", sszStaticTestByEmptyObject(&cltypes.ExecutionPayloadBid{
			BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
		}, runAfterVersion(clparams.GloasVersion))).
		With("ExecutionPayloadEnvelope", sszStaticTestNewObjectByFunc(
			func(v clparams.StateVersion) *cltypes.ExecutionPayloadEnvelope {
				return cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)
			}, runAfterVersion(clparams.GloasVersion),
		)).
		With("IndexedPayloadAttestation", sszStaticTestNewObjectByFunc(
			func(v clparams.StateVersion) *cltypes.IndexedPayloadAttestation {
				return cltypes.NewIndexedPayloadAttestation(&clparams.MainnetBeaconConfig)
			}, runAfterVersion(clparams.GloasVersion),
		)).
		With("PayloadAttestation", sszStaticTestByEmptyObject(&cltypes.PayloadAttestation{}, runAfterVersion(clparams.GloasVersion))).
		With("PayloadAttestationData", sszStaticTestByEmptyObject(&cltypes.PayloadAttestationData{}, runAfterVersion(clparams.GloasVersion))).
		With("PayloadAttestationMessage", sszStaticTestByEmptyObject(&cltypes.PayloadAttestationMessage{
			Data: &cltypes.PayloadAttestationData{},
		}, runAfterVersion(clparams.GloasVersion))).
		With("ForkChoiceNode", sszStaticTestByEmptyObject(&forkchoice.ForkChoiceNode{}, runAfterVersion(clparams.GloasVersion))).
		With("ProposerPreferences", sszStaticTestByEmptyObject(&cltypes.ProposerPreferences{}, runAfterVersion(clparams.GloasVersion))).
		With("SignedExecutionPayloadBid", sszStaticTestByEmptyObject(&cltypes.SignedExecutionPayloadBid{
			Message: &cltypes.ExecutionPayloadBid{
				BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
			},
		}, runAfterVersion(clparams.GloasVersion))).
		With("SignedExecutionPayloadEnvelope", sszStaticTestNewObjectByFunc(
			func(v clparams.StateVersion) *cltypes.SignedExecutionPayloadEnvelope {
				return &cltypes.SignedExecutionPayloadEnvelope{
					Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig),
				}
			}, runAfterVersion(clparams.GloasVersion),
		)).
		With("SignedProposerPreferences", sszStaticTestByEmptyObject(&cltypes.SignedProposerPreferences{
			Message: &cltypes.ProposerPreferences{},
		}, runAfterVersion(clparams.GloasVersion))).
		// [New in Gloas:EIP7688] Progressive list types, taken from the production container fields.
		With("AggregationBits", gloasListSSZStatic(func(cfg *clparams.BeaconChainConfig) progressiveBitList {
			return progressiveBitList{solid.NewBitList(0, int(cfg.MaxCommitteesPerSlot*cfg.MaxValidatorsPerCommittee))}
		})).
		With("Attestations", sszStaticTestNewObjectByFunc(func(v clparams.StateVersion) *solid.ListSSZ[*solid.Attestation] {
			return cltypes.NewBeaconBody(&clparams.MainnetBeaconConfig, v).Attestations
		}, runAfterVersion(clparams.GloasVersion))).
		With("AttestingSet", sszStaticTestNewObjectByFunc(func(clparams.StateVersion) *solid.AttestingSet {
			return solid.NewAttestingSet(0, solid.NewAttestingSetIndices(solid.DefaultAttestingSetLimit), solid.NewAttestingSetIndices(solid.DefaultAttestingSetLimit), 0)
		}, runAfterVersion(clparams.IzarVersion))).
		With("AttestingSetIndices", sszStaticTestNewObjectByFunc(func(clparams.StateVersion) *solid.AttestingSetIndices {
			return solid.NewAttestingSetIndices(solid.DefaultAttestingSetLimit)
		}, runAfterVersion(clparams.IzarVersion))).
		With("AttesterSlashings", sszStaticTestNewObjectByFunc(func(v clparams.StateVersion) *solid.ListSSZ[*cltypes.AttesterSlashing] {
			return cltypes.NewBeaconBody(&clparams.MainnetBeaconConfig, v).AttesterSlashings
		}, runAfterVersion(clparams.GloasVersion))).
		With("AttestingIndices", gloasListSSZStatic(func(cfg *clparams.BeaconChainConfig) progressiveUint64List {
			return progressiveUint64List{cltypes.NewIndexedAttestationWithConfig(clparams.GloasVersion, cfg).AttestingIndices}
		})).
		With("BLSToExecutionChanges", gloasListSSZStatic(func(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*cltypes.SignedBLSToExecutionChange] {
			return gloasBody(cfg).ExecutionChanges
		})).
		With("BlobKZGCommitments", gloasListSSZStatic(func(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*cltypes.KZGCommitment] {
			return &gloasBody(cfg).SignedExecutionPayloadBid.Message.BlobKzgCommitments
		})).
		With("BuilderDepositRequests", gloasListSSZStatic(func(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*solid.BuilderDepositRequest] {
			return cltypes.NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion).BuilderDeposits
		})).
		With("BuilderExitRequests", gloasListSSZStatic(func(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*solid.BuilderExitRequest] {
			return cltypes.NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion).BuilderExits
		})).
		With("BuilderPQRegistrationRequests", listSSZStaticFrom(clparams.HezeVersion, func(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*solid.BuilderPQRegistrationRequest] {
			return cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion).BuilderPQRegistrations
		})).
		With("ValidatorPQRegistrationRequests", listSSZStaticFrom(clparams.HezeVersion, func(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*solid.ValidatorPQRegistrationRequest] {
			return cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion).ValidatorPQRegistrations
		})).
		With("CellsBitList", gloasListSSZStatic(func(*clparams.BeaconChainConfig) progressiveBitList {
			return progressiveBitList{cltypes.NewPartialDataColumnSidecar(clparams.GloasVersion).CellsPresentBitmap}
		})).
		With("ConsolidationRequests", gloasListSSZStatic(func(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*solid.ConsolidationRequest] {
			return cltypes.NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion).Consolidations
		})).
		With("DataColumn", gloasListSSZStatic(func(*clparams.BeaconChainConfig) *solid.ListSSZ[*cltypes.Cell] {
			return cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion).Column
		})).
		With("Deposits", gloasListSSZStatic(func(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*cltypes.Deposit] {
			return gloasBody(cfg).Deposits
		})).
		With("KZGProofs", gloasListSSZStatic(func(*clparams.BeaconChainConfig) *solid.ListSSZ[*cltypes.KZGProof] {
			return cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion).KzgProofs
		})).
		With("PayloadAttestations", gloasListSSZStatic(func(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*cltypes.PayloadAttestation] {
			return gloasBody(cfg).PayloadAttestations
		})).
		With("ProposerSlashings", sszStaticTestNewObjectByFunc(func(v clparams.StateVersion) *solid.ListSSZ[*cltypes.ProposerSlashing] {
			return cltypes.NewBeaconBody(&clparams.MainnetBeaconConfig, v).ProposerSlashings
		}, runAfterVersion(clparams.GloasVersion))).
		With("Transactions", gloasListSSZStatic(func(cfg *clparams.BeaconChainConfig) progressiveTransactions {
			return progressiveTransactions{cltypes.NewExecutionPayloadTransactions(clparams.GloasVersion, cfg)}
		})).
		With("VoluntaryExits", gloasListSSZStatic(func(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*cltypes.SignedVoluntaryExit] {
			return gloasBody(cfg).VoluntaryExits
		})).
		With("WithdrawalRequests", gloasListSSZStatic(func(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*solid.WithdrawalRequest] {
			return cltypes.NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion).Withdrawals
		})).
		With("Withdrawals", gloasListSSZStatic(func(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*cltypes.Withdrawal] {
			return cltypes.NewExecutionPayloadWithdrawals(clparams.GloasVersion, cfg)
		})).
		With("DepositMessage", sszStaticTestByEmptyObject(&depositMessage{})).
		With("Eth1Block", sszStaticTestByEmptyObject(&validatorEth1Block{})).
		With("ForkData", sszStaticTestByEmptyObject(&forkData{})).
		With("HistoricalBatch", sszStaticTestNewObjectByFunc(func(clparams.StateVersion) *historicalBatch {
			return newHistoricalBatch(int(clparams.MainnetBeaconConfig.SlotsPerHistoricalRoot))
		})).
		With("NewPayloadRequest", sszStaticTestNewObjectByFunc(newNewPayloadRequest)).
		With("PartialDataColumnGroupID", sszStaticTestByEmptyObject(&cltypes.PartialDataColumnGroupID{})).
		With("PowBlock", sszStaticTestByEmptyObject(&powBlock{})).
		With("SigningData", sszStaticTestByEmptyObject(&signingData{}))
}
