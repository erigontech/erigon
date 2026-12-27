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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/big"
	"regexp"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	peerdasstate "github.com/erigontech/erigon/cl/das/state"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/p2p/enode"
)

type forkChoiceSpectestEngine struct {
	statuses map[common.Hash]ForkChoicePayloadStatus
}

func (e *forkChoiceSpectestEngine) NewPayload(_ context.Context, payload *cltypes.Eth1Block, _ *common.Hash, _ []common.Hash, _ []hexutil.Bytes) (execution_client.PayloadStatus, error) {
	status, ok := e.statuses[payload.BlockHash]
	if !ok {
		return execution_client.PayloadStatusValidated, nil
	}
	clStatus, _ := status.clStatus()
	err := status.err()
	if lvh := common.HexToHash(status.LatestValidHash); engine_types.EngineStatus(status.Status) == engine_types.InvalidStatus && lvh != (common.Hash{}) {
		err = &execution_client.InvalidPayloadError{LatestValidHash: lvh, Err: err}
	}
	return clStatus, err
}

func (*forkChoiceSpectestEngine) ForkChoiceUpdate(context.Context, common.Hash, common.Hash, common.Hash, *engine_types.PayloadAttributes, clparams.StateVersion) ([]byte, error) {
	return nil, nil
}

func (*forkChoiceSpectestEngine) ForkChoiceUpdateHead(context.Context, common.Hash, common.Hash, common.Hash, clparams.StateVersion) (bool, error) {
	return false, nil
}

func (*forkChoiceSpectestEngine) SupportInsertion() bool { return false }

func (*forkChoiceSpectestEngine) InsertBlocks(context.Context, []*types.Block) error {
	return nil
}

func (*forkChoiceSpectestEngine) InsertBlock(context.Context, *types.Block) error { return nil }

func (*forkChoiceSpectestEngine) CurrentHeader(context.Context) (*types.Header, error) {
	return nil, nil
}

func (*forkChoiceSpectestEngine) GetHeaderByHash(context.Context, common.Hash) (*types.Header, error) {
	return nil, nil
}

func (*forkChoiceSpectestEngine) IsCanonicalHash(context.Context, common.Hash) (bool, error) {
	return false, nil
}

func (*forkChoiceSpectestEngine) Ready(context.Context) (bool, error) { return true, nil }

func (*forkChoiceSpectestEngine) GetBodiesByRange(context.Context, uint64, uint64) ([]*types.RawBody, error) {
	return nil, nil
}

func (*forkChoiceSpectestEngine) GetBodiesByHashes(context.Context, []common.Hash) ([]*types.RawBody, error) {
	return nil, nil
}

func (*forkChoiceSpectestEngine) GetPayloadBodiesByHash(context.Context, []common.Hash) ([]*engine_types.ExecutionPayloadBodyV2, error) {
	return nil, nil
}

func (*forkChoiceSpectestEngine) HasBlock(context.Context, common.Hash) (bool, error) {
	return false, nil
}

func (*forkChoiceSpectestEngine) FrozenBlocks(context.Context) uint64 { return 0 }

func (*forkChoiceSpectestEngine) HasGapInSnapshots(context.Context) bool { return false }

func (*forkChoiceSpectestEngine) GetAssembledBlock(context.Context, []byte, clparams.StateVersion) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
	return nil, nil, nil, nil, nil
}

func (*forkChoiceSpectestEngine) GetBlobs(context.Context, []common.Hash, clparams.StateVersion) ([][]byte, [][][]byte, error) {
	return nil, nil, nil
}

func (*forkChoiceSpectestEngine) GetClientVersionV1(context.Context, *engine_types.ClientVersionV1) ([]engine_types.ClientVersionV1, error) {
	return nil, nil
}

func (f *ForkChoiceStep) StepType() string {
	if f.PayloadStatus != nil {
		return "on_payload_info"
	}
	if f.AttesterSlashing != nil {
		return "on_attester_slashing"
	}
	if f.PowBlock != nil {
		return "on_merge_block"
	}
	if f.ExecutionPayload != nil {
		return "on_execution_payload"
	}
	if f.Block != nil {
		return "on_block"
	}
	if f.Attestation != nil {
		return "attestation"
	}
	if f.PayloadAttestationMessage != nil {
		return "on_payload_attestation_message"
	}
	if f.Tick != nil {
		return "on_tick"
	}
	if f.Checks != nil {
		return "checks"
	}
	return "unknown"
}

type ForkChoiceStep struct {
	Tick                      *int                     `yaml:"tick,omitempty"`
	Valid                     *bool                    `yaml:"valid,omitempty"`
	Attestation               *string                  `yaml:"attestation,omitempty"`
	Block                     *BlockData               `yaml:",inline"`
	Blobs                     *string                  `yaml:"blobs,omitempty"`
	Proofs                    []string                 `yaml:"proofs,omitempty"`
	PowBlock                  *string                  `yaml:"pow_block,omitempty"`
	AttesterSlashing          *string                  `yaml:"attester_slashing,omitempty"`
	BlockHash                 *string                  `yaml:"block_hash,omitempty"`
	PayloadStatus             *ForkChoicePayloadStatus `yaml:"payload_status,omitempty"`
	ExecutionPayload          *string                  `yaml:"execution_payload,omitempty"`
	PayloadAttestationMessage *string                  `yaml:"payload_attestation_message,omitempty"`
	Checks                    *ForkChoiceChecks        `yaml:"checks,omitempty"`
}

type BlockData struct {
	Block   string   `yaml:"block"`
	Columns []string `yaml:"columns,omitempty"`
}

func (f *ForkChoiceStep) GetColumns() []string {
	if f.Block == nil || f.Block.Columns == nil {
		return nil
	}
	return f.Block.Columns
}

func (f *ForkChoiceStep) GetTick() int {
	if f.Tick == nil {
		return 0
	}
	return *f.Tick
}

func (f *ForkChoiceStep) GetValid() bool {
	if f.Valid == nil {
		return true
	}
	return *f.Valid
}

func (f *ForkChoiceStep) GetAttestation() string {
	if f.Attestation == nil {
		return ""
	}
	return *f.Attestation
}

func (f *ForkChoiceStep) GetBlock() string {
	if f.Block == nil {
		return ""
	}
	return f.Block.Block
}

func (f *ForkChoiceStep) GetBlobs() string {
	if f.Blobs == nil {
		return ""
	}
	return *f.Blobs
}

func (f *ForkChoiceStep) GetPowBlock() string {
	if f.PowBlock == nil {
		return ""
	}
	return *f.PowBlock
}

func (f *ForkChoiceStep) GetAttesterSlashing() string {
	if f.AttesterSlashing == nil {
		return ""
	}
	return *f.AttesterSlashing
}

func (f *ForkChoiceStep) GetBlockHash() string {
	if f.BlockHash == nil {
		return ""
	}
	return *f.BlockHash
}

func (f *ForkChoiceStep) GetPayloadStatus() *ForkChoicePayloadStatus {
	if f.PayloadStatus == nil {
		return nil
	}
	return f.PayloadStatus
}

func (f *ForkChoiceStep) GetExecutionPayload() string {
	if f.ExecutionPayload == nil {
		return ""
	}
	return *f.ExecutionPayload
}

func (f *ForkChoiceStep) GetChecks() *ForkChoiceChecks {
	if f.Checks == nil {
		return nil
	}
	return f.Checks
}

type ForkChoiceChecks struct {
	Head *struct {
		Slot          *int         `yaml:"slot,omitempty"`
		Root          *common.Hash `yaml:"root,omitempty"`
		PayloadStatus *int         `yaml:"payload_status,omitempty"`
	} `yaml:"head,omitempty"`
	Time                *int `yaml:"time,omitempty"`
	GenesisTime         *int `yaml:"genesis_time,omitempty"`
	JustifiedCheckpoint *struct {
		Epoch *int         `yaml:"epoch,omitempty"`
		Root  *common.Hash `yaml:"root,omitempty"`
	} `yaml:"justified_checkpoint,omitempty"`

	FinalizedCheckpoint *struct {
		Epoch *int         `yaml:"epoch,omitempty"`
		Root  *common.Hash `yaml:"root,omitempty"`
	} `yaml:"finalized_checkpoint,omitempty"`
	ProposerBoostRoot           *common.Hash        `yaml:"proposer_boost_root,omitempty"`
	PayloadTimelinessVote       *ForkChoicePTCVotes `yaml:"payload_timeliness_vote,omitempty"`
	PayloadDataAvailabilityVote *ForkChoicePTCVotes `yaml:"payload_data_availability_vote,omitempty"`
	ViableForHead               []struct {
		Root          common.Hash           `yaml:"root"`
		Weight        uint64                `yaml:"weight"`
		PayloadStatus cltypes.PayloadStatus `yaml:"payload_status"`
	} `yaml:"viable_for_head_roots_and_weights,omitempty"`

	FastConfirmation FastConfirmationChecks `yaml:",inline"`
}

type FastConfirmationChecks struct {
	PreviousEpochObservedJustifiedCheckpoint  *solid.Checkpoint `yaml:"previous_epoch_observed_justified_checkpoint,omitempty"`
	CurrentEpochObservedJustifiedCheckpoint   *solid.Checkpoint `yaml:"current_epoch_observed_justified_checkpoint,omitempty"`
	PreviousEpochGreatestUnrealizedCheckpoint *solid.Checkpoint `yaml:"previous_epoch_greatest_unrealized_checkpoint,omitempty"`
	PreviousSlotHead                          *common.Hash      `yaml:"previous_slot_head,omitempty"`
	CurrentSlotHead                           *common.Hash      `yaml:"current_slot_head,omitempty"`
	ConfirmedRoot                             *common.Hash      `yaml:"confirmed_root,omitempty"`
	SafeExecutionBlockHash                    *common.Hash      `yaml:"safe_execution_block_hash,omitempty"`
}

type ForkChoicePTCVotes struct {
	BlockRoot common.Hash `yaml:"block_root"`
	Votes     []*bool     `yaml:"votes"`
}

type ForkChoicePayloadStatus struct {
	Status          string `yaml:"status"`
	LatestValidHash string `yaml:"latest_valid_hash"`
	ValidationError string `yaml:"validation_error"`
}

func (s ForkChoicePayloadStatus) clStatus() (execution_client.PayloadStatus, bool) {
	switch engine_types.EngineStatus(s.Status) {
	case engine_types.ValidStatus:
		return execution_client.PayloadStatusValidated, true
	case engine_types.SyncingStatus, engine_types.AcceptedStatus:
		return execution_client.PayloadStatusNotValidated, true
	case engine_types.InvalidStatus, engine_types.InvalidBlockHashStatus:
		return execution_client.PayloadStatusInvalidated, true
	}
	return execution_client.PayloadStatusNone, false
}

func (s ForkChoicePayloadStatus) err() error {
	if s.ValidationError == "" {
		return nil
	}
	return errors.New(s.ValidationError)
}

type ForkChoice struct{}

func (b *ForkChoice) Run(t *testing.T, root fs.FS, c spectest.TestCase) (err error) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel) // cancel PeerDas worker goroutines when the test finishes

	anchorBlock, err := spectest.ReadAnchorBlock(root, c.Version(), "anchor_block.ssz_snappy")
	require.NoError(t, err)

	// TODO: what to do with anchor block ?
	_ = anchorBlock

	var meta struct {
		BlsSetting int `yaml:"bls_setting"`
	}
	if err := spectest.ReadMeta(root, "meta.yaml", &meta); !errors.Is(err, fs.ErrNotExist) {
		require.NoError(t, err)
	}
	blsDisabled := meta.BlsSetting == 2

	anchorState, err := spectest.ReadBeaconState(root, c.Version(), "anchor_state.ssz_snappy")
	require.NoError(t, err)

	genesisState, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)

	emitters := beaconevents.NewEventEmitter()
	beaconConfig := &clparams.MainnetBeaconConfig
	if spectest.Preset == "mainnet" {
		_, beaconConfig = clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	}
	ethClock := eth_clock.NewEthereumClock(genesisState.GenesisTime(), genesisState.GenesisValidatorsRoot(), beaconConfig)
	blobStorage := blob_storage.NewBlobStore(mdbxtest.New(t, "/tmp", dbcfg.ChainDB), afero.NewMemMapFs())
	columnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &clparams.MainnetBeaconConfig, emitters)
	peerDasState := peerdasstate.NewPeerDasState(&clparams.MainnetBeaconConfig, &clparams.NetworkConfig{})
	peerDas := das.NewPeerDas(nil, &clparams.MainnetBeaconConfig, &clparams.CaplinConfig{}, columnStorage, blobStorage, nil, enode.ID{}, ethClock, peerDasState, nil, nil, nil)
	localValidators := validator_params.NewValidatorParams()

	engine := &forkChoiceSpectestEngine{statuses: map[common.Hash]ForkChoicePayloadStatus{}}
	forkGraphDisk, err := fork_graph.NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	forkStore, err := forkchoice.NewForkChoiceStore(
		ethClock, anchorState, engine, pool.NewOperationsPool(&clparams.MainnetBeaconConfig),
		forkGraphDisk,
		emitters, synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true), blobStorage, public_keys_registry.NewInMemoryPublicKeysRegistry(),
		localValidators, false, nil,
	)
	require.NoError(t, err)
	forkStore.SetSynced(true)
	forkStore.InitPeerDas(peerDas)
	if c.RunnerName == "fast_confirmation" {
		forkStore.EnableFastConfirmation(anchorState.CurrentJustifiedCheckpoint())
	}

	steps, err := readForkChoiceSteps(root)
	require.NoError(t, err)

	for stepIdx, step := range steps {
		stepstr := fmt.Sprintf("step %d: %s", stepIdx, step.StepType())
		require.True(t, step.GetValid() || !blsDisabled, "%s: an invalid step with bls_setting 2 is not supported by the runner", stepstr)
		switch step.StepType() {
		case "on_payload_info":
			require.NotNil(t, step.BlockHash, stepstr)
			status := *step.GetPayloadStatus()
			_, known := status.clStatus()
			require.True(t, known, "%s: unsupported payload status %q", stepstr, status.Status)
			engine.statuses[common.HexToHash(step.GetBlockHash())] = status
		case "on_attester_slashing":
			data := &cltypes.AttesterSlashing{}
			err := spectest.ReadSsz(root, c.Version(), step.GetAttesterSlashing()+".ssz_snappy", data)
			require.NoError(t, err, stepstr)
			err = forkStore.OnAttesterSlashing(data, blsDisabled, true)
			if errors.Is(err, forkchoice.ErrAttesterSlashingsDisabled) {
				err = forkStore.OnBlockAttesterSlashing(data)
			}
			if errors.Is(err, forkchoice.ErrIgnore) || errors.Is(err, forkchoice.ErrNoSlashableValidators) {
				err = nil
			}
			if step.GetValid() {
				require.NoError(t, err, stepstr)
			} else {
				require.Error(t, err, stepstr)
			}
		case "on_merge_block":
			t.Logf("%s: terminal PoW block validation is not implemented, remaining steps not run", stepstr)
			return nil
		case "on_block":
			blk := cltypes.NewSignedBeaconBlock(anchorState.BeaconConfig(), c.Version())
			err := spectest.ReadSsz(root, c.Version(), step.GetBlock()+".ssz_snappy", blk)
			require.NoError(t, err, stepstr)
			blobs := solid.NewStaticListSSZ[*cltypes.Blob](6, len(cltypes.Blob{}))
			if step.GetBlobs() != "" {
				err := spectest.ReadSsz(root, c.Version(), step.GetBlobs()+".ssz_snappy", blobs)
				require.NoError(t, err, stepstr)
				if step.GetValid() {
					require.False(t, len(step.Proofs) != blobs.Len() || len(step.Proofs) != blk.Block.Body.GetBlobKzgCommitments().Len(), "invalid number of proofs")
				} else if len(step.Proofs) != blobs.Len() || len(step.Proofs) != blk.Block.Body.GetBlobKzgCommitments().Len() {
					continue
				}
				blobSidecarService := services.NewBlobSidecarService(ctx, &clparams.MainnetBeaconConfig, forkStore, nil, ethClock, emitters, true)

				blobs.Range(func(index int, value *cltypes.Blob, length int) bool {
					var proof common.Bytes48
					proofStr := step.Proofs[index]
					proofBytes := common.Hex2Bytes(proofStr[2:])
					copy(proof[:], proofBytes)
					err = blobSidecarService.ProcessMessage(ctx, nil, &cltypes.BlobSidecar{
						Index:             uint64(index),
						SignedBlockHeader: blk.SignedBeaconBlockHeader(),
						Blob:              *value,
						KzgCommitment:     common.Bytes48(*blk.Block.Body.GetBlobKzgCommitments().Get(index)),
						KzgProof:          proof,
					})
					return true
				})
			}
			if step.GetColumns() != nil {
				allok := true
				for _, filename := range step.GetColumns() {
					column := cltypes.NewDataColumnSidecar()
					err := spectest.ReadSsz(root, c.Version(), filename+".ssz_snappy", column)
					require.NoError(t, err, stepstr)
					blockRoot, err := blk.Block.HashSSZ()
					require.NoError(t, err)
					if das.VerifyDataColumnSidecarForBlock(column, blockRoot) && das.VerifyDataColumnSidecarKZGProofs(column) {
						err = columnStorage.WriteColumnSidecars(ctx, blockRoot, int64(column.Index), column)
						require.NoError(t, err)
					} else {
						allok = false
					}
				}
				if !allok {
					// check if the test is invalid
					require.Equal(t, step.GetValid(), allok, stepstr)
					continue
				}
			}

			err = forkStore.OnBlock(ctx, blk, true, !blsDisabled, true)
			if step.GetValid() {
				require.NoError(t, err, stepstr)
				if blsDisabled {
					blockRoot, err := blk.Block.HashSSZ()
					require.NoError(t, err, stepstr)
					postState, err := forkStore.GetStateAtBlockRoot(blockRoot)
					require.NoError(t, err, stepstr)
					stateRoot, err := postState.HashSSZ()
					require.NoError(t, err, stepstr)
					require.Equal(t, blk.Block.StateRoot, common.Hash(stateRoot), "%s: state root", stepstr)
				}
				// An on_block step also delivers the attester slashings of the block.
				blk.Block.Body.AttesterSlashings.Range(func(_ int, slashing *cltypes.AttesterSlashing, _ int) bool {
					if err := forkStore.OnBlockAttesterSlashing(slashing); !errors.Is(err, forkchoice.ErrIgnore) {
						require.NoError(t, err, stepstr)
					}
					return true
				})
			} else if err == nil {
				blockRoot, hashErr := blk.Block.HashSSZ()
				require.NoError(t, hashErr, stepstr)
				_, stored := forkStore.GetHeader(blockRoot)
				require.False(t, stored, "%s: invalid block is in the store", stepstr)
				require.LessOrEqual(t, blk.Block.Slot, max(forkStore.FinalizedSlot(), forkStore.AnchorSlot()), "%s: invalid block after the finalized slot returned no error", stepstr)
			}
		case "attestation":
			att := &solid.Attestation{}
			err := spectest.ReadSsz(root, c.Version(), step.GetAttestation()+".ssz_snappy", att)
			require.NoError(t, err, stepstr)
			err = forkStore.OnAttestation(att, blsDisabled && c.Version() < clparams.IzarVersion, false)
			if step.GetValid() {
				require.NoError(t, err, stepstr)
			} else {
				require.Error(t, err, stepstr)
			}
		case "on_execution_payload":
			envelope := &cltypes.SignedExecutionPayloadEnvelope{
				Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig),
			}
			err := spectest.ReadSsz(root, c.Version(), step.GetExecutionPayload()+".ssz_snappy", envelope)
			require.NoError(t, err, stepstr)
			if blsDisabled {
				err = applyStubSignedEnvelope(ctx, forkStore, envelope)
			} else {
				err = forkStore.OnExecutionPayload(ctx, envelope, false, true)
			}
			if step.GetValid() {
				require.NoError(t, err, stepstr)
			} else {
				require.Error(t, err, stepstr)
			}
		case "on_payload_attestation_message":
			msg := &cltypes.PayloadAttestationMessage{Data: &cltypes.PayloadAttestationData{}}
			err := spectest.ReadSsz(root, c.Version(), *step.PayloadAttestationMessage+".ssz_snappy", msg)
			require.NoError(t, err, stepstr)
			err = forkStore.OnPayloadAttestationMessage(ctx, msg)
			if step.GetValid() {
				require.NoError(t, err, stepstr)
			} else {
				require.Error(t, err, stepstr)
			}
		case "on_tick":
			require.True(t, step.GetValid(), "%s: invalid on_tick is not supported by the runner", stepstr)
			forkStore.OnTick(uint64(step.GetTick()) * 1000)
		case "checks":
			chk := step.GetChecks()
			if chk.FastConfirmation != (FastConfirmationChecks{}) {
				require.NoError(t, forkStore.OnFastConfirmation(ctx, forkStore.Time()*1000, nil), stepstr)
			}
			doCheck(t, stepstr, forkStore, chk)
		default:
			t.Fatalf("%s: unsupported fork choice step", stepstr)
		}
	}

	return nil
}

var stubSignatureError = regexp.MustCompile(`invalid builder signature: (invalid XMSS signature|signature verification error|invalid signature)`)

func applyStubSignedEnvelope(ctx context.Context, store *forkchoice.ForkChoiceStore, envelope *cltypes.SignedExecutionPayloadEnvelope) error {
	err := store.ValidateExecutionPayloadEnvelope(ctx, envelope)
	if err != nil && !stubSignatureError.MatchString(err.Error()) {
		return err
	}
	return store.ApplyLocalSelfBuildEnvelope(ctx, envelope)
}

func readForkChoiceSteps(root fs.FS) ([]ForkChoiceStep, error) {
	data, err := fs.ReadFile(root, "steps.yaml")
	if err != nil {
		return nil, err
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	var steps []ForkChoiceStep
	if err := decoder.Decode(&steps); err != nil {
		return nil, fmt.Errorf("decode steps.yaml: %w", err)
	}
	return steps, nil
}

func doCheck(t *testing.T, stepstr string, store *forkchoice.ForkChoiceStore, e *ForkChoiceChecks) {
	if e.Head != nil {
		head, slot, err := store.GetHeadNode()
		require.NoError(t, err, stepstr)
		if e.Head.Root != nil {
			assert.Equal(t, *e.Head.Root, head.Root, stepstr)
		}
		if e.Head.Slot != nil {
			assert.Equal(t, *e.Head.Slot, int(slot), stepstr)
		}
		if e.Head.PayloadStatus != nil {
			assert.EqualValues(t, *e.Head.PayloadStatus, int(head.PayloadStatus), stepstr)
		}
	}
	if e.Time != nil {
		assert.EqualValues(t, *e.Time, store.Time(), stepstr)
	}
	if e.GenesisTime != nil {
		assert.EqualValues(t, *e.GenesisTime, store.GenesisTime(), stepstr)
	}
	if e.ProposerBoostRoot != nil {
		assert.Equal(t, *e.ProposerBoostRoot, store.ProposerBoostRoot(), stepstr)
	}

	if e.FinalizedCheckpoint != nil {
		cp := store.FinalizedCheckpoint()
		if e.FinalizedCheckpoint.Root != nil {
			assert.Equal(t, *e.FinalizedCheckpoint.Root, cp.Root, stepstr)
		}
		if e.FinalizedCheckpoint.Epoch != nil {
			assert.EqualValues(t, *e.FinalizedCheckpoint.Epoch, cp.Epoch, stepstr)
		}
	}
	if e.JustifiedCheckpoint != nil {
		cp := store.JustifiedCheckpoint()
		if e.JustifiedCheckpoint.Root != nil {
			assert.Equal(t, *e.JustifiedCheckpoint.Root, cp.Root, stepstr)
		}
		if e.JustifiedCheckpoint.Epoch != nil {
			assert.EqualValues(t, *e.JustifiedCheckpoint.Epoch, cp.Epoch, stepstr)
		}
	}
	if e.PayloadTimelinessVote != nil {
		timeliness, _, present, _ := store.PayloadAttestationVotes(e.PayloadTimelinessVote.BlockRoot)
		require.True(t, present, "payload timeliness vote entry missing for %x: %s", e.PayloadTimelinessVote.BlockRoot, stepstr)
		assert.Equal(t, expectedPTCVotes(t, stepstr, e.PayloadTimelinessVote), timeliness, stepstr)
	}
	if e.PayloadDataAvailabilityVote != nil {
		_, dataAvailability, _, present := store.PayloadAttestationVotes(e.PayloadDataAvailabilityVote.BlockRoot)
		require.True(t, present, "payload data availability vote entry missing for %x: %s", e.PayloadDataAvailabilityVote.BlockRoot, stepstr)
		assert.Equal(t, expectedPTCVotes(t, stepstr, e.PayloadDataAvailabilityVote), dataAvailability, stepstr)
	}
	if e.ViableForHead != nil {
		expected := make(map[forkchoice.ForkChoiceNode]uint64, len(e.ViableForHead))
		for _, leaf := range e.ViableForHead {
			expected[forkchoice.ForkChoiceNode{Root: leaf.Root, PayloadStatus: leaf.PayloadStatus}] = leaf.Weight
		}
		viable, err := store.ViableForHeadForSpecTest()
		require.NoError(t, err, stepstr)
		assert.Equal(t, expected, viable, stepstr)
	}
	if e.FastConfirmation != (FastConfirmationChecks{}) {
		doFastConfirmationCheck(t, stepstr, store, e.FastConfirmation)
	}
}

func doFastConfirmationCheck(t *testing.T, stepstr string, store *forkchoice.ForkChoiceStore, e FastConfirmationChecks) {
	got, ok := store.FastConfirmationVariablesForSpecTest()
	require.True(t, ok, "fast confirmation is not enabled: %s", stepstr)
	assertExpected(t, stepstr, "previous_epoch_observed_justified_checkpoint", e.PreviousEpochObservedJustifiedCheckpoint, got.PreviousEpochObservedJustifiedCheckpoint)
	assertExpected(t, stepstr, "current_epoch_observed_justified_checkpoint", e.CurrentEpochObservedJustifiedCheckpoint, got.CurrentEpochObservedJustifiedCheckpoint)
	assertExpected(t, stepstr, "previous_epoch_greatest_unrealized_checkpoint", e.PreviousEpochGreatestUnrealizedCheckpoint, got.PreviousEpochGreatestUnrealizedCheckpoint)
	assertExpected(t, stepstr, "previous_slot_head", e.PreviousSlotHead, got.PreviousSlotHead)
	assertExpected(t, stepstr, "current_slot_head", e.CurrentSlotHead, got.CurrentSlotHead)
	assertExpected(t, stepstr, "confirmed_root", e.ConfirmedRoot, got.ConfirmedRoot)
	if e.SafeExecutionBlockHash != nil {
		head, _, err := store.GetHeadNode()
		require.NoError(t, err, stepstr)
		_, safe := store.GetExecutionFinalityHashes(head.Root, common.Hash{}, common.Hash{})
		assertExpected(t, stepstr, "safe_execution_block_hash", e.SafeExecutionBlockHash, safe)
	}
}

func assertExpected[T any](t *testing.T, stepstr, check string, expected *T, actual T) {
	if expected != nil {
		assert.Equal(t, *expected, actual, "%s: %s", stepstr, check)
	}
}

func expectedPTCVotes(t *testing.T, stepstr string, votes *ForkChoicePTCVotes) []int8 {
	expected := make([]int8, len(votes.Votes))
	for i, vote := range votes.Votes {
		switch {
		case vote == nil:
		case *vote:
			expected[i] = 1
		default:
			expected[i] = -1
		}
	}
	return expected
}
