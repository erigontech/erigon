package services

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/common"
)

// elColumnOf returns a Fulu gossip column of block with the header and commitments of block.
func elColumnOf(t *testing.T, block *cltypes.SignedBeaconBlock, index uint64) *cltypes.DataColumnSidecar {
	t.Helper()
	column := cltypes.NewDataColumnSidecarWithVersion(block.Version())
	column.Index = index
	column.SignedBlockHeader = block.SignedBeaconBlockHeader()
	column.KzgCommitments = block.GetBlobKzgCommitments()
	return column
}

// publishedColumns hands every set of published columns to the test.
type publishedColumns chan []*cltypes.DataColumnSidecar

func (p publishedColumns) PublishColumns(_ context.Context, sidecars []*cltypes.DataColumnSidecar) {
	p <- sidecars
}

func (publishedColumns) SetELColumnsImport(func(context.Context, *cltypes.DataColumnSidecar)) {}

func (p publishedColumns) ClaimColumns([]*cltypes.DataColumnSidecar) func(context.Context) {
	panic("a Fulu import does not claim columns")
}

func TestFirstFuluColumnImportsColumnsFromELBlobsOnce(t *testing.T) {
	b, engine, peerDas, _ := setupELBlobsBlockService(t)
	published := make(publishedColumns, 1)
	b.dataColumns = published
	block, root, hashes := elBlobsTestBlock(t, clparams.FuluVersion, 2)
	blobs := [][]byte{{1}, {2}}
	proofs := [][][]byte{{{1}}, {{2}}}
	built := []*cltypes.DataColumnSidecar{cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)}
	first := elColumnOf(t, block, 3)

	peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(false, nil)
	engine.EXPECT().GetBlobs(gomock.Any(), hashes, clparams.FuluVersion).Return(blobs, proofs, nil)
	peerDas.EXPECT().ImportFuluColumnsFromBlobs(gomock.Any(), first, blobs, proofs).Return(built, nil)
	peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(true, nil)

	b.startELColumnsImportForColumn(t.Context(), first)
	b.startELColumnsImportForColumn(t.Context(), elColumnOf(t, block, 4))
	select {
	case sidecars := <-published:
		require.Equal(t, built, sidecars)
	case <-time.After(elImportTestTimeout):
		t.Fatal("timed out waiting for the EL-built columns")
	}
	// The mocks fail the test on a second EL call: the block finds the columns stored.
	_, needsRetry := b.importColumnsFromELBlobsCore(t.Context(), block)
	require.False(t, needsRetry)
}

// When the EL lacks blobs at the first column, the block tries once more when it arrives, but later columns do not.
func TestColumnStartedELImportWithoutBlobsLetsTheBlockTryAgain(t *testing.T) {
	b, engine, peerDas, _ := setupELBlobsBlockService(t)
	block, root, hashes := elBlobsTestBlock(t, clparams.FuluVersion, 2)
	asked := make(chan struct{})

	peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(false, nil)
	engine.EXPECT().GetBlobs(gomock.Any(), hashes, clparams.FuluVersion).DoAndReturn(
		func(context.Context, []common.Hash, clparams.StateVersion) ([][]byte, [][][]byte, error) {
			defer close(asked)
			return [][]byte{{1}, nil}, nil, nil
		})

	b.startELColumnsImportForColumn(t.Context(), elColumnOf(t, block, 3))
	waitClosed(t, asked, "the EL blobs request")
	b.startELColumnsImportForColumn(t.Context(), elColumnOf(t, block, 4))

	starts := recordELColumnsImportStarts(t, b, b.forkchoiceStore)
	b.startELColumnsImportOnce(t.Context(), block)
	require.Equal(t, []elImportStart{{root: root}}, *starts)
}

// A column import that got the blobs but did not store the columns lets the block try again.
func TestColumnStartedELImportThatFailsToStoreLetsTheBlockTryAgain(t *testing.T) {
	b, engine, peerDas, _ := setupELBlobsBlockService(t)
	block, root, hashes := elBlobsTestBlock(t, clparams.FuluVersion, 2)
	blobs := [][]byte{{1}, {2}}
	proofs := [][][]byte{{{1}}, {{2}}}
	column := elColumnOf(t, block, 3)
	failed := make(chan struct{})

	peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(false, nil)
	engine.EXPECT().GetBlobs(gomock.Any(), hashes, clparams.FuluVersion).Return(blobs, proofs, nil)
	peerDas.EXPECT().ImportFuluColumnsFromBlobs(gomock.Any(), column, blobs, proofs).DoAndReturn(
		func(context.Context, *cltypes.DataColumnSidecar, [][]byte, [][][]byte) ([]*cltypes.DataColumnSidecar, error) {
			defer close(failed)
			return nil, errors.New("write failed")
		})

	b.startELColumnsImportForColumn(t.Context(), column)
	waitClosed(t, failed, "the failed column import")

	starts := recordELColumnsImportStarts(t, b, b.forkchoiceStore)
	b.startELColumnsImportOnce(t.Context(), block)
	require.Equal(t, []elImportStart{{root: root}}, *starts)
}

// A block that arrives while a column import runs starts its own import, so it does not depend on that import's result.
func TestBlockArrivingDuringAColumnStartedELImportStartsItsOwn(t *testing.T) {
	b, engine, peerDas, _ := setupELBlobsBlockService(t)
	block, root, hashes := elBlobsTestBlock(t, clparams.FuluVersion, 2)
	asked, answer := make(chan struct{}), make(chan struct{})

	peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(false, nil)
	engine.EXPECT().GetBlobs(gomock.Any(), hashes, clparams.FuluVersion).DoAndReturn(
		func(context.Context, []common.Hash, clparams.StateVersion) ([][]byte, [][][]byte, error) {
			close(asked)
			<-answer
			return [][]byte{{1}, nil}, nil, nil
		})

	b.startELColumnsImportForColumn(t.Context(), elColumnOf(t, block, 3))
	waitClosed(t, asked, "the EL blobs request")
	starts := recordELColumnsImportStarts(t, b, b.forkchoiceStore)
	b.startELColumnsImportOnce(t.Context(), block)
	close(answer)
	require.Equal(t, []elImportStart{{root: root}}, *starts)
}

func TestColumnDoesNotStartELImportTheBlockStarted(t *testing.T) {
	b, _, _, _ := setupELBlobsBlockService(t)
	block, root, _ := elBlobsTestBlock(t, clparams.FuluVersion, 2)
	starts := recordELColumnsImportStarts(t, b, b.forkchoiceStore)
	b.startELColumnsImportOnce(t.Context(), block)
	require.Equal(t, []elImportStart{{root: root}}, *starts)

	b.startELColumnsImportForColumn(t.Context(), elColumnOf(t, block, 3))
	require.False(t, b.elImportsByColumn.Contains(blockGossipKey(block)))
}

func TestNewBlockServiceStartsELColumnsImportsFromTheColumnService(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := clparams.MainnetBeaconConfig
	columns := &dataColumnSidecarService{}

	NewBlockService(ctx, nil, mock_services.NewForkChoiceStorageMock(t), nil, columns, nil, nil, &cfg, nil, nil)

	require.NotNil(t, columns.startELColumnsImport)
}
