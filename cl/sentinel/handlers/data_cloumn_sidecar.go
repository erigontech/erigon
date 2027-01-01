package handlers

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/erigontech/erigon/cl/blobfetch"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/libp2p/go-libp2p/core/network"
)

var errInvalidDataColumnIndex = errors.New("invalid column index")

// columnsByRangeRequestMaxSize is the SSZ size of a request for every column: start slot, count, the offset of
// the column list and the column indices.
func columnsByRangeRequestMaxSize(cfg *clparams.BeaconChainConfig) uint64 {
	return 8 + 8 + 4 + 8*cfg.NumberOfColumns
}

// columnsByRootRequestMaxSize is the SSZ size of MAX_REQUEST_BLOCKS_DENEB identifiers that each ask for every
// column: per identifier its list offset, the block root, the offset of the column list and the column indices.
func columnsByRootRequestMaxSize(cfg *clparams.BeaconChainConfig) uint64 {
	return cfg.MaxRequestBlocksDeneb * (4 + length.Hash + 4 + 8*cfg.NumberOfColumns)
}

func (c *ConsensusHandlers) dataColumnSidecarsByRangeHandler(s network.Stream) error {
	start := c.now()
	curEpoch := c.ethClock.GetCurrentEpoch()

	// Use current epoch's version for decoding (supports Fulu and GLOAS)
	version := c.beaconConfig.GetCurrentStateVersion(curEpoch)
	req := &cltypes.ColumnSidecarsByRangeRequest{}
	if err := ssz_snappy.DecodeAndReadNoForkDigestMax(s, req, version, columnsByRangeRequestMaxSize(c.beaconConfig)); err != nil {
		return ssz_snappy.EncodeAndWrite(s, &emptyString{}, InvalidRequestPrefix)
	}
	if curEpoch < c.beaconConfig.FuluForkEpoch {
		return nil
	}

	// check params.
	var (
		fuluStartSlot = c.beaconConfig.FuluForkEpoch * c.beaconConfig.SlotsPerEpoch
		endSlot       = req.StartSlot + req.Count
	)
	if endSlot < req.StartSlot {
		return ssz_snappy.EncodeAndWrite(s, &emptyString{}, InvalidRequestPrefix)
	}
	if req.Columns.Length() > int(c.beaconConfig.NumberOfColumns) {
		return ssz_snappy.EncodeAndWrite(s, &emptyString{}, InvalidRequestPrefix)
	}
	if err := solid.RangeErr(req.Columns, func(index int, columnIndex uint64, length int) error {
		if columnIndex >= c.beaconConfig.NumberOfColumns {
			return errInvalidDataColumnIndex
		}
		return nil
	}); err != nil {
		return ssz_snappy.EncodeAndWrite(s, &emptyString{}, InvalidRequestPrefix)
	}
	if req.Count == 0 || req.Columns.Length() == 0 || endSlot <= fuluStartSlot {
		return nil
	}
	startSlot := max(req.StartSlot, fuluStartSlot)
	if endSlot-startSlot > c.beaconConfig.MinEpochsForDataColumnSidecarsRequests*c.beaconConfig.SlotsPerEpoch {
		return ssz_snappy.EncodeAndWrite(s, &emptyString{}, InvalidRequestPrefix)
	}

	if startSlot > c.ethClock.GetCurrentSlot() {
		return nil
	}

	// Consume additional rate-limit tokens: slots × columns per slot, capped at config max.
	cost := requestCost(endSlot-startSlot, uint64(req.Columns.Length()), c.beaconConfig.MaxRequestDataColumnSidecars)
	limit, waited, err := c.startDBRequest(s, cost)
	if err != nil {
		return err
	}
	start = start.Add(waited)
	scanTime := StreamDeadline
	if limit <= cost {
		scanTime -= maxRateLimitWait
	}
	requestCtx, cancel := context.WithTimeout(c.ctx, scanTime)
	defer cancel()

	curSlot := c.ethClock.GetCurrentSlot()
	if startSlot > curSlot {
		return nil
	}

	tx, err := c.indiciesDB.BeginRo(requestCtx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	return c.writeColumnsByRange(requestCtx, s, tx, req, start, startSlot, endSlot, curSlot, uint64(limit))
}

// writeColumnsByRange serves whole blocks. Columns a block does not store take none of the response limit.
func (c *ConsensusHandlers) writeColumnsByRange(ctx context.Context, s network.Stream, tx kv.Tx, req *cltypes.ColumnSidecarsByRangeRequest, start time.Time, startSlot, endSlot, curSlot, limit uint64) error {
	windowStart := c.beaconConfig.DataColumnSidecarServeRangeStartSlot(curSlot)
	earliest := c.peerdasStateReader.GetEarliestAvailableSlot()
	var custody map[cltypes.CustodyIndex]bool
	if max(startSlot, windowStart) < min(endSlot, earliest) {
		var err error
		custody, err = peerdasutils.GetCustodyColumns(c.me.ID(), c.peerdasStateReader.GetAdvertisedCgc())
		if err != nil {
			return err
		}
	}
	requested := make([]uint64, 0, req.Columns.Length())
	req.Columns.Range(func(_ int, columnIndex uint64, _ int) bool {
		requested = append(requested, columnIndex)
		return true
	})
	slices.Sort(requested)
	requested = slices.Compact(requested)
	served := uint64(0)
	refuse := func() error {
		if served == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			return ssz_snappy.EncodeAndWrite(s, &emptyString{}, ResourceUnavailablePrefix)
		}
		return nil
	}
	nextSlot := max(startSlot, windowStart, 1)
	response := blob_storage.NewColumnResponse(c.dataColumnStorage)
	defer response.Close()
	for slot := startSlot; slot < endSlot && served < limit && ctx.Err() == nil; slot++ {
		if slot > curSlot {
			// slot is in the future
			break
		}

		// check if epoch is after fulu fork
		epoch := slot / c.beaconConfig.SlotsPerEpoch
		if c.beaconConfig.GetCurrentStateVersion(epoch) < clparams.FuluVersion {
			continue
		}

		low := windowStart <= slot && slot < earliest
		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		if err != nil {
			if low {
				return refuse()
			}
			return err
		}
		if low {
			gapEnd := slot
			if blockRoot == (common.Hash{}) {
				if slot+1 < min(endSlot, earliest) && slot < curSlot {
					continue
				}
				gapEnd++
			}
			if nextSlot < gapEnd && !c.columnRangeSkipped(tx, nextSlot, gapEnd) {
				return refuse()
			}
			nextSlot = slot + 1
		}
		if blockRoot == (common.Hash{}) {
			continue
		}

		columns := make([]uint64, 0, len(requested))
		missingCustodyColumn := false
		for _, columnIndex := range requested {
			if ctx.Err() != nil {
				break
			}
			var exists bool
			if exists, err = response.Exists(ctx, slot, blockRoot, columnIndex); err != nil {
				break
			}
			if exists {
				columns = append(columns, columnIndex)
			} else if low && custody[columnIndex] {
				missingCustodyColumn = true
			}
		}
		if ctx.Err() != nil {
			break
		}
		if err != nil {
			log.Debug("failed to check if data column sidecar exists", "error", err)
			if low {
				return refuse()
			}
			return err
		}
		if len(columns) == 0 {
			response.Close()
			if missingCustodyColumn && !c.blockHasNoBlobs(ctx, tx, slot, blockRoot) {
				return refuse()
			}
			continue
		}
		if missingCustodyColumn {
			return refuse()
		}
		if served > 0 && served+uint64(len(columns)) > limit {
			break
		}

		forkDigest, err := c.ethClock.ComputeForkDigest(epoch)
		if err != nil {
			log.Debug("failed to compute fork digest", "error", err)
			return err
		}
		for _, columnIndex := range columns {
			if err := c.writeChunkHeader(s, start, forkDigest); err != nil {
				log.Debug("failed to write chunk header", "error", err)
				return err
			}
			if err := response.WriteStream(s, slot, blockRoot, columnIndex); err != nil {
				log.Debug("failed to write stream data column sidecar", "error", err)
				return err
			}
		}
		response.Close()
		served += uint64(len(columns))
	}
	if served == 0 {
		return ctx.Err() // an aborted scan must not look like an empty range
	}
	return nil
}

func (c *ConsensusHandlers) columnRangeSkipped(tx kv.Tx, startSlot, endSlot uint64) bool {
	head, headSlot, err := c.forkChoiceReader.GetHeadNode()
	if err != nil || headSlot < startSlot {
		return false
	}
	root := c.forkChoiceReader.Ancestor(head.Root, endSlot-1).Root
	if header, ok := c.forkChoiceReader.GetHeader(root); ok {
		return header.Slot < startSlot
	}
	empty, err := c.indexedRangeIsEmpty(tx, startSlot, endSlot)
	return err == nil && empty
}

func (c *ConsensusHandlers) blockHasNoBlobs(ctx context.Context, tx kv.Tx, slot uint64, blockRoot common.Hash) bool {
	saved, err := c.dataColumnStorage.GetSavedColumnIndex(ctx, slot, blockRoot)
	if err != nil || len(saved) > 0 {
		return false
	}
	block, err := c.beaconDB.ReadBeaconBlockBodyBySlot(ctx, tx, slot)
	if err != nil || block == nil {
		return false
	}
	n, unresolved, err := blobfetch.ExpectedBlobs(ctx, tx, c.beaconDB, blockRoot, block)
	return err == nil && !unresolved && n == 0
}

func (c *ConsensusHandlers) dataColumnSidecarsByRootHandler(s network.Stream) error {
	start := c.now()
	curEpoch := c.ethClock.GetCurrentEpoch()

	// Use current epoch's version for decoding (supports Fulu and GLOAS)
	version := c.beaconConfig.GetCurrentStateVersion(curEpoch)
	req := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](int(c.beaconConfig.MaxRequestBlocksDeneb))
	if err := ssz_snappy.DecodeAndReadNoForkDigestMax(s, req, version, columnsByRootRequestMaxSize(c.beaconConfig)); err != nil {
		return ssz_snappy.EncodeAndWrite(s, &emptyString{}, InvalidRequestPrefix)
	}
	if req.Len() > int(c.beaconConfig.MaxRequestBlocksDeneb) {
		return ssz_snappy.EncodeAndWrite(s, &emptyString{}, InvalidRequestPrefix)
	}

	// Consume additional rate-limit tokens: sum of column counts across all roots.
	totalColumns := 0
	for i := 0; i < req.Len(); i++ {
		columns := req.Get(i).Columns
		if columns.Length() > int(c.beaconConfig.NumberOfColumns) {
			return ssz_snappy.EncodeAndWrite(s, &emptyString{}, InvalidRequestPrefix)
		}
		if err := solid.RangeErr(columns, func(index int, columnIndex uint64, length int) error {
			if columnIndex >= c.beaconConfig.NumberOfColumns {
				return errInvalidDataColumnIndex
			}
			return nil
		}); err != nil {
			return ssz_snappy.EncodeAndWrite(s, &emptyString{}, InvalidRequestPrefix)
		}
		totalColumns += columns.Length()
	}
	if curEpoch < c.beaconConfig.FuluForkEpoch {
		return ssz_snappy.EncodeAndWrite(s, &emptyString{}, ResourceUnavailablePrefix)
	}
	if totalColumns == 0 {
		return nil
	}
	limit, waited, err := c.startDBRequest(s, requestCost(1, uint64(totalColumns), c.beaconConfig.MaxRequestDataColumnSidecars))
	if err != nil {
		return err
	}
	start = start.Add(waited)

	curSlot := c.ethClock.GetCurrentSlot()
	curEpoch = curSlot / c.beaconConfig.SlotsPerEpoch

	tx, err := c.indiciesDB.BeginRo(c.ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	count := 0
	budgetSpent := false
	outOfBudget := func() bool {
		if !budgetSpent && c.responseBudgetSpent(start, count) {
			budgetSpent = true
			log.Debug("[pubsubhandler] data column sidecars by root response budget spent", "peer", s.Conn().RemotePeer().String(), "served", count, "requested", totalColumns)
		}
		return budgetSpent
	}
	var responseErr error
	response := blob_storage.NewColumnResponse(c.dataColumnStorage)
	defer response.Close()
	for i := 0; i < req.Len(); i++ {
		if count >= limit || outOfBudget() {
			break
		}
		id := req.Get(i)
		blockRoot := id.BlockRoot
		columns := id.Columns

		slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, blockRoot)
		if err != nil {
			return err
		}
		if slot == nil {
			log.Trace("block root not found", "block_root", blockRoot)
			continue
		}

		// check if epoch is after fulu fork
		epoch := *slot / c.beaconConfig.SlotsPerEpoch
		if c.beaconConfig.GetCurrentStateVersion(epoch) < clparams.FuluVersion {
			log.Trace("epoch is before fulu fork", "epoch", epoch, "block_root", blockRoot)
			continue
		}

		// check if epoch is too far
		if curEpoch-epoch > c.beaconConfig.MinEpochsForDataColumnSidecarsRequests {
			continue
		}

		columns.Range(func(index int, columnIndex uint64, length int) bool {
			if count >= limit {
				// max number of sidecars reached
				return false
			}
			if outOfBudget() {
				return false
			}

			exists, err := response.Exists(c.ctx, *slot, blockRoot, columnIndex)
			if err != nil {
				log.Debug("failed to check if data column sidecar exists", "error", err)
				responseErr = err
				return false
			}
			if !exists {
				// skip
				return true
			}
			if outOfBudget() {
				return false
			}

			forkDigest, err := c.ethClock.ComputeForkDigest(*slot / c.beaconConfig.SlotsPerEpoch)
			if err != nil {
				log.Debug("failed to compute fork digest", "error", err)
				responseErr = err
				return false
			}
			if err := c.writeChunkHeader(s, start, forkDigest); err != nil {
				log.Debug("failed to write chunk header", "error", err)
				responseErr = err
				return false
			}

			if err := response.WriteStream(s, *slot, blockRoot, columnIndex); err != nil {
				log.Debug("failed to write stream data column sidecar", "error", err)
				responseErr = err
				return false
			}
			count++
			return true
		})
		response.Close()
		if responseErr != nil {
			break
		}
	}
	return responseErr
}

// requestCost returns the estimated additional tokens to charge after admission.
// Check the cap by division so large counts cannot overflow the multiplication.
func requestCost(count, multiplier, limit uint64) int {
	if count == 0 || multiplier == 0 || limit == 0 {
		return 0
	}
	if count > limit/multiplier {
		return int(limit) - 1
	}
	return int(count*multiplier) - 1
}
