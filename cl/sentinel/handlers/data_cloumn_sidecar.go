package handlers

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/libp2p/go-libp2p/core/network"
)

var errInvalidDataColumnIndex = errors.New("invalid column index")

const (
	// columnChunkWriteDeadline is the per-chunk response timeout that other clients still apply.
	columnChunkWriteDeadline = 10 * time.Second
	// columnByRootResponseBudget is when ByRoot stops starting chunks; plus columnChunkWriteDeadline it is both handlers' hard stop.
	columnByRootResponseBudget = 30 * time.Second
)

func (c *ConsensusHandlers) renewColumnWriteDeadline(s network.Stream, start time.Time) error {
	deadline := c.now().Add(columnChunkWriteDeadline)
	if hardStop := start.Add(columnByRootResponseBudget + columnChunkWriteDeadline); deadline.After(hardStop) {
		deadline = hardStop
	}
	return s.SetWriteDeadline(deadline)
}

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
	requestCtx, cancel := context.WithTimeout(c.ctx, StreamDeadline)
	defer cancel()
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

	// Consume additional rate-limit tokens: slots × columns per slot, capped at config max.
	if cost := requestCost(endSlot-startSlot, uint64(req.Columns.Length()), c.beaconConfig.MaxRequestDataColumnSidecars); !c.consumeRateLimit(s, cost) {
		return nil
	}

	curSlot := c.ethClock.GetCurrentSlot()
	if startSlot > curSlot {
		return nil
	}
	effectiveStart := max(startSlot, c.beaconConfig.DataColumnSidecarServeRangeStartSlot(curSlot))
	var checkCustodyBelow, checkBlobsUntil uint64
	if earliest := c.peerdasStateReader.GetEarliestAvailableSlot(); effectiveStart < endSlot && effectiveStart < earliest {
		stored, found, err := c.dataColumnStorage.EarliestStoredSlot()
		if err != nil {
			log.Debug("failed to read the earliest stored column slot", "error", err)
		}
		if err != nil || !found {
			return ssz_snappy.EncodeAndWrite(s, &emptyString{}, ResourceUnavailablePrefix)
		}
		checkBlobsUntil = min(stored, endSlot)
		checkCustodyBelow = earliest
	}

	tx, err := c.indiciesDB.BeginRo(requestCtx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for slot := effectiveStart; slot < checkBlobsUntil; slot++ {
		if err := requestCtx.Err(); err != nil {
			return err
		}
		root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		if err != nil || root == (common.Hash{}) {
			return ssz_snappy.EncodeAndWrite(s, &emptyString{}, ResourceUnavailablePrefix)
		}
		hasBlobs, err := c.blockHasBlobs(requestCtx, tx, slot, root)
		if err != nil || hasBlobs {
			return ssz_snappy.EncodeAndWrite(s, &emptyString{}, ResourceUnavailablePrefix)
		}
		startSlot = slot + 1
	}
	return c.writeColumnsByRange(requestCtx, s, tx, req, start, startSlot, endSlot, curSlot, effectiveStart, checkCustodyBelow)
}

// writeColumnsByRange serves whole blocks. Columns a block does not store take none of the response limit.
func (c *ConsensusHandlers) writeColumnsByRange(ctx context.Context, s network.Stream, tx kv.Tx, req *cltypes.ColumnSidecarsByRangeRequest, start time.Time, startSlot, endSlot, curSlot, effectiveStart, checkCustodyBelow uint64) error {
	var custody map[cltypes.CustodyIndex]bool
	if checkCustodyBelow != 0 {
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
	for slot := startSlot; slot < endSlot && served < c.beaconConfig.MaxRequestDataColumnSidecars && ctx.Err() == nil; slot++ {
		if slot > curSlot {
			// slot is in the future
			break
		}

		// check if epoch is after fulu fork
		epoch := slot / c.beaconConfig.SlotsPerEpoch
		if c.beaconConfig.GetCurrentStateVersion(epoch) < clparams.FuluVersion {
			continue
		}

		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		if err != nil {
			return err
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
			if exists, err = c.dataColumnStorage.ColumnSidecarExists(ctx, slot, blockRoot, int64(columnIndex)); err != nil {
				break
			}
			if exists {
				columns = append(columns, columnIndex)
			} else if effectiveStart <= slot && slot < checkCustodyBelow && custody[columnIndex] {
				missingCustodyColumn = true
			}
		}
		if ctx.Err() != nil {
			break
		}
		if err != nil {
			log.Debug("failed to check if data column sidecar exists", "error", err)
			return err
		}
		if missingCustodyColumn && len(columns) == 0 {
			missingCustodyColumn, err = c.blockHasBlobs(ctx, tx, slot, blockRoot)
			if err != nil {
				return err
			}
		}
		if missingCustodyColumn {
			if served == 0 {
				return ssz_snappy.EncodeAndWrite(s, &emptyString{}, ResourceUnavailablePrefix)
			}
			break
		}
		if len(columns) == 0 {
			continue
		}
		if served > 0 && served+uint64(len(columns)) > c.beaconConfig.MaxRequestDataColumnSidecars {
			break
		}

		forkDigest, err := c.ethClock.ComputeForkDigest(epoch)
		if err != nil {
			log.Debug("failed to compute fork digest", "error", err)
			return err
		}
		for _, columnIndex := range columns {
			if err := c.renewColumnWriteDeadline(s, start); err != nil {
				return err
			}
			if _, err := s.Write([]byte{SuccessfulResponsePrefix}); err != nil {
				log.Debug("failed to write success byte", "error", err)
				return err
			}
			if _, err := s.Write(forkDigest[:]); err != nil {
				log.Debug("failed to write fork digest", "error", err)
				return err
			}
			if err := c.dataColumnStorage.WriteStream(s, slot, blockRoot, columnIndex); err != nil {
				log.Debug("failed to write stream data column sidecar", "error", err)
				return err
			}
		}
		served += uint64(len(columns))
	}
	if served == 0 {
		return ctx.Err() // an aborted scan must not look like an empty range
	}
	return nil
}

func (c *ConsensusHandlers) blockHasBlobs(ctx context.Context, tx kv.Tx, slot uint64, blockRoot common.Hash) (bool, error) {
	saved, err := c.dataColumnStorage.GetSavedColumnIndex(ctx, slot, blockRoot)
	if err != nil || len(saved) > 0 {
		return len(saved) > 0, err
	}
	block, err := c.beaconDB.ReadBeaconBlockBodyBySlot(ctx, tx, slot)
	if err != nil || block == nil {
		return false, err
	}
	commitments, err := das.BlobCommitmentsForColumns(tx, blockRoot, block)
	return commitments != nil, err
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
	if cost := requestCost(1, uint64(totalColumns), c.beaconConfig.MaxRequestDataColumnSidecars); !c.consumeRateLimit(s, cost) {
		return nil
	}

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
		if !budgetSpent && count > 0 && c.now().Sub(start) >= columnByRootResponseBudget {
			budgetSpent = true
			log.Debug("[pubsubhandler] data column sidecars by root response budget spent", "peer", s.Conn().RemotePeer().String(), "served", count, "requested", totalColumns)
		}
		return budgetSpent
	}
	var responseErr error
	for i := 0; i < req.Len(); i++ {
		if outOfBudget() {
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
			if count >= int(c.beaconConfig.MaxRequestDataColumnSidecars) {
				// max number of sidecars reached
				return false
			}
			if outOfBudget() {
				return false
			}

			exists, err := c.dataColumnStorage.ColumnSidecarExists(c.ctx, *slot, blockRoot, int64(columnIndex))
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
			if err := c.renewColumnWriteDeadline(s, start); err != nil {
				responseErr = err
				return false
			}
			if _, err := s.Write([]byte{SuccessfulResponsePrefix}); err != nil {
				log.Debug("failed to write success byte", "error", err)
				responseErr = err
				return false
			}

			if _, err := s.Write(forkDigest[:]); err != nil {
				log.Debug("failed to write fork digest", "error", err)
				responseErr = err
				return false
			}

			if err := c.dataColumnStorage.WriteStream(s, *slot, blockRoot, columnIndex); err != nil {
				log.Debug("failed to write stream data column sidecar", "error", err)
				responseErr = err
				return false
			}
			count++
			return true
		})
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
