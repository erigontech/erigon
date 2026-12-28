package bench

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/erigontech/erigon/cmd/txnbench/internal/rpcclient"
)

const (
	searchUpLimit  = 10
	divisionFactor = 11007
)

func GenerateBenchData(ctx context.Context, c *rpcclient.Client) (BenchData, error) {
	latest, err := c.EthBlockNumber(ctx)
	if err != nil {
		return BenchData{}, fmt.Errorf("eth_blockNumber: %w", err)
	}
	chainID, err := c.EthChainID(ctx)
	if err != nil {
		return BenchData{}, fmt.Errorf("eth_chainId: %w", err)
	}

	targets := make([]uint64, divisionFactor-1)
	for i := 1; i < divisionFactor; i++ {
		targets[i-1] = uint64(math.Floor(float64(latest) * float64(i) / divisionFactor))
	}

	blocks := make([]BenchItem, 0, len(targets))
	for _, t := range targets {
		num, hashes, err := findBlockWithTxs(ctx, c, t)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				if !errors.Is(err, ctxErr) {
					err = fmt.Errorf("%w: %w", ctxErr, err)
				}
				return BenchData{}, err
			}
			continue
		}

		take := min(len(hashes), 100)
		item := BenchItem{
			Number: num,
			Txs:    append([]string{}, hashes[:take]...),
		}
		blocks = append(blocks, item)
	}

	return BenchData{
		Meta: BenchMeta{
			ChainID:     chainID,
			LatestBlock: latest,
		},
		Blocks: blocks,
	}, nil
}

func findBlockWithTxs(ctx context.Context, c *rpcclient.Client, start uint64) (uint64, []string, error) {
	for off := uint64(0); off <= searchUpLimit; off++ {
		h := start + off
		b, err := c.EthGetBlockByNumber(ctx, rpcclient.ToHex(h), false)
		if err != nil {
			return 0, nil, fmt.Errorf("get block %d: %w", h, err)
		}
		if len(b.Transactions) > 0 {
			return h, b.Transactions, nil
		}
	}
	return 0, nil, fmt.Errorf("no blocks with txs in [%d..%d]", start, start+searchUpLimit)
}
