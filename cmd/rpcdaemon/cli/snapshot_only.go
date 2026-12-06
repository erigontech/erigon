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

package cli

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strconv"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/snapshotsync/snapread"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

var snapshotOnlyNamespaces = []string{"eth", "erigon", "debug", "ots", "net", "web3"}

// snapshotOnlyMethods read only block segments and, for receipts and logs, the rcache domain and
// log index. Paths that reach other data, such as eth_feeHistory reward percentiles, fail on Restrict.
var snapshotOnlyMethods = []string{
	"eth_blockNumber", "eth_chainId", "eth_syncing", "eth_config",
	"eth_getBlockByNumber", "eth_getBlockByHash",
	"eth_getBlockTransactionCountByNumber", "eth_getBlockTransactionCountByHash",
	"eth_getTransactionByHash", "eth_getTransactionByBlockHashAndIndex", "eth_getTransactionByBlockNumberAndIndex",
	"eth_getRawTransactionByHash", "eth_getRawTransactionByBlockHashAndIndex", "eth_getRawTransactionByBlockNumberAndIndex",
	"eth_getUncleByBlockHashAndIndex", "eth_getUncleByBlockNumberAndIndex",
	"eth_getUncleCountByBlockHash", "eth_getUncleCountByBlockNumber",
	"eth_feeHistory", "eth_getTransactionReceipt", "eth_getBlockReceipts", "eth_getLogs",
	"erigon_blockNumber", "erigon_forks", "erigon_getHeaderByNumber", "erigon_getHeaderByHash",
	"erigon_getBlockByTimestamp", "erigon_getBlockReceiptsByBlockHash", "erigon_getLogsByHash",
	"erigon_getLogs",
	"debug_getRawBlock", "debug_getRawHeader", "debug_getRawTransaction", "debug_getRawReceipts",
	"ots_getApiLevel", "ots_getBlockDetails", "ots_getBlockDetailsByHash", "ots_getBlockTransactions",
	"net_version", "web3_clientVersion", "web3_sha3",
}

// ConfigureSnapshotOnly sets cfg up to serve the segments in snapshotDir, the snapshots directory of
// a datadir, on listen. chain is needed only when block 0 is the genesis of more than one known chain.
func ConfigureSnapshotOnly(cfg *httpcfg.HttpCfg, snapshotDir, listen, chain string) error {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return fmt.Errorf("--listen: %w", err)
	}
	if cfg.HttpPort, err = strconv.Atoi(port); err != nil {
		return fmt.Errorf("--listen: %w", err)
	}
	absSnapshotDir, err := filepath.Abs(snapshotDir)
	if err != nil {
		return err
	}
	// The lock a node takes and the receipts imported from era archives are kept in the datadir.
	dirs := datadir.Open(filepath.Dir(absSnapshotDir))
	if dirs.Snap != absSnapshotDir {
		return fmt.Errorf("--snapshot-dir %s is not the %s directory of a datadir", snapshotDir, datadir.SnapDir)
	}
	cfg.SnapshotOnly, cfg.Dirs, cfg.API = true, dirs, snapshotOnlyNamespaces
	cfg.HttpListenAddress, cfg.Snap.ChainName = host, chain
	return nil
}

// SnapshotOnlyServices serves block and receipt data straight from a datadir holding block
// segments and the rcache domain files, with no Erigon node and no state.
func SnapshotOnlyServices(ctx context.Context, cfg *httpcfg.HttpCfg, logger log.Logger) (
	db kv.TemporalRoDB, eth rpchelper.ApiBackend, txPool txpoolproto.TxpoolClient, mining txpoolproto.MiningClient,
	stateCache kvcache.Cache, blockReader dbservices.FullBlockReader, engine rules.Engine,
	ff *rpchelper.Filters, err error,
) {
	r, err := snapread.Open(ctx, snapread.Options{Dirs: cfg.Dirs, Snap: cfg.Snap, DBReadConcurrency: cfg.DBReadConcurrency}, logger)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, nil, nil, err
	}
	cc := r.Spec.Config
	if cc.Aura != nil {
		r.Close()
		return nil, nil, nil, nil, nil, nil, nil, nil, fmt.Errorf("ss2rpc does not support AuRa chains such as %s", r.Spec.Name)
	}
	if !r.Served().Receipts {
		logger.Warn("[rpc] no rcache files cover the block segments: receipt and log methods will fail")
	}
	logger.Info("[rpc] serving snapshots only", "chain", r.Spec.Name, "lastBlock", r.Served().Head.Number.Uint64(), "logIndex", r.Served().LogIndex)

	engine = ethash.NewFaker()
	if cc.TerminalTotalDifficulty != nil {
		engine = merge.New(engine)
	}
	eth = &snapshotOnlyBackend{chainID: cc.ChainID.Uint64()}
	ff = rpchelper.New(ctx, cfg.RpcFiltersConfig, nil, nil, nil, func() {}, logger, nil)
	return readerDB{r.DB, r}, eth, emptyTxPool{}, nil, kvcache.NewLatestBatchCache(), r.Blocks, engine, ff, nil
}

// readerDB releases all the reader holds, not only the database, when RPC closes it.
type readerDB struct {
	*temporal.DB
	r *snapread.Reader
}

func (d readerDB) Close() { d.r.Close() }
