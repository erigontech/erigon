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

package app

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	keccak "github.com/erigontech/fastkeccak"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/fromdb"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/backup"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/commitment/eip8297/artifact"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

const (
	pbtSnapshotFileName  = "pbt-snapshot.bin"
	pbtPreimagesFileName = "framed.bin"
	pbtMetaFileName      = "pbt-snapshot.meta.json"
	pbtBackupDirName     = ".pbt-export-backup"
)

var exportPBTCommand = cli.Command{
	Name:   "export-pbt",
	Usage:  "Export a PBT snapshot and its preimages",
	Action: doExportPBT,
	Flags: joinFlags([]cli.Flag{
		&utils.DataDirFlag,
		&cli.StringFlag{Name: "out", Value: ".", Usage: "output directory for the PBT snapshot and preimages"},
		&utils.ExperimentalBinCommitmentHashFlag,
	}),
}

type pbtExportMeta struct {
	ChainID        string `json:"chainId"`
	Block          uint64 `json:"block"`
	BlockHash      string `json:"blockHash"`
	TxNum          uint64 `json:"txNum"`
	HashSuite      string `json:"hashSuite"`
	StateRoot      string `json:"stateRoot"`
	PBTRoot        string `json:"pbtRoot"`
	HeaderCount    uint64 `json:"headerCount"`
	CodeGroupCount uint64 `json:"codeGroupCount"`
	StorageCount   uint64 `json:"storageCount"`
	SnapshotDigest string `json:"snapshotDigest"`
	PreimageDigest string `json:"preimageDigest"`
	Finalized      bool   `json:"finalized"`
}

func doExportPBT(ctx context.Context, cliCtx *cli.Command) error {
	return withExportTx(ctx, cliCtx, func(_ datadir.Dirs, tx kv.TemporalTx, br *freezeblocks.BlockReader) error {
		return runExportPBTWithTxNumReader(ctx, tx, br.TxnumReader(), func(blockNum uint64) (*types.Header, error) {
			return br.HeaderByNumber(ctx, tx, blockNum)
		}, cliCtx.String("out"), log.Root(), nil)
	})
}

func withExportTx(ctx context.Context, cliCtx *cli.Command, fn func(datadir.Dirs, kv.TemporalTx, *freezeblocks.BlockReader) error) error {
	logger := log.Root()
	dirs, err := openExportDirs(cliCtx.String(utils.DataDirFlag.Name))
	if err != nil {
		return err
	}
	restoreHash, err := configurePBTExportHash(dirs, cliCtx)
	if err != nil {
		return err
	}
	defer restoreHash()
	chainDB, err := backup.OpenExisting(ctx, dbCfg(dbcfg.ChainDB, dirs.Chaindata), true)
	if err != nil {
		return err
	}
	defer chainDB.Close()
	chainConfig := fromdb.ChainConfig(chainDB)
	cfg := ethconfig.NewSnapCfg(false, true, true, chainConfig.ChainName)
	agg, err := tryOpenAgg(ctx, dirs, chainDB, true, logger)
	if err != nil {
		return err
	}
	defer agg.Close()
	blockSnaps := blocksnapshots.NewRoSnapshots(cfg, dirs.Snap, logger)
	if err := blockSnaps.OpenFolder(); err != nil {
		return err
	}
	defer blockSnaps.Close()
	db, err := temporal.New(chainDB, agg, blockSnaps)
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	return fn(dirs, tx, freezeblocks.NewBlockReader(blockSnaps))
}

func RunExportPBT(ctx context.Context, tx kv.TemporalTx, headerAt func(uint64) (*types.Header, error), outDir string, logger log.Logger) error {
	return runExportPBTWithTxNumReader(ctx, tx, rawdbv3.TxNums, headerAt, outDir, logger, nil)
}

func runExportPBTWithTxNumReader(ctx context.Context, tx kv.TemporalTx, txNums rawdbv3.TxNumsReader, headerAt func(uint64) (*types.Header, error), outDir string, logger log.Logger, beforeReadback func(string) error) error {
	backupDir := filepath.Join(outDir, pbtBackupDirName)
	if _, err := os.Lstat(backupDir); err == nil {
		return fmt.Errorf("export-pbt: publication active or interrupted at %s: %w", backupDir, os.ErrExist)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	pin, err := sharedExportPinWithTxNumReader(ctx, tx, headerAt, txNums, logger)
	if err != nil {
		return err
	}
	binRoot, found, err := exportPBTBinRootAtPin(ctx, tx, pin, logger)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}
	stagingDir, err := os.MkdirTemp(outDir, "pbt-export-*.tmp")
	if err != nil {
		return err
	}
	defer func() { _ = dir.RemoveAll(stagingDir) }()
	stagedSnapshotPath := filepath.Join(stagingDir, pbtSnapshotFileName+".tmp")
	stagedPreimagePath := filepath.Join(stagingDir, pbtPreimagesFileName+".tmp")
	snapshotFile, err := os.Create(stagedSnapshotPath)
	if err != nil {
		return err
	}
	snapshotWriter := bufio.NewWriterSize(snapshotFile, 1<<20)
	var root common.Hash
	snapshotDigest, writeErr := artifact.WriteSnapshotStream(snapshotWriter, func(emit func([]byte, []byte) error) error {
		var err error
		root, err = state.PBinRootFromStream(eip8297.HashBytes, func(add func(state.PBinLeaf) error) error {
			return state.ForEachPBinLeaf(state.AggTx(tx), tx, false, func(leaf state.PBinLeaf) error {
				if err := add(leaf); err != nil {
					return err
				}
				return emit(leaf.Key, leaf.Value)
			})
		})
		return err
	}, func() (common.Hash, error) { return root, nil })
	if writeErr == nil {
		writeErr = snapshotWriter.Flush()
	}
	closeErr := snapshotFile.Close()
	if writeErr != nil {
		return writeErr
	}
	if closeErr != nil {
		return closeErr
	}
	if err := checkExportPBTStreamRoot(root, pin, binRoot, found); err != nil {
		return err
	}
	preimageFile, err := os.Create(stagedPreimagePath)
	if err != nil {
		return err
	}
	scratchDir, err := prepareScratchDir(tx.Debug().Dirs().Tmp)
	if err != nil {
		_ = preimageFile.Close()
		return err
	}
	preimageTemp, err := os.CreateTemp(scratchDir, "pbt-preimages-")
	if err != nil {
		_ = preimageFile.Close()
		return err
	}
	_, writeErr = writePreimagesFile(ctx, preimageTemp, scratchDir, state.AggTx(tx), tx, logger)
	if writeErr == nil {
		if _, writeErr = preimageTemp.Seek(0, io.SeekStart); writeErr == nil {
			info, statErr := preimageTemp.Stat()
			if statErr != nil {
				writeErr = statErr
			} else {
				writeErr = artifact.WritePreimagesStreamWithScratch(preimageFile, func(yield func(common.Address, func(func([32]byte) error) error) error) error {
					return artifact.ReadPreimagesStream(preimageTemp, info.Size(), yield)
				}, scratchDir)
			}
		}
	}
	_ = preimageTemp.Close()
	_ = dir.RemoveFile(preimageTemp.Name())
	closeErr = preimageFile.Close()
	if writeErr != nil {
		return writeErr
	}
	if closeErr != nil {
		return closeErr
	}
	if beforeReadback != nil {
		if err := beforeReadback(stagedSnapshotPath); err != nil {
			return err
		}
	}
	logger.Info("PBT export progress", "phase", "snapshot readback")
	snapshotRead, err := os.Open(stagedSnapshotPath)
	if err != nil {
		return err
	}
	defer snapshotRead.Close()
	snapshotInfo, err := snapshotRead.Stat()
	if err != nil {
		return err
	}
	readbackProgress := pbtVerifyProgress{logger: logger, msg: "PBT export progress", phase: "snapshot readback"}
	snapshotMeta, err := artifact.ReadSnapshotStreamAt(snapshotRead, snapshotInfo.Size(), artifact.SnapshotStreamCallbacks{
		Header: func(header artifact.Header) error {
			readbackProgress.add(header.AddressHash[:])
			return nil
		},
		Code: func(group artifact.Group) error {
			readbackProgress.add(group.StemHash[:])
			return nil
		},
		Storage: func(address common.Hash, groups func(func(artifact.Group) error) error) error {
			readbackProgress.add(address[:])
			return groups(func(group artifact.Group) error {
				readbackProgress.add(group.StemHash[:])
				return nil
			})
		},
	})
	if err != nil {
		return fmt.Errorf("export-pbt: read back snapshot: %w", err)
	}
	preimageRead, err := os.Open(stagedPreimagePath)
	if err != nil {
		return err
	}
	defer preimageRead.Close()
	preimageInfo, err := preimageRead.Stat()
	if err != nil {
		return err
	}
	joinProgress := pbtVerifyProgress{logger: logger, msg: "PBT export progress", phase: "preimage join", next: time.Now().Add(30 * time.Second)}
	if err := artifact.JoinAt(snapshotRead, snapshotInfo.Size(), preimageRead, preimageInfo.Size(), eip8297.HashBytes, func(address common.Address, _ [32]byte) error {
		joinProgress.add(address[:])
		return nil
	}, scratchDir); err != nil {
		return fmt.Errorf("export-pbt: join preimages: %w", err)
	}
	logger.Info("PBT export progress", "phase", "preimage join")
	if snapshotMeta.SnapshotDigest != snapshotDigest {
		return fmt.Errorf("export-pbt: snapshot digest changed during read-back")
	}
	preimageDigest, err := digestPBTFile(preimageRead, logger, "preimage digest")
	if err != nil {
		return err
	}
	logger.Info("PBT export progress", "phase", "preimage digest")
	chainConfig := pin.Config
	chainID := "0"
	if chainConfig.ChainID != nil {
		chainID = chainConfig.ChainID.String()
	}
	meta := pbtExportMeta{
		ChainID: chainID, Block: pin.Block, BlockHash: pin.Header.Hash().Hex(), TxNum: pin.TxNum,
		HashSuite: commitment.PBinHashSuiteName(), StateRoot: pin.Header.Root.Hex(), PBTRoot: root.Hex(),
		HeaderCount: snapshotMeta.HeaderCount, CodeGroupCount: snapshotMeta.CodeGroupCount,
		StorageCount: snapshotMeta.StorageCount, SnapshotDigest: snapshotDigest.Hex(),
		PreimageDigest: preimageDigest.Hex(),
		Finalized:      rawdb.ReadForkchoiceFinalizedNum(tx) >= pin.Block,
	}
	metaBytes, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	metaBytes = append(metaBytes, '\n')
	if err := errors.Join(snapshotRead.Close(), preimageRead.Close()); err != nil {
		return err
	}
	return publishPBTExport(stagingDir, outDir, metaBytes)
}

func publishPBTExport(stagingDir, outDir string, metaBytes []byte) (err error) {
	backupDir := filepath.Join(outDir, pbtBackupDirName)
	if err := os.Mkdir(backupDir, 0o755); err != nil {
		return fmt.Errorf("export-pbt: create publish backup, if it exists a publication is active or was interrupted: %w", err)
	}
	keepBackup := false
	defer func() {
		if !keepBackup {
			err = errors.Join(err, dir.RemoveAll(backupDir))
		}
	}()
	names := []string{pbtSnapshotFileName, pbtPreimagesFileName, pbtMetaFileName}
	metaPath := filepath.Join(outDir, pbtMetaFileName)
	intact := true
	for _, name := range names {
		exists, err := dir.FileExist(filepath.Join(outDir, name))
		if err != nil {
			return err
		}
		intact = intact && exists
	}
	if !intact {
		if err := dir.RemoveFile(metaPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	defer func() {
		if err == nil {
			return
		}
		for _, name := range names {
			path := filepath.Join(outDir, name)
			if !intact {
				_ = dir.RemoveFile(path)
				continue
			}
			if restoreErr := os.Rename(filepath.Join(backupDir, name), path); restoreErr != nil && !errors.Is(restoreErr, os.ErrNotExist) {
				keepBackup = true
				err = errors.Join(err, fmt.Errorf("export-pbt: restore previous output from %s: %w", backupDir, restoreErr))
				return
			}
		}
	}()
	if intact {
		for _, name := range []string{pbtMetaFileName, pbtSnapshotFileName, pbtPreimagesFileName} {
			if err := os.Rename(filepath.Join(outDir, name), filepath.Join(backupDir, name)); err != nil {
				return err
			}
		}
	}
	for _, name := range []string{pbtSnapshotFileName, pbtPreimagesFileName} {
		if err := os.Rename(filepath.Join(stagingDir, name+".tmp"), filepath.Join(outDir, name)); err != nil {
			return err
		}
	}
	return dir.WriteFileAtomic(metaPath, metaBytes, 0o644)
}

func checkExportPBTStreamRoot(root common.Hash, pin exportPin, binRoot common.Hash, found bool) error {
	want := binRoot
	if pin.Variant == commitment.VariantBinPatriciaTrie {
		want = pin.Root
	}
	if (pin.Variant == commitment.VariantBinPatriciaTrie || found) && root != want {
		return fmt.Errorf("export-pbt: stream root %s differs from bin root %s", root.Hex(), want.Hex())
	}
	return nil
}

func digestPBTFile(file *os.File, logger log.Logger, phase string) (common.Hash, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return common.Hash{}, err
	}
	hash := keccak.NewFastKeccak()
	reader := &pbtDigestProgressReader{reader: file, logger: logger, phase: phase, next: time.Now().Add(30 * time.Second)}
	if _, err := io.Copy(hash, reader); err != nil {
		return common.Hash{}, err
	}
	return common.BytesToHash(hash.Sum(nil)), nil
}

type pbtDigestProgressReader struct {
	reader io.Reader
	logger log.Logger
	phase  string
	read   uint64
	next   time.Time
}

func (r *pbtDigestProgressReader) Read(dst []byte) (int, error) {
	n, err := r.reader.Read(dst)
	r.read += uint64(n)
	if now := time.Now(); !now.Before(r.next) {
		r.next = now.Add(30 * time.Second)
		r.logger.Info("PBT export progress", "phase", r.phase, "bytes", r.read)
	}
	return n, err
}

func exportPBTBinRootAtPin(ctx context.Context, tx kv.TemporalTx, pin exportPin, logger log.Logger) (common.Hash, bool, error) {
	domains := state.AggTx(tx).CommitmentDomains()
	if !slices.Contains(domains, kv.CommitmentBinDomain) {
		return common.Hash{}, false, nil
	}
	checkpointBlock, checkpointTx, found, err := exportCheckpoint(tx, kv.CommitmentBinDomain)
	if err != nil || !found || checkpointBlock != pin.Block || checkpointTx != pin.TxNum {
		return common.Hash{}, false, err
	}
	view, err := execctx.NewSharedDomains(ctx, tx, logger, execctx.WithCommitmentDomainOnly(kv.CommitmentBinDomain))
	if err != nil {
		return common.Hash{}, false, err
	}
	defer view.Close()
	txNum, blockNum, err := view.GetCommitmentCtxForDomain(kv.CommitmentBinDomain).SeekCommitment(ctx, tx)
	if err != nil {
		return common.Hash{}, false, err
	}
	if blockNum != pin.Block || txNum != pin.TxNum {
		return common.Hash{}, false, nil
	}
	root, err := view.GetCommitmentCtxForDomain(kv.CommitmentBinDomain).Trie().RootHash()
	if err != nil {
		return common.Hash{}, false, err
	}
	return common.BytesToHash(root), true, nil
}
