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

package main

import (
	"context"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
)

type reference struct {
	datadir string
	major   uint32
	minor   uint32
	height  uint64
}

func main() {
	stage := flag.String("stage", "", "stage one selected reference in an empty directory")
	mdbxCopy := flag.String("mdbx-copy", "mdbx_copy", "path to the MDBX copy tool")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	var err error
	switch {
	case *stage != "" && flag.NArg() == 1:
		err = stageDatadir(ctx, flag.Arg(0), *stage, *mdbxCopy)
	case *stage == "" && flag.NArg() == 2:
		var selected reference
		var fallback bool
		selected, fallback, err = selectReference(ctx, flag.Arg(0), flag.Arg(1))
		if err == nil {
			fmt.Printf("ERIGON_REFERENCE_DATA_DIR=%s\n", selected.datadir)
			fmt.Printf("QA_STAGE_RPC_REFERENCE=%t\n", fallback)
		}
	default:
		err = fmt.Errorf("provide a primary and fallback datadir, or -stage with one datadir")
	}
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func selectReference(ctx context.Context, primary, fallback string) (reference, bool, error) {
	current, err := readReference(ctx, primary)
	if err != nil {
		return reference{}, false, err
	}
	if current.compatible() {
		return current, false, nil
	}
	message := fmt.Sprintf("%s uses schema %d.%d, binary supports %d.%d", current.datadir,
		current.major, current.minor, kv.DBSchemaVersion.Major, kv.DBSchemaVersion.Minor)
	if fallback == "" || !current.newer() {
		return reference{}, false, fmt.Errorf("%s", message)
	}

	alternate, err := readReference(ctx, fallback)
	if err != nil {
		return reference{}, false, fmt.Errorf("%s; fallback: %w", message, err)
	}
	if !alternate.compatible() {
		return reference{}, false, fmt.Errorf("%s; fallback %s has incompatible schema %d.%d", message,
			alternate.datadir, alternate.major, alternate.minor)
	}
	if alternate.height < current.height {
		return reference{}, false, fmt.Errorf("%s; fallback %s only reaches block %d, need %d",
			message, alternate.datadir, alternate.height, current.height)
	}
	fmt.Fprintf(os.Stderr, "%s; using a copy of %s (schema %d.%d, block %d)\n", message,
		alternate.datadir, alternate.major, alternate.minor, alternate.height)
	return alternate, true, nil
}

func (r reference) compatible() bool {
	return r.major == kv.DBSchemaVersion.Major && r.minor <= kv.DBSchemaVersion.Minor
}

func (r reference) newer() bool {
	return r.major > kv.DBSchemaVersion.Major || r.major == kv.DBSchemaVersion.Major && r.minor > kv.DBSchemaVersion.Minor
}

func readReference(ctx context.Context, path string) (reference, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return reference{}, err
	}
	result := reference{datadir: resolved}
	db, err := mdbx.New(dbcfg.ChainDB, log.New()).Path(filepath.Join(resolved, "chaindata")).Accede(true).Readonly(true).
		WithTableCfg(func(cfg kv.TableCfg) kv.TableCfg {
			return kv.TableCfg{
				kv.DatabaseInfo:      cfg[kv.DatabaseInfo],
				kv.SyncStageProgress: cfg[kv.SyncStageProgress],
				kv.HeaderCanonical:   cfg[kv.HeaderCanonical],
				kv.ConfigTable:       cfg[kv.ConfigTable],
			}
		}).Open(ctx)
	if err != nil {
		return reference{}, err
	}
	defer db.Close()
	err = db.View(ctx, func(tx kv.Tx) error {
		major, minor, _, stamped, err := rawdb.ReadDBSchemaVersion(tx)
		if err != nil {
			return err
		}
		if !stamped {
			return fmt.Errorf("reference has no schema version")
		}
		result.major, result.minor = major, minor
		result.height, err = stages.GetStageProgress(tx, stages.Execution)
		if err != nil {
			return err
		}
		history, _, err := rawdb.ReadDBCommitmentHistoryEnabled(tx)
		if err != nil {
			return err
		}
		genesis, err := rawdb.ReadCanonicalHash(tx, 0)
		if err != nil {
			return err
		}
		config, err := rawdb.ReadChainConfig(tx, genesis)
		if err != nil {
			return err
		}
		if config == nil || config.ChainID == nil || !config.ChainID.IsUint64() || config.ChainID.Uint64() != 1 || !history {
			return fmt.Errorf("reference needs Ethereum mainnet and commitment history")
		}
		return nil
	})
	if err != nil {
		return reference{}, fmt.Errorf("reference %s: %w", resolved, err)
	}
	return result, nil
}

func stageDatadir(ctx context.Context, source, dest, mdbxCopy string) error {
	if err := os.MkdirAll(dest, 0o755); err != nil {
		return err
	}
	for _, subdir := range []string{"chaindata", "migrations", "aura"} {
		src := filepath.Join(source, subdir)
		if _, err := os.Stat(filepath.Join(src, "mdbx.dat")); os.IsNotExist(err) && subdir != "chaindata" {
			continue
		}
		dst := filepath.Join(dest, subdir)
		if err := os.Mkdir(dst, 0o755); err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, mdbxCopy, "-c", src, filepath.Join(dst, "mdbx.dat")) //nolint:gosec
		if output, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("copy %s: %w: %s", subdir, err, output)
		}
	}

	return stageSnapshots(filepath.Join(source, "snapshots"), filepath.Join(dest, "snapshots"))
}

func stageSnapshots(source, dest string) error {
	absolute, err := filepath.Abs(source)
	if err != nil {
		return err
	}
	root, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return err
	}
	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dest, rel)
		if entry.IsDir() {
			return os.Mkdir(target, 0o755)
		}
		if strings.HasSuffix(entry.Name(), ".toml") {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			return os.WriteFile(target, data, 0o644)
		}
		return os.Symlink(path, target)
	})
}
