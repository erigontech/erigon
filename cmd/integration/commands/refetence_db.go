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

package commands

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/concurrent"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/backup"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	mdbx2 "github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/node/debug"
)

var stateBuckets = []string{
	kv.TxLookup,
}

var cmdMdbxTopDup = &cobra.Command{
	Use:          "mdbx_top_dup",
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		logger := debug.SetupCobra(cmd, "integration")
		return mdbxTopDup(ctx, chaindata, bucket, logger)
	},
}

var cmdCompareBucket = &cobra.Command{
	Use:          "compare_bucket",
	Short:        "compare bucket to the same bucket in '--chaindata.reference'",
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		_ = debug.SetupCobra(cmd, "integration")
		if referenceChaindata == "" {
			referenceChaindata = chaindata + "-copy"
		}
		return compareBucketBetweenDatabases(ctx, chaindata, referenceChaindata, bucket)
	},
}

var cmdCompareStates = &cobra.Command{
	Use:          "compare_states",
	Short:        "compare state buckets to buckets in '--chaindata.reference'",
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		_ = debug.SetupCobra(cmd, "integration")
		if referenceChaindata == "" {
			referenceChaindata = chaindata + "-copy"
		}
		return compareStates(ctx, chaindata, referenceChaindata)
	},
}

var cmdMdbxToMdbx = &cobra.Command{
	Use:          "mdbx_to_mdbx",
	Short:        "copy data from '--chaindata' to '--chaindata.to'",
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		logger := debug.SetupCobra(cmd, "integration")

		if toChaindata == "" {
			return errors.New("--chaindata.to is required: it names the db to copy --chaindata into")
		}
		from, to, err := backup.OpenPair(chaindata, toChaindata, dbcfg.ChainDB, 0, logger)
		if err != nil {
			return err
		}
		return backup.Kv2kv(ctx, from, to, nil, logger)
	},
}

var cmdFToMdbx = &cobra.Command{
	Use:          "f_to_mdbx",
	Short:        "copy data from '--chaindata' to '--chaindata.to'",
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		logger := debug.SetupCobra(cmd, "integration")
		return fToMdbx(ctx, logger, toChaindata)
	},
}

func init() {
	withDataDir(cmdCompareBucket)
	withReferenceChaindata(cmdCompareBucket)
	withBucket(cmdCompareBucket)

	rootCmd.AddCommand(cmdCompareBucket)

	withDataDir(cmdMdbxTopDup)
	withBucket(cmdMdbxTopDup)

	rootCmd.AddCommand(cmdMdbxTopDup)

	withDataDir(cmdCompareStates)
	withReferenceChaindata(cmdCompareStates)
	withBucket(cmdCompareStates)

	rootCmd.AddCommand(cmdCompareStates)

	withDataDir(cmdMdbxToMdbx)
	withToChaindata(cmdMdbxToMdbx)
	withBucket(cmdMdbxToMdbx)

	rootCmd.AddCommand(cmdMdbxToMdbx)

	withToChaindata(cmdFToMdbx)
	withFile(cmdFToMdbx)
	withBucket(cmdFToMdbx)

	rootCmd.AddCommand(cmdFToMdbx)
}

func mdbxTopDup(ctx context.Context, chaindata string, bucket string, logger log.Logger) error {
	const ThreadsLimit = 5_000
	dbOpts := mdbx2.New(dbcfg.ChainDB, logger).Path(chaindata).Accede(true).RoTxsLimiter(concurrent.NewSemaphore(ThreadsLimit)).
		WriteMap(dbWriteMap)

	db, err := dbOpts.Open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()

	cnt := map[string]int{}
	if err := db.View(ctx, func(tx kv.Tx) error {
		c, err := tx.CursorDupSort(bucket)
		if err != nil {
			return err
		}
		defer c.Close()

		for k, _, err := c.First(); k != nil; k, _, err = c.NextNoDup() {
			if err != nil {
				return err
			}
			if _, ok := cnt[string(k)]; !ok {
				cnt[string(k)] = 0
			}
			cnt[string(k)]++
		}
		return nil
	}); err != nil {
		return err
	}

	var _max int
	for _, i := range cnt {
		_max = max(i, _max)
	}
	for k, i := range cnt {
		if i > _max-10 {
			fmt.Printf("k: %x\n", k)
		}
	}

	return nil
}

func compareStates(ctx context.Context, chaindata string, referenceChaindata string) error {
	db, err := mdbx2.New(dbcfg.ChainDB, log.New()).Path(chaindata).Open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()

	refDB, err := mdbx2.New(dbcfg.ChainDB, log.New()).Path(referenceChaindata).Open(ctx)
	if err != nil {
		return err
	}
	defer refDB.Close()

	if err := db.View(context.Background(), func(tx kv.Tx) error {
		if err := refDB.View(context.Background(), func(refTX kv.Tx) error {
			for _, bucket := range stateBuckets {
				fmt.Printf("\nBucket: %s\n", bucket)
				if err := compareBuckets(ctx, tx, bucket, refTX, bucket); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		return err
	}

	return nil
}

func compareBucketBetweenDatabases(ctx context.Context, chaindata string, referenceChaindata string, bucket string) error {
	db, err := mdbx2.New(dbcfg.ChainDB, log.New()).Path(chaindata).Open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()

	refDB, err := mdbx2.New(dbcfg.ChainDB, log.New()).Path(referenceChaindata).Open(ctx)
	if err != nil {
		return err
	}
	defer refDB.Close()

	if err := db.View(context.Background(), func(tx kv.Tx) error {
		return refDB.View(context.Background(), func(refTX kv.Tx) error {
			return compareBuckets(ctx, tx, bucket, refTX, bucket)
		})
	}); err != nil {
		return err
	}

	return nil
}

func compareBuckets(ctx context.Context, tx kv.Tx, b string, refTx kv.Tx, refB string) error {
	count := 0
	c, err := tx.Cursor(b)
	if err != nil {
		return err
	}
	defer c.Close()
	k, v, e := c.First()
	if e != nil {
		return e
	}
	refC, err := refTx.Cursor(refB)
	if err != nil {
		return err
	}
	defer refC.Close()
	refK, refV, revErr := refC.First()
	if revErr != nil {
		return revErr
	}
	for k != nil || refK != nil {
		count++
		if count%10_000_000 == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			fmt.Printf("Compared %d records\n", count)
		}
		switch {
		case k == nil:
			fmt.Printf("Missing in db: %x [%x]\n", refK, refV)
			refK, refV, revErr = refC.Next()
			if revErr != nil {
				return revErr
			}
		case refK == nil:
			fmt.Printf("Missing refDB: %x [%x]\n", k, v)
			k, v, e = c.Next()
			if e != nil {
				return e
			}
		default:
			switch bytes.Compare(k, refK) {
			case -1:
				fmt.Printf("Missing refDB: %x [%x]\n", k, v)
				k, v, e = c.Next()
				if e != nil {
					return e
				}
			case 1:
				fmt.Printf("Missing in db: %x [%x]\n", refK, refV)
				refK, refV, revErr = refC.Next()
				if revErr != nil {
					return revErr
				}
			case 0:
				if !bytes.Equal(v, refV) {
					fmt.Printf("Different values for %x. db: [%x], refDB: [%x]\n", k, v, refV)
				}
				k, v, e = c.Next()
				if e != nil {
					return e
				}
				refK, refV, revErr = refC.Next()
				if revErr != nil {
					return revErr
				}
			default:
				fmt.Printf("Unexpected result of bytes.Compare: %d\n", bytes.Compare(k, refK))
			}
		}
	}
	return nil
}

func fToMdbx(ctx context.Context, logger log.Logger, to string) error {
	file, err := os.Open(file)
	if err != nil {
		return err
	}
	defer file.Close()

	dstOpts := mdbx2.New(dbcfg.ChainDB, logger).Path(to).WriteMap(dbWriteMap)
	dst, err := dstOpts.Open(ctx)
	if err != nil {
		return err
	}
	defer dst.Close()
	dstTx, err1 := dst.BeginRw(ctx)
	if err1 != nil {
		return err1
	}
	defer dstTx.Rollback()

	commitEvery := time.NewTicker(5 * time.Second)
	defer commitEvery.Stop()
	fileScanner := bufio.NewScanner(file)
	endData := []byte("DATA=END")
	endHeader := []byte("HEADER=END")

MainLoop:
	for {
		bucket, dupSort := "", false
		for { // header
			if !fileScanner.Scan() {
				break
			}
			kk := fileScanner.Bytes()
			if bytes.Equal(kk, endHeader) {
				break
			}

			k, v, ok := strings.Cut(string(kk), "=")
			if ok && k == "database" {
				bucket = v
			}
			if ok && k == "dupsort" {
				dupSort = v == "1"
			}
		}
		err = fileScanner.Err()
		if err != nil {
			panic(err)
		}
		if bucket == "" {
			panic("bucket not parse")
		}
		if dupSort != (dst.AllTables()[bucket].Flags&kv.DupSort != 0) {
			return fmt.Errorf("table %s in the dump has other flags than in %s", bucket, to)
		}

		c, err := dstTx.RwCursor(bucket)
		if err != nil {
			return err
		}
		defer c.Close() //nolint:gocritic

		for {
			if !fileScanner.Scan() {
				c.Close()
				break MainLoop
			}
			k := bytes.Clone(fileScanner.Bytes())
			if bytes.Equal(k, endData) {
				break
			}
			k = common.FromHex(string(k[1:]))
			if !fileScanner.Scan() {
				c.Close()
				break MainLoop
			}
			v := bytes.Clone(fileScanner.Bytes())
			v = common.FromHex(string(v[1:]))

			if casted, ok := c.(kv.RwCursorDupSort); ok {
				if err = casted.AppendDup(k, v); err != nil {
					c.Close()
					panic(err)
				}
			} else {
				if err = c.Append(k, v); err != nil {
					c.Close()
					panic(err)
				}
			}
			select {
			default:
			case <-ctx.Done():
				c.Close()
				return ctx.Err()
			case <-commitEvery.C:
				logger.Info("Progress", "bucket", bucket, "key", hex.EncodeToString(k))
			}
		}
		c.Close()
		err = fileScanner.Err()
		if err != nil {
			panic(err)
		}
	}
	err = dstTx.Commit()
	if err != nil {
		return err
	}

	return nil
}

func CheckSaltFilesExist(dirs datadir.Dirs) error {
	ok, err := state.CheckSaltFilesExist(dirs)
	if err != nil {
		return err
	}
	if !ok {
		return state.ErrCannotStartWithoutSaltFiles
	}
	return nil
}
