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

package rpctest

import (
	"errors"
	"fmt"
)

// BenchOtsGetBlockTransactions compares response of Erigon with Geth
// but also can be used for comparing RPCDaemon with Geth
// parameters:
// needCompare - if false - doesn't call Erigon and doesn't compare responses
//
//	use false value - to generate the pattern files (vegeta_*.txt and <method>.jsonl), it's faster
func BenchOtsGetBlockTransactions(erigonURL, gethURL string, needCompare, visitAllPages bool, blockFrom, blockTo uint64, recordFileName string, errorFileName string) (err error) {
	setRoutes(erigonURL, gethURL)

	rec, _, cleanup, err := openWriters(recordFileName, errorFileName)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, cleanup()) }()

	var resultsCh chan CallResult = nil

	if !needCompare {
		resultsCh = make(chan CallResult, 1000)
		defer close(resultsCh)
		go writePattern(true, []string{"ots_getBlockTransactions"}, resultsCh)
	}

	var res CallResult

	reqGen := &RequestGenerator{}

	for bn := blockFrom; bn <= blockTo; bn++ {

		var pageCount uint64 = 0
		pageEnded := false

		for !pageEnded {

			var b OtsBlockTransactions
			res = reqGen.Erigon("ots_getBlockTransactions", reqGen.otsGetBlockTransactions(bn, pageCount, 10), &b)

			if !needCompare {
				resultsCh <- res
			}

			if res.Err != nil {
				return fmt.Errorf("could not retrieve transactions of block (Erigon) %d: %w", bn, res.Err)
			}

			if b.Error != nil {
				return fmt.Errorf("error retrieving transactions of block (Erigon): %d %s", b.Error.Code, b.Error.Message)
			}

			if b.Result == nil || b.Result.FullBlock == nil {
				return fmt.Errorf("missing transactions of block (Erigon) %d", bn)
			}

			if len(b.Result.FullBlock.Transactions) < 1 || !visitAllPages {
				pageEnded = true
			}

			if needCompare {
				var bg OtsBlockTransactions
				res = reqGen.Geth("ots_getBlockTransactions", reqGen.otsGetBlockTransactions(bn, pageCount, 10), &bg)
				if res.Err != nil {
					return fmt.Errorf("could not retrieve block (geth) %d: %w", bn, res.Err)
				}
				if bg.Error != nil {
					return fmt.Errorf("error retrieving block (geth): %d %s", bg.Error.Code, bg.Error.Message)
				}
				if bg.Result == nil || bg.Result.FullBlock == nil {
					return fmt.Errorf("missing transactions of block (geth) %d", bn)
				}
				if !compareBlockTransactions(&b, &bg) {
					if rec != nil {
						fmt.Fprintf(rec, "Block difference for block=%d\n", bn)
						rec.Flush()
					} else {
						return fmt.Errorf("block %d has different fields", bn)
					}
				}
			}
			pageCount++
		}

	}

	return nil
}
