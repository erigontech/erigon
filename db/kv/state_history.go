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

package kv

import (
	"errors"
	"fmt"
)

var ErrPruned = errors.New("old data not available due to pruning")

// StateHistoryDomains are the domains a replay of a past range reads: the state
// the EVM sees, and not every domain the set carries. Which domains those are is
// a fact about the replay, but every layer that decides what to fetch and what
// to keep needs it and sits below the replay, so it is stated here.
var StateHistoryDomains = []Domain{AccountsDomain, StorageDomain, CodeDomain}

// StateHistoryProbe is what answering whether state history can serve a past
// read takes: where the history's coverage starts and ends, where its files end,
// and whether the local database holds a record in the range. Every one of the
// four is a question about storage, which is why this does not live with the
// replay that asks it.
type StateHistoryProbe interface {
	HistoryCoverageStart(domain Domain) uint64
	HistoryCoverageEnd(domain Domain) uint64
	TxNumsInFiles(domains ...Domain) uint64
	HistoryRecordedInDB(domain Domain, fromTxNum, toTxNum uint64) (bool, error)
}

// RequireStateHistory returns an ErrPruned error unless account, storage and
// code history cover the txNums [fromTxNum, toTxNum). Each clause below is
// sufficient on its own and none is necessary: coverage reaching the range's
// end settles it, and a record inside the range settles it where an empty
// history table reports no coverage at all and a read would answer from the
// latest state instead.
func RequireStateHistory(dbg StateHistoryProbe, fromTxNum, toTxNum uint64) error {
	for _, domain := range StateHistoryDomains {
		if start := dbg.HistoryCoverageStart(domain); fromTxNum < start {
			return fmt.Errorf("%w: %s history starts at txNum %d, requested %d", ErrPruned, domain, start, fromTxNum)
		}
	}
	if fromTxNum < dbg.TxNumsInFiles(StateHistoryDomains...) {
		return nil
	}
	// A domain records where something changed, so a range it covers can hold
	// no record at all; the shortest coverage binds the read.
	covered := true
	for _, domain := range StateHistoryDomains {
		if dbg.HistoryCoverageEnd(domain) < toTxNum {
			covered = false
			break
		}
	}
	if covered {
		return nil
	}
	for _, domain := range StateHistoryDomains {
		recorded, err := dbg.HistoryRecordedInDB(domain, fromTxNum, toTxNum)
		if err != nil {
			return err
		}
		if recorded {
			return nil
		}
	}
	return fmt.Errorf("%w: no state history recorded in txNums [%d, %d)", ErrPruned, fromTxNum, toTxNum)
}

// StateHistoryStartTxNum returns a conservative lower bound for account, storage
// and code history. A domain may start later because it had no earlier changes,
// so the maximum would reject valid reads. The minimum can still admit a request
// whose history is missing in another domain.
func StateHistoryStartTxNum(ttx TemporalTx) (uint64, error) {
	dbg := ttx.Debug()
	if dbg == nil {
		return 0, errors.New("state history requires a temporal debug view")
	}
	var start uint64
	for i, domain := range StateHistoryDomains {
		domainStart, err := dbg.HistoryStartFrom(domain)
		if err != nil {
			return 0, err
		}
		if i == 0 || domainStart < start {
			start = domainStart
		}
	}
	return start, nil
}
