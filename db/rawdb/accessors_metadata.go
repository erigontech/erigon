// Copyright 2018 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package rawdb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"regexp"

	jsoniter "github.com/json-iterator/go"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
)

// bigIntStringRe matches a JSON entry whose value is a quoted decimal
// number for any of the chain.Config *big.Int fields. Some third-party
// writers JSON-encode big.Int as a string; the standard encoder emits
// a JSON number. The pre-parse below relaxes that for known fields.
var bigIntStringRe = regexp.MustCompile(`("(?:chainId|terminalTotalDifficulty)")\s*:\s*"(\d+)"`)

// ReadChainConfig retrieves the consensus settings based on the given genesis hash.
func ReadChainConfig(db kv.Getter, hash common.Hash) (*chain.Config, error) {
	data, err := db.GetOne(kv.ConfigTable, hash[:])
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, nil
	}

	data = bytes.Clone(data) // jsoniter keeps its last input in a pooled iterator, which must not point into the database

	var config chain.Config
	if err := jsoniter.ConfigFastest.Unmarshal(data, &config); err != nil {
		fixed := bigIntStringRe.ReplaceAll(data, []byte(`$1:$2`))
		if bytes.Equal(fixed, data) {
			return nil, fmt.Errorf("invalid chain config JSON: %x, %w", hash, err)
		}
		if err2 := jsoniter.ConfigFastest.Unmarshal(fixed, &config); err2 != nil {
			return nil, fmt.Errorf("invalid chain config JSON: %x, original=%w, after-chainId-fix=%w", hash, err, err2)
		}
	}

	// chain.Config no longer has a 'bor' field, so a stored Polygon config would
	// otherwise load with its consensus settings silently dropped.
	var probe struct {
		Bor json.RawMessage `json:"bor"`
	}
	if err := jsoniter.ConfigFastest.Unmarshal(data, &probe); err == nil && len(probe.Bor) > 0 && !bytes.Equal(probe.Bor, []byte("null")) {
		return nil, fmt.Errorf("chain config %x carries a 'bor' section: Polygon is not supported, see https://github.com/0xPolygon/erigon", hash)
	}
	return &config, nil
}

// WriteChainConfig writes the chain config settings to the database.
func WriteChainConfig(db kv.Putter, hash common.Hash, cfg *chain.Config) error {
	if cfg == nil {
		return nil
	}

	// L2 resolution from L2JSON is owned by the registering L2 package, so
	// only the raw payload round-trips here; a present L2JSON is the source
	// of truth and is not clobbered by re-marshalling the resolved value.
	// A `"l2": null` payload counts as absent, so the resolved value still
	// backfills it rather than persisting the literal `null`.
	if cfg.L2 != nil && (len(cfg.L2JSON) == 0 || bytes.Equal(cfg.L2JSON, []byte("null"))) {
		l2JSON, err := jsoniter.ConfigFastest.Marshal(cfg.L2)
		if err != nil {
			return fmt.Errorf("failed to JSON encode chain config 'l2': %w", err)
		}
		cfg.L2JSON = l2JSON
	}

	data, err := jsoniter.ConfigFastest.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("failed to JSON encode chain config: %w", err)
	}

	if err := db.Put(kv.ConfigTable, hash[:], data); err != nil {
		return fmt.Errorf("failed to store chain config: %w", err)
	}
	return nil
}

func WriteGenesisIfNotExist(db kv.RwTx, g *types.Genesis) error {
	has, err := db.Has(kv.ConfigTable, kv.GenesisKey)
	if err != nil {
		return err
	}
	if has {
		return nil
	}

	// Difficulty is required on read, and genesiswrite defaults it into the
	// header only, so a spec without one would write a record it cannot read.
	if g != nil && g.Difficulty == nil {
		spec := *g
		spec.Difficulty = params.GenesisDifficulty
		g = &spec
	}

	val, err := jsoniter.ConfigFastest.Marshal(g)
	if err != nil {
		return err
	}
	return db.Put(kv.ConfigTable, kv.GenesisKey, val)
}

func ReadGenesis(db kv.Getter) (*types.Genesis, error) {
	val, err := db.GetOne(kv.ConfigTable, kv.GenesisKey)
	if err != nil {
		return nil, err
	}
	if len(val) == 0 || bytes.Equal(val, []byte("null")) {
		return nil, nil
	}
	var g types.Genesis
	if err := jsoniter.ConfigFastest.Unmarshal(bytes.Clone(val), &g); err != nil {
		return nil, err
	}
	return &g, nil
}

func AllSegmentsDownloadComplete(tx kv.Getter) (allSegmentsDownloadComplete bool, err error) {
	snapshotsStageProgress, err := stages.GetStageProgress(tx, stages.Snapshots)
	return snapshotsStageProgress > 0, err
}

func AllSegmentsDownloadCompleteFromDB(db kv.RoDB) (allSegmentsDownloadComplete bool, err error) {
	err = db.View(context.Background(), func(tx kv.Tx) error {
		allSegmentsDownloadComplete, err = AllSegmentsDownloadComplete(tx)
		return err
	})
	return allSegmentsDownloadComplete, err
}
