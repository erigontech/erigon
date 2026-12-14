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

package compose_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/eez/compose"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/execution/chain"
)

// withOsakaAt schedules every fork through Cancun at genesis, Paris by a
// terminal total difficulty of 0, Prague at 1,900,000,000 and Osaka at
// osaka.
func withOsakaAt(osaka uint64) *chain.Config {
	zero, prague := uint64(0), uint64(1_900_000_000)
	return &chain.Config{
		HomesteadBlock: &zero, TangerineWhistleBlock: &zero, SpuriousDragonBlock: &zero, ByzantiumBlock: &zero,
		ConstantinopleBlock: &zero, PetersburgBlock: &zero, IstanbulBlock: &zero, BerlinBlock: &zero, LondonBlock: &zero,
		TerminalTotalDifficulty: uint256.NewInt(0),
		ShanghaiTime:            &zero, CancunTime: &zero, PragueTime: &prague, OsakaTime: &osaka,
	}
}

// TestChainSpecDigest: the digest hashes the genesis hash and one line per
// scheduled fork, sorted, each named and activated as the reference node's
// chain spec states it.
func TestChainSpecDigest(t *testing.T) {
	genesis := common.Hash{0x9}
	lines := "Berlin: block 0\nByzantium: block 0\nCancun: timestamp 0\nConstantinople: block 0\nFrontier: block 0\n" +
		"Homestead: block 0\nIstanbul: block 0\nLondon: block 0\nOsaka: timestamp 2000000000\n" +
		"Paris: total difficulty 0 from block 0, fork block None\nPetersburg: block 0\nPrague: timestamp 1900000000\n" +
		"Shanghai: timestamp 0\nSpuriousDragon: block 0\nTangerine: block 0\n"
	require.Equal(t, crypto.Keccak256Hash(append(genesis[:], lines...)), compose.ChainSpecDigest(genesis, withOsakaAt(2_000_000_000)))

	netsplit := withOsakaAt(2_000_000_000)
	seven := uint64(7)
	netsplit.MergeNetsplitBlock = &seven
	lines = strings.Replace(lines, "from block 0, fork block None", "from block 7, fork block Some(7)", 1)
	require.Equal(t, crypto.Keccak256Hash(append(genesis[:], lines...)), compose.ChainSpecDigest(genesis, netsplit))
}

// TestChainSpecDigestCoversEveryScheduledFork: two schedules that differ in
// a future fork alone differ in their digests.
func TestChainSpecDigestCoversEveryScheduledFork(t *testing.T) {
	genesis := common.Hash{0x9}
	ours := compose.ChainSpecDigest(genesis, withOsakaAt(2_000_000_000))
	require.Equal(t, ours, compose.ChainSpecDigest(genesis, withOsakaAt(2_000_000_000)))
	require.NotEqual(t, ours, compose.ChainSpecDigest(genesis, withOsakaAt(2_000_000_001)))
}

// TestConfigMismatchesByField: a composer whose config differs in one field
// alone mismatches on that field alone, by its name, once its subscription
// is read; one without a fee collector mismatches a sequencer whose fee
// collector is the zero address.
func TestConfigMismatchesByField(t *testing.T) {
	ours := compose.Config{
		RollupID: 1, L2ChainID: 2, GenesisHash: common.Hash{3}, Registry: common.Address{4}, EEZL2: common.Address{5},
		L1BlockTimeMs: 6, L2BlockTimeMs: 7, ChainSpecDigest: common.Hash{8}, BlockRulesVersion: 9, FeeCollector: &common.Address{},
	}
	read := func(theirs compose.Config) compose.Config {
		c, err := compose.ConfigOf(theirs.Request(bytes.Repeat([]byte{1}, 32)))
		require.NoError(t, err)
		return c
	}
	fields := func(theirs compose.Config) []string {
		var out []string
		for _, m := range ours.Mismatches(read(theirs)) {
			out = append(out, m.Field)
		}
		return out
	}
	require.Empty(t, fields(ours))
	for _, row := range []struct {
		field  string
		change func(*compose.Config)
	}{
		{"rollup_id", func(c *compose.Config) { c.RollupID += 10 }},
		{"l2_chain_id", func(c *compose.Config) { c.L2ChainID += 10 }},
		{"genesis_hash", func(c *compose.Config) { c.GenesisHash = common.Hash{} }},
		{"registry", func(c *compose.Config) { c.Registry = common.Address{} }},
		{"eezl2", func(c *compose.Config) { c.EEZL2 = common.Address{} }},
		{"l1_block_time_ms", func(c *compose.Config) { c.L1BlockTimeMs += 10 }},
		{"l2_block_time_ms", func(c *compose.Config) { c.L2BlockTimeMs += 10 }},
		{"chain_spec_digest", func(c *compose.Config) { c.ChainSpecDigest = common.Hash{} }},
		{"block_rules_version", func(c *compose.Config) { c.BlockRulesVersion += 10 }},
		{"fee_collector", func(c *compose.Config) { c.FeeCollector = &common.Address{10} }},
		{"fee_collector", func(c *compose.Config) { c.FeeCollector = nil }},
	} {
		theirs := ours
		row.change(&theirs)
		require.Equal(t, []string{row.field}, fields(theirs), row.field)
	}
	without := ours
	without.FeeCollector = nil
	require.Equal(t, "config mismatch: fee_collector: composer has none, sequencer has "+common.Address{}.String(),
		compose.Describe(ours.Mismatches(read(without))))
}

// TestConfigOfRefuses: a subscription in another version is refused
// FAILED_PRECONDITION for its version, though it leaves out a field this
// version requires; one missing a field or with a field of the wrong length
// is refused INVALID_ARGUMENT naming it.
func TestConfigOfRefuses(t *testing.T) {
	other := uint32(compose.Version + 1)
	_, err := compose.ConfigOf(&composepb.SubscribeRequest{Version: &other})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, "version: composer has 2, sequencer has 1")

	ours := compose.Config{RollupID: 1, L2ChainID: 2, GenesisHash: common.Hash{3}, Registry: common.Address{4}, EEZL2: common.Address{5}, L1BlockTimeMs: 6, L2BlockTimeMs: 7, ChainSpecDigest: common.Hash{8}, BlockRulesVersion: 1}
	for want, edit := range map[string]func(*composepb.SubscribeRequest){
		"version is missing":             func(r *composepb.SubscribeRequest) { r.Version = nil },
		"rollup_id is missing":           func(r *composepb.SubscribeRequest) { r.RollupId = nil },
		"registry is missing":            func(r *composepb.SubscribeRequest) { r.Registry = nil },
		"genesis_hash has 31 bytes":      func(r *composepb.SubscribeRequest) { r.GenesisHash = r.GenesisHash[:31] },
		"fee_collector has 32 bytes":     func(r *composepb.SubscribeRequest) { r.FeeCollector = make([]byte, 32) },
		"block_rules_version is missing": func(r *composepb.SubscribeRequest) { r.BlockRulesVersion = nil },
		"chain_spec_digest has 20 bytes": func(r *composepb.SubscribeRequest) { r.ChainSpecDigest = make([]byte, 20) },
		"l2_block_time_ms is missing":    func(r *composepb.SubscribeRequest) { r.L2BlockTimeMs = nil },
	} {
		r := ours.Request(nil)
		edit(r)
		_, err := compose.ConfigOf(r)
		require.Equal(t, codes.InvalidArgument, status.Code(err), want)
		require.ErrorContains(t, err, want)
	}
}
