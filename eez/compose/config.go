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

package compose

import (
	"fmt"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/execution/chain"
)

// Version is the compose.v1 protocol version.
const Version = 1

// BlockRulesVersion is the version of the rules that decide whether an L2
// block is valid, the header rule and the block builders following it: a
// composer and a sequencer on different versions refuse to pair.
const BlockRulesVersion = 1

// Config is the config a composer and its sequencer must agree on.
type Config struct {
	RollupID, L2ChainID uint64
	// GenesisHash is the L2 genesis block hash.
	GenesisHash common.Hash
	// Registry is the EEZ registry on L1, EEZL2 the predeploy on L2.
	Registry, EEZL2              common.Address
	L1BlockTimeMs, L2BlockTimeMs uint64
	ChainSpecDigest              common.Hash
	BlockRulesVersion            uint32
	// FeeCollector is the feeCollector of the L2 genesis config, which
	// neither the genesis hash nor the digest covers; nil burns the base
	// fees.
	FeeCollector *common.Address
}

// ChainSpecDigest is the digest of the L2 chain whose genesis block is
// genesis under config: the genesis hash and every fork the genesis config
// schedules with its activation, one "name: activation" line each, sorted.
// The forks and their activations are those a chain spec built from the
// genesis config holds, as the reference node reads them.
func ChainSpecDigest(genesis common.Hash, config *chain.Config) common.Hash {
	var forks []string
	block := func(name string, n *uint64) {
		if n != nil {
			forks = append(forks, fmt.Sprintf("%s: block %d\n", name, *n))
		}
	}
	timestamp := func(name string, t *uint64) {
		if t != nil {
			forks = append(forks, fmt.Sprintf("%s: timestamp %d\n", name, *t))
		}
	}
	block("Frontier", new(uint64))
	block("Homestead", config.HomesteadBlock)
	block("Dao", config.DAOForkBlock)
	block("Tangerine", config.TangerineWhistleBlock)
	block("SpuriousDragon", config.SpuriousDragonBlock)
	block("Byzantium", config.ByzantiumBlock)
	block("Constantinople", config.ConstantinopleBlock)
	block("Petersburg", config.PetersburgBlock)
	block("Istanbul", config.IstanbulBlock)
	block("MuirGlacier", config.MuirGlacierBlock)
	block("Berlin", config.BerlinBlock)
	block("London", config.LondonBlock)
	block("ArrowGlacier", config.ArrowGlacierBlock)
	block("GrayGlacier", config.GrayGlacierBlock)
	if ttd := config.TerminalTotalDifficulty; ttd != nil {
		// A genesis config without a merge netsplit block activates Paris at
		// block 0: only mainnet and Sepolia take their merge blocks.
		activation, fork := uint64(0), "None"
		if n := config.MergeNetsplitBlock; n != nil {
			activation, fork = *n, fmt.Sprintf("Some(%d)", *n)
		}
		forks = append(forks, fmt.Sprintf("Paris: total difficulty %s from block %d, fork block %s\n", ttd.Dec(), activation, fork))
	}
	timestamp("Shanghai", config.ShanghaiTime)
	timestamp("Cancun", config.CancunTime)
	timestamp("Prague", config.PragueTime)
	timestamp("Osaka", config.OsakaTime)
	timestamp("Bpo1", config.Bpo1Time)
	timestamp("Bpo2", config.Bpo2Time)
	timestamp("Bpo3", config.Bpo3Time)
	timestamp("Bpo4", config.Bpo4Time)
	timestamp("Bpo5", config.Bpo5Time)
	timestamp("Amsterdam", config.AmsterdamTime)
	timestamp("Bogota", config.BogotaTime)
	slices.Sort(forks)
	return crypto.Keccak256Hash(append(genesis[:], strings.Join(forks, "")...))
}

// Request is the subscription a composer process holding secret sends with
// c, unnamed.
func (c Config) Request(secret []byte) *composepb.SubscribeRequest {
	version, rules := uint32(Version), c.BlockRulesVersion
	r := &composepb.SubscribeRequest{
		Version: &version, RollupId: &c.RollupID, L2ChainId: &c.L2ChainID,
		GenesisHash: c.GenesisHash[:], Registry: c.Registry[:], Eezl2: c.EEZL2[:],
		L1BlockTimeMs: &c.L1BlockTimeMs, L2BlockTimeMs: &c.L2BlockTimeMs,
		ChainSpecDigest: c.ChainSpecDigest[:], BlockRulesVersion: &rules, Secret: secret,
	}
	if c.FeeCollector != nil {
		r.FeeCollector = c.FeeCollector[:]
	}
	return r
}

// ConfigOf returns the config r carries. Its version is compared first: a
// composer on another version need not send this version's fields, and is
// refused FAILED_PRECONDITION for its version, not as malformed.
func ConfigOf(r *composepb.SubscribeRequest) (Config, error) {
	if r.Version == nil {
		return Config{}, status.Error(codes.InvalidArgument, "version is missing")
	}
	if m := mismatch("version", r.GetVersion(), uint32(Version)); m != nil {
		return Config{}, status.Error(codes.FailedPrecondition, Describe([]Mismatch{*m}))
	}
	var missing []string
	required := func(field string, present bool) {
		if !present {
			missing = append(missing, field)
		}
	}
	required("rollup_id", r.RollupId != nil)
	required("l2_chain_id", r.L2ChainId != nil)
	required("l1_block_time_ms", r.L1BlockTimeMs != nil)
	required("l2_block_time_ms", r.L2BlockTimeMs != nil)
	required("block_rules_version", r.BlockRulesVersion != nil)
	if len(missing) > 0 {
		return Config{}, status.Errorf(codes.InvalidArgument, "%s is missing", missing[0])
	}
	c := Config{
		RollupID: r.GetRollupId(), L2ChainID: r.GetL2ChainId(),
		L1BlockTimeMs: r.GetL1BlockTimeMs(), L2BlockTimeMs: r.GetL2BlockTimeMs(), BlockRulesVersion: r.GetBlockRulesVersion(),
	}
	for _, f := range []struct {
		name string
		in   []byte
		out  []byte
	}{
		{"genesis_hash", r.GetGenesisHash(), c.GenesisHash[:]},
		{"registry", r.GetRegistry(), c.Registry[:]},
		{"eezl2", r.GetEezl2(), c.EEZL2[:]},
		{"chain_spec_digest", r.GetChainSpecDigest(), c.ChainSpecDigest[:]},
	} {
		if err := fixed(f.name, f.in, f.out); err != nil {
			return Config{}, err
		}
	}
	if fc := r.GetFeeCollector(); len(fc) > 0 {
		c.FeeCollector = new(common.Address)
		if err := fixed("fee_collector", fc, c.FeeCollector[:]); err != nil {
			return Config{}, err
		}
	}
	return c, nil
}

// fixed copies in, the required field name of exactly len(out) bytes, into
// out.
func fixed(name string, in, out []byte) error {
	switch len(in) {
	case 0:
		return status.Errorf(codes.InvalidArgument, "%s is missing", name)
	case len(out):
		copy(out, in)
		return nil
	}
	return status.Errorf(codes.InvalidArgument, "%s has %d bytes, expected %d", name, len(in), len(out))
}

// Mismatch is a field on which a composer and its sequencer disagree.
type Mismatch struct {
	Field, Composer, Sequencer string
}

func (m Mismatch) String() string {
	return fmt.Sprintf("%s: composer has %s, sequencer has %s", m.Field, m.Composer, m.Sequencer)
}

func mismatch[T any](field string, composer, sequencer T) *Mismatch {
	c, s := fmt.Sprint(composer), fmt.Sprint(sequencer)
	if c == s {
		return nil
	}
	return &Mismatch{Field: field, Composer: c, Sequencer: s}
}

// Mismatches returns every field where composer differs from c, the
// sequencer's config.
func (c Config) Mismatches(composer Config) []Mismatch {
	orNone := func(a *common.Address) string {
		if a == nil {
			return "none"
		}
		return a.String()
	}
	return mismatches(
		mismatch("rollup_id", composer.RollupID, c.RollupID),
		mismatch("l2_chain_id", composer.L2ChainID, c.L2ChainID),
		mismatch("genesis_hash", composer.GenesisHash, c.GenesisHash),
		mismatch("registry", composer.Registry, c.Registry),
		mismatch("eezl2", composer.EEZL2, c.EEZL2),
		mismatch("l1_block_time_ms", composer.L1BlockTimeMs, c.L1BlockTimeMs),
		mismatch("l2_block_time_ms", composer.L2BlockTimeMs, c.L2BlockTimeMs),
		mismatch("chain_spec_digest", composer.ChainSpecDigest, c.ChainSpecDigest),
		mismatch("block_rules_version", composer.BlockRulesVersion, c.BlockRulesVersion),
		mismatch("fee_collector", orNone(composer.FeeCollector), orNone(c.FeeCollector)),
	)
}

// mismatches returns the fields of ms that differ.
func mismatches(ms ...*Mismatch) []Mismatch {
	var out []Mismatch
	for _, m := range ms {
		if m != nil {
			out = append(out, *m)
		}
	}
	return out
}

// Describe returns mismatches as one line, for a refusal's status message
// and the logs.
func Describe(mismatches []Mismatch) string {
	lines := make([]string, len(mismatches))
	for i, m := range mismatches {
		lines[i] = m.String()
	}
	return "config mismatch: " + strings.Join(lines, "; ")
}
