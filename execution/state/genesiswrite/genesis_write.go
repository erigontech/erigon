// Copyright 2014 The go-ethereum Authors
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

package genesiswrite

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/commitment"
	v2 "github.com/erigontech/erigon/execution/commitment/v2"
	"github.com/erigontech/erigon/execution/commitment/v3/pbt"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/ethconfig"
)

// GenesisMismatchError is raised when trying to overwrite an existing
// genesis block with an incompatible one.
type GenesisMismatchError struct {
	Stored, New common.Hash
}

func (e *GenesisMismatchError) Error() string {
	var advice string
	specs := chainspec.ChainSpecsByGenesisHash(e.Stored)
	if len(specs) == 1 {
		advice = fmt.Sprintf(" (try with flag --chain=%s)", specs[0].Name)
	} else if len(specs) > 1 {
		names := make([]string, len(specs))
		for i := range specs {
			names[i] = specs[i].Name
		}
		advice = fmt.Sprintf(" (try with flag --chain=<%s>)", strings.Join(names, "|"))
	}
	return fmt.Sprintf("database contains genesis (have %x, new %x)", e.Stored, e.New) + advice
}

// CommitGenesisBlock writes genesis or updates the stored chain configuration.
// If the DB already has genesis, a supplied genesis must have the same block hash.
// If genesis is nil, it uses the stored block, or mainnet genesis for an empty DB.
// Above block 0, conflicting configuration changes return *chain.ConfigCompatError
// and the rejected configuration. Other errors may return a nil configuration.
func CommitGenesisBlock(db kv.RwDB, genesis *types.Genesis, chainName string, dirs datadir.Dirs, logger log.Logger) (*chain.Config, *types.Block, error) {
	return CommitGenesisBlockWithOverride(db, genesis, chainName, nil, nil, nil, false, dirs, logger)
}

func CommitGenesisBlockWithOverride(db kv.RwDB, genesis *types.Genesis, chainName string, overrideOsakaTime, overrideAmsterdamTime, overrideBinaryTrieTime *uint64, keepStoredChainConfig bool, dirs datadir.Dirs, logger log.Logger) (*chain.Config, *types.Block, error) {
	tx, err := db.BeginRw(context.Background())
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	c, b, err := WriteGenesisBlock(tx, genesis, chainName, overrideOsakaTime, overrideAmsterdamTime, overrideBinaryTrieTime, keepStoredChainConfig, dirs, logger)
	if err != nil {
		return c, b, err
	}
	err = tx.Commit()
	if err != nil {
		return c, b, err
	}
	return c, b, nil
}

func configOrDefault(g *types.Genesis, chainName string, genesisHash common.Hash) *chain.Config {
	if g != nil {
		return g.Config
	}
	if chainName != "" {
		spec, err := chainspec.ChainSpecByName(chainName)
		if err == nil && spec.GenesisHash == genesisHash {
			return spec.Config
		}
	}
	return chain.AllProtocolChanges
}

func WriteGenesisBlock(tx kv.RwTx, genesis *types.Genesis, chainName string, overrideOsakaTime, overrideAmsterdamTime, overrideBinaryTrieTime *uint64, keepStoredChainConfig bool, dirs datadir.Dirs, logger log.Logger) (*chain.Config, *types.Block, error) {
	if err := rawdb.WriteGenesisIfNotExist(tx, genesis); err != nil {
		return nil, nil, err
	}

	if genesis != nil && genesis.Config == nil {
		return chain.AllProtocolChanges, nil, types.ErrGenesisNoConfig
	}
	if genesis != nil && genesis.Config != nil {
		if err := genesis.Config.Rules.Validate(); err != nil {
			return nil, nil, err
		}
	}
	// Just commit the new block if there is no stored genesis block.
	storedHash, storedErr := rawdb.ReadCanonicalHash(tx, 0)
	if storedErr != nil {
		return nil, nil, storedErr
	}

	applyOverrides := func(config *chain.Config) {
		if overrideOsakaTime != nil {
			config.OsakaTime = overrideOsakaTime
		}
		if overrideAmsterdamTime != nil {
			config.AmsterdamTime = overrideAmsterdamTime
		}
		if overrideBinaryTrieTime != nil {
			config.BinaryTrieTime = overrideBinaryTrieTime
		}
	}

	custom := genesis != nil
	if genesis == nil && (storedHash == common.Hash{}) {
		logger.Info("Writing main-net genesis block")
		genesis = chainspec.MainnetGenesisBlock()
	}
	if genesis != nil {
		// Copy the struct, not just the config it points at: a named chain hands over the
		// registered Genesis, and assigning the copied config back writes into it.
		g := *genesis
		g.Config = g.Config.Copy()
		genesis = &g
		genesisBinaryTrieTime := genesis.Config.BinaryTrieTime
		applyOverrides(genesis.Config)
		if overrideBinaryTrieTime != nil {
			if err := checkBinaryTrieOverrideTime(genesisBinaryTrieTime, *overrideBinaryTrieTime, genesis.Timestamp); err != nil {
				return genesis.Config, nil, err
			}
		}
	}

	if (storedHash == common.Hash{}) {
		if err := prepareGenesis(genesis, dirs, logger); err != nil {
			return genesis.Config, nil, err
		}
		block, err1 := write(tx, genesis)
		if err1 != nil {
			return genesis.Config, nil, err1
		}
		if custom {
			logger.Info("Writing custom genesis block", "hash", block.Hash().String())
		}
		return genesis.Config, block, nil
	}

	// Check whether the genesis block is already written.
	if genesis != nil {
		block, ts, err1 := GenesisToBlockWithSettings(genesis, dirs, logger)
		if err1 != nil {
			return genesis.Config, nil, err1
		}
		ts.Close()
		hash := block.Hash()
		if hash != storedHash {
			return genesis.Config, block, &GenesisMismatchError{Stored: storedHash, New: hash}
		}
	}
	var storedGenesis *types.Block
	number := rawdb.ReadHeaderNumber(tx, storedHash)
	if number != nil {
		var err error
		storedGenesis, _, err = rawdb.ReadBlockWithSenders(tx, storedHash, *number, false)
		if err != nil {
			return genesis.Config, nil, err
		}
	}
	// Get the existing chain configuration. configOrDefault can return a package-level
	// singleton -- chain.AllProtocolChanges, or a chainspec's own *chain.Config -- so the
	// overrides go onto a copy or they rewrite the schedule for every later reader.
	newCfg := configOrDefault(genesis, chainName, storedHash).Copy()
	configuredBinaryTrieTime := newCfg.BinaryTrieTime
	applyOverrides(newCfg)
	storedCfg, storedErr := rawdb.ReadChainConfig(tx, storedHash)
	if storedErr != nil {
		return newCfg, nil, storedErr
	}
	if storedCfg == nil {
		if err := newCfg.CheckConfigForkOrder(); err != nil {
			return newCfg, nil, err
		}
		if overrideBinaryTrieTime != nil {
			spec, err := rawdb.ReadGenesis(tx)
			if err != nil {
				return newCfg, nil, err
			}
			if spec != nil && spec.Config != nil {
				configuredBinaryTrieTime = spec.Config.BinaryTrieTime
			}
			if err := checkBinaryTrieOverride(newCfg, configuredBinaryTrieTime, storedGenesis, dirs); err != nil {
				return newCfg, nil, err
			}
		}
		logger.Warn("Found genesis block without chain config")
		err1 := rawdb.WriteChainConfig(tx, storedHash, newCfg)
		if err1 != nil {
			return newCfg, nil, err1
		}
		return newCfg, storedGenesis, nil
	}
	// Special case: don't change the existing config of a private chain if no new
	// config is supplied. This is useful, for example, to preserve DB config created by erigon init.
	// In that case, only apply the overrides.
	if genesis == nil && !keepStoredChainConfig {
		spec, err := chainspec.ChainSpecByName(chainName)
		if err != nil {
			// Unknown chain name — always keep stored config
			keepStoredChainConfig = true
		} else if spec.GenesisHash != (common.Hash{}) && spec.GenesisHash != storedHash {
			// Known chain name but genesis hash doesn't match (e.g. custom
			// genesis with chainId 1 in Hive tests) — keep stored config
			keepStoredChainConfig = true
		}
	}
	if keepStoredChainConfig {
		if genesis != nil && !sameUint256(newCfg.ChainID, storedCfg.ChainID) {
			return newCfg, storedGenesis, fmt.Errorf("genesis chain ID mismatch: database has %v, supplied genesis has %v", storedCfg.ChainID, newCfg.ChainID)
		}
		// storedCfg is the receiver of CheckCompatible below, so overriding it in
		// place would compare it against itself and find no conflict.
		newCfg = storedCfg.Copy()
		applyOverrides(newCfg)
	}
	// The ordering check runs here, not on configOrDefault's result: under
	// keepStoredChainConfig that one is discarded, so validating it rejects a schedule
	// the node never adopts and passes the one it does.
	if err := newCfg.CheckConfigForkOrder(); err != nil {
		return newCfg, nil, err
	}
	if overrideBinaryTrieTime != nil {
		if err := checkBinaryTrieOverride(newCfg, storedCfg.BinaryTrieTime, storedGenesis, dirs); err != nil {
			return newCfg, nil, err
		}
	}
	// Check config compatibility and write the config. Compatibility errors
	// are returned to the caller unless we're already at block zero.
	headHash := rawdb.ReadHeadHeaderHash(tx)
	if height := rawdb.ReadHeaderNumber(tx, headHash); height != nil && *height != 0 {
		// Changes to timestamp-based rules require the head's time, not its number.
		// An unreadable head header does not prevent startup when those rules are unchanged.
		var headTime uint64
		if !storedCfg.SameTimestampForks(newCfg) {
			var err error
			if headTime, err = headTimestamp(tx, headHash, *height, chainName, dirs, logger); err != nil {
				return newCfg, storedGenesis, err
			}
		}
		toleratedForks, compatibilityErr := checkCompatibleTolerating(storedCfg, newCfg, *height, headTime)
		if compatibilityErr != nil {
			return newCfg, storedGenesis, compatibilityErr
		}
		if len(toleratedForks) > 0 {
			logger.Warn("Replacing the stored chain config, tolerating PoW-era fork differences that select nothing on this chain",
				"genesisHash", storedHash, "toleratedForkChanges", strings.Join(toleratedForks, ", "), "storedConfig", storedCfg, "newConfig", newCfg)
		}
	}
	if err := rawdb.WriteChainConfig(tx, storedHash, newCfg); err != nil {
		return newCfg, nil, err
	}
	return newCfg, storedGenesis, nil
}

func sameUint256(a, b *uint256.Int) bool {
	return a == b || (a != nil && b != nil && a.Eq(b))
}

// checkCompatibleTolerating runs CheckCompatible after the PoW-era forks that are nil in one
// config and 0 in the other take their stored value, and lists those forks. With TTD 0 every
// block after genesis is PoS, so DAO, the glaciers and MergeNetsplit select nothing; with London
// at block 0 the difficulty calculation never selects Muir Glacier. The chain ID and the engine
// setup must match too, as CheckCompatible does not fully compare them.
func checkCompatibleTolerating(stored, next *chain.Config, height, headTime uint64) (tolerated []string, err *chain.ConfigCompatError) {
	normalized := next.Copy()
	tolerate := func(name string, storedFork, newFork *uint64) *uint64 {
		switch {
		case storedFork == nil && newFork != nil && *newFork == 0:
			tolerated = append(tolerated, name+" nil->0")
		case newFork == nil && storedFork != nil && *storedFork == 0:
			tolerated = append(tolerated, name+" 0->nil")
		default:
			return newFork
		}
		return storedFork
	}
	if sameUint256(stored.ChainID, next.ChainID) &&
		sameUint256(stored.TerminalTotalDifficulty, next.TerminalTotalDifficulty) &&
		stored.TerminalTotalDifficultyPassed == next.TerminalTotalDifficultyPassed &&
		stored.Aura == nil && next.Aura == nil && !stored.IsL2() && !next.IsL2() {
		posFromGenesis := stored.TerminalTotalDifficulty != nil && stored.TerminalTotalDifficulty.IsZero()
		if posFromGenesis {
			normalized.DAOForkBlock = tolerate("daoForkBlock", stored.DAOForkBlock, next.DAOForkBlock)
			normalized.ArrowGlacierBlock = tolerate("arrowGlacierBlock", stored.ArrowGlacierBlock, next.ArrowGlacierBlock)
			normalized.GrayGlacierBlock = tolerate("grayGlacierBlock", stored.GrayGlacierBlock, next.GrayGlacierBlock)
			normalized.MergeNetsplitBlock = tolerate("mergeNetsplitBlock", stored.MergeNetsplitBlock, next.MergeNetsplitBlock)
		}
		if posFromGenesis || stored.IsLondon(0) {
			normalized.MuirGlacierBlock = tolerate("muirGlacierBlock", stored.MuirGlacierBlock, next.MuirGlacierBlock)
		}
	}
	return tolerated, stored.CheckCompatible(normalized, height, headTime)
}

// headTimestamp reads the head header's time, falling back to the block files: kv.Headers
// holds no header for the snapshot-covered range while the kv.HeaderNumber marker and
// HeadHeaderKey do, so a snapshot-synced node has the number without the header. Neither
// source having it is an error rather than a time of 0, at which every fork scheduled
// after genesis reads as inactive and a rescheduled one would be written unchecked.
func headTimestamp(tx kv.Tx, hash common.Hash, number uint64, chainName string, dirs datadir.Dirs, logger log.Logger) (uint64, error) {
	if head := rawdb.ReadHeader(tx, hash, number); head != nil {
		return head.Time, nil
	}
	snaps := blocksnapshots.NewRoSnapshots(ethconfig.BlocksFreezing{ChainName: chainName}, dirs.Snap, logger)
	defer snaps.Close()
	if err := snaps.OpenSegments([]snaptype.Type{snaptype2.Headers}, false); err != nil {
		return 0, fmt.Errorf("opening the header files to date head %x at %d: %w", hash, number, err)
	}
	// Read through this RoSnapshots' own view: the tx above pins the node's own
	// snapshots, not the private ones just opened here.
	view := snaps.View()
	defer view.Close()
	head, err := freezeblocks.NewBlockReader(snaps).HeaderFromView(view, number)
	if err != nil {
		return 0, err
	}
	if head == nil {
		return 0, fmt.Errorf("head header %x at %d is in neither the database nor the block files, so the active timestamp forks are unknown; an unindexed header segment reads the same way, and `erigon snapshots index` rebuilds it", hash, number)
	}
	// The block files are indexed by height, not by hash, so a stale head marker would
	// otherwise be dated with whatever block sits at that number.
	if head.Hash() != hash {
		return 0, fmt.Errorf("the block files hold %x at %d, not the head marker's %x", head.Hash(), number, hash)
	}
	return head.Time, nil
}

func WriteGenesisState(g *types.Genesis) (*types.Block, error) {
	block, statedb, err := GenesisToBlock(g)
	if err != nil {
		return nil, err
	}
	defer statedb.Close()

	blockNum := block.Number()
	if !blockNum.IsZero() {
		return nil, errors.New("can't commit genesis block with number > 0")
	}

	return block, nil
}

func MustCommitGenesis(g *types.Genesis, db kv.RwDB) *types.Block {
	tx, err := db.BeginRw(context.Background())
	if err != nil {
		panic(err)
	}
	defer tx.Rollback()
	block, err := write(tx, g)
	if err != nil {
		panic(err)
	}
	err = tx.Commit()
	if err != nil {
		panic(err)
	}
	return block
}

// Write writes the block and state of a genesis specification to the database.
// The block is committed as the canonical head block.
func write(tx kv.RwTx, g *types.Genesis) (*types.Block, error) {
	block, err := WriteGenesisState(g)
	if err != nil {
		return block, err
	}
	err = WriteGenesisBesideState(block, tx, g)
	return block, err
}

// Write writes the block a genesis specification to the database.
// The block is committed as the canonical head block.
func WriteGenesisBesideState(block *types.Block, tx kv.RwTx, g *types.Genesis) error {
	config := g.Config
	if config == nil {
		config = chain.AllProtocolChanges
	}
	if err := config.CheckConfigForkOrder(); err != nil {
		return err
	}

	if err := rawdb.WriteBlock(tx, block); err != nil {
		return err
	}
	var genesisTd uint256.Int
	if g.Difficulty != nil {
		genesisTd = *g.Difficulty
	}
	if err := rawdb.WriteTd(tx, block.Hash(), block.NumberU64(), genesisTd); err != nil {
		return err
	}
	if err := rawdbv3.TxNums.Append(tx, 0, uint64(block.Transactions().Len()+1)); err != nil {
		return err
	}

	if err := rawdb.WriteCanonicalHash(tx, block.Hash(), block.NumberU64()); err != nil {
		return err
	}

	rawdb.WriteHeadBlockHash(tx, block.Hash())
	if err := rawdb.WriteHeadHeaderHash(tx, block.Hash()); err != nil {
		return err
	}
	return rawdb.WriteChainConfig(tx, block.Hash(), config)
}

func checkBinaryTrieSchedule(g *types.Genesis, settings *dbstate.ErigonDBSettings) error {
	if g.Config == nil || g.Config.BinaryTrieTime == nil {
		return nil
	}
	if g.Config.AmsterdamTime == nil || *g.Config.BinaryTrieTime < *g.Config.AmsterdamTime {
		return fmt.Errorf("binaryTrieTime %d needs amsterdamTime scheduled no later: EIP-8297 is defined from Amsterdam onwards",
			*g.Config.BinaryTrieTime)
	}
	if *g.Config.BinaryTrieTime > g.Timestamp && settings.TrieVariantName() != dbstate.TrieVariantHexBin {
		return fmt.Errorf("binaryTrieTime %d is after the genesis timestamp %d: a post-genesis binary trie needs a hex+bin datadir, initialized fresh with COMMITMENT_HEX_BIN=true",
			*g.Config.BinaryTrieTime, g.Timestamp)
	}
	return nil
}

func checkBinaryTrieOverride(cfg *chain.Config, previous *uint64, genesisBlock *types.Block, dirs datadir.Dirs) error {
	settings, err := dbstate.ReadErigonDBSettings(dirs)
	if errors.Is(err, fs.ErrNotExist) {
		settings, err = &dbstate.ErigonDBSettings{}, nil
	}
	if err != nil {
		return err
	}
	g := &types.Genesis{Config: cfg}
	if genesisBlock != nil {
		g.Timestamp = genesisBlock.Time()
	}
	if err := checkBinaryTrieOverrideTime(previous, *cfg.BinaryTrieTime, g.Timestamp); err != nil {
		return err
	}
	return checkBinaryTrieSchedule(g, settings)
}

func checkBinaryTrieOverrideTime(previous *uint64, binaryTrieTime, genesisTime uint64) error {
	if binaryTrieTime <= genesisTime {
		return fmt.Errorf("--override.binary-trie %d is not after the genesis timestamp %d: a binary trie from genesis is scheduled by the genesis file",
			binaryTrieTime, genesisTime)
	}
	if previous != nil && *previous <= genesisTime {
		return fmt.Errorf("--override.binary-trie %d cannot reschedule a binary trie that starts at genesis (binaryTrieTime %d, genesis timestamp %d)",
			binaryTrieTime, *previous, genesisTime)
	}
	return nil
}

func checkBinaryTrieCommitment(g *types.Genesis, settings *dbstate.ErigonDBSettings) error {
	if g.Config == nil || g.Config.BinaryTrieTime == nil || settings.TrieVariantName() != dbstate.TrieVariantHex {
		return nil
	}
	return errors.New("genesis schedules EIP-8297 (binaryTrieTime) but this merkle-patricia datadir does not carry a binary commitment domain")
}

func prepareGenesis(g *types.Genesis, dirs datadir.Dirs, logger log.Logger) error {
	if g.Config != nil && g.Config.BinaryTrieTime != nil && *g.Config.BinaryTrieTime > g.Timestamp && !statecfg.ExperimentalHexBinCommitment {
		if _, err := dbstate.ReadErigonDBSettings(dirs); errors.Is(err, fs.ErrNotExist) {
			if err := checkBinaryTrieSchedule(g, &dbstate.ErigonDBSettings{}); err != nil {
				return err
			}
		}
	}
	erigonDBSettings, err := dbstate.ResolveErigonDBSettingsForGenesis(dirs, logger, false,
		g.Config != nil && g.Config.BinaryTrieTime != nil)
	if err != nil {
		return err
	}
	// After the resolve, not before: a bin datadir adopts the variant from erigondb.toml
	// here, so an earlier read would refuse `erigon init` on a datadir that is already bin
	// whenever COMMITMENT_BIN is unset.
	if err := checkBinaryTrieSchedule(g, erigonDBSettings); err != nil {
		return err
	}
	return checkBinaryTrieCommitment(g, erigonDBSettings)
}

func GenesisToBlockWithSettings(g *types.Genesis, dirs datadir.Dirs, logger log.Logger) (*types.Block, *state.TransactionState, error) {
	if err := prepareGenesis(g, dirs, logger); err != nil {
		return nil, nil, err
	}
	return GenesisToBlock(g)
}

func genesisBinFeed(writes *state.WriteSet, vm *state.VersionMap) (*commitment.PBinFeed, error) {
	view := vm.View(1, state.NewNoopReader())
	index := make(map[accounts.Address]int)
	feed := new(commitment.PBinFeed)
	account := func(addr accounts.Address) *commitment.PBinFeedAccount {
		if i, ok := index[addr]; ok {
			return &feed.Accounts[i]
		}
		i := len(feed.Accounts)
		index[addr] = i
		update, _ := view.AccountUpdate(addr)
		feed.Accounts = append(feed.Accounts, view.BinFeedAccount(addr, &update))
		return &feed.Accounts[i]
	}
	for addr := range writes.AccountChanges() {
		account(addr)
	}
	for addr, slots := range writes.StorageChanges() {
		a := account(addr)
		a.Slots = make([]commitment.PBinFeedSlot, 0, len(slots))
		for slot := range slots {
			key := slot.Value()
			value, _ := view.GetStorage(addr, slot)
			a.Slots = append(a.Slots, commitment.PBinFeedSlot{Key: key[:], Value: value.Bytes()})
		}
	}
	return feed, view.Err()
}

func ComputeGenesisCommitment(ctx context.Context, g *types.Genesis, tx kv.TemporalTx, sd *execctx.SharedDomains, head *types.Header) ([]byte, *state.TransactionState, error) {
	statedb, writes, err := GenesisState(g, head)
	if err != nil {
		return nil, nil, err
	}
	const blockNum, txNum = 0, 1
	if err := state.ApplyWrites(writes, sd, tx, blockNum, txNum, false); err != nil {
		return nil, nil, err
	}
	commitmentDomains := sd.CommitmentDomains()
	roots := make(map[kv.Domain][]byte, len(commitmentDomains))
	for _, domain := range commitmentDomains {
		c := sd.GetCommitmentCtxForDomain(domain)
		if c.Trie().Variant() == commitment.VariantBinPatriciaTrie {
			feed, err := genesisBinFeed(writes, statedb.VersionMap())
			if err != nil {
				return nil, nil, err
			}
			c.SetPBinFeed(feed)
		} else if c != sd.GetCommitmentContext() {
			if err := state.EmitTouchedAsOf(writes, statedb.VersionMap().View(txNum, state.NewNoopReader()), c.GetUpdates()); err != nil {
				return nil, nil, err
			}
		}
		root, err := c.ComputeCommitment(ctx, tx, true, blockNum, txNum, "genesis", nil)
		if err != nil {
			return nil, nil, err
		}
		roots[domain] = root
	}
	if len(commitmentDomains) == 1 {
		head.Root = common.BytesToHash(roots[commitmentDomains[0]])
		return roots[commitmentDomains[0]], statedb, nil
	}
	canonicalDomain, shadowDomain := kv.CommitmentDomain, kv.CommitmentBinDomain
	if g.Config != nil && g.Config.IsBinaryTrie(head.Time) {
		canonicalDomain, shadowDomain = shadowDomain, canonicalDomain
	}
	canonicalRoot := roots[canonicalDomain]
	head.Root = common.BytesToHash(canonicalRoot)
	dbPutter, ok := any(tx).(kv.Putter)
	if !ok {
		return nil, nil, errors.New("genesis shadow root requires a writable transaction")
	}
	if err := rawdb.WriteShadowStateRoot(dbPutter, head.Hash(), blockNum, roots[shadowDomain]); err != nil {
		return nil, nil, err
	}
	return canonicalRoot, statedb, nil
}

// GenesisToBlock creates the genesis block from a genesis specification, computing its
// state root from the genesis allocation alone — block 0 has no prior state, so the
// root follows from the version map with no database.
func GenesisToBlock(g *types.Genesis) (*types.Block, *state.TransactionState, error) {
	_ = g.Alloc //nil-check

	head, withdrawals := GenesisWithoutStateToBlock(g)

	statedb, writes, err := GenesisState(g, head)
	if err != nil {
		return nil, nil, err
	}

	var rh []byte
	if (g.Config != nil && g.Config.IsBinaryTrie(g.Timestamp)) || (statecfg.ExperimentalBinCommitment && !statecfg.ExperimentalHexBinCommitment) {
		feed, feedErr := genesisBinFeed(writes, statedb.VersionMap())
		if feedErr != nil {
			return nil, nil, feedErr
		}
		root, rootErr := pbt.NewTrie(commitment.NewMemoryContext()).ProcessFeed(feed)
		rh, err = root[:], rootErr
	} else {
		rh, err = genesisStateRoot(writes, statedb.VersionMap())
	}
	if err != nil {
		return nil, nil, err
	}
	head.Root = common.BytesToHash(rh)

	return types.NewBlock(head, nil, nil, nil, withdrawals, nil), statedb, nil
}

// genesisStateRoot computes block 0's state root from the version map via the block
// committer's read-as-of emit over an in-memory trie — the same mechanism every later
// block's root uses, with no database behind it.
func genesisStateRoot(writes *state.WriteSet, vm *state.VersionMap) ([]byte, error) {
	view := vm.View(1, state.NewNoopReader())
	updates := commitment.NewUpdates(commitment.ModeUpdate, "", commitment.KeyToHexNibbleHash)
	defer updates.Close()
	if err := state.EmitTouchedAsOf(writes, view, updates); err != nil {
		return nil, err
	}
	hph := v2.NewHexPatriciaHashed(20, commitment.NewMemoryContext(), commitment.DefaultTrieConfig())
	defer hph.Release()
	return hph.Process(context.Background(), updates, "genesis", nil, commitment.WarmupConfig{})
}

// GenesisState builds the state the genesis allocation commits to into a fresh versioned
// TransactionState, returning it with the finalized write set already published to the
// state's version map.
func GenesisState(g *types.Genesis, head *types.Header) (*state.TransactionState, *state.WriteSet, error) {
	statedb := state.New(state.NewNoopReader()).WithTxContext(0, -1)
	statedb.SetTrace(false)

	hasConstructorAllocation := false
	for _, account := range g.Alloc {
		if len(account.Constructor) > 0 {
			hasConstructorAllocation = true
			break
		}
	}
	// See https://github.com/NethermindEth/nethermind/blob/master/src/Nethermind/Nethermind.Consensus.AuRa/InitializationSteps/LoadGenesisBlockAuRa.cs
	if hasConstructorAllocation && g.Config.Aura != nil {
		err := statedb.CreateAccount(accounts.ZeroAddress, false)
		if err != nil {
			return nil, nil, err
		}
	}

	addrs := sortedAllocAddresses(g.Alloc)
	for _, addr := range addrs {
		account := g.Alloc[addr]

		balance := new(uint256.Int)
		if account.Balance != nil {
			var overflow bool
			if balance, overflow = uint256.FromBig(account.Balance); overflow {
				panic("overflow at genesis allocs")
			}
		}
		address := accounts.InternAddress(addr)
		err := statedb.AddBalance(address, *balance, tracing.BalanceIncreaseGenesisBalance)
		if err != nil {
			return nil, nil, err
		}
		err = statedb.SetCode(address, account.Code, tracing.CodeChangeGenesis)
		if err != nil {
			return nil, nil, err
		}
		err = statedb.SetNonce(address, account.Nonce, tracing.NonceChangeGenesis)
		if err != nil {
			return nil, nil, err
		}
		if len(account.Constructor) > 0 {
			// An earlier constructor may have created this address: deploy over empty storage.
			for key := range statedb.StorageWrites(address) {
				if err := statedb.SetState(address, key, uint256.Int{}); err != nil {
					return nil, nil, err
				}
			}
		}
		var slotVal uint256.Int
		for key, value := range account.Storage {
			slotVal.SetBytes(value[:])
			err = statedb.SetState(address, accounts.InternKey(key), slotVal)
			if err != nil {
				return nil, nil, err
			}
		}

		if len(account.Constructor) > 0 {
			if _, err := protocol.SysCreate(address, account.Constructor, g.Config, statedb, head, nil); err != nil {
				return nil, nil, err
			}
			// The constructor reads the alloc storage, but deploys over a fresh account:
			// only the slots it changed stay.
			for key, value := range account.Storage {
				slotVal.SetBytes(value[:])
				cur, err := statedb.GetState(address, accounts.InternKey(key))
				if err != nil {
					return nil, nil, err
				}
				if cur == slotVal {
					if err := statedb.SetState(address, accounts.InternKey(key), uint256.Int{}); err != nil {
						return nil, nil, err
					}
				}
			}
		}

		if len(account.Code) > 0 || len(account.Storage) > 0 || len(account.Constructor) > 0 {
			err = statedb.SetIncarnation(address, state.FirstContractIncarnation)
			if err != nil {
				return nil, nil, err
			}
		}
	}
	statedb.BurnSelfDestructs()
	writes, err := statedb.FinalizedWrites(&chain.Rules{})
	if err != nil {
		return nil, nil, err
	}
	statedb.FlushWritesToVersionMap(writes)
	return statedb, writes, nil
}

// GenesisWithoutStateToBlock creates the genesis block, assuming an empty state.
func GenesisWithoutStateToBlock(g *types.Genesis) (head *types.Header, withdrawals []*types.Withdrawal) {
	head = &types.Header{
		Number:        *uint256.NewInt(g.Number),
		Nonce:         types.EncodeNonce(g.Nonce),
		Time:          g.Timestamp,
		ParentHash:    g.ParentHash,
		Extra:         g.ExtraData,
		GasLimit:      g.GasLimit,
		GasUsed:       g.GasUsed,
		MixDigest:     g.Mixhash,
		Coinbase:      g.Coinbase,
		BaseFee:       g.BaseFee,
		BlobGasUsed:   g.BlobGasUsed,
		ExcessBlobGas: g.ExcessBlobGas,
		RequestsHash:  g.RequestsHash,
		Root:          empty.RootHash,
	}
	if g.AuRaSeal != nil && len(g.AuRaSeal.AuthorityRound.Signature) > 0 {
		head.AuRaSeal = g.AuRaSeal.AuthorityRound.Signature
		head.AuRaStep = uint64(g.AuRaSeal.AuthorityRound.Step)
	}
	if g.GasLimit == 0 {
		head.GasLimit = params.GenesisGasLimit
	}
	if g.Difficulty == nil {
		head.Difficulty = *params.GenesisDifficulty
	} else {
		head.Difficulty = *g.Difficulty
	}
	if g.Config != nil && g.Config.IsLondon(0) {
		if g.BaseFee != nil {
			head.BaseFee = g.BaseFee
		} else {
			head.BaseFee = uint256.NewInt(params.InitialBaseFee)
		}
	}

	withdrawals = nil
	if g.Config != nil && g.Config.IsShanghai(g.Timestamp) {
		withdrawals = []*types.Withdrawal{}
	}

	if g.Config != nil && g.Config.IsCancun(g.Timestamp) {
		if g.BlobGasUsed != nil {
			head.BlobGasUsed = g.BlobGasUsed
		} else {
			head.BlobGasUsed = new(uint64)
		}
		if g.ExcessBlobGas != nil {
			head.ExcessBlobGas = g.ExcessBlobGas
		} else {
			head.ExcessBlobGas = new(uint64)
		}
		if g.ParentBeaconBlockRoot != nil {
			head.ParentBeaconBlockRoot = g.ParentBeaconBlockRoot
		} else {
			head.ParentBeaconBlockRoot = &common.Hash{}
		}
	}

	if g.Config != nil && g.Config.IsPrague(g.Timestamp) {
		if g.RequestsHash != nil {
			head.RequestsHash = g.RequestsHash
		} else {
			head.RequestsHash = &empty.RequestsHash
		}
	}

	if g.Config != nil && g.Config.IsAmsterdam(g.Timestamp) {
		if g.Config.IsEIPEnabled(7928, g.Timestamp) {
			if g.BlockAccessListHash != nil {
				head.BlockAccessListHash = g.BlockAccessListHash
			} else {
				head.BlockAccessListHash = &empty.BlockAccessListHash
			}
		}
		if g.SlotNumber != nil {
			head.SlotNumber = g.SlotNumber
		} else {
			head.SlotNumber = new(uint64)
		}
	}

	return
}

func sortedAllocAddresses(m types.GenesisAlloc) []common.Address {
	addrs := make([]common.Address, 0, len(m))
	for addr := range m {
		addrs = append(addrs, addr)
	}

	slices.SortFunc(addrs, func(a, b common.Address) int {
		return bytes.Compare(a[:], b[:])
	})
	return addrs
}
