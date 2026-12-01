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

package merge

import (
	"bytes"
	"errors"
	"fmt"
	"sync"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/aura"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
)

// Constants for The Merge as specified by EIP-3675: Upgrade consensus to Proof-of-Stake
var (
	ProofOfStakeDifficulty = common.Num0        // PoS block's difficulty is always 0
	ProofOfStakeNonce      = types.BlockNonce{} // PoS block's have all-zero nonces
)

var (
	// errInvalidDifficulty is returned if the difficulty is non-zero.
	errInvalidDifficulty = errors.New("invalid difficulty")

	// errInvalidNonce is returned if the nonce is non-zero.
	errInvalidNonce = errors.New("invalid nonce")

	// errInvalidUncleHash is returned if a block contains a non-empty uncle list.
	errInvalidUncleHash = errors.New("non empty uncle hash")

	errOlderBlockTime = errors.New("timestamp older than parent")
)

// Merge rules engine for the Execution Layer.
// Merge is a rules engine that combines the eth1 consensus and proof-of-stake
// algorithm. The transition rule is described in the eth1/2 merge spec:
// https://eips.ethereum.org/EIPS/eip-3675
//
// Note: After the Merge the work is mostly done on the Consensus Layer, so nothing much is to be added on this side.
type Merge struct {
	eth1Engine rules.Engine // Original rules engine used in eth1, e.g. ethash

	// SkipConsensusLayer is for chains without a beacon chain: no EIP-4788
	// beacon-root update and no consensus-layer requests, whose system calls
	// change state even when they yield none. EIP-2935 stays.
	SkipConsensusLayer bool

	// Reusable buffer for collecting logs in Finalize - protected by logsBufMu
	logsBufMu sync.Mutex
	logsBuf   types.Logs
}

// New creates a new instance of the Merge Engine with the given embedded eth1 engine.
func New(eth1Engine rules.Engine) *Merge {
	if _, ok := eth1Engine.(*Merge); ok {
		panic("nested rules engine")
	}
	return &Merge{eth1Engine: eth1Engine}
}

// InnerEngine returns the embedded eth1 rules engine.
func (s *Merge) InnerEngine() rules.Engine {
	return s.eth1Engine
}

// Type returns the type of the underlying rules engine.
func (s *Merge) Type() chain.RulesName {
	return s.eth1Engine.Type()
}

// Author implements rules.Engine, returning the header's coinbase as the
// proof-of-stake verified author of the block.
// This is thread-safe (only access the header.Coinbase or the underlying engine's thread-safe method)
func (s *Merge) Author(header *types.Header) (accounts.Address, error) {
	if !misc.IsPoSHeader(header) {
		return s.eth1Engine.Author(header)
	}
	return accounts.InternAddress(header.Coinbase), nil
}

func (s *Merge) VerifyHeader(chain rules.ChainHeaderReader, header *types.Header, seal bool) error {
	reached, err := IsTTDReached(chain, header.ParentHash, header.Number.Uint64()-1)
	if err != nil {
		return err
	}
	if !reached {
		// Not verifying seals if the TTD is passed
		return s.eth1Engine.VerifyHeader(chain, header, !chain.Config().TerminalTotalDifficultyPassed)
	}
	// Short circuit if the parent is not known
	parent := chain.GetHeader(header.ParentHash, header.Number.Uint64()-1)
	if parent == nil {
		return rules.ErrUnknownAncestor
	}

	return VerifyHeaderWithParent(chain.Config(), header, parent)
}

// VerifyUncles implements rules.Engine, always returning an error for any
// uncles as this consensus mechanism doesn't permit uncles.
func (s *Merge) VerifyUncles(chain rules.ChainReader, header *types.Header, uncles []*types.Header) error {
	if !misc.IsPoSHeader(header) {
		return s.eth1Engine.VerifyUncles(chain, header, uncles)
	}
	if len(uncles) > 0 {
		return errors.New("uncles not allowed")
	}
	return nil
}

// Prepare makes sure difficulty and nonce are correct
func (s *Merge) Prepare(chain rules.ChainHeaderReader, header *types.Header) error {
	reached, err := IsTTDReached(chain, header.ParentHash, header.Number.Uint64()-1)
	if err != nil {
		return err
	}
	if !reached {
		return s.eth1Engine.Prepare(chain, header)
	}
	header.Difficulty = *ProofOfStakeDifficulty
	header.Nonce = ProofOfStakeNonce
	return nil
}

func (s *Merge) CalculateRewards(config *chain.Config, header *types.Header, uncles []*types.Header, syscall rules.SystemCall,
) ([]rules.Reward, error) {
	_, isAura := s.eth1Engine.(*aura.AuRa)
	if !misc.IsPoSHeader(header) || isAura {
		return s.eth1Engine.CalculateRewards(config, header, uncles, syscall)
	}
	return []rules.Reward{}, nil
}

func (s *Merge) Finalize(config *chain.Config, header *types.Header, state *state.IntraBlockState,
	uncles []*types.Header, receipts types.Receipts, withdrawals []*types.Withdrawal,
	chain rules.ChainReader, syscall rules.SystemCall, skipReceiptsEval bool, logger log.Logger,
) (types.FlatRequests, error) {
	if !misc.IsPoSHeader(header) {
		return s.eth1Engine.Finalize(config, header, state, uncles, receipts, withdrawals, chain, syscall, skipReceiptsEval, logger)
	}

	rewards, err := s.CalculateRewards(config, header, uncles, syscall)
	if err != nil {
		return nil, err
	}
	for _, r := range rewards {
		var err error
		switch r.Kind {
		case rules.RewardAuthor:
			err = state.AddBalance(r.Beneficiary, r.Amount, tracing.BalanceIncreaseRewardMineBlock)
		case rules.RewardUncle:
			err = state.AddBalance(r.Beneficiary, r.Amount, tracing.BalanceIncreaseRewardMineUncle)
		default:
			err = state.AddBalance(r.Beneficiary, r.Amount, tracing.BalanceChangeUnspecified)
		}
		if err != nil {
			return nil, fmt.Errorf("applying reward kind %d to %x: %w", r.Kind, r.Beneficiary, err)
		}
	}

	if withdrawals != nil {
		if auraEngine, ok := s.eth1Engine.(*aura.AuRa); ok {
			if err := auraEngine.ExecuteSystemWithdrawals(withdrawals, syscall); err != nil {
				return nil, err
			}
		} else {
			for _, w := range withdrawals {
				amountInWei := new(uint256.Int).Mul(uint256.NewInt(uint64(w.Amount)), uint256.NewInt(common.GWei))
				if err := state.AddBalance(accounts.InternAddress(w.Address), *amountInWei, tracing.BalanceIncreaseWithdrawal); err != nil {
					return nil, fmt.Errorf("crediting withdrawal %d to %x: %w", w.Index, w.Address, err)
				}
			}
		}
	}

	var rs types.FlatRequests
	if config.IsPrague(header.Time) && !skipReceiptsEval {
		reqCap := 3
		if config.IsAmsterdam(header.Time) {
			reqCap = 5
		}
		rs = make(types.FlatRequests, 0, reqCap) // deposit, withdrawal, consolidation, plus builder_deposit, builder_exit if Amsterdam is active

		// Try to reuse buffer, fall back to allocation if concurrent access
		var allLogs types.Logs
		reuseBuffer := s.logsBufMu.TryLock()
		if reuseBuffer {
			allLogs = s.logsBuf[:0]
		} else {
			allLogs = make(types.Logs, 0, len(receipts)*4)
		}

		for i, rec := range receipts {
			if rec == nil {
				if reuseBuffer {
					s.logsBuf = allLogs
					s.logsBufMu.Unlock()
				}
				return nil, fmt.Errorf("nil receipt: block %d, txId %d, receipts %s", header.Number, i, receipts)
			}
			allLogs = append(allLogs, rec.Logs...)
		}
		var depositReqs *types.FlatRequest
		if !s.SkipConsensusLayer {
			depositReqs, err = misc.ParseDepositLogs(allLogs, config.DepositContract)
		}
		if reuseBuffer {
			s.logsBuf = allLogs // save back (might have grown)
			s.logsBufMu.Unlock()
		}
		if err != nil {
			return nil, fmt.Errorf("error: could not parse requests logs: %w", err)
		}
		if depositReqs != nil {
			rs = append(rs, *depositReqs)
		}
		withdrawalReq, err := s.dequeueRequests(misc.DequeueWithdrawalRequests7002, syscall, state, config.GetWithdrawalRequestContract())
		if err != nil {
			return nil, err
		}
		if withdrawalReq != nil {
			rs = append(rs, *withdrawalReq)
		}
		consolidations, err := s.dequeueRequests(misc.DequeueConsolidationRequests7251, syscall, state, config.GetConsolidationRequestContract())
		if err != nil {
			return nil, err
		}
		if consolidations != nil {
			rs = append(rs, *consolidations)
		}

		if config.IsAmsterdam(header.Time) {
			// EIP-8282
			builderDepositReq, err := s.dequeueRequests(misc.DequeueBuilderDepositRequests, syscall, state, config.GetBuilderDepositContract())
			if err != nil {
				return nil, err
			}
			if builderDepositReq != nil {
				rs = append(rs, *builderDepositReq)
			}

			// EIP-8282
			builderExitReq, err := s.dequeueRequests(misc.DequeueBuilderExitRequests, syscall, state, config.GetBuilderExitContract())
			if err != nil {
				return nil, err
			}
			if builderExitReq != nil {
				rs = append(rs, *builderExitReq)
			}
		}
		if header.RequestsHash != nil {
			rh := rs.Hash()
			if *header.RequestsHash != *rh {
				return nil, fmt.Errorf("error: invalid requests root hash in header, expected: %v, got:%v", header.RequestsHash, rh)
			}
		}
	}

	return rs, nil
}

type requestDequeuer func(rules.SystemCall, *state.IntraBlockState, accounts.Address) (*types.FlatRequest, error)

func (s *Merge) dequeueRequests(dequeue requestDequeuer, syscall rules.SystemCall, ibs *state.IntraBlockState, contract accounts.Address) (*types.FlatRequest, error) {
	if s.SkipConsensusLayer {
		return nil, nil
	}
	return dequeue(syscall, ibs, contract)
}

func (s *Merge) FinalizeAndAssemble(config *chain.Config, header *types.Header, state *state.IntraBlockState,
	txs types.Transactions, uncles []*types.Header, receipts types.Receipts, withdrawals []*types.Withdrawal, chain rules.ChainReader, syscall rules.SystemCall, call rules.Call, logger log.Logger,
) (*types.Block, types.FlatRequests, error) {
	if !misc.IsPoSHeader(header) {
		return s.eth1Engine.FinalizeAndAssemble(config, header, state, txs, uncles, receipts, withdrawals, chain, syscall, call, logger)
	}
	header.RequestsHash = nil
	outRequests, err := s.Finalize(config, header, state, uncles, receipts, withdrawals, chain, syscall, false, logger)
	if err != nil {
		return nil, nil, err
	}
	if config.IsPrague(header.Time) {
		header.RequestsHash = outRequests.Hash()
	}
	return types.NewBlockForAsembling(header, txs, uncles, receipts, withdrawals, nil), outRequests, nil
}

func (s *Merge) SealHash(header *types.Header) (hash common.Hash) {
	return s.eth1Engine.SealHash(header)
}

func (s *Merge) CalcDifficulty(chain rules.ChainHeaderReader, time, parentTime uint64, parentDifficulty uint256.Int, parentNumber uint64, parentHash, parentUncleHash common.Hash, parentAuRaStep uint64) uint256.Int {
	reached, err := IsTTDReached(chain, parentHash, parentNumber)
	if err != nil {
		return *ProofOfStakeDifficulty
	}
	if !reached {
		return s.eth1Engine.CalcDifficulty(chain, time, parentTime, parentDifficulty, parentNumber, parentHash, parentUncleHash, parentAuRaStep)
	}
	return *ProofOfStakeDifficulty
}

func (s *Merge) TxDependencies(h *types.Header) [][]int {
	return nil
}

// VerifyHeaderWithParent checks whether a Proof-of-Stake header conforms to the consensus rules of the
// stock Ethereum rules engine with EIP-3675 modifications.
func VerifyHeaderWithParent(config *chain.Config, header, parent *types.Header) error {
	if uint64(len(header.Extra)) > params.MaximumExtraDataSize {
		return fmt.Errorf("extra-data longer than %d bytes (%d)", params.MaximumExtraDataSize, len(header.Extra))
	}

	if header.Time <= parent.Time {
		return errOlderBlockTime
	}

	if header.Difficulty.Cmp(ProofOfStakeDifficulty) != 0 {
		return errInvalidDifficulty
	}

	if !bytes.Equal(header.Nonce[:], ProofOfStakeNonce[:]) {
		return errInvalidNonce
	}

	// Verify that the gas limit is within cap
	if header.GasLimit > params.MaxBlockGasLimit {
		return fmt.Errorf("invalid gasLimit: have %v, max %v", header.GasLimit, params.MaxBlockGasLimit)
	}
	// Verify that the gasUsed is <= gasLimit
	if header.GasUsed > header.GasLimit {
		return fmt.Errorf("invalid gasUsed: have %d, gasLimit %d", header.GasUsed, header.GasLimit)
	}

	// Verify that the block number is parent's +1
	if diff, overflow := new(uint256.Int).SubOverflow(&header.Number, &parent.Number); overflow || diff.CmpUint64(1) != 0 {
		return rules.ErrInvalidNumber
	}

	if header.UncleHash != empty.UncleHash {
		return errInvalidUncleHash
	}

	if err := misc.VerifyEip1559Header(config, parent, header); err != nil {
		return err
	}
	if err := misc.VerifyParentGasLimit(config, parent, header); err != nil {
		return err
	}

	// Verify existence / non-existence of withdrawalsHash
	shanghai := config.IsShanghai(header.Time)
	if shanghai && header.WithdrawalsHash == nil {
		return errors.New("missing withdrawalsHash")
	}
	if !shanghai && header.WithdrawalsHash != nil {
		return rules.ErrUnexpectedWithdrawals
	}

	if !config.IsCancun(header.Time) {
		return misc.VerifyAbsenceOfCancunHeaderFields(header)
	}
	if err := misc.VerifyPresenceOfCancunHeaderFields(header); err != nil {
		return err
	}
	expectedExcessBlobGas := misc.CalcExcessBlobGas(config, parent, header.Time)
	if *header.ExcessBlobGas != expectedExcessBlobGas {
		return fmt.Errorf("invalid excessBlobGas: have %d, want %d", *header.ExcessBlobGas, expectedExcessBlobGas)
	}

	// Verify existence / non-existence of requestsHash
	prague := config.IsPrague(header.Time)
	if prague && header.RequestsHash == nil {
		return errors.New("missing requestsHash")
	}
	if !prague && header.RequestsHash != nil {
		return rules.ErrUnexpectedRequests
	}

	// Verify existence / non-existence of slotNumber & blockAccessListHash
	amsterdam := config.IsAmsterdam(header.Time)
	if amsterdam {
		if header.SlotNumber == nil {
			return rules.ErrMissingSlotNumber
		}
		if config.IsEIPEnabled(7928, header.Time) {
			if header.BlockAccessListHash == nil {
				return rules.ErrMissingBlockAccessListHash
			}
		}
	} else {
		if header.SlotNumber != nil {
			return rules.ErrUnexpectedSlotNumber
		}
		if header.BlockAccessListHash != nil {
			return rules.ErrUnexpectedBlockAccessListHash
		}
	}
	return nil
}

func (s *Merge) Seal(chain rules.ChainHeaderReader, blockWithReceipts *types.BlockWithReceipts, results chan<- *types.BlockWithReceipts, stop <-chan struct{}) error {
	block := blockWithReceipts.Block
	receipts := blockWithReceipts.Receipts
	requests := blockWithReceipts.Requests
	blockAccessList := blockWithReceipts.BlockAccessList
	if !misc.IsPoSHeader(block.HeaderNoCopy()) {
		return s.eth1Engine.Seal(chain, blockWithReceipts, results, stop)
	}

	header := block.Header()
	header.Nonce = ProofOfStakeNonce

	select {
	case results <- &types.BlockWithReceipts{Block: block.WithSeal(header), Receipts: receipts, Requests: requests, BlockAccessList: blockAccessList}:
	default:
		log.Warn("Sealing result is not read", "sealhash", block.Hash())
	}

	return nil
}

func (s *Merge) IsServiceTransaction(sender accounts.Address, syscall rules.SystemCall) bool {
	return s.eth1Engine.IsServiceTransaction(sender, syscall)
}

func (s *Merge) Initialize(config *chain.Config, chain rules.ChainHeaderReader, header *types.Header,
	state *state.IntraBlockState, syscall rules.SysCallCustom, logger log.Logger, tracer *tracing.Hooks,
) error {
	if !misc.IsPoSHeader(header) {
		return s.eth1Engine.Initialize(config, chain, header, state, syscall, logger, tracer)
	}

	if len(config.ZeroNonceStorageAccounts) > 0 && config.IsBogota(header.Time) && header.Number.Sign() != 0 {
		parent := chain.GetHeader(header.ParentHash, header.Number.Uint64()-1)
		if parent == nil {
			return rules.ErrUnknownAncestor
		}
		if !config.IsBogota(parent.Time) {
			for _, address := range config.ZeroNonceStorageAccounts {
				if err := state.SetNonce(accounts.InternAddress(address), 1, tracing.NonceChangeUnspecified); err != nil {
					return err
				}
			}
		}
	}

	// See https://hackmd.io/@filoozom/rycoQITlWl
	if config.BalancerTime != nil && header.Time >= *config.BalancerTime {
		parent := chain.GetHeader(header.ParentHash, header.Number.Uint64()-1)
		if parent == nil {
			return rules.ErrUnknownAncestor
		}
		if parent.Time < *config.BalancerTime { // first Balancer HF block
			for address, rewrittenCode := range config.BalancerRewriteBytecode {
				if err := state.SetCode(accounts.InternAddress(address), rewrittenCode, tracing.CodeChangeUnspecified); err != nil {
					return err
				}
			}
		}
	}

	// Only allocate VMContext when a tracer is attached; this avoids a
	// heap allocation on every block during normal (un-traced) import.
	var vmContext *tracing.VMContext
	if tracer != nil {
		random := header.MixDigest
		execCtx := evmtypes.BlockContext{BlockNumber: header.Number.Uint64(), Time: header.Time}
		// GasPrice is intentionally zero — system calls have no gas price.
		vmContext = &tracing.VMContext{
			Coinbase:        accounts.InternAddress(header.Coinbase),
			BlockNumber:     header.Number.Uint64(),
			Time:            header.Time,
			Random:          &random,
			ChainConfig:     config,
			IntraBlockState: state,
			Rules:           execCtx.Rules(config),
		}
	}
	if config.IsCancun(header.Time) && header.ParentBeaconBlockRoot != nil && !s.SkipConsensusLayer {
		misc.ApplyBeaconRootEip4788(header.ParentBeaconBlockRoot, func(addr accounts.Address, data []byte) ([]byte, error) {
			return syscall(addr, data, state, header, false /* constCall */)
		}, tracer, vmContext)
	}
	if config.IsPrague(header.Time) && header.Number.Sign() != 0 {
		tracer.EmitSystemCallStart(vmContext)
		if tracer != nil && tracer.OnSystemCallEnd != nil {
			defer tracer.OnSystemCallEnd()
		}
		if _, err := syscall(params.HistoryStorageAddress, header.ParentHash[:], state, header, false /* constCall */); err != nil {
			logger.Warn("Failed to call history storage contract", "err", err)
		}
	}
	return nil
}

func (s *Merge) APIs(chain rules.ChainHeaderReader) []rpc.API {
	return s.eth1Engine.APIs(chain)
}

func (s *Merge) GetTransferFunc() evmtypes.TransferFunc {
	return s.eth1Engine.GetTransferFunc()
}

func (s *Merge) GetPostApplyMessageFunc() evmtypes.PostApplyMessageFunc {
	return s.eth1Engine.GetPostApplyMessageFunc()
}

func (s *Merge) ValidateBlockPostExecution(chainConfig *chain.Config, header *types.Header,
	gasUsed, blobGasUsed uint64, checkReceipts, checkBloom bool,
	receipts types.Receipts, txns types.Transactions, logger log.Logger,
) error {
	return rules.DefaultBlockPostValidation(header, gasUsed, blobGasUsed, checkReceipts, checkBloom, receipts, txns, logger)
}

func (s *Merge) Close() error {
	return s.eth1Engine.Close()
}

// IsTTDReached checks if the TotalTerminalDifficulty has been surpassed on the `parentHash` block.
// It depends on the parentHash already being stored in the database.
// If the total difficulty is not stored in the database a ErrUnknownAncestorTD error is returned.
func IsTTDReached(chain rules.ChainHeaderReader, parentHash common.Hash, number uint64) (bool, error) {
	if chain.Config().TerminalTotalDifficulty == nil {
		return false, nil
	}
	td := chain.GetTd(parentHash, number)
	if td == nil {
		return false, rules.ErrUnknownAncestorTD
	}
	return td.Cmp(chain.Config().TerminalTotalDifficulty) >= 0, nil
}
