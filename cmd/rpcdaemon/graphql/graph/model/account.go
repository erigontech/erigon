package model

import (
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/rpc"
)

// Account represents an Ethereum account in the GraphQL schema.
// BlockNum and BlockHash are internal fields not part of the GraphQL schema; they
// carry the block at which the state of the account is read.
type Account struct {
	Address          string `json:"address"`
	Balance          string `json:"balance"`
	TransactionCount uint64 `json:"transactionCount"`
	Code             string `json:"code"`
	Storage          string `json:"storage"`
	BlockNum         uint64 `json:"-"`
	BlockHash        string `json:"-"`
}

// NewAccountAtBlock returns an Account pre-populated with the given block.
// Use this when constructing address-only Account stubs within a block resolver so
// that downstream storage(slot) calls query the right block.
func NewAccountAtBlock(blockNum uint64, blockHash string) *Account {
	return &Account{BlockNum: blockNum, BlockHash: blockHash}
}

func (a *Account) StateBlock() rpc.BlockNumberOrHash {
	return stateBlock(a.BlockNum, a.BlockHash)
}

func (b *Block) StateBlock() rpc.BlockNumberOrHash {
	return stateBlock(b.Number, b.Hash)
}

// stateBlock prefers the hash: the number alone selects the canonical block, which can be another one.
func stateBlock(number uint64, hash string) rpc.BlockNumberOrHash {
	if hash != "" {
		return rpc.BlockNumberOrHashWithHash(common.HexToHash(hash), true)
	}
	return rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(number))
}
