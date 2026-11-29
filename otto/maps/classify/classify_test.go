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

package classify

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

var (
	opInbox       = Address(common.HexToAddress("0xff00000000000000000000000000000000000010"))
	router        = Address(common.HexToAddress("0x7a250d5630b4cf539739df2c5dacb4c659f2488d"))
	token         = Address(common.HexToAddress("0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"))
	alice         = Address(common.HexToAddress("0x00000000000000000000000000000000000a11ce"))
	swapTopic     = Hash(common.HexToHash("0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822"))
	transferTopic = Hash(common.HexToHash("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"))
	approvalTopic = Hash(common.HexToHash("0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925"))
)

const (
	legacyTxType  = 0
	dynamicTxType = 2
)

func to(a Address) *Address { return &a }

// Each fixture is one transaction of a mixed block, with the gas it used.
var fixtures = []struct {
	name   string
	tx     Tx
	gas    uint64
	bucket Bucket
	rule   string
}{
	{"uniswap swap", Tx{Type: dynamicTxType, To: to(router), Input: []byte{0x38, 0xed, 0x17, 0x39}, Status: 1,
		Logs: []Log{{Address: token, Topic0: transferTopic}, {Address: router, Topic0: swapTopic}}}, 120_000, DexSwap, "dex-swap:uniswap-v2-swap"},
	{"blob", Tx{Type: blobTxType, To: to(alice), Status: 1}, 21_000, Blob, "blob"},
	{"l2 batcher call", Tx{Type: dynamicTxType, To: to(opInbox), Input: []byte{0x00, 0x01}, Status: 1}, 50_000, L2Batch, "l2-batch:optimism"},
	{"erc20 transfer", Tx{Type: dynamicTxType, To: to(token), Input: []byte{0xa9, 0x05, 0x9c, 0xbb}, Status: 1,
		Logs: []Log{{Address: token, Topic0: transferTopic}}}, 45_000, TokenTransfer, "token-transfer:erc20-transfer"},
	{"bare eth send", Tx{Type: legacyTxType, To: to(alice), Status: 1}, 21_000, EthTransfer, "eth-transfer"},
	{"approve", Tx{Type: dynamicTxType, To: to(token), Input: []byte{0x09, 0x5e, 0xa7, 0xb3}, Status: 1,
		Logs: []Log{{Address: token, Topic0: approvalTopic}}}, 46_000, TokenApproval, "token-approval:erc20-approval"},
	{"revert", Tx{Type: dynamicTxType, To: to(router), Input: []byte{0x38, 0xed, 0x17, 0x39}, Status: 0}, 30_000, Reverted, "reverted"},
	{"contract creation", Tx{Type: dynamicTxType, Input: []byte{0x60, 0x80}, Status: 1}, 200_000, ContractCreation, "contract-creation"},
	{"unknown call", Tx{Type: dynamicTxType, To: to(router), Input: []byte{0x12, 0x34, 0x56, 0x78}, Status: 1}, 60_000, Other, "other"},
}

// mixedBlock holds every fixture, in order.
func mixedBlock() Block {
	var b Block
	for i := range fixtures {
		b.GasUsed += fixtures[i].gas
		tx := fixtures[i].tx
		tx.CumulativeGasUsed = b.GasUsed
		b.Txs = append(b.Txs, tx)
	}
	return b
}

func TestClassifyAttributesEachTransactionToOneBucket(t *testing.T) {
	rules, err := DefaultRules()
	require.NoError(t, err)
	got, err := Classify(rules, mixedBlock())
	require.NoError(t, err)
	require.Len(t, got, len(fixtures))
	for i, f := range fixtures {
		t.Run(f.name, func(t *testing.T) {
			require.Equal(t, Classified{Index: uint32(i), Bucket: f.bucket, Rule: f.rule, GasUsed: f.gas}, got[i])
		})
	}
}

func TestClassifyRefusesGasThatDoesNotAddUp(t *testing.T) {
	rules, err := DefaultRules()
	require.NoError(t, err)
	b := mixedBlock()
	b.GasUsed++
	_, err = Classify(rules, b)
	require.ErrorContains(t, err, "gas", "a transaction lost or counted twice would skew every bucket")
}

func TestDefaultRulesTopicsAreTheirSignatures(t *testing.T) {
	rules, err := DefaultRules()
	require.NoError(t, err)
	require.NotEmpty(t, rules.Version)
	names := map[string]bool{}
	for _, topics := range [][]NamedTopic{rules.DexSwapTopics, rules.TokenTransferTopics, rules.TokenApprovalTopics} {
		for _, topic := range topics {
			require.Equal(t, Hash(crypto.Keccak256Hash([]byte(topic.Signature))), topic.Topic, topic.Name)
			require.False(t, names[topic.Name], "rule %s is recorded per transaction, so it must be unique", topic.Name)
			names[topic.Name] = true
		}
	}
}
