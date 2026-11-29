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

// Package classify attributes the gas of each transaction to one economic bucket.
package classify

import (
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

type Bucket string

const (
	Reverted         Bucket = "reverted"
	L2Batch          Bucket = "l2_batch"
	Blob             Bucket = "blob"
	DexSwap          Bucket = "dex_swap"
	TokenTransfer    Bucket = "token_transfer"
	TokenApproval    Bucket = "token_approval"
	EthTransfer      Bucket = "eth_transfer"
	ContractCreation Bucket = "contract_creation"
	Other            Bucket = "other"
)

type Address [20]byte

type Hash [32]byte

func (a *Address) UnmarshalText(text []byte) error { return unhex(a[:], text) }

func (h *Hash) UnmarshalText(text []byte) error { return unhex(h[:], text) }

func unhex(dst, text []byte) error {
	s := strings.TrimPrefix(string(text), "0x")
	if hex.DecodedLen(len(s)) != len(dst) {
		return fmt.Errorf("%q is not %d bytes of hex", text, len(dst))
	}
	_, err := hex.Decode(dst, []byte(s))
	return err
}

type Log struct {
	Address Address
	Topic0  Hash
}

type Tx struct {
	Type              uint8
	To                *Address
	Input             []byte
	Status            uint8
	CumulativeGasUsed uint64
	Logs              []Log
}

type Block struct {
	Number  uint64
	GasUsed uint64
	Txs     []Tx
}

type Classified struct {
	Index   uint32
	Bucket  Bucket
	Rule    string
	GasUsed uint64
}

type NamedAddress struct {
	Name    string  `json:"name"`
	Address Address `json:"address"`
}

type NamedTopic struct {
	Name      string `json:"name"`
	Signature string `json:"signature"`
	Topic     Hash   `json:"topic"`
}

// Rules are the addresses and event topics the buckets are recognised by. They are data, versioned
// apart from the code, so that a taxonomy change shows in the map identity.
type Rules struct {
	Version             string         `json:"version"`
	L2BatchInboxes      []NamedAddress `json:"l2_batch_inboxes"`
	DexSwapTopics       []NamedTopic   `json:"dex_swap_topics"`
	TokenTransferTopics []NamedTopic   `json:"token_transfer_topics"`
	TokenApprovalTopics []NamedTopic   `json:"token_approval_topics"`
}

//go:embed rules.json
var defaultRules []byte

func DefaultRules() (Rules, error) {
	var rules Rules
	if err := json.Unmarshal(defaultRules, &rules); err != nil {
		return Rules{}, fmt.Errorf("rules.json: %w", err)
	}
	return rules, nil
}

// Classify puts each transaction of b in the first bucket it matches. The gas of the buckets adds up
// to the gas the block used, or b is refused.
func Classify(rules Rules, b Block) ([]Classified, error) {
	out := make([]Classified, len(b.Txs))
	var cumulative uint64
	for i, tx := range b.Txs {
		if tx.CumulativeGasUsed < cumulative {
			return nil, fmt.Errorf("block %d: cumulative gas falls at transaction %d", b.Number, i)
		}
		bucket, rule := rules.match(tx)
		out[i] = Classified{Index: uint32(i), Bucket: bucket, Rule: rule, GasUsed: tx.CumulativeGasUsed - cumulative}
		cumulative = tx.CumulativeGasUsed
	}
	var sum uint64
	for _, c := range out {
		sum += c.GasUsed
	}
	if sum != b.GasUsed {
		return nil, fmt.Errorf("block %d: buckets hold %d gas, the block used %d", b.Number, sum, b.GasUsed)
	}
	return out, nil
}

func (r Rules) match(tx Tx) (Bucket, string) {
	if tx.Status == 0 {
		return Reverted, string(Reverted)
	}
	if tx.To != nil {
		for _, inbox := range r.L2BatchInboxes {
			if *tx.To == inbox.Address {
				return L2Batch, "l2-batch:" + inbox.Name
			}
		}
	}
	if tx.Type == blobTxType {
		return Blob, string(Blob)
	}
	for _, byTopic := range []struct {
		bucket Bucket
		prefix string
		topics []NamedTopic
	}{
		{DexSwap, "dex-swap:", r.DexSwapTopics},
		{TokenTransfer, "token-transfer:", r.TokenTransferTopics},
		{TokenApproval, "token-approval:", r.TokenApprovalTopics},
	} {
		if name, ok := emitted(tx.Logs, byTopic.topics); ok {
			return byTopic.bucket, byTopic.prefix + name
		}
	}
	switch {
	case tx.To == nil:
		return ContractCreation, "contract-creation"
	case len(tx.Input) == 0:
		return EthTransfer, "eth-transfer"
	default:
		return Other, string(Other)
	}
}

const blobTxType = 3

func emitted(logs []Log, topics []NamedTopic) (string, bool) {
	for _, l := range logs {
		for _, t := range topics {
			if l.Topic0 == t.Topic {
				return t.Name, true
			}
		}
	}
	return "", false
}
