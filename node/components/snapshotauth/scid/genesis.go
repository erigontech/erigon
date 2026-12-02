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

package scid

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/mr-tron/base58"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// DIDPrefix is the location-free spelling of an identity minted here. The
// same identity also answers to did:webvh:<scid>:<host>, which adds a place
// to fetch the log from without changing what the log says.
const DIDPrefix = "did:scid:vh:1:"

const (
	placeholder = "{SCID}"
	method      = "did:webvh:1.0"
)

// ParseDID returns the identifier inside a did:scid, and whether the string
// was a well-formed one. An identifier is base58 over a sha256 digest, so a
// string that decodes to any other length never named anything we minted.
func ParseDID(did string) (string, bool) {
	id, ok := strings.CutPrefix(did, DIDPrefix)
	if !ok {
		return "", false
	}
	raw, err := base58.Decode(id)
	if err != nil || len(raw) != sha256.Size {
		return "", false
	}
	return id, true
}

// ForkRef records the chain a forked chain came from. A fork shares history
// with its parent, so their catalogues overlap; distinct identifiers are what
// stop one being presented as the other.
type ForkRef struct {
	SCID string

	// AtTxNum and TxHash name the parent transaction this child was
	// confirmed in. A block is a view over transactions and chains package
	// them differently, so the transaction is what survives the difference
	// and joins two chains whose block structures have nothing in common.
	// Two children confirmed in one block are different children.
	AtTxNum uint64
	TxHash  common.Hash

	// AtBlock and ParentHash are that transaction's block in the parent.
	// They place block files, which are the only files blocks are needed
	// for — state is addressed by transaction throughout.
	AtBlock    uint64
	ParentHash common.Hash
}

// ChainRef is the chain an identity speaks for.
type ChainRef struct {
	Name        string
	GenesisHash common.Hash
	ForkedFrom  *ForkRef
}

// GenesisParams are the inputs to a chain identity's genesis document.
type GenesisParams struct {
	Chain         ChainRef
	UpdateKeys    [][]byte
	NextKeyHashes [][]byte
	Time          time.Time
}

// Genesis is a chain identity's genesis document and the identifier it commits
// to.
type Genesis struct {
	SCID string
	DID  string
	Doc  map[string]any
}

// NewChainGenesis builds a chain identity's genesis document and derives the
// identifier that commits to it.
func NewChainGenesis(p GenesisParams) (*Genesis, error) {
	if p.Chain.Name == "" {
		return nil, fmt.Errorf("chain genesis: no chain named")
	}
	if len(p.UpdateKeys) == 0 {
		return nil, fmt.Errorf("chain genesis: no authority named")
	}
	if len(p.NextKeyHashes) == 0 {
		return nil, fmt.Errorf("chain genesis: pre-rotation is required, so nextKeyHashes must name a successor")
	}

	doc := genesisDoc(p, placeholder)
	id, err := deriveSCID(doc)
	if err != nil {
		return nil, err
	}
	return &Genesis{SCID: id, DID: DIDPrefix + id, Doc: genesisDoc(p, id)}, nil
}

// ParseGenesis reads a genesis document from the bytes it arrived as.
//
// Quantities in these documents are 0x-prefixed hex strings, the convention
// the chains' own genesis files use. A bare JSON number is refused: 1e3 and
// 1000 are the same value and different documents, so nothing can re-serialise
// one to the bytes it arrived as, and a digest over our rendering of it would
// be a digest over something nobody else produced.
func ParseGenesis(raw []byte) (*Genesis, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return nil, fmt.Errorf("chain genesis: %w", err)
	}
	if err := refuseBareNumbers(parsed, "document"); err != nil {
		return nil, fmt.Errorf("chain genesis: %w", err)
	}
	doc, ok := parsed.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("chain genesis: document is not an object")
	}
	id, err := scidOf(doc)
	if err != nil {
		return nil, err
	}
	return &Genesis{SCID: id, DID: DIDPrefix + id, Doc: doc}, nil
}

func refuseBareNumbers(v any, path string) error {
	switch t := v.(type) {
	case json.Number:
		return fmt.Errorf("%s carries the bare number %s; quantities are 0x-prefixed hex strings", path, t.String())
	case []any:
		for i, el := range t {
			if err := refuseBareNumbers(el, fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	case map[string]any:
		for k, el := range t {
			if err := refuseBareNumbers(el, path+"."+k); err != nil {
				return err
			}
		}
	}
	return nil
}

// VerifyChainGenesis checks that a document's identifier is the hash of the
// document itself.
func VerifyChainGenesis(doc map[string]any) error {
	id, err := scidOf(doc)
	if err != nil {
		return err
	}
	prelim, ok := substitute(doc, id, placeholder).(map[string]any)
	if !ok {
		return fmt.Errorf("chain genesis: document is not an object")
	}
	want, err := deriveSCID(prelim)
	if err != nil {
		return err
	}
	if want != id {
		return fmt.Errorf("chain genesis: document hashes to %s, not the %s it claims", want, id)
	}
	return nil
}

// ChainRef reads back the chain this identity speaks for.
func (g *Genesis) ChainRef() ChainRef { return ChainRefOf(g.Doc) }

// ChainRefOf reads the chain a genesis document speaks for, including the
// edge that places it under its parent.
func ChainRefOf(doc map[string]any) ChainRef {
	state, _ := doc["state"].(map[string]any)
	chain, _ := state["chain"].(map[string]any)
	name, _ := chain["name"].(string)
	gh, _ := chain["genesisHash"].(string)

	ref := ChainRef{Name: name, GenesisHash: common.HexToHash(gh)}
	if from, ok := chain["forkedFrom"].(map[string]any); ok {
		parentSCID, _ := from["scid"].(string)
		atHex, _ := from["atBlock"].(string)
		at, _ := hexutil.DecodeUint64(atHex)
		ph, _ := from["parentHash"].(string)
		edge := &ForkRef{SCID: parentSCID, AtBlock: at, ParentHash: common.HexToHash(ph)}
		if txHex, ok := from["atTxNum"].(string); ok {
			edge.AtTxNum, _ = hexutil.DecodeUint64(txHex)
		}
		if th, ok := from["txHash"].(string); ok {
			edge.TxHash = common.HexToHash(th)
		}
		ref.ForkedFrom = edge
	}
	return ref
}

func genesisDoc(p GenesisParams, id string) map[string]any {
	chain := map[string]any{
		"name":        p.Chain.Name,
		"genesisHash": p.Chain.GenesisHash.Hex(),
	}
	if f := p.Chain.ForkedFrom; f != nil {
		from := map[string]any{
			"scid":       f.SCID,
			"atBlock":    hexutil.EncodeUint64(f.AtBlock),
			"parentHash": f.ParentHash.Hex(),
		}
		// Absent rather than zero when a child names only a block: a
		// document that records no transaction must not read back as one
		// confirmed in transaction zero.
		if f.AtTxNum != 0 || f.TxHash != (common.Hash{}) {
			from["atTxNum"] = hexutil.EncodeUint64(f.AtTxNum)
			from["txHash"] = f.TxHash.Hex()
		}
		chain["forkedFrom"] = from
	}
	return map[string]any{
		"versionId":   id,
		"versionTime": p.Time.UTC().Format(time.RFC3339),
		"parameters": map[string]any{
			"method":        method,
			"scid":          id,
			"updateKeys":    hexAll(p.UpdateKeys),
			"nextKeyHashes": hexAll(p.NextKeyHashes),
			"portable":      true,
		},
		"state": map[string]any{
			"id":    DIDPrefix + id,
			"chain": chain,
		},
	}
}

func deriveSCID(doc map[string]any) (string, error) {
	canon, err := Canonical(doc)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canon)
	return base58.Encode(sum[:]), nil
}

func scidOf(doc map[string]any) (string, error) {
	params, ok := doc["parameters"].(map[string]any)
	if !ok {
		return "", fmt.Errorf("chain genesis: no parameters")
	}
	id, ok := params["scid"].(string)
	if !ok || id == "" {
		return "", fmt.Errorf("chain genesis: no scid")
	}
	return id, nil
}

// substitute rewrites every occurrence of one string for another throughout a
// document, which is how the identifier is swapped back for the placeholder it
// was derived under.
func substitute(v any, from, to string) any {
	switch t := v.(type) {
	case string:
		return strings.ReplaceAll(t, from, to)
	case []any:
		out := make([]any, len(t))
		for i, el := range t {
			out[i] = substitute(el, from, to)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, el := range t {
			out[k] = substitute(el, from, to)
		}
		return out
	default:
		return v
	}
}

func hexAll(bs [][]byte) []any {
	out := make([]any, len(bs))
	for i, b := range bs {
		out[i] = hex.EncodeToString(b)
	}
	return out
}
