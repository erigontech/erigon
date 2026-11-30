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
	"fmt"
	"time"
)

// NodeParams are the inputs to a node identity's genesis document.
//
// UpdateKeys and NodeKeys are different claims and are kept in different
// slots: an update key may extend the log, and so may rewrite the identity;
// a node key only says "this peer is that identity". Deriving the binding
// from the authority set would mean an org adopting a node breaks its network
// identity, since adoption is exactly what removes the node's own key from
// that set.
type NodeParams struct {
	UpdateKeys    [][]byte
	NextKeyHashes [][]byte
	NodeKeys      [][]byte
	Time          time.Time
}

// NewNodeGenesis builds a node identity's genesis document and derives the
// identifier that commits to it.
func NewNodeGenesis(p NodeParams) (*Genesis, error) {
	if len(p.UpdateKeys) == 0 {
		return nil, fmt.Errorf("node genesis: no authority named")
	}
	if len(p.NextKeyHashes) == 0 {
		return nil, fmt.Errorf("node genesis: pre-rotation is required, so nextKeyHashes must name a successor")
	}
	if len(p.NodeKeys) == 0 {
		return nil, fmt.Errorf("node genesis: no network binding, so the identity names no peer")
	}

	doc := nodeDoc(p, placeholder)
	id, err := deriveSCID(doc)
	if err != nil {
		return nil, err
	}
	return &Genesis{SCID: id, DID: DIDPrefix + id, Doc: nodeDoc(p, id)}, nil
}

// NodeKeysOf reads the devp2p keys a node identity's document binds.
func NodeKeysOf(doc map[string]any) ([][]byte, error) {
	state, ok := doc["state"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("node identity: no state")
	}
	network, ok := state["network"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("node identity: no network binding")
	}
	return hexListIn(network, "nodeKeys")
}

func nodeDoc(p NodeParams, id string) map[string]any {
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
			"id": DIDPrefix + id,
			"network": map[string]any{
				"nodeKeys": hexAll(p.NodeKeys),
			},
		},
	}
}

// BindingOf reads the devp2p keys an identity binds at HEAD.
func BindingOf(s *State) [][]byte {
	if s == nil {
		return nil
	}
	return s.BindingAt(time.Now())
}
