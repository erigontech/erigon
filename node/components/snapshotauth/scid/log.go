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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/mr-tron/base58"
)

// EntryParams are the inputs to a log entry.
type EntryParams struct {
	UpdateKeys    [][]byte
	NextKeyHashes [][]byte
	// NodeKeys replaces the network binding. Nil carries the previous
	// entry's binding forward, so rotating an authority does not un-name
	// the peers serving the identity.
	NodeKeys [][]byte
	Time     time.Time
}

// State is what a verified log says about an identity.
type State struct {
	SCID        string
	Authorities [][]byte
	entries     []entryView
}

type entryView struct {
	at    time.Time
	keys  [][]byte
	bound [][]byte
}

// KeyHash is how a key appears in nextKeyHashes: sha256 over the key's
// rendering in the document, so the commitment is to what a reader will
// actually compare against.
func KeyHash(pub []byte) []byte {
	sum := sha256.Sum256([]byte(hex.EncodeToString(pub)))
	return sum[:]
}

// AppendEntry builds the next log entry and signs it.
//
// Minting an entry is always possible; whether it is accepted is VerifyLog's
// question, and the two are deliberately separate so a test can present a
// forgery.
func AppendEntry(ctx context.Context, prev map[string]any, p EntryParams, signer Signer) (map[string]any, error) {
	if len(p.UpdateKeys) == 0 {
		return nil, fmt.Errorf("log entry: no authority named")
	}
	if len(p.NextKeyHashes) == 0 {
		return nil, fmt.Errorf("log entry: pre-rotation is required, so nextKeyHashes must name a successor")
	}
	prevVersion, err := versionIDOf(prev)
	if err != nil {
		return nil, err
	}
	id, err := scidOf(prev)
	if err != nil {
		return nil, err
	}

	bound := p.NodeKeys
	if bound == nil {
		bound, _ = NodeKeysOf(prev)
	}

	entry := map[string]any{
		"versionId":   prevVersion,
		"versionTime": p.Time.UTC().Format(time.RFC3339),
		"parameters": map[string]any{
			"method":        method,
			"scid":          id,
			"updateKeys":    hexAll(p.UpdateKeys),
			"nextKeyHashes": hexAll(p.NextKeyHashes),
			"portable":      true,
		},
	}
	if len(bound) > 0 {
		entry["state"] = map[string]any{
			"id":      DIDPrefix + id,
			"network": map[string]any{"nodeKeys": hexAll(bound)},
		}
	}
	// The identifier and the signature are the same digest, taken while
	// versionId still names the previous entry. Signing after it is replaced
	// would sign bytes no verifier reconstructs.
	digest, err := entryDigest(entry)
	if err != nil {
		return nil, err
	}
	sig, err := signer.Sign(ctx, digest)
	if err != nil {
		return nil, err
	}
	entry["versionId"] = base58.Encode(digest)
	entry["proof"] = map[string]any{"signature": hex.EncodeToString(sig)}
	return entry, nil
}

// VerifyLog checks a log end to end and returns what it says.
//
// Every entry is authorised by the one before it, and pre-rotation is
// mandatory: an entry must name keys the previous entry committed to, and be
// signed by one of them. Nothing gates writes here, so that commitment is the
// only thing standing between a stolen key and the log.
func VerifyLog(entries []map[string]any) (*State, error) {
	if len(entries) == 0 {
		return nil, fmt.Errorf("log: empty")
	}
	genesis := entries[0]
	if err := VerifyChainGenesis(genesis); err != nil {
		return nil, err
	}
	id, err := scidOf(genesis)
	if err != nil {
		return nil, err
	}

	state := &State{SCID: id}
	prev := genesis
	prevKeys, err := updateKeysOf(genesis)
	if err != nil {
		return nil, err
	}
	if requireAcceptedKeysErr := requireAcceptedKeys(prevKeys); requireAcceptedKeysErr != nil {
		return nil, fmt.Errorf("log genesis: %w", requireAcceptedKeysErr)
	}
	prevNext, err := nextKeyHashesOf(genesis)
	if err != nil {
		return nil, err
	}
	at, err := timeOf(genesis)
	if err != nil {
		return nil, err
	}
	bound, _ := NodeKeysOf(genesis)
	state.entries = append(state.entries, entryView{at: at, keys: prevKeys, bound: bound})

	for i, entry := range entries[1:] {
		pos := i + 1
		keys, err := updateKeysOf(entry)
		if err != nil {
			return nil, fmt.Errorf("log entry %d: %w", pos, err)
		}
		if requireAcceptedKeysErr := requireAcceptedKeys(keys); requireAcceptedKeysErr != nil {
			return nil, fmt.Errorf("log entry %d: %w", pos, requireAcceptedKeysErr)
		}
		if verifyEntryErr := verifyEntry(entry, prev, prevNext, pos); verifyEntryErr != nil {
			return nil, verifyEntryErr
		}
		next, err := nextKeyHashesOf(entry)
		if err != nil {
			return nil, fmt.Errorf("log entry %d: %w", pos, err)
		}
		at, err := timeOf(entry)
		if err != nil {
			return nil, fmt.Errorf("log entry %d: %w", pos, err)
		}
		if b, berr := NodeKeysOf(entry); berr == nil {
			bound = b
		}
		state.entries = append(state.entries, entryView{at: at, keys: keys, bound: bound})
		prev, prevKeys, prevNext = entry, keys, next
	}

	state.Authorities = prevKeys
	return state, nil
}

// AuthoritiesAt answers which keys were this identity at a given moment.
// Present-facing questions ask at HEAD; past-facing ones ask at issuance, so a
// rotation does not retroactively void what was signed before it.
func (s *State) AuthoritiesAt(t time.Time) [][]byte {
	var keys [][]byte
	for _, e := range s.entries {
		if e.at.After(t) {
			break
		}
		keys = e.keys
	}
	return keys
}

// BindingAt answers which devp2p keys were this identity at a given moment.
// A removed host stops advertising immediately, but what it published while
// it was bound stays published by this identity.
func (s *State) BindingAt(t time.Time) [][]byte {
	var bound [][]byte
	for _, e := range s.entries {
		if e.at.After(t) {
			break
		}
		bound = e.bound
	}
	return bound
}

func verifyEntry(entry, prev map[string]any, prevNext [][]byte, pos int) error {
	id, err := scidOf(entry)
	if err != nil {
		return fmt.Errorf("log entry %d: %w", pos, err)
	}
	prevID, err := scidOf(prev)
	if err != nil {
		return err
	}
	if id != prevID {
		return fmt.Errorf("log entry %d: claims identity %s, not %s", pos, id, prevID)
	}

	version, err := versionIDOf(entry)
	if err != nil {
		return fmt.Errorf("log entry %d: %w", pos, err)
	}
	prevVersion, err := versionIDOf(prev)
	if err != nil {
		return err
	}
	unsigned := withoutProof(entry)
	unsigned["versionId"] = prevVersion
	digest, err := entryDigest(unsigned)
	if err != nil {
		return fmt.Errorf("log entry %d: %w", pos, err)
	}
	if base58.Encode(digest) != version {
		return fmt.Errorf("log entry %d: does not follow %s", pos, prevVersion)
	}

	keys, err := updateKeysOf(entry)
	if err != nil {
		return fmt.Errorf("log entry %d: %w", pos, err)
	}
	if len(prevNext) == 0 {
		return fmt.Errorf("log entry %d: the previous entry committed to no successor", pos)
	}
	for _, k := range keys {
		if !containsHash(prevNext, KeyHash(k)) {
			return fmt.Errorf("log entry %d: names a key the previous entry did not commit to", pos)
		}
	}

	sig, err := signatureOf(entry)
	if err != nil {
		return fmt.Errorf("log entry %d: %w", pos, err)
	}
	// Check against the keys the entry already names rather than recovering
	// the signer: a signer holding its key elsewhere returns a plain
	// signature with no recovery id, and recovery would make every such
	// signature unverifiable.
	// An entry stores the signature as the signer produced it, so for
	// secp256k1 that includes the recovery byte the envelope strips.
	for _, k := range keys {
		suite, err := SuiteForKey(k)
		if err != nil {
			continue
		}
		canonical, ok := suite.SignatureDroppingRecoveryByte(sig)
		if ok && suite.Verify(k, digest, canonical) {
			return nil
		}
	}
	return fmt.Errorf("log entry %d: signed by a key it does not name", pos)
}

// requireAcceptedKeys refuses a log that names any key in a suite the chain
// has not adopted. The genesis entry is unsigned, so this is the only point
// where its keys meet the policy.
func requireAcceptedKeys(keys [][]byte) error {
	for _, k := range keys {
		if _, err := SuiteForKey(k); err != nil {
			return err
		}
	}
	return nil
}

func entryDigest(entry map[string]any) ([]byte, error) {
	canon, err := Canonical(entry)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(canon)
	return sum[:], nil
}

func withoutProof(entry map[string]any) map[string]any {
	out := make(map[string]any, len(entry))
	for k, v := range entry {
		if k == "proof" {
			continue
		}
		out[k] = v
	}
	return out
}

// VersionIDOf reads an entry's identifier. It is the digest the entry was
// signed over, so two logs that agree at a position agree on everything
// before it.
func VersionIDOf(doc map[string]any) (string, error) {
	return versionIDOf(doc)
}

func versionIDOf(doc map[string]any) (string, error) {
	v, ok := doc["versionId"].(string)
	if !ok || v == "" {
		return "", fmt.Errorf("no versionId")
	}
	return v, nil
}

func timeOf(doc map[string]any) (time.Time, error) {
	v, ok := doc["versionTime"].(string)
	if !ok {
		return time.Time{}, fmt.Errorf("no versionTime")
	}
	return time.Parse(time.RFC3339, v)
}

func signatureOf(entry map[string]any) ([]byte, error) {
	proof, ok := entry["proof"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("no proof")
	}
	s, ok := proof["signature"].(string)
	if !ok {
		return nil, fmt.Errorf("no signature")
	}
	return hex.DecodeString(s)
}

func updateKeysOf(doc map[string]any) ([][]byte, error) {
	return hexListOf(doc, "updateKeys")
}

func nextKeyHashesOf(doc map[string]any) ([][]byte, error) {
	return hexListOf(doc, "nextKeyHashes")
}

func hexListOf(doc map[string]any, field string) ([][]byte, error) {
	params, ok := doc["parameters"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("no parameters")
	}
	return hexListIn(params, field)
}

func hexListIn(m map[string]any, field string) ([][]byte, error) {
	raw, ok := m[field].([]any)
	if !ok {
		return nil, fmt.Errorf("no %s", field)
	}
	out := make([][]byte, 0, len(raw))
	for _, el := range raw {
		s, ok := el.(string)
		if !ok {
			return nil, fmt.Errorf("%s holds a non-string", field)
		}
		b, err := hex.DecodeString(s)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", field, err)
		}
		out = append(out, b)
	}
	return out, nil
}

func containsKey(keys [][]byte, want []byte) bool {
	for _, k := range keys {
		if hex.EncodeToString(k) == hex.EncodeToString(want) {
			return true
		}
	}
	return false
}

func containsHash(hashes [][]byte, want []byte) bool {
	return containsKey(hashes, want)
}
