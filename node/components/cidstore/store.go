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

// Package cidstore holds content-addressed documents and fetches the ones it
// does not have over the torrent.
//
// A CID is the name and the integrity check; an info-hash is only a locator.
// Because every fetch is checked against the CID, a locator that is wrong,
// stale or dead costs a retry and can never produce a wrong answer — which is
// what lets a locator be a hint rather than agreed state.
package cidstore

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/erigontech/erigon/common/dir"

	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
)

// CIDOf names a document the way the UCAN envelope does: CIDv1, DAG-CBOR,
// SHA2-256.
func CIDOf(body []byte) (cid.Cid, error) {
	sum, err := mh.Sum(body, mh.SHA2_256, -1)
	if err != nil {
		return cid.Undef, fmt.Errorf("cidstore: %w", err)
	}
	return cid.NewCidV1(cid.DagCBOR, sum), nil
}

// Verify checks bytes against a CID, recomputing with the codec and hash the
// CID itself names rather than any fixed pair. That is what keeps the store
// usable for anything content-addressed.
func Verify(id cid.Cid, body []byte) error {
	if !id.Defined() {
		return fmt.Errorf("cidstore: undefined cid")
	}
	computed, err := id.Prefix().Sum(body)
	if err != nil {
		return fmt.Errorf("cidstore: %w", err)
	}
	if !computed.Equals(id) {
		return fmt.Errorf("cidstore: %d bytes does not match %s", len(body), id)
	}
	return nil
}

// Store is a directory of documents named by their CID.
type Store struct{ dir string }

func New(dir string) (*Store, error) {
	if dir == "" {
		return nil, fmt.Errorf("cidstore: no directory")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("cidstore: %w", err)
	}
	return &Store{dir: dir}, nil
}

func (s *Store) Dir() string { return s.dir }

// Path is where a document lives. The CID is re-rendered from the decoded
// value rather than taken as given, so nothing a caller spells reaches the
// filesystem unchecked.
func (s *Store) Path(id cid.Cid) string {
	return filepath.Join(s.dir, id.String())
}

// Put stores a document under its own CID and returns it.
func (s *Store) Put(body []byte) (cid.Cid, error) {
	id, err := CIDOf(body)
	if err != nil {
		return cid.Undef, err
	}
	if s.Has(id) {
		return id, nil
	}
	return id, s.write(id, body)
}

// PutVerified stores a document a CID already names, checking it first. This
// is the path a fetch takes: the name arrives before the bytes.
func (s *Store) PutVerified(id cid.Cid, body []byte) error {
	if err := Verify(id, body); err != nil {
		return err
	}
	if s.Has(id) {
		return nil
	}
	return s.write(id, body)
}

// write lands the document through a temporary file, so a reader never sees a
// name whose content is still arriving.
func (s *Store) write(id cid.Cid, body []byte) error {
	tmp, err := os.CreateTemp(s.dir, ".partial-*")
	if err != nil {
		return fmt.Errorf("cidstore: %w", err)
	}
	defer func() { _ = dir.RemoveFile(tmp.Name()) }()
	if _, err := tmp.Write(body); err != nil {
		tmp.Close()
		return fmt.Errorf("cidstore: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("cidstore: %w", err)
	}
	if err := os.Rename(tmp.Name(), s.Path(id)); err != nil {
		return fmt.Errorf("cidstore: %w", err)
	}
	return nil
}

func (s *Store) Has(id cid.Cid) bool {
	if !id.Defined() {
		return false
	}
	_, err := os.Stat(s.Path(id))
	return err == nil
}

// Get reads a document and checks it against its name. The store does not
// trust its own disk: a CID's job is integrity, so a file edited underneath it
// is caught on the way out.
func (s *Store) Get(id cid.Cid) ([]byte, error) {
	if !id.Defined() {
		return nil, fmt.Errorf("cidstore: undefined cid")
	}
	body, err := os.ReadFile(s.Path(id))
	if err != nil {
		return nil, fmt.Errorf("cidstore: %w", err)
	}
	if err := Verify(id, body); err != nil {
		return nil, err
	}
	return body, nil
}

// GetByName reads a document named by a CID a caller has as text.
func (s *Store) GetByName(name string) ([]byte, error) {
	id, err := cid.Decode(name)
	if err != nil {
		return nil, fmt.Errorf("cidstore: %q is not a cid: %w", name, err)
	}
	return s.Get(id)
}
