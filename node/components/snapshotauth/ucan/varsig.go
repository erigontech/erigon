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

package ucan

// varsigHeader describes how the envelope was signed, so a verifier does not
// have to guess the algorithm from the signature's length: secp256k1 over
// sha-256, DAG-CBOR payload.
//
// These bytes are not yet checked against the varsig table, so nothing may
// sign with them until they are. It is one constant rather than a value
// spread through the encoder precisely so that check is a one-line change —
// the envelope's shape does not depend on it.
var varsigHeader = []byte{0x34, 0xe7, 0x01, 0x12, 0x71}
