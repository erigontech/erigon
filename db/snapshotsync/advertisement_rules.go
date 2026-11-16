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

package snapshotsync

// Claim is one peer's advertisement of one file. FromStep/ToStep carry the
// file's range so a rule can ask whether a silent peer was even in a
// position to hold it.
type Claim struct {
	Peer     string
	Hash     string
	FromStep uint64
	ToStep   uint64
}

// Agreed reports whether the peers advertising a file agree on its bytes.
// A peer holding no copy has no opinion, so only the advertisers are
// polled; one divergent hash rejects the file.
//
// This is the availability half of the canonical question — whether a
// download may proceed — and deliberately not the canonical half, which
// CanonicalView answers from accumulated quorum. Downloading is not
// endorsing.
func Agreed(claims []Claim) bool {
	if len(claims) == 0 {
		return false
	}
	hash := claims[0].Hash
	if hash == "" {
		return false
	}
	for _, c := range claims[1:] {
		if c.Hash != hash {
			return false
		}
	}
	return true
}

// Advertisers returns the peers claiming a file, in the order given.
func Advertisers(claims []Claim) []string {
	if len(claims) == 0 {
		return nil
	}
	out := make([]string, 0, len(claims))
	for _, c := range claims {
		out = append(out, c.Peer)
	}
	return out
}
