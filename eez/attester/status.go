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

package attester

import (
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/common"
)

// counts are what a service validated, signed and rejected since it
// started.
type counts struct {
	blocks, valid, signed atomic.Uint64
	last                  atomic.Pointer[Window]
	mu                    sync.Mutex
	rejected              map[codes.Code]uint64
}

// Window is a window an attester found valid, and signed unless in shadow
// mode.
type Window struct {
	From, To uint64
	// Hash is its public-inputs hash.
	Hash   common.Hash
	Signed bool
	At     time.Time
}

// Status is an attester's profile and what it did since it started.
type Status struct {
	RollupID    uint64
	ProofSystem common.Address
	// Attester is nil in shadow mode.
	Attester *common.Address
	// Bound counts the sessions bound to a stream, Retained those kept for
	// Resume.
	Bound, Retained                                  int
	BlocksValidated, WindowsValidated, WindowsSigned uint64
	// Last is the latest valid window, nil before the first.
	Last *Window
	// Rejections counts the requests rejected by status code, but the
	// refusals of normal operation.
	Rejections map[codes.Code]uint64
}

// Status returns s's profile and what it did since it started.
func (s *Service) Status() Status {
	st := Status{
		RollupID: s.profile.rollupID, ProofSystem: s.profile.proofSystem,
		BlocksValidated: s.counts.blocks.Load(), WindowsValidated: s.counts.valid.Load(), WindowsSigned: s.counts.signed.Load(),
		Last: s.counts.last.Load(), Rejections: map[codes.Code]uint64{},
	}
	if s.signer != nil {
		a := s.signer.address
		st.Attester = &a
	}
	s.mu.Lock()
	for _, sess := range s.sessions {
		if sess.live != nil {
			st.Bound++
		} else {
			st.Retained++
		}
	}
	s.mu.Unlock()
	s.counts.mu.Lock()
	maps.Copy(st.Rejections, s.counts.rejected)
	s.counts.mu.Unlock()
	return st
}

// reject counts a request rejected with code.
func (s *Service) reject(code codes.Code) {
	rejections(code).Inc()
	s.counts.mu.Lock()
	defer s.counts.mu.Unlock()
	if s.counts.rejected == nil {
		s.counts.rejected = map[codes.Code]uint64{}
	}
	s.counts.rejected[code]++
}
