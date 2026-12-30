// Copyright 2024 The Erigon Authors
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

package eth2

import (
	"cmp"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/transition/machine"
)

type Impl = impl

var _ machine.Interface = (*impl)(nil)

type BlockRewardsCollector struct {
	Attestations      uint64
	AttesterSlashings uint64
	ProposerSlashings uint64
	SyncAggregate     uint64
}

type impl struct {
	FullValidation        bool
	BlockRewardsCollector *BlockRewardsCollector
	// BackgroundSignatureChecks lets signature checks run beside the state transition.
	// Only an impl that a single goroutine uses may set it.
	BackgroundSignatureChecks bool

	inBackground    bool
	signatureChecks []<-chan error
}

// BeginSignatureChecks decides how the signatures of block are checked. Voluntary exits and
// execution changes write validator records, which the checks read.
func (imp *impl) BeginSignatureChecks(s abstract.BeaconState, block *cltypes.BeaconBlock) {
	if imp.BackgroundSignatureChecks {
		imp.inBackground = s.Version() >= clparams.GloasVersion && block.Version() == s.Version() &&
			nilSafeLen(block.Body.VoluntaryExits) == 0 && nilSafeLen(block.Body.ExecutionChanges) == 0
	}
}

// CheckSignatures runs check, whose inputs must stay unchanged until WaitSignatureChecks.
// A check that runs in the background reports its error there.
func (imp *impl) CheckSignatures(check func() error) error {
	if !imp.inBackground {
		return check()
	}
	result := make(chan error, 1)
	imp.signatureChecks = append(imp.signatureChecks, result)
	go func() { result <- check() }()
	return nil
}

// WaitSignatureChecks waits for all background checks and returns the error of the first one started that failed.
func (imp *impl) WaitSignatureChecks() (err error) {
	if !imp.inBackground {
		return nil
	}
	for _, result := range imp.signatureChecks {
		err = cmp.Or(err, <-result)
	}
	imp.inBackground, imp.signatureChecks = false, nil
	return err
}
