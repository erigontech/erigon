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

package forkchoice

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
)

const (
	payloadAttestationValidationContextCacheSize = 128
	maxConcurrentValidationContextBuilds         = 1
	maxPendingValidationContextBuilds            = int(clparams.PtcSize)
)

var errPayloadAttestationSlotMismatch = errors.New("payload attestation slot does not match block slot")

type payloadAttestationValidationContext struct {
	slot       uint64
	domain     common.Hash
	positions  map[uint64][]int
	publicKeys map[uint64]common.Bytes48
	pq         bool
}

type payloadAttestationContextKey struct {
	root common.Hash
	slot uint64
	head bool
}

type payloadAttestationValidationContexts struct {
	cache          *lru.Cache[payloadAttestationContextKey, *payloadAttestationValidationContext]
	buildAdmission chan struct{}
	mu             sync.Mutex
	builds         map[payloadAttestationContextKey]*payloadAttestationValidationContextBuild
}

type payloadAttestationValidationContextBuild struct {
	done              chan struct{}
	validationContext *payloadAttestationValidationContext
	err               error
	retry             bool
}

func newPayloadAttestationValidationContexts() (*payloadAttestationValidationContexts, error) {
	cache, err := lru.New[payloadAttestationContextKey, *payloadAttestationValidationContext](
		"payload_attestation_validation_contexts",
		payloadAttestationValidationContextCacheSize,
	)
	if err != nil {
		return nil, err
	}
	return &payloadAttestationValidationContexts{
		cache:          cache,
		buildAdmission: make(chan struct{}, maxConcurrentValidationContextBuilds),
		builds:         make(map[payloadAttestationContextKey]*payloadAttestationValidationContextBuild),
	}, nil
}

func (c *payloadAttestationValidationContexts) get(
	ctx context.Context,
	key payloadAttestationContextKey,
	build func() (*payloadAttestationValidationContext, error),
) (*payloadAttestationValidationContext, error) {
	for {
		c.mu.Lock()
		if validationContext, ok := c.cache.Get(key); ok {
			c.mu.Unlock()
			return validationContext, nil
		}
		if current, ok := c.builds[key]; ok {
			c.mu.Unlock()
			validationContext, err, retry := waitForPayloadAttestationValidationContext(ctx, current)
			if retry && ctx.Err() == nil {
				continue
			}
			return validationContext, err
		}
		if err := ctx.Err(); err != nil {
			c.mu.Unlock()
			return nil, err
		}
		if len(c.builds) >= maxPendingValidationContextBuilds {
			c.mu.Unlock()
			return nil, fmt.Errorf("%w: payload attestation validation backlog full", ErrIgnore)
		}
		current := &payloadAttestationValidationContextBuild{done: make(chan struct{})}
		c.builds[key] = current
		c.mu.Unlock()
		return c.build(ctx, key, current, build)
	}
}

func (c *payloadAttestationValidationContexts) build(ctx context.Context, key payloadAttestationContextKey, current *payloadAttestationValidationContextBuild, build func() (*payloadAttestationValidationContext, error)) (*payloadAttestationValidationContext, error) {
	select {
	case c.buildAdmission <- struct{}{}:
	case <-ctx.Done():
		c.complete(key, current, nil, ctx.Err(), true)
		return nil, ctx.Err()
	}
	var validationContext *payloadAttestationValidationContext
	var err error
	var panicValue any
	func() {
		defer func() { panicValue = recover() }()
		validationContext, err = build()
	}()
	<-c.buildAdmission
	if panicValue != nil {
		err = fmt.Errorf("payload attestation validation context build panicked: %v", panicValue)
	}
	if err == nil {
		c.cache.Add(key, validationContext)
	}
	c.complete(key, current, validationContext, err, false)
	if panicValue != nil {
		panic(panicValue)
	}
	return validationContext, err
}

func waitForPayloadAttestationValidationContext(ctx context.Context, build *payloadAttestationValidationContextBuild) (*payloadAttestationValidationContext, error, bool) {
	select {
	case <-build.done:
		return build.validationContext, build.err, build.retry
	case <-ctx.Done():
		return nil, ctx.Err(), false
	}
}

func (c *payloadAttestationValidationContexts) complete(key payloadAttestationContextKey, build *payloadAttestationValidationContextBuild, validationContext *payloadAttestationValidationContext, err error, retry bool) {
	c.mu.Lock()
	build.validationContext = validationContext
	build.err = err
	build.retry = retry
	if c.builds[key] == build {
		delete(c.builds, key)
	}
	close(build.done)
	c.mu.Unlock()
}

func checkPayloadAttestationSlot(slot, blockSlot uint64) error {
	if slot != blockSlot {
		return fmt.Errorf("%w: %w: attestation slot %d, block slot %d", ErrIgnore, errPayloadAttestationSlotMismatch, slot, blockSlot)
	}
	return nil
}

func (f *ForkChoiceStore) payloadAttestationValidationContext(
	ctx context.Context,
	blockRoot common.Hash,
	slot uint64,
) (*payloadAttestationValidationContext, error) {
	key := payloadAttestationContextKey{root: blockRoot}
	voted, err := f.payloadAttestationContexts.get(ctx, key, func() (*payloadAttestationValidationContext, error) {
		var validationContext *payloadAttestationValidationContext
		var buildErr error
		if err := f.ViewStateAtBlockRoot(blockRoot, func(blockState *state.CachingBeaconState) error {
			if buildErr = checkPayloadAttestationSlot(slot, blockState.Slot()); buildErr == nil {
				validationContext, buildErr = buildPayloadAttestationValidationContext(blockState, slot)
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("%w: block state unavailable for root %v: %w", ErrIgnore, blockRoot, err)
		}
		return validationContext, buildErr
	})
	if err != nil {
		return nil, err
	}
	return voted, checkPayloadAttestationSlot(slot, voted.slot)
}

func (f *ForkChoiceStore) payloadAttestationHeadContext(ctx context.Context, slot uint64) (*payloadAttestationValidationContext, error) {
	root, headSlot, err := f.GetHead(nil)
	if err != nil {
		return nil, fmt.Errorf("%w: payload attestation head unavailable: %w", ErrIgnore, err)
	}
	if headSlot == slot {
		return f.payloadAttestationValidationContext(ctx, root, slot)
	}
	key := payloadAttestationContextKey{root: root, slot: slot, head: true}
	return f.payloadAttestationContexts.get(ctx, key, func() (*payloadAttestationValidationContext, error) {
		var head *payloadAttestationValidationContext
		err := f.ViewStateAtBlockRoot(root, func(s *state.CachingBeaconState) error {
			var err error
			head, err = buildPayloadAttestationValidationContext(s, slot)
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("%w: payload attestation head state unavailable: %w", ErrIgnore, err)
		}
		return head, nil
	})
}

func buildPayloadAttestationValidationContext(blockState *state.CachingBeaconState, slot uint64) (*payloadAttestationValidationContext, error) {
	ptc, err := blockState.GetPTC(slot)
	if err != nil {
		return nil, err
	}
	if size := blockState.BeaconConfig().PtcSizeForVersion(blockState.Version()); uint64(len(ptc)) != size {
		return nil, fmt.Errorf("invalid PTC length %d, expected %d", len(ptc), size)
	}
	domain, err := blockState.GetDomain(blockState.BeaconConfig().DomainPtcAttester, state.GetEpochAtSlot(blockState.BeaconConfig(), slot))
	if err != nil {
		return nil, fmt.Errorf("unable to get the domain: %w", err)
	}
	if len(domain) != len(common.Hash{}) {
		return nil, fmt.Errorf("invalid PTC attester domain length %d", len(domain))
	}

	validationContext := &payloadAttestationValidationContext{
		slot:       slot,
		positions:  make(map[uint64][]int, len(ptc)),
		publicKeys: make(map[uint64]common.Bytes48, len(ptc)),
		pq:         blockState.Version() >= clparams.PQVersion,
	}
	copy(validationContext.domain[:], domain)
	for position, validatorIndex := range ptc {
		if validatorIndex >= uint64(blockState.ValidatorLength()) {
			return nil, fmt.Errorf("PTC validator %d is out of range", validatorIndex)
		}
		validationContext.positions[validatorIndex] = append(validationContext.positions[validatorIndex], position)
		if _, ok := validationContext.publicKeys[validatorIndex]; ok {
			continue
		}
		validator, err := blockState.ValidatorForValidatorIndex(int(validatorIndex))
		if err != nil {
			return nil, fmt.Errorf("failed to get PTC validator %d: %w", validatorIndex, err)
		}
		validationContext.publicKeys[validatorIndex] = validator.PublicKey()
	}
	return validationContext, nil
}

func (c *payloadAttestationValidationContext) ptcPositions(msg *cltypes.PayloadAttestationMessage) ([]int, error) {
	if err := checkPayloadAttestationSlot(msg.Data.Slot, c.slot); err != nil {
		return nil, err
	}
	positions, ok := c.positions[msg.ValidatorIndex]
	if !ok {
		return nil, fmt.Errorf("validator %d is not in PTC for slot %d", msg.ValidatorIndex, msg.Data.Slot)
	}
	return positions, nil
}

func (c *payloadAttestationValidationContext) validateSignature(ctx context.Context, msg *cltypes.PayloadAttestationMessage, verifySignature PayloadAttestationSignatureVerifier) error {
	signingRoot, err := fork.ComputeSigningRoot(msg.Data, c.domain[:])
	if err != nil {
		return fmt.Errorf("unable to get signing root: %w", err)
	}
	publicKey := c.publicKeys[msg.ValidatorIndex]
	if c.pq {
		return pq.XMSSVerify(state.RequestXMSSPubkey(publicKey), pq.SigningMessage(signingRoot), msg.XMSSSignature)
	}
	if verifySignature != nil {
		if err := verifySignature(ctx, msg.Signature[:], signingRoot[:], publicKey[:]); err != nil {
			return fmt.Errorf("error while validating signature: %w", err)
		}
		return nil
	}
	valid, err := bls.VerifyAggregate(msg.Signature[:], signingRoot[:], [][]byte{publicKey[:]})
	if err != nil {
		return fmt.Errorf("error while validating signature: %w", err)
	}
	if !valid {
		return errors.New("invalid payload attestation signature")
	}
	return nil
}
