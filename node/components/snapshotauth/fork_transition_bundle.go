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

package snapshotauth

import (
	"context"
	"crypto/ecdsa"
	"fmt"
	"strings"
	"time"

	"github.com/erigontech/erigon/common/crypto"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// CommandForkTransition authorises moving a node onto a fork. The chain
// follows as a path segment, so holding /fork/transition covers every chain
// and a grant naming one covers only that one.
const CommandForkTransition = "/fork/transition"

// ForkTransitionValidity is how long a minted transition stays good. It
// authorises one operational act rather than a standing capability, so it is
// short and reissued per batch.
const ForkTransitionValidity = 24 * time.Hour

// ForkTransitionCommand names the authority to move a node onto one chain.
func ForkTransitionCommand(chainName string) (string, error) {
	name := strings.TrimSpace(chainName)
	if name == "" {
		return "", fmt.Errorf("fork transition: no chain named")
	}
	// A separator would widen the command past the chain it names, which is
	// the one thing binding it to a chain is for.
	if strings.ContainsAny(name, "/ ") {
		return "", fmt.Errorf("fork transition: chain name %q contains a separator", chainName)
	}
	return CommandForkTransition + "/" + name, nil
}

// MintForkTransition issues the bundle an operator presents to debug_setFork.
//
// It is the same shape as any other grant — a chain from a root the node
// trusts, travelling with the logs needed to check it — so a root kept cold
// works here exactly as it does for publishing.
func MintForkTransition(ctx context.Context, rootLog []map[string]any, signer scid.Signer,
	chainName string, expires time.Time) ([]byte, error) {
	command, err := ForkTransitionCommand(chainName)
	if err != nil {
		return nil, err
	}
	state, err := scid.VerifyLog(rootLog)
	if err != nil {
		return nil, fmt.Errorf("fork transition: root log: %w", err)
	}
	now := time.Now()
	return IssueBundle(ctx, rootLog, signer, scid.DIDPrefix+state.SCID,
		[]GrantSpec{{Command: command, Validity: expires.Sub(now)}}, now)
}

// VerifyForkTransition accepts a transition bundle iff it reaches one of the
// node's configured roots and confers the authority to move onto this chain.
//
// Having no root is a refusal, never a pass: an operator who configured none
// has no fork-transition surface rather than an open one.
func VerifyForkTransition(raw []byte, chainName string, roots []ResolvedRoot, at time.Time) error {
	command, err := ForkTransitionCommand(chainName)
	if err != nil {
		return err
	}
	if len(roots) == 0 {
		return fmt.Errorf("fork transition: no trust root configured to check it against")
	}
	bundle, err := ParseBundle(raw)
	if err != nil {
		return err
	}
	verifier := NewVerifier(roots)
	resolve, err := bundle.Resolver(verifier.RootLogs())
	if err != nil {
		return err
	}
	var last error
	for _, root := range verifier.RootDIDs() {
		// Self-issued: the root names itself, so no operator identity has to
		// be wired into the node before a transition can be authorised.
		if _, err := AcceptBundle(bundle.Delegations, []string{root}, root, command, at, resolve, nil); err != nil {
			last = err
			continue
		}
		return nil
	}
	return fmt.Errorf("fork transition: %w", last)
}

// FrozenRoot returns the log and signer of the identity a bare key amounts
// to: one that holds that key and can never rotate.
//
// Configuring a key as a trust root has always meant exactly this, so an
// operator who holds the key can issue under it without first minting an
// identity they would then have to keep.
func FrozenRoot(key *ecdsa.PrivateKey) ([]map[string]any, scid.Signer, error) {
	if key == nil {
		return nil, nil, fmt.Errorf("frozen root: no key")
	}
	g, err := scid.FrozenKey(crypto.CompressPubkey(&key.PublicKey))
	if err != nil {
		return nil, nil, err
	}
	return []map[string]any{g.Doc}, scid.LocalSigner(key), nil
}
