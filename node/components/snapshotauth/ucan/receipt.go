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

import (
	"context"
	"crypto/rand"
	"fmt"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// ReceiptCommand is what a receipt invokes. A receipt is the executor's
// assertion, made on its own authority, that a Task ran with a given result.
const ReceiptCommand = "/ucan/assert/receipt"

// Result is exactly one of OK and Error.
type Result struct {
	OK    any
	Error any
}

type Receipt struct {
	Executor string
	Ran      string // the Task's CID
	Out      Result
	Expires  *int64 // how long the executor upholds it; nil for ever
}

// TaskCID names the work an invocation asks for: its subject, command,
// arguments and nonce, so that every request for the same work names it alike.
func TaskCID(inv *Invocation) (string, error) {
	enc, err := deterministic()
	if err != nil {
		return "", err
	}
	args := inv.Args
	if args == nil {
		args = map[string]any{}
	}
	nonce := inv.Nonce
	if nonce == nil {
		nonce = []byte{}
	}
	b, err := enc.Marshal(map[string]any{"sub": inv.Subject, "cmd": inv.Command, "args": args, "nonce": nonce})
	if err != nil {
		return "", err
	}
	sum, err := mh.Sum(b, mh.SHA2_256, -1)
	if err != nil {
		return "", err
	}
	return cid.NewCidV1(cid.DagCBOR, sum).String(), nil
}

func SealReceipt(ctx context.Context, executor string, signer scid.Signer, ran string, out Result, expires *int64) ([]byte, error) {
	outArg, err := out.arg()
	if err != nil {
		return nil, err
	}
	ranLink, err := link(ran)
	if err != nil {
		return nil, fmt.Errorf("ucan receipt: ran: %w", err)
	}
	nonce := make([]byte, 12)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return SealInvocation(ctx, &Invocation{
		Issuer: executor, Subject: executor, Command: ReceiptCommand,
		Args: map[string]any{"ran": ranLink, "out": outArg}, Nonce: nonce, Expires: expires,
	}, signer)
}

// VerifyReceipt checks a receipt against the executor's authorities at the
// given moment.
func VerifyReceipt(raw []byte, authorities [][]byte, at time.Time) (*Receipt, error) {
	inv, err := VerifyInvocation(raw, authorities, at)
	if err != nil {
		return nil, err
	}
	if inv.Command != ReceiptCommand {
		return nil, fmt.Errorf("ucan receipt: invokes %s", inv.Command)
	}
	if inv.Issuer != inv.Subject || len(inv.Proofs) != 0 || inv.Audience != "" {
		return nil, fmt.Errorf("ucan receipt: not issued by the executor on its own authority")
	}
	ranTag, ok := inv.Args["ran"].(cbor.Tag)
	if !ok {
		return nil, fmt.Errorf("ucan receipt: ran is not a link")
	}
	ran, err := cidOfLink(ranTag)
	if err != nil {
		return nil, fmt.Errorf("ucan receipt: ran: %w", err)
	}
	outArg, ok := inv.Args["out"].(map[string]any)
	if !ok || len(outArg) != 1 {
		return nil, fmt.Errorf("ucan receipt: out is not one of ok and error")
	}
	r := &Receipt{Executor: inv.Issuer, Ran: ran.String(), Expires: inv.Expires}
	if v, ok := outArg["ok"]; ok {
		r.Out.OK = v
	} else if v, ok := outArg["error"]; ok {
		r.Out.Error = v
	} else {
		return nil, fmt.Errorf("ucan receipt: out is not one of ok and error")
	}
	return r, nil
}

func (r Result) arg() (map[string]any, error) {
	switch {
	case r.OK != nil && r.Error == nil:
		return map[string]any{"ok": r.OK}, nil
	case r.Error != nil && r.OK == nil:
		return map[string]any{"error": r.Error}, nil
	default:
		return nil, fmt.Errorf("ucan receipt: a result is exactly one of ok and error")
	}
}
