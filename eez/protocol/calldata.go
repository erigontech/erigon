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

package protocol

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/erigontech/erigon/execution/abi"
)

// ErrSelector reports calldata of another function.
var ErrSelector = errors.New("unexpected selector")

// The decoders apply Solidity's acceptance rules: offsets may point anywhere
// in bounds and bytes after the arguments are ignored. The registry accepts
// any such encoding and anyone may resubmit a batch that does not bind its
// sender, so rejecting a non-canonical one would let a third party stall the
// follower. Aliased offsets can expand the result well beyond len(input);
// decode only calldata of executed transactions, which the gas spent hashing
// every entry bounds, or use DecodePostAndVerifyBatchWithin or the
// DecodeCanonical functions.

// DecodePostAndVerifyBatch decodes postAndVerifyBatch calldata.
func DecodePostAndVerifyBatch(input []byte) (*ProofSystemBatch, error) {
	return decodeBatch(input, unbounded)
}

func decodeBatch(input []byte, limit int) (*ProofSystemBatch, error) {
	var b ProofSystemBatch
	if err := decodeCall(postAndVerifyBatchMethod, input, &b, limit); err != nil {
		return nil, err
	}
	if err := b.validate(); err != nil {
		return nil, fmt.Errorf("postAndVerifyBatch: %w", err)
	}
	return &b, nil
}

// DecodePostAndVerifyBatchWithin is DecodePostAndVerifyBatch for calldata no
// executed transaction bounds: before decoding, it refuses calldata whose
// value has a canonical encoding longer than limit.
func DecodePostAndVerifyBatchWithin(input []byte, limit int) (*ProofSystemBatch, error) {
	return decodeBatch(input, limit)
}

// EncodePostAndVerifyBatch returns the canonical postAndVerifyBatch calldata.
func EncodePostAndVerifyBatch(b *ProofSystemBatch) ([]byte, error) {
	if err := b.validate(); err != nil {
		return nil, fmt.Errorf("postAndVerifyBatch: %w", err)
	}
	return encodeCall(postAndVerifyBatchMethod, *b)
}

// DecodeLoadExecutionTable decodes loadExecutionTable calldata.
func DecodeLoadExecutionTable(input []byte) (*L2ExecutionTable, error) {
	return decodeTable(loadExecutionTableMethod, input, unbounded)
}

// EncodeLoadExecutionTable returns the canonical loadExecutionTable calldata.
func EncodeLoadExecutionTable(t *L2ExecutionTable) ([]byte, error) {
	return encodeTable(loadExecutionTableMethod, t)
}

// DecodeExecuteIncomingCrossChainCall decodes executeIncomingCrossChainCall
// calldata.
func DecodeExecuteIncomingCrossChainCall(input []byte) (*L2ExecutionTable, error) {
	return decodeTable(executeIncomingCrossChainCallMethod, input, unbounded)
}

// EncodeExecuteIncomingCrossChainCall returns the canonical
// executeIncomingCrossChainCall calldata.
func EncodeExecuteIncomingCrossChainCall(t *L2ExecutionTable) ([]byte, error) {
	return encodeTable(executeIncomingCrossChainCallMethod, t)
}

// ErrNotCanonical reports calldata that is not the canonical encoding of its
// arguments.
var ErrNotCanonical = errors.New("not canonical")

// DecodeCanonicalPostAndVerifyBatch decodes postAndVerifyBatch calldata that
// is exactly the canonical encoding of its argument.
func DecodeCanonicalPostAndVerifyBatch(input []byte) (*ProofSystemBatch, error) {
	return decodeCanonical(postAndVerifyBatchMethod, input, decodeBatch, EncodePostAndVerifyBatch)
}

// DecodeCanonicalLoadExecutionTable decodes loadExecutionTable calldata that
// is exactly the canonical encoding of its arguments.
func DecodeCanonicalLoadExecutionTable(input []byte) (*L2ExecutionTable, error) {
	return decodeCanonical(loadExecutionTableMethod, input, tableOf(loadExecutionTableMethod), EncodeLoadExecutionTable)
}

// DecodeCanonicalExecuteIncomingCrossChainCall decodes
// executeIncomingCrossChainCall calldata that is exactly the canonical
// encoding of its arguments.
func DecodeCanonicalExecuteIncomingCrossChainCall(input []byte) (*L2ExecutionTable, error) {
	return decodeCanonical(executeIncomingCrossChainCallMethod, input, tableOf(executeIncomingCrossChainCallMethod), EncodeExecuteIncomingCrossChainCall)
}

// decodeCanonical decodes input if it re-encodes to itself. The canonical
// encoding of its value is then input, so a larger value is refused before it
// is decoded.
func decodeCanonical[T any](m abi.Method, input []byte, decode func([]byte, int) (T, error), encode func(T) ([]byte, error)) (T, error) {
	var zero T
	v, err := decode(input, len(input)-4)
	if errors.Is(err, errSizeLimit) {
		return zero, fmt.Errorf("%w: %w", ErrNotCanonical, err)
	}
	if err != nil {
		return zero, err
	}
	if enc, err := encode(v); err != nil || !bytes.Equal(enc, input) {
		return zero, fmt.Errorf("%s: %w", m.Name, ErrNotCanonical)
	}
	return v, nil
}

// EncodeBatch returns abi.encode(b), the argument of postAndVerifyBatch(b):
// a composition's batch as compose.v1 carries it.
func EncodeBatch(b *ProofSystemBatch) ([]byte, error) {
	enc, err := EncodePostAndVerifyBatch(b)
	if err != nil {
		return nil, err
	}
	return enc[4:], nil
}

// DecodeCanonicalBatch decodes abi.encode(b) that is exactly the canonical
// encoding of b.
func DecodeCanonicalBatch(enc []byte) (*ProofSystemBatch, error) {
	return DecodeCanonicalPostAndVerifyBatch(slices.Concat(postAndVerifyBatchMethod.ID, enc))
}

// DecodeCanonicalExecutionEntry decodes abi.encode(e) that is exactly the
// canonical encoding of e.
func DecodeCanonicalExecutionEntry(enc []byte) (*ExecutionEntry, error) {
	var e ExecutionEntry
	err := decodeArgs("execution entry", executionEntryArgs, enc, &e, len(enc))
	if errors.Is(err, errSizeLimit) {
		return nil, fmt.Errorf("%w: %w", ErrNotCanonical, err)
	}
	if err != nil {
		return nil, err
	}
	if re, err := EncodeExecutionEntry(&e); err != nil || !bytes.Equal(re, enc) {
		return nil, fmt.Errorf("execution entry: %w", ErrNotCanonical)
	}
	return &e, nil
}

// DecodeCanonicalExecutionEntries decodes abi.encode(es), a non-empty
// ExecutionEntry[], that is exactly the canonical encoding of es.
func DecodeCanonicalExecutionEntries(enc []byte) ([]ExecutionEntry, error) {
	var es []ExecutionEntry
	err := decodeArgs("execution entries", executionEntriesArgs, enc, &es, len(enc))
	if errors.Is(err, errSizeLimit) {
		return nil, fmt.Errorf("%w: %w", ErrNotCanonical, err)
	}
	if err != nil {
		return nil, err
	}
	if len(es) == 0 {
		return nil, errors.New("execution entries: none")
	}
	if re, err := EncodeExecutionEntries(es); err != nil || !bytes.Equal(re, enc) {
		return nil, fmt.Errorf("execution entries: %w", ErrNotCanonical)
	}
	return es, nil
}

func tableOf(m abi.Method) func([]byte, int) (*L2ExecutionTable, error) {
	return func(input []byte, limit int) (*L2ExecutionTable, error) { return decodeTable(m, input, limit) }
}

func decodeTable(m abi.Method, input []byte, limit int) (*L2ExecutionTable, error) {
	var t L2ExecutionTable
	if err := decodeCall(m, input, &t, limit); err != nil {
		return nil, err
	}
	if err := t.validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", m.Name, err)
	}
	return &t, nil
}

func encodeTable(m abi.Method, t *L2ExecutionTable) ([]byte, error) {
	if err := t.validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", m.Name, err)
	}
	return encodeCall(m, t.Entries, t.StaticEntries)
}

// unbounded is the limit of a decoding that does not measure its input.
const unbounded = math.MaxInt

// decodeCall decodes input into out, refusing, before decoding, a value whose
// canonical encoding is longer than limit.
func decodeCall(m abi.Method, input []byte, out any, limit int) error {
	if len(input) < 4 || !bytes.Equal(input[:4], m.ID) {
		return fmt.Errorf("%s: %w", m.Name, ErrSelector)
	}
	return decodeArgs(m.Name, m.Inputs, input[4:], out, limit)
}

// decodeArgs decodes data, args' encoding, into out, refusing, before
// decoding, a value whose canonical encoding is longer than limit.
func decodeArgs(name string, args abi.Arguments, data []byte, out any, limit int) error {
	if limit != unbounded {
		if err := checkSize(args, data, limit); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	// Decoded byte strings alias the buffer they are decoded from.
	values, err := args.Unpack(bytes.Clone(data))
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if err := args.Copy(out, values); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

func encodeCall(m abi.Method, args ...any) ([]byte, error) {
	enc, err := m.Inputs.Pack(args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", m.Name, err)
	}
	return append(slices.Clone(m.ID), enc...), nil
}
