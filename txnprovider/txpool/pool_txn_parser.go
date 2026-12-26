// Copyright 2021 The Erigon Authors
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

package txpool

import (
	"bytes"
	"errors"
	"fmt"

	goethkzg "github.com/crate-crypto/go-eth-kzg"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

const (
	LegacyTxnType     byte = 0
	AccessListTxnType byte = 1 // EIP-2930
	DynamicFeeTxnType byte = 2 // EIP-1559
	BlobTxnType       byte = 3 // EIP-4844
	SetCodeTxnType    byte = 4 // EIP-7702
	FrameTxnType      byte = 6 // EIP-8141
)

var (
	ErrParseTxn  = fmt.Errorf("%w transaction", rlp.ErrParse)
	ErrRejected  = errors.New("rejected")
	ErrRlpTooBig = errors.New("txn rlp too big")
)

// TxnParseContext is object that is required to parse transactions and turn transaction payload into TxnSlot objects
// usage of TxContext helps avoid extra memory allocations
type TxnParseContext struct {
	validateRlp     func([]byte) error
	chainID         uint256.Int
	signer          *types.Signer // cached signer for sender recovery (non-malleable)
	malleableSigner *types.Signer // cached signer that accepts pre-EIP-2 malleable signatures
	bytesReader     bytes.Reader  // reusable reader to avoid allocation per parse
	innerTxBuf      []byte        // reusable buffer for blob wrapper inner tx bytes
	withSender      bool
	allowPreEip2s   bool // Allow s > secp256k1n/2; see EIP-2
	chainIDRequired bool
	poolRules       bool
	rejectPrefix    func(common.Hash)
	senderCache     *types.SenderCache
}

func NewTxnParseContext(chainID uint256.Int) *TxnParseContext {
	if chainID.IsZero() {
		panic("wrong chainID")
	}
	ctx := &TxnParseContext{
		withSender: true,
	}

	// behave as of London enabled
	ctx.chainID.Set(&chainID)
	ctx.signer = types.LatestSignerForChainID(&chainID)

	malleable := *ctx.signer
	malleable.SetMalleable(true)
	ctx.malleableSigner = &malleable

	return ctx
}

// Set the RLP validate function
func (ctx *TxnParseContext) ValidateRLP(f func(txnRlp []byte) error) { ctx.validateRlp = f }

// RejectPrefix registers a callback for frame prefix policy rejections.
// It receives the transaction hash and runs only when pool rules are enabled.
func (ctx *TxnParseContext) RejectPrefix(f func(common.Hash)) { ctx.rejectPrefix = f }

// Set the with sender flag
func (ctx *TxnParseContext) WithSender(v bool) { ctx.withSender = v }

func (ctx *TxnParseContext) recoverSender(txn types.Transaction, hash common.Hash, sender []byte) error {
	signer := ctx.signer
	if ctx.allowPreEip2s && txn.Type() == types.LegacyTxType {
		signer = ctx.malleableSigner
	}
	if txn.Type() == FrameTxnType {
		// The hash of the encoding is not the hash of a frame transaction.
		hash = txn.Hash()
	}
	addr, err := ctx.senderCache.RecoverHashed(signer, txn, hash)
	if err != nil {
		return fmt.Errorf("%w: %w: recovering sender from signature: %w", ErrRejected, ErrParseTxn, err)
	}
	txn.SetSender(addr)
	addrBytes := addr.Value()
	copy(sender, addrBytes[:])
	return nil
}

// Set the AllowPreEIP2s flag
func (ctx *TxnParseContext) WithAllowPreEip2s(v bool) { ctx.allowPreEip2s = v }

// Set ChainID-Required flag in the Parse context and return it
func (ctx *TxnParseContext) ChainIDRequired() *TxnParseContext {
	ctx.chainIDRequired = true
	return ctx
}

func (ctx *TxnParseContext) WithPoolRules() *TxnParseContext {
	ctx.poolRules = true
	return ctx
}

func (ctx *TxnParseContext) WithSenderCache(senders *types.SenderCache) *TxnParseContext {
	ctx.senderCache = senders
	return ctx
}

// decodeTxn decodes a transaction from raw bytes using the reusable bytes.Reader
// on the context to avoid per-call allocations. It dispatches to the right
// transaction type's DecodeRLP directly instead of going through
// UnmarshalTransactionFromBinary (which creates a second bytes.Reader + stream
// for typed txns).
func (ctx *TxnParseContext) decodeTxn(txBytes []byte, legacy bool) (types.Transaction, error) {
	var txn types.Transaction

	// Only an outer RLP list denotes a legacy transaction. An RLP string must
	// contain a typed transaction, even if its contents look like a legacy list.
	if legacy {
		ctx.bytesReader.Reset(txBytes)
		s := rlp.NewStreamFromPool(&ctx.bytesReader, uint64(len(txBytes)))
		defer rlp.PutStream(s)
		legacy := &types.LegacyTx{}
		if err := legacy.DecodeRLP(s); err != nil {
			return nil, err
		}
		return legacy, nil
	}

	// Typed transactions: type byte + RLP body
	switch txBytes[0] {
	case AccessListTxnType:
		txn = &types.AccessListTx{}
	case DynamicFeeTxnType:
		txn = &types.DynamicFeeTransaction{}
	case BlobTxnType:
		txn = &types.BlobTx{}
	case SetCodeTxnType:
		txn = &types.SetCodeTransaction{}
	case FrameTxnType:
		txn = &types.FrameTransaction{}
	default:
		return nil, fmt.Errorf("unknown transaction type: %d", txBytes[0])
	}

	ctx.bytesReader.Reset(txBytes[1:]) // skip type byte
	s := rlp.NewStreamFromPool(&ctx.bytesReader, uint64(len(txBytes)-1))
	defer rlp.PutStream(s)
	if err := txn.DecodeRLP(s); err != nil {
		return nil, err
	}
	if s.Remaining() != 0 {
		return nil, fmt.Errorf("trailing bytes after transaction")
	}
	switch tx := txn.(type) {
	case *types.BlobTx:
		if len(tx.BlobVersionedHashes) == 0 {
			return nil, types.ErrBlobTxnEmptyBlobs
		}
	case *types.FrameTransaction:
		// Classify invalid nonce fields as malformed gossip before checking pool policy.
		if err := tx.ValidateNonce(); err != nil {
			return nil, err
		}
	}
	return txn, nil
}

func PeekTransactionType(serialized []byte) (byte, error) {
	dataPos, _, legacy, err := rlp.Prefix(serialized, 0)
	if err != nil {
		return LegacyTxnType, fmt.Errorf("%w: size Prefix: %s", ErrParseTxn, err) //nolint
	}
	if legacy {
		return LegacyTxnType, nil
	}
	return serialized[dataPos], nil
}

// ParseTransaction decodes and validates the transaction at pos, fills slot, and optionally recovers its sender.
// When wrappedWithBlobs is set, type-3 transactions and frame transactions with blobs must
// include their sidecar (blobs, commitments, and proofs).
// See https://eips.ethereum.org/EIPS/eip-4844#networking for the type-3 network format.
//
// On success, p is the offset just past the transaction in payload. Packet parsing also needs
// this offset on ErrRejected so it can continue with the next transaction.
// The txpool RPC reports INVALID if the rejection also wraps ErrParseTxn.
func (ctx *TxnParseContext) ParseTransaction(payload []byte, pos int, slot *TxnSlot, sender []byte, hasEnvelope, wrappedWithBlobs bool, validateHash func([]byte) error) (p int, err error) {
	return ctx.parseTransaction(payload, pos, slot, sender, txnParseOptions{
		hasEnvelope:      hasEnvelope,
		wrappedWithBlobs: wrappedWithBlobs,
		validateHash:     validateHash,
	})
}

type txnParseOptions struct {
	hasEnvelope             bool
	wrappedWithBlobs        bool
	mined                   bool
	validateHash            func([]byte) error
	remainingAuthorizations *int
}

func (ctx *TxnParseContext) parseTransaction(
	payload []byte, pos int, slot *TxnSlot, sender []byte, opts txnParseOptions,
) (p int, err error) {
	if len(payload) == 0 {
		return 0, fmt.Errorf("%w: empty rlp", ErrParseTxn)
	}
	if ctx.withSender && len(sender) != length.Addr {
		return 0, fmt.Errorf("%w: expect sender buffer of len %d", ErrParseTxn, length.Addr)
	}

	// Step 1: Determine transaction boundaries in the payload.
	// Legacy transactions have list prefix, EIP-2718 typed transactions have string prefix.
	dataPos, dataLen, legacy, err := rlp.Prefix(payload, pos)
	if err != nil {
		return 0, fmt.Errorf("%w: size Prefix: %s", ErrParseTxn, err) //nolint
	}
	if dataLen == 0 {
		return 0, fmt.Errorf("%w: transaction must be either 1 list or 1 string", ErrParseTxn)
	}
	if dataLen == 1 && !legacy {
		if opts.hasEnvelope {
			return 0, fmt.Errorf("%w: expected envelope in the payload, got %x", ErrParseTxn, payload[dataPos:dataPos+dataLen])
		}
	}

	// Extract the raw transaction bytes and compute the end position.
	// Detect actual envelope from the RLP prefix: dataPos > pos means a multi-byte
	// string prefix wraps the typed transaction bytes.
	var txBytes []byte
	switch {
	case legacy:
		// Legacy tx: full RLP list
		txBytes = payload[pos : dataPos+dataLen]
		p = dataPos + dataLen
	case dataPos > pos:
		// Typed tx with RLP string envelope: inner bytes are the binary encoding
		txBytes = payload[dataPos : dataPos+dataLen]
		p = dataPos + dataLen
	default:
		// Typed tx without envelope: type byte at pos, followed by RLP list
		var listPos, listLen int
		listPos, listLen, err = rlp.ParseList(payload, pos+1)
		if err != nil {
			return 0, fmt.Errorf("%w: typed tx list: %s", ErrParseTxn, err) //nolint
		}
		txBytes = payload[pos : listPos+listLen]
		p = listPos + listLen
	}

	// Step 2: Validate RLP if configured.
	if ctx.validateRlp != nil {
		err = ctx.validateRlp(txBytes)
		if err != nil {
			return 0, err
		}
	}
	if opts.remainingAuthorizations != nil && txBytes[0] == SetCodeTxnType {
		count := types.SetCodeAuthorizationCount(txBytes)
		if count > *opts.remainingAuthorizations {
			return p, ErrRejected
		}
		*opts.remainingAuthorizations -= count
	}

	// Step 3: Decode the transaction using standard types.
	// Parse type-3 and frame wrappers separately. Only the inner transaction body
	// goes through the standard decoder.
	var txn types.Transaction
	var innerTxBytes []byte // only set for wrapped blob txns
	wrapped := !legacy && txBytes[0] == BlobTxnType && opts.wrappedWithBlobs
	if !legacy && txBytes[0] == FrameTxnType && opts.wrappedWithBlobs {
		var bodyPos, bodyLen int
		bodyPos, bodyLen, err = rlp.ParseList(txBytes, 1)
		if err != nil || bodyLen == 0 {
			return 0, fmt.Errorf("%w: invalid frame transaction body", ErrParseTxn)
		}
		wrapped = txBytes[bodyPos] >= 0xc0
	}
	if wrapped {
		// Structure: type_byte || rlp([ rlp(tx_body), [wrapper_version], blobs, commitments, proofs ])
		var wrapperListPos, wrapperListLen int
		wrapperListPos, wrapperListLen, err = rlp.ParseList(txBytes, 1)
		if err != nil {
			return 0, fmt.Errorf("%w: blob wrapper list: %s", ErrParseTxn, err) //nolint
		}
		if wrapperListPos+wrapperListLen != len(txBytes) {
			return 0, fmt.Errorf("%w: trailing bytes after blobs wrapper", ErrParseTxn)
		}

		// Parse the inner tx_payload_body (first element of the wrapper list).
		var innerBodyPos, innerBodyLen int
		innerBodyPos, innerBodyLen, err = rlp.ParseList(txBytes, wrapperListPos)
		if err != nil {
			return 0, fmt.Errorf("%w: blob tx body in wrapper: %s", ErrParseTxn, err) //nolint
		}
		// innerTxBytes = type_byte + rlp_list(tx_body)
		// The body RLP (with its list prefix) starts at wrapperListPos.
		innerLen := 1 + innerBodyPos + innerBodyLen - wrapperListPos
		if cap(ctx.innerTxBuf) < innerLen {
			ctx.innerTxBuf = make([]byte, innerLen)
		}
		innerTxBytes = ctx.innerTxBuf[:innerLen]
		innerTxBytes[0] = txBytes[0]
		copy(innerTxBytes[1:], txBytes[wrapperListPos:innerBodyPos+innerBodyLen])

		// Decode only the inner tx (no blobs/commitments/proofs).
		txn, err = ctx.decodeTxn(innerTxBytes, false)
		if err != nil {
			return 0, fmt.Errorf("%w: %s", ErrParseTxn, err) //nolint
		}
		// The hash covers only the inner tx, so a known txn is rejected before its blobs are copied.
		slot.IDHash = crypto.Keccak256Hash(innerTxBytes)
		if opts.validateHash != nil {
			err = opts.validateHash(slot.IDHash[:])
			if err != nil {
				return p, err
			}
		}
		// Blobs outlive the payload (often a whole p2p message), so they must not alias it.
		txBytes = bytes.Clone(txBytes)

		// Now parse the remaining wrapper elements: [wrapper_version], blobs, commitments, proofs.
		wp := innerBodyPos + innerBodyLen // position after inner tx body

		// Check for optional wrapper_version byte.
		proofsPerBlob := 1
		var dvLen int
		_, dvLen, err = rlp.ParseString(txBytes, wp)
		if err == nil && dvLen == 1 {
			if txBytes[wp] != 0x01 {
				return 0, fmt.Errorf("%w: invalid wrapper version: expected 1, got %d", ErrParseTxn, txBytes[wp])
			}
			wp++
			proofsPerBlob = int(params.CellsPerExtBlob)
		}

		if txn.Type() == FrameTxnType && (proofsPerBlob != int(params.CellsPerExtBlob) || len(txn.GetBlobHashes()) == 0) {
			return 0, fmt.Errorf("%w: frame blobs require a nonempty version 1 wrapper", ErrParseTxn)
		}

		// Parse blobs list (slices point into the cloned txBytes).
		var blobListPos, blobListLen int
		blobListPos, blobListLen, err = rlp.ParseList(txBytes, wp)
		if err != nil {
			return 0, fmt.Errorf("%w: blobs len: %s", ErrParseTxn, err) //nolint
		}
		blobPos := blobListPos
		blobIdx := 0
		for blobPos < blobListPos+blobListLen {
			slot.BlobBundles = append(slot.BlobBundles, PoolBlobBundle{})
			blobPos, err = rlp.StringOfLen(txBytes, blobPos, params.BlobSize)
			if err != nil {
				return 0, fmt.Errorf("%w: blob: %s", ErrParseTxn, err) //nolint
			}
			slot.BlobBundles[blobIdx].Blob = txBytes[blobPos : blobPos+params.BlobSize]
			blobPos += params.BlobSize
			blobIdx++
		}
		if blobPos != blobListPos+blobListLen {
			return 0, fmt.Errorf("%w: extraneous space in blobs", ErrParseTxn)
		}
		wp = blobPos

		// Parse commitments list.
		var commitListPos, commitListLen int
		commitListPos, commitListLen, err = rlp.ParseList(txBytes, wp)
		if err != nil {
			return 0, fmt.Errorf("%w: commitments len: %s", ErrParseTxn, err) //nolint
		}
		commitPos := commitListPos
		blobIdx = 0
		for commitPos < commitListPos+commitListLen {
			if blobIdx >= len(slot.BlobBundles) {
				return 0, fmt.Errorf("%w: more commitments than blobs (%d > %d)", ErrParseTxn, blobIdx+1, len(slot.BlobBundles))
			}
			commitPos, err = rlp.StringOfLen(txBytes, commitPos, 48)
			if err != nil {
				return 0, fmt.Errorf("%w: commitment: %s", ErrParseTxn, err) //nolint
			}
			var commitment goethkzg.KZGCommitment
			copy(commitment[:], txBytes[commitPos:commitPos+48])
			slot.BlobBundles[blobIdx].Commitment = commitment
			commitPos += 48
			blobIdx++
		}
		if blobIdx != len(slot.BlobBundles) {
			return 0, fmt.Errorf("%w: fewer commitments than blobs (%d < %d)", ErrParseTxn, blobIdx, len(slot.BlobBundles))
		}
		if commitPos != commitListPos+commitListLen {
			return 0, fmt.Errorf("%w: extraneous space in commitments", ErrParseTxn)
		}
		wp = commitPos

		// Parse proofs list.
		var proofListPos, proofListLen int
		proofListPos, proofListLen, err = rlp.ParseList(txBytes, wp)
		if err != nil {
			return 0, fmt.Errorf("%w: proofs len: %s", ErrParseTxn, err) //nolint
		}
		proofPos := proofListPos
		proofsList := make([]goethkzg.KZGProof, 0, proofsPerBlob*len(slot.BlobBundles))
		for proofPos < proofListPos+proofListLen {
			proofPos, err = rlp.StringOfLen(txBytes, proofPos, 48)
			if err != nil {
				return 0, fmt.Errorf("%w: proof: %s", ErrParseTxn, err) //nolint
			}
			var proof goethkzg.KZGProof
			copy(proof[:], txBytes[proofPos:proofPos+48])
			proofsList = append(proofsList, proof)
			proofPos += 48
		}
		if len(proofsList) != proofsPerBlob*len(slot.BlobBundles) {
			return 0, fmt.Errorf("%w: unexpected proofs len=%d expected=%d", ErrParseTxn, len(proofsList), proofsPerBlob*len(slot.BlobBundles))
		}
		for blobIdx = 0; blobIdx < len(slot.BlobBundles); blobIdx++ {
			slot.BlobBundles[blobIdx].Proofs = proofsList[blobIdx*proofsPerBlob : (blobIdx+1)*proofsPerBlob]
		}
		if proofPos != proofListPos+proofListLen {
			return 0, fmt.Errorf("%w: extraneous space in proofs", ErrParseTxn)
		}
		wp = proofPos

		if wp != wrapperListPos+wrapperListLen {
			return 0, fmt.Errorf("%w: extraneous elements in blobs wrapper", ErrParseTxn)
		}
	} else {
		txn, err = ctx.decodeTxn(txBytes, legacy)
		if err != nil {
			return 0, fmt.Errorf("%w: %s", ErrParseTxn, err) //nolint
		}
	}

	// Step 4: Validate chain ID for all transaction types.
	// For legacy txns, GetChainID() derives chain ID from V (returns zero for pre-EIP-155
	// unprotected txns, which is valid — chainIDRequired only applies to typed txns).
	chainID := txn.GetChainID()
	if chainID.IsZero() {
		if !legacy && ctx.chainIDRequired {
			return 0, fmt.Errorf("%w: chainID is required", ErrParseTxn)
		}
	} else if !chainID.Eq(&ctx.chainID) {
		return 0, fmt.Errorf("%w: %s, %s (expected %s)", ErrParseTxn, "invalid chainID", chainID, &ctx.chainID)
	}

	// Step 5: Store the decoded transaction and compute its ID if it has no wrapper.
	// Wrapped transactions already have the inner transaction's ID from step 3.
	slot.Txn = txn
	slot.AuthAndNonces = nil
	if innerTxBytes == nil {
		slot.IDHash = crypto.Keccak256Hash(txBytes)
		if opts.validateHash != nil {
			err = opts.validateHash(slot.IDHash[:])
			if err != nil {
				return p, err
			}
		}
	}

	if frame, ok := txn.(*types.FrameTransaction); ok {
		if ctx.poolRules {
			if err := protocol.ValidateFrameTransactionPrefix(frame); err != nil {
				if ctx.rejectPrefix != nil {
					ctx.rejectPrefix(slot.IDHash)
				}
				return p, fmt.Errorf("%w: %w: %w", ErrRejected, ErrParseTxn, err)
			}
		}
		// Execution already verified mined frames. Verify unwound frames here
		// so restoration can reuse the result while holding the pool lock.
		if !opts.mined {
			if err := frame.Validate(); err != nil {
				return 0, fmt.Errorf("%w: %w", ErrParseTxn, err)
			}
		}
		if opts.wrappedWithBlobs && frame.GetBlobGas() > 0 && !wrapped {
			return 0, fmt.Errorf("%w: missing frame blob sidecar", ErrParseTxn)
		}
	}

	// Step 6: Keep the encoded transaction for gossip and its size for selection after a flush.
	slot.Rlp = txBytes
	slot.Size = uint32(len(txBytes))

	// Step 7: Populate fields that are kept on TxnSlot.
	slot.Nonce = txn.GetNonce()

	// Step 8: Recover sender if needed.
	if ctx.withSender {
		return p, ctx.recoverSender(slot.Txn, slot.IDHash, sender)
	}

	return p, nil
}

type AuthAndNonce struct {
	authority common.Address
	nonce     uint64
}

// PoolBlobBundle holds a single blob's data for the GetBlobs API.
type PoolBlobBundle struct {
	Commitment goethkzg.KZGCommitment
	Blob       []byte
	Proofs     []goethkzg.KZGProof // Can be 1 or more Proofs/CellProofs
	Cells      *[goethkzg.CellsPerExtBlob]*goethkzg.Cell
}

// TxnSlot holds an unwrapped transaction and its pool metadata.
// Txn must be non-nil except in the B-tree search sentinel (SenderID and Nonce)
// and deletion records for rows rejected on reload (IDHash and SenderID).
//
// A flush moves ordinary transaction encodings to the database for lookup by hash
// and keeps blob wrappers in memory for gossip and reorgs.
type TxnSlot struct {
	Txn      types.Transaction // Sidecars for type-3 and frame transactions are stored in BlobBundles
	Rlp      []byte            // Encoded transaction. Pooled transactions with blobs include the sidecar. Block notifications carry only the body.
	SenderID uint64            // SenderID - require external mapping to it's address
	Nonce    uint64            // Nonce of the transaction (kept as field for btree search sentinel)
	IDHash   [32]byte          // Keccak-256 of the encoding without sidecars: the ID in the pool and for peers. A frame transaction's Txn.Hash() differs from it and is shared by copies with other proof bytes
	Traced   bool              // Whether transaction needs to be traced throughout transaction pool code and generate debug printing
	Size     uint32            // Byte length of the original Rlp, including any sidecar it carried. Stays valid after Rlp is cleared.

	BlobBundles []PoolBlobBundle // Parsed blob bytes share the slot's copy of the network wrapper in Rlp.

	// AuthAndNonces caches recovered authority/nonce pairs; nil means not recovered.
	// Invalid tuples and authorizations for other chains are omitted.
	// Gas accounting must use the full Txn.GetAuthorizations() list because
	// EIP-7702 charges for every tuple, including invalid ones.
	AuthAndNonces []AuthAndNonce
	// A pooled frame without a validation result is restored and parked. It has
	// no payer reservation until its first successful validation.
	frameValidation *protocol.FrameValidation
}

// txnHash is Txn.Hash(), the hash that code outside the pool knows the transaction by.
func (tx *TxnSlot) txnHash() [32]byte {
	if tx.TxType() == FrameTxnType {
		return tx.Txn.Hash()
	}
	return tx.IDHash
}

// Direct callers may supply Rlp without Size. Queue accounting and selection
// need the wire length even after a flush clears Rlp.
func (tx *TxnSlot) ensureSize() {
	if tx.Size == 0 {
		tx.Size = uint32(len(tx.Rlp))
	}
}

// Accessor methods that delegate to the stored Transaction.

func (tx *TxnSlot) TxType() byte                 { return tx.Txn.Type() }
func (tx *TxnSlot) GetGas() uint64               { return tx.Txn.GetGasLimit() }
func (tx *TxnSlot) IsCreation() bool             { return tx.Txn.IsContractDeploy() }
func (tx *TxnSlot) GetBlobHashes() []common.Hash { return tx.Txn.GetBlobHashes() }

func (tx *TxnSlot) GetTipCap() *uint256.Int { return tx.Txn.GetTipCap() }
func (tx *TxnSlot) GetFeeCap() *uint256.Int { return tx.Txn.GetFeeCap() }
func (tx *TxnSlot) GetValue() *uint256.Int  { return tx.Txn.GetValue() }

func (tx *TxnSlot) GetBlobFeeCap() *uint256.Int {
	if frame, ok := tx.Txn.(*types.FrameTransaction); ok {
		return new(uint256.Int).Div(&frame.Fees.MaxFee, uint256.NewInt(frame.GetBlobGas()))
	}
	if bt, ok := tx.Txn.(*types.BlobTx); ok {
		return &bt.MaxFeePerBlobGas
	}
	return new(uint256.Int)
}

func (tx *TxnSlot) GetDataLen() int { return len(tx.Txn.GetData()) }

func (tx *TxnSlot) GetDataNonZeroLen() int { return mdgas.CountNonZeroBytes(tx.Txn.GetData()) }

func (tx *TxnSlot) GetAccessListAddrCount() int { return len(tx.Txn.GetAccessList()) }
func (tx *TxnSlot) GetAccessListStorCount() int { return tx.Txn.GetAccessList().StorageKeys() }

func (tx *TxnSlot) PrintDebug(prefix string) {
	fmt.Printf("%s: senderID=%d,nonce=%d,tip=%s,v=%s\n", prefix, tx.SenderID, tx.Nonce, tx.GetTipCap(), tx.GetValue())
}

func (tx *TxnSlot) Blobs() [][]byte {
	b := make([][]byte, 0, len(tx.BlobBundles))
	for _, bb := range tx.BlobBundles {
		b = append(b, bb.Blob)
	}
	return b
}

func (tx *TxnSlot) Commitments() []goethkzg.KZGCommitment {
	c := make([]goethkzg.KZGCommitment, 0, len(tx.BlobBundles))
	for _, bb := range tx.BlobBundles {
		c = append(c, bb.Commitment)
	}
	return c
}

func (tx *TxnSlot) Proofs() []goethkzg.KZGProof {
	p := make([]goethkzg.KZGProof, 0, len(tx.BlobBundles))
	for _, bb := range tx.BlobBundles {
		p = append(p, bb.Proofs...)
	}
	return p
}

// BlobBundle returns the blob, commitment, and proofs for the i-th blob.
func (tx *TxnSlot) BlobBundle(i int) (blob []byte, commitment goethkzg.KZGCommitment, proofs []goethkzg.KZGProof) {
	if i >= len(tx.BlobBundles) {
		return nil, goethkzg.KZGCommitment{}, nil
	}
	bb := &tx.BlobBundles[i]
	return bb.Blob, bb.Commitment, bb.Proofs
}

type TxnSlots struct {
	Txns    []*TxnSlot
	Senders Addresses
	IsLocal []bool
}

func (s *TxnSlots) Valid() error {
	if len(s.Txns) != len(s.IsLocal) {
		return fmt.Errorf("TxnSlots: expect equal len of isLocal=%d and txns=%d", len(s.IsLocal), len(s.Txns))
	}
	if len(s.Txns) != s.Senders.Len() {
		return fmt.Errorf("TxnSlots: expect equal len of senders=%d and txns=%d", s.Senders.Len(), len(s.Txns))
	}
	return nil
}

var zeroAddr = make([]byte, length.Addr)

// Resize internal arrays to len=targetSize, shrinks if need. It rely on `append` algorithm to realloc
func (s *TxnSlots) Resize(targetSize uint) {
	for uint(len(s.Txns)) < targetSize {
		s.Txns = append(s.Txns, nil)
	}
	for uint(s.Senders.Len()) < targetSize {
		s.Senders = append(s.Senders, addressesGrowth...)
	}
	for uint(len(s.IsLocal)) < targetSize {
		s.IsLocal = append(s.IsLocal, false)
	}
	// todo: set nil to overflow txns
	oldLen := uint(len(s.Txns))
	s.Txns = s.Txns[:targetSize]
	for i := oldLen; i < targetSize; i++ {
		s.Txns[i] = nil
	}
	s.Senders = s.Senders[:length.Addr*targetSize]
	for i := oldLen; i < targetSize; i++ {
		copy(s.Senders.At(int(i)), zeroAddr)
	}
	s.IsLocal = s.IsLocal[:targetSize]
	for i := oldLen; i < targetSize; i++ {
		s.IsLocal[i] = false
	}
}

func (s *TxnSlots) Append(slot *TxnSlot, sender []byte, isLocal bool) {
	n := len(s.Txns)
	s.Resize(uint(len(s.Txns) + 1))
	s.Txns[n] = slot
	s.IsLocal[n] = isLocal
	copy(s.Senders.At(n), sender)
}

type Addresses []byte // flatten list of 20-byte addresses

// AddressAt returns an address at the given index in the flattened list.
// Use this method if you want to reduce memory allocations
func (h Addresses) AddressAt(i int) common.Address {
	return *(*[length.Addr]byte)(h[i*length.Addr : (i+1)*length.Addr])
}

func (h Addresses) At(i int) []byte {
	return h[i*length.Addr : (i+1)*length.Addr]
}

func (h Addresses) Len() int {
	return len(h) / length.Addr
}

type TxnsRlp struct {
	Txns      [][]byte            // Wire encodings when available. PeekBest fills in any missing encodings.
	ParsedTxn []types.Transaction // A nil entry means the provider must decode the wrapper in Txns[i] to include the sidecar.
	Senders   Addresses
	IsLocal   []bool
}

// Resize internal arrays to len=targetSize, shrinks if need. It rely on `append` algorithm to realloc
func (r *TxnsRlp) Resize(targetSize uint) {
	for uint(len(r.Txns)) < targetSize {
		r.Txns = append(r.Txns, nil)
	}
	for uint(len(r.ParsedTxn)) < targetSize {
		r.ParsedTxn = append(r.ParsedTxn, nil)
	}
	for uint(r.Senders.Len()) < targetSize {
		r.Senders = append(r.Senders, addressesGrowth...)
	}
	for uint(len(r.IsLocal)) < targetSize {
		r.IsLocal = append(r.IsLocal, false)
	}
	// todo: set nil to overflow txns
	r.Txns = r.Txns[:targetSize]
	r.ParsedTxn = r.ParsedTxn[:targetSize]
	r.Senders = r.Senders[:length.Addr*targetSize]
	r.IsLocal = r.IsLocal[:targetSize]
}

var addressesGrowth = make([]byte, length.Addr)

func (tx *TxnSlot) HasBlobs() bool {
	return tx.TxType() == BlobTxnType || tx.Txn.GetBlobGas() != 0
}
