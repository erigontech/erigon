// Copyright 2014 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

// Package types contains data types related to Ethereum consensus.
package types

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"slices"
	"sync/atomic"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/jsonstream/ethjson"
)

const (
	ExtraVanityLength = 32 // Fixed number of extra-data prefix bytes reserved for signer vanity
	ExtraSealLength   = 65 // Fixed number of extra-data suffix bytes reserved for signer seal
)

var ErrBlockExceedsMaxRlpSize = errors.New("block exceeds max rlp size")

// A BlockNonce is a 64-bit hash which proves (combined with the
// mix-hash) that a sufficient amount of computation has been carried
// out on a block.
type BlockNonce [8]byte

// EncodeNonce converts the given integer to a block nonce.
func EncodeNonce(i uint64) BlockNonce {
	var n BlockNonce
	binary.BigEndian.PutUint64(n[:], i)
	return n
}

// Uint64 returns the integer value of a block nonce.
func (n BlockNonce) Uint64() uint64 {
	return binary.BigEndian.Uint64(n[:])
}

// MarshalText encodes n as a hex string with 0x prefix.
func (n BlockNonce) MarshalText() ([]byte, error) {
	return hexutil.Bytes(n[:]).MarshalText()
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (n *BlockNonce) UnmarshalText(input []byte) error {
	return hexutil.UnmarshalFixedText("BlockNonce", input, n[:])
}

//()go:generate gencodec -type Header -field-override headerMarshaling -out gen_header_json.go
//go:generate go run github.com/erigontech/erigon/cmd/tools/jsongen -type Header -out gen_header_fastjson.go -computed writeComputedJSON

// Header represents a block header in the Ethereum blockchain.
// DESCRIBED: docs/programmers_guide/guide.md#organising-ethereum-state-into-a-merkle-tree
type Header struct {
	ParentHash  common.Hash    `json:"parentHash"       gencodec:"required" ethjson:"data"`
	UncleHash   common.Hash    `json:"sha3Uncles"       gencodec:"required" ethjson:"data"`
	Coinbase    common.Address `json:"miner" ethjson:"data"`
	Root        common.Hash    `json:"stateRoot"        gencodec:"required" ethjson:"data"`
	TxHash      common.Hash    `json:"transactionsRoot" gencodec:"required" ethjson:"data"`
	ReceiptHash common.Hash    `json:"receiptsRoot"     gencodec:"required" ethjson:"data"`
	Bloom       Bloom          `json:"logsBloom"        gencodec:"required" ethjson:"data"`
	Difficulty  uint256.Int    `json:"difficulty"       gencodec:"required" ethjson:"quantity"`
	Number      uint256.Int    `json:"number"           gencodec:"required" ethjson:"quantity"`
	GasLimit    uint64         `json:"gasLimit"         gencodec:"required" ethjson:"quantity"`
	GasUsed     uint64         `json:"gasUsed"          gencodec:"required" ethjson:"quantity"`
	Time        uint64         `json:"timestamp"        gencodec:"required" ethjson:"quantity"`
	Extra       []byte         `json:"extraData"        gencodec:"required" ethjson:"data"`
	MixDigest   common.Hash    `json:"mixHash" ethjson:"data"` // prevRandao after EIP-4399
	Nonce       BlockNonce     `json:"nonce" ethjson:"data"`
	// AuRa extensions (alternative to MixDigest & Nonce)
	AuRaStep uint64 `json:"auraStep,omitempty" ethjson:"quantity"`
	AuRaSeal []byte `json:"auraSeal,omitempty" ethjson:"data"`

	BaseFee         *uint256.Int `json:"baseFeePerGas" ethjson:"quantity"` // EIP-1559
	WithdrawalsHash *common.Hash `json:"withdrawalsRoot" ethjson:"data"`   // EIP-4895

	// BlobGasUsed & ExcessBlobGas were added by EIP-4844 and are ignored in legacy headers.
	BlobGasUsed   *uint64 `json:"blobGasUsed" ethjson:"quantity"`
	ExcessBlobGas *uint64 `json:"excessBlobGas" ethjson:"quantity"`

	ParentBeaconBlockRoot *common.Hash `json:"parentBeaconBlockRoot" ethjson:"data"` // EIP-4788

	RequestsHash        *common.Hash `json:"requestsHash" ethjson:"data"`        // EIP-7685
	BlockAccessListHash *common.Hash `json:"blockAccessListHash" ethjson:"data"` // EIP-7928

	SlotNumber *uint64 `json:"slotNumber,omitempty" ethjson:"quantity"` // EIP-7843
	// by default all headers are immutable
	// but assembling/mining may use `NewEmptyHeaderForAssembling` to create temporary mutable Header object
	// then pass it to `block.WithSeal(header)` - to produce new block with immutable `Header`
	mutable bool
	hash    atomic.Pointer[common.Hash]
}

// writeComputedJSON writes the reply's hash, which Header derives rather than stores.
func (h *Header) writeComputedJSON(s *jsonstream.Stream) {
	hash := h.Hash()
	ethjson.Data(s, "hash", hash[:])
}

// NewEmptyHeaderForAssembling - returns mutable header object - for assembling/sealing/etc...
// when sealing done - `block.WithSeal(header)` called - which producing new block with immutable `Header`
// by default all headers are immutable
func NewEmptyHeaderForAssembling() *Header {
	return &Header{mutable: true}
}

func (h *Header) EncodingSize() int {
	encodingSize := 33 /* ParentHash */ + 33 /* UncleHash */ + 21 /* Coinbase */ + 33 /* Root */ + 33 /* TxHash */ +
		33 /* ReceiptHash */ + 259 /* Bloom */

	encodingSize += rlp.Uint256Len(h.Difficulty)
	encodingSize += rlp.Uint256Len(h.Number)
	encodingSize += rlp.U64Len(h.GasLimit)
	encodingSize += rlp.U64Len(h.GasUsed)
	encodingSize += rlp.U64Len(h.Time)
	encodingSize += rlp.StringLen(h.Extra)

	if len(h.AuRaSeal) != 0 {
		encodingSize += rlp.U64Len(h.AuRaStep)
		encodingSize += rlp.ListPrefixLen(len(h.AuRaSeal)) + len(h.AuRaSeal)
	} else {
		encodingSize += 33 /* MixDigest */ + 9 /* BlockNonce */
	}

	if h.BaseFee != nil {
		encodingSize += rlp.Uint256Len(*h.BaseFee)
	}

	if h.WithdrawalsHash != nil {
		encodingSize += 33
	}

	if h.BlobGasUsed != nil {
		encodingSize += rlp.U64Len(*h.BlobGasUsed)
	}
	if h.ExcessBlobGas != nil {
		encodingSize += rlp.U64Len(*h.ExcessBlobGas)
	}

	if h.ParentBeaconBlockRoot != nil {
		encodingSize += 33
	}

	if h.RequestsHash != nil {
		encodingSize += 33
	}

	if h.BlockAccessListHash != nil {
		encodingSize += 33
	}

	if h.SlotNumber != nil {
		encodingSize += rlp.U64Len(*h.SlotNumber)
	}

	return encodingSize
}

func (h *Header) EncodeRLP(w io.Writer) error {
	encodingSize := h.EncodingSize()

	b := rlp.NewEncodingBuf()
	defer b.Release()
	// Prefix
	if err := rlp.EncodeListPrefix(encodingSize, w, b[:]); err != nil {
		return err
	}
	b[0] = 128 + 32
	if _, err := w.Write(b[:1]); err != nil {
		return err
	}
	if _, err := w.Write(h.ParentHash[:]); err != nil {
		return err
	}
	if _, err := w.Write(b[:1]); err != nil {
		return err
	}
	if _, err := w.Write(h.UncleHash[:]); err != nil {
		return err
	}
	b[0] = 128 + 20
	if _, err := w.Write(b[:1]); err != nil {
		return err
	}
	if _, err := w.Write(h.Coinbase[:]); err != nil {
		return err
	}
	b[0] = 128 + 32
	if _, err := w.Write(b[:1]); err != nil {
		return err
	}
	if _, err := w.Write(h.Root[:]); err != nil {
		return err
	}
	if _, err := w.Write(b[:1]); err != nil {
		return err
	}
	if _, err := w.Write(h.TxHash[:]); err != nil {
		return err
	}
	if _, err := w.Write(b[:1]); err != nil {
		return err
	}
	if _, err := w.Write(h.ReceiptHash[:]); err != nil {
		return err
	}
	b[0] = 183 + 2
	b[1] = 1
	b[2] = 0
	if _, err := w.Write(b[:3]); err != nil {
		return err
	}
	if _, err := w.Write(h.Bloom[:]); err != nil {
		return err
	}
	if err := rlp.EncodeUint256(h.Difficulty, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeUint256(h.Number, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeU64(h.GasLimit, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeU64(h.GasUsed, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeU64(h.Time, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeString(h.Extra, w, b[:]); err != nil {
		return err
	}

	if len(h.AuRaSeal) > 0 {
		if err := rlp.EncodeU64(h.AuRaStep, w, b[:]); err != nil {
			return err
		}
		if err := rlp.EncodeString(h.AuRaSeal, w, b[:]); err != nil {
			return err
		}
	} else {
		b[0] = 128 + 32
		if _, err := w.Write(b[:1]); err != nil {
			return err
		}
		if _, err := w.Write(h.MixDigest[:]); err != nil {
			return err
		}
		b[0] = 128 + 8
		if _, err := w.Write(b[:1]); err != nil {
			return err
		}
		if _, err := w.Write(h.Nonce[:]); err != nil {
			return err
		}
	}

	if h.BaseFee != nil {
		if err := rlp.EncodeUint256(*h.BaseFee, w, b[:]); err != nil {
			return err
		}
	}

	if h.WithdrawalsHash != nil {
		b[0] = 128 + 32
		if _, err := w.Write(b[:1]); err != nil {
			return err
		}
		if _, err := w.Write(h.WithdrawalsHash[:]); err != nil {
			return err
		}
	}

	if h.BlobGasUsed != nil {
		if err := rlp.EncodeU64(*h.BlobGasUsed, w, b[:]); err != nil {
			return err
		}
	}
	if h.ExcessBlobGas != nil {
		if err := rlp.EncodeU64(*h.ExcessBlobGas, w, b[:]); err != nil {
			return err
		}
	}

	if h.ParentBeaconBlockRoot != nil {
		b[0] = 128 + 32
		if _, err := w.Write(b[:1]); err != nil {
			return err
		}
		if _, err := w.Write(h.ParentBeaconBlockRoot[:]); err != nil {
			return err
		}
	}

	if h.RequestsHash != nil {
		b[0] = 128 + 32
		if _, err := w.Write(b[:1]); err != nil {
			return err
		}
		if _, err := w.Write(h.RequestsHash[:]); err != nil {
			return err
		}
	}

	if h.BlockAccessListHash != nil {
		b[0] = 128 + 32
		if _, err := w.Write(b[:1]); err != nil {
			return err
		}
		if _, err := w.Write(h.BlockAccessListHash[:]); err != nil {
			return err
		}
	}

	if h.SlotNumber != nil {
		if err := rlp.EncodeU64(*h.SlotNumber, w, b[:]); err != nil {
			return err
		}
	}
	return nil
}

// DecodeHeader decodes one RLP-encoded header from b into dst, calling
// dst.DecodeRLP directly. Returns rlp.ErrMoreThanOneValue if b has
// trailing data after the header.
func DecodeHeader(b []byte, dst *Header) error {
	stream := rlp.NewBytesStream(b)
	defer rlp.PutStream(stream)
	if err := dst.DecodeRLP(stream); err != nil {
		return err
	}
	if stream.Remaining() != 0 {
		return rlp.ErrMoreThanOneValue
	}
	return nil
}

func (h *Header) DecodeRLP(s *rlp.Stream) error {
	// Clear cached hash so a reused *Header doesn't return a stale value.
	h.hash.Store(nil)

	_, err := s.List()
	if err != nil {
		return err
		// return fmt.Errorf("open header struct: %w", err)
	}
	if err = s.ReadBytes(h.ParentHash[:]); err != nil {
		return fmt.Errorf("read ParentHash: %w", err)
	}
	if err = s.ReadBytes(h.UncleHash[:]); err != nil {
		return fmt.Errorf("read UncleHash: %w", err)
	}
	if err = s.ReadBytes(h.Coinbase[:]); err != nil {
		return fmt.Errorf("read Coinbase: %w", err)
	}
	if err = s.ReadBytes(h.Root[:]); err != nil {
		return fmt.Errorf("read Root: %w", err)
	}
	if err = s.ReadBytes(h.TxHash[:]); err != nil {
		return fmt.Errorf("read TxHash: %w", err)
	}
	if err = s.ReadBytes(h.ReceiptHash[:]); err != nil {
		return fmt.Errorf("read ReceiptHash: %w", err)
	}
	if err = s.ReadBytes(h.Bloom[:]); err != nil {
		return fmt.Errorf("read Bloom: %w", err)
	}
	if err = s.ReadUint256(&h.Difficulty); err != nil {
		return fmt.Errorf("read Difficulty: %w", err)
	}
	if err = s.ReadUint256(&h.Number); err != nil {
		return fmt.Errorf("read Number: %w", err)
	}
	if h.GasLimit, err = s.Uint64(); err != nil {
		return fmt.Errorf("read GasLimit: %w", err)
	}
	if h.GasUsed, err = s.Uint64(); err != nil {
		return fmt.Errorf("read GasUsed: %w", err)
	}
	if h.Time, err = s.Uint64(); err != nil {
		return fmt.Errorf("read Time: %w", err)
	}
	if h.Extra, err = s.AppendBytes(h.Extra[:0]); err != nil {
		return fmt.Errorf("read Extra: %w", err)
	}

	_, size, err := s.Kind()
	if err != nil {
		return fmt.Errorf("read MixDigest: %w", err)
	}
	if size != 32 { // AuRa
		// Reused *Header may carry stale MixDigest/Nonce from a previous
		// non-AuRa decode; Hash() encoding depends on which branch is set.
		h.MixDigest = common.Hash{}
		h.Nonce = BlockNonce{}
		if h.AuRaStep, err = s.Uint64(); err != nil {
			return fmt.Errorf("read AuRaStep: %w", err)
		}
		if h.AuRaSeal, err = s.AppendBytes(h.AuRaSeal[:0]); err != nil {
			return fmt.Errorf("read AuRaSeal: %w", err)
		}
	} else {
		// Symmetric: clear any stale AuRa fields so EncodeRLP's
		// len(AuRaSeal)>0 branch select stays correct.
		h.AuRaStep = 0
		h.AuRaSeal = h.AuRaSeal[:0]
		if err = s.ReadBytes(h.MixDigest[:]); err != nil {
			return fmt.Errorf("read MixDigest: %w", err)
		}
		if err = s.ReadBytes(h.Nonce[:]); err != nil {
			return fmt.Errorf("read Nonce: %w", err)
		}
	}

	if !s.MoreDataInList() {
		h.BaseFee = nil
		return s.ListEnd()
	}
	if h.BaseFee == nil {
		h.BaseFee = new(uint256.Int)
	}
	if err = s.ReadUint256(h.BaseFee); err != nil {
		return fmt.Errorf("read BaseFee: %w", err)
	}

	// WithdrawalsHash
	if !s.MoreDataInList() {
		h.WithdrawalsHash = nil
		return s.ListEnd()
	}
	if h.WithdrawalsHash == nil {
		h.WithdrawalsHash = new(common.Hash)
	}
	if err = s.ReadBytes(h.WithdrawalsHash[:]); err != nil {
		return fmt.Errorf("read WithdrawalsHash: %w", err)
	}

	if !s.MoreDataInList() {
		h.BlobGasUsed = nil
		return s.ListEnd()
	}
	if h.BlobGasUsed == nil {
		h.BlobGasUsed = new(uint64)
	}
	if *h.BlobGasUsed, err = s.Uint64(); err != nil {
		return fmt.Errorf("read BlobGasUsed: %w", err)
	}

	if !s.MoreDataInList() {
		h.ExcessBlobGas = nil
		return s.ListEnd()
	}
	if h.ExcessBlobGas == nil {
		h.ExcessBlobGas = new(uint64)
	}
	if *h.ExcessBlobGas, err = s.Uint64(); err != nil {
		return fmt.Errorf("read ExcessBlobGas: %w", err)
	}

	// ParentBeaconBlockRoot
	if !s.MoreDataInList() {
		h.ParentBeaconBlockRoot = nil
		return s.ListEnd()
	}
	if h.ParentBeaconBlockRoot == nil {
		h.ParentBeaconBlockRoot = new(common.Hash)
	}
	if err = s.ReadBytes(h.ParentBeaconBlockRoot[:]); err != nil {
		return fmt.Errorf("read ParentBeaconBlockRoot: %w", err)
	}

	// RequestsHash
	if !s.MoreDataInList() {
		h.RequestsHash = nil
		return s.ListEnd()
	}
	if h.RequestsHash == nil {
		h.RequestsHash = new(common.Hash)
	}
	if err = s.ReadBytes(h.RequestsHash[:]); err != nil {
		return fmt.Errorf("read RequestsHash: %w", err)
	}

	// BlockAccessListHash
	if !s.MoreDataInList() {
		h.BlockAccessListHash = nil
		return s.ListEnd()
	}
	if h.BlockAccessListHash == nil {
		h.BlockAccessListHash = new(common.Hash)
	}
	if err = s.ReadBytes(h.BlockAccessListHash[:]); err != nil {
		return fmt.Errorf("read BlockAccessListHash: %w", err)
	}

	if !s.MoreDataInList() {
		h.SlotNumber = nil
		return s.ListEnd()
	}
	if h.SlotNumber == nil {
		h.SlotNumber = new(uint64)
	}
	if *h.SlotNumber, err = s.Uint64(); err != nil {
		return fmt.Errorf("read SlotNumber: %w", err)
	}

	if err := s.ListEnd(); err != nil {
		return fmt.Errorf("close header struct: %w", err)
	}
	return nil
}

// field type overrides for gencodec
type headerMarshaling struct {
	Difficulty    *hexutil.U256
	Number        *hexutil.U256
	GasLimit      hexutil.Uint64
	GasUsed       hexutil.Uint64
	Time          hexutil.Uint64
	Extra         hexutil.Bytes
	BaseFee       *hexutil.U256
	BlobGasUsed   *hexutil.Uint64
	ExcessBlobGas *hexutil.Uint64
	Hash          common.Hash `json:"hash"` // adds call to Hash() in MarshalJSON
}

// Hash returns the keccak256 hash of the header's RLP encoding.
//
// The cacheEntry variable is intentionally scoped to the miss branch:
// taking &cacheEntry there forces only cacheEntry to escape. An earlier
// formulation with a single named return had `h.hash.Store(&hash)` force
// the return value to escape on every path including the cache hit.
func (h *Header) Hash() common.Hash {
	if !h.mutable {
		if cached := h.hash.Load(); cached != nil {
			return *cached
		}
		computed := RlpHash(h)
		cacheEntry := computed
		h.hash.Store(&cacheEntry)
		return computed
	}
	return RlpHash(h)
}

// CalcHash calculates the block hash of the header, which is simply the keccak256 hash of its
// RLP encoding.
func (h *Header) CalcHash() (hash common.Hash) {
	hash = RlpHash(h)
	if hashLoaded := h.hash.Load(); hashLoaded != nil {
		if hashLoaded.Cmp(hash) == 0 {
			return hash
		}
	}
	h.hash.Store(&hash)
	return hash
}

var headerSize = common.StorageSize(reflect.TypeFor[Header]().Size())

// Size returns the approximate memory used by all internal contents. It is used
// to approximate and limit the memory consumption of various caches.
func (h *Header) Size() common.StorageSize {
	s := headerSize
	s += common.StorageSize(len(h.Extra) + common.BitLenToByteLen(h.Difficulty.BitLen()) + common.BitLenToByteLen(h.Number.BitLen()))
	if h.BaseFee != nil {
		s += common.StorageSize(common.BitLenToByteLen(h.BaseFee.BitLen()))
	}
	if h.WithdrawalsHash != nil {
		s += common.StorageSize(32)
	}
	if h.BlobGasUsed != nil {
		s += common.StorageSize(8)
	}
	if h.ExcessBlobGas != nil {
		s += common.StorageSize(8)
	}
	if h.ParentBeaconBlockRoot != nil {
		s += common.StorageSize(32)
	}
	if h.RequestsHash != nil {
		s += common.StorageSize(32)
	}
	return s
}

// HasBAL reports whether the header contains an EIP-7928 block access list commitment.
func (h *Header) HasBAL() bool {
	return h.BlockAccessListHash != nil
}

// HasNonEmptyBAL reports whether the commitment is for a non-empty block access list.
func (h *Header) HasNonEmptyBAL() bool {
	return h.HasBAL() && *h.BlockAccessListHash != empty.BlockAccessListHash
}

// SanityCheck checks a few basic things -- these checks are way beyond what
// any 'sane' production values should hold, and can mainly be used to prevent
// that the unbounded fields are stuffed with junk data to add processing
// overhead
func (h *Header) SanityCheck() error {
	if !h.Number.IsUint64() {
		return fmt.Errorf("too large block number: bitlen %d", h.Number.BitLen())
	}
	if diffLen := h.Difficulty.BitLen(); diffLen > 192 {
		return fmt.Errorf("too large block difficulty: bitlen %d", diffLen)
	}
	if eLen := len(h.Extra); eLen > 100*1024 {
		return fmt.Errorf("too large block extradata: size %d", eLen)
	}
	if h.BaseFee != nil {
		if bfLen := h.BaseFee.BitLen(); bfLen > 256 {
			return fmt.Errorf("too large base fee: bitlen %d", bfLen)
		}
	}

	return nil
}

// Body is a simple (mutable, non-safe) data container for storing and moving
// a block's data contents (transactions and uncles) together.
type Body struct {
	Transactions []Transaction
	Uncles       []*Header
	Withdrawals  []*Withdrawal
}

func (b *Body) MatchesHeader(h *Header) error {
	if hash := DeriveSha(Transactions(b.Transactions)); hash != h.TxHash {
		return fmt.Errorf("body has invalid transaction hash: have %x, exp: %x", hash, h.TxHash)
	}

	if hash := CalcUncleHash(b.Uncles); hash != h.UncleHash {
		return fmt.Errorf("body has invalid uncle hash: have %x, exp: %x", hash, h.UncleHash)
	}

	if h.WithdrawalsHash == nil {
		if b.Withdrawals != nil {
			return errors.New("body has unexpected withdrawals")
		}
	} else {
		if b.Withdrawals == nil {
			return errors.New("body is missing withdrawals")
		}

		if hash := DeriveSha(Withdrawals(b.Withdrawals)); hash != *h.WithdrawalsHash {
			return fmt.Errorf("body has invalid withdrawals hash: have %x, exp: %x", hash, h.WithdrawalsHash)
		}
	}

	return nil
}

// RawBody is semi-parsed variant of Body, where transactions are still unparsed RLP strings
// It is useful in the situations when actual transaction context is not important, for example
// when downloading Block bodies from other peers or serving them to other peers
type RawBody struct {
	Transactions [][]byte
	Uncles       []*Header
	Withdrawals  []*Withdrawal
}

// UnsafeTxNum is the number a transaction is given when its body is written,
// before the chain has said whether that body is canonical. The table's
// sequence hands it out once and only ever rises, so it is the transaction's
// name for as long as its body exists, canonical or not.
//
// It is not a position in the canonical count and must not be used as one. The
// canonical coordinate for the same transaction is its txNum, a different
// number: the two differ by every span the chain has stopped counting. Reach
// for U64 only where the number leaves this space, such as a key encoding.
//
// A block of 3 transactions takes an amount of 3+2 system transactions, so
// relative to its base:
//
//	0 - base tx/systemBegin
//	1 - tx0
//	2 - tx1
//	3 - tx2
//	4 - systemEnd
//
//	System transactions are used to write history of state changes done by consensus (not by eth-transactions) - for example "miner rewards"
type UnsafeTxNum uint64

// TxCountToTxAmount converts number of transactions in block to TxAmount
func TxCountToTxAmount(txsLen int) uint32 {
	return uint32(txsLen + 2)
}

func (b UnsafeTxNum) U64() uint64 { return uint64(b) }

func (b UnsafeTxNum) Bytes() []byte { return hexutil.EncodeTs(uint64(b)) }

// First non-system txn in block, as if the base is its first original
// transaction.
func (b UnsafeTxNum) First() UnsafeTxNum { return b + 1 }

// At returns the txn at block position `ti`.
func (b UnsafeTxNum) At(ti int) UnsafeTxNum { return b.First() + UnsafeTxNum(ti) }

// FirstSystemTx returns first system txn in block
func (b UnsafeTxNum) FirstSystemTx() UnsafeTxNum { return b }

// LastSystemTx returns last system txn in block. result+1 is the base of the
// next block a.k.a. its beginning system txn.
// Supposed that txAmount includes 2 system txns.
func (b UnsafeTxNum) LastSystemTx(txAmount uint32) UnsafeTxNum { return b + UnsafeTxNum(txAmount) - 1 }

// BodyOnlyTxn txn-related part of BodyForStorage
// 50% of BodyForStorage spent on withdrawal
// this structure does rlp decode only for
// "tx related" data
//
// decode from bytes with `DecodeRLPBytes`, not `rlp.DecodeBytes`
type BodyOnlyTxn struct {
	BaseUnsafeTxNum UnsafeTxNum
	TxCount         uint32
}

func (b *BodyOnlyTxn) DecodeRLP(s *rlp.Stream) error {
	// discard rlp.Stream after this...
	_, err := s.List()
	if err != nil {
		return err
	}
	baseUnsafeTxNum, err := s.Uint64()
	if err != nil {
		return fmt.Errorf("read BaseUnsafeTxNum: %w", err)
	}
	txCount, err := s.Uint32()
	if err != nil {
		return fmt.Errorf("read TxCount: %w", err)
	}
	b.BaseUnsafeTxNum, b.TxCount = UnsafeTxNum(baseUnsafeTxNum), txCount
	return nil
}

// DecodeRLPBytes reads only the leading txn fields, so rlp.DecodeBytes would reject
// the unread tail. Going through DecodeRLP directly also skips a reflect dispatch
// that costs more than the decode itself.
func (b *BodyOnlyTxn) DecodeRLPBytes(buf []byte) error {
	s := rlp.NewBytesStream(buf)
	defer rlp.PutStream(s)
	return b.DecodeRLP(s)
}

type BodyForStorage struct {
	BaseUnsafeTxNum UnsafeTxNum
	TxCount         uint32
	Uncles          []*Header
	Withdrawals     []*Withdrawal
}

// Alternative representation of the Block.
type RawBlock struct {
	Header *Header
	Body   *RawBody
}

func (r RawBlock) EncodingSize() int {
	headerLen := r.Header.EncodingSize()
	payloadSize := rlp.ListPrefixLen(headerLen) + headerLen
	payloadSize += r.Body.EncodingSize()
	return payloadSize
}

func (r RawBlock) ValidateMaxRlpSize(chainConfig *chain.Config) error {
	maxRlpSize := chainConfig.GetMaxRlpBlockSize(r.Header.Time)
	if maxRlpSize == math.MaxInt {
		return nil
	}

	blockRlpSize := r.EncodingSize()
	blockRlpSize += rlp.ListPrefixLen(blockRlpSize)
	if blockRlpSize > maxRlpSize {
		return fmt.Errorf(
			"%w: blockNum=%d, blockHash=%s, blockRlpSize=%d, maxRlpSize=%d",
			ErrBlockExceedsMaxRlpSize,
			r.Header.Number,
			r.Header.Hash(),
			blockRlpSize,
			maxRlpSize,
		)
	}

	return nil
}

func (r RawBlock) AsBlock() (*Block, error) {
	b := &Block{header: r.Header}
	b.uncles = r.Body.Uncles
	b.withdrawals = r.Body.Withdrawals

	txs := make([]Transaction, len(r.Body.Transactions))
	for i, txn := range r.Body.Transactions {
		var err error
		if txs[i], err = DecodeTransaction(txn); err != nil {
			return nil, err
		}
	}
	b.transactions = txs

	return b, nil
}

// Block represents an entire block in the Ethereum blockchain.
type Block struct {
	header       *Header
	uncles       []*Header
	transactions Transactions
	withdrawals  []*Withdrawal

	// bal is the EIP-7928 sidecar. The header carries its commitment; the
	// sidecar itself is not part of the block's RLP encoding or hash.
	bal *BlockAccessListSidecar

	// binaryTransactions optionally caches the transactions' encodings (e.g. from
	// an engine_newPayload payload) so RawBody() can skip re-encoding them.
	binaryTransactions BinaryTransactions

	// caches
	size atomic.Uint64
}

// Copy transaction senders from body into the transactions
func (b *Body) SendersToTxs(senders []common.Address) {
	if len(senders) == 0 {
		return
	}
	for i, txn := range b.Transactions {
		txn.SetSender(accounts.InternAddress(senders[i]))
	}
}

// Copy transaction senders from transactions to the body
func (b *Body) SendersFromTxs() []common.Address {
	senders := make([]common.Address, len(b.Transactions))
	for i, txn := range b.Transactions {
		if sender, ok := txn.GetSender(); ok {
			senders[i] = sender.Value()
		}
	}
	return senders
}

func (rb RawBody) EncodingSize() int {
	payloadSize, _, _, _ := rb.payloadSize()
	return payloadSize
}

func (rb RawBody) payloadSize() (payloadSize, txsLen, unclesLen, withdrawalsLen int) {
	// size of Transactions
	for _, txn := range rb.Transactions {
		txsLen += len(txn)
	}
	payloadSize += rlp.ListPrefixLen(txsLen) + txsLen

	// size of Uncles
	unclesLen += EncodingSizeGenericList(rb.Uncles)
	payloadSize += rlp.ListPrefixLen(unclesLen) + unclesLen

	// size of Withdrawals
	if rb.Withdrawals != nil {
		withdrawalsLen += EncodingSizeGenericList(rb.Withdrawals)
		payloadSize += rlp.ListPrefixLen(withdrawalsLen) + withdrawalsLen
	}

	return payloadSize, txsLen, unclesLen, withdrawalsLen
}

func (rb RawBody) EncodeRLP(w io.Writer) error {
	payloadSize, txsLen, unclesLen, withdrawalsLen := rb.payloadSize()
	b := rlp.NewEncodingBuf()
	defer b.Release()
	// prefix
	if err := rlp.EncodeListPrefix(payloadSize, w, b[:]); err != nil {
		return err
	}
	// encode Transactions
	if err := rlp.EncodeListPrefix(txsLen, w, b[:]); err != nil {
		return err
	}
	for _, txn := range rb.Transactions {
		if _, err := w.Write(txn); err != nil {
			return nil
		}
	}
	// encode Uncles
	if err := encodeRLPGeneric(rb.Uncles, unclesLen, w, b[:]); err != nil {
		return err
	}
	// encode Withdrawals
	if rb.Withdrawals != nil {
		if err := encodeRLPGeneric(rb.Withdrawals, withdrawalsLen, w, b[:]); err != nil {
			return err
		}
	}
	return nil
}

func (rb *RawBody) DecodeRLP(s *rlp.Stream) error {
	_, err := s.List()
	if err != nil {
		return err
	}
	// decode Transactions
	if _, err = s.List(); err != nil {
		return err
	}
	var txn []byte
	for txn, err = s.Raw(); err == nil; txn, err = s.Raw() {
		if txn == nil {
			return errors.New("RawBody.DecodeRLP txn nil")
		}
		rb.Transactions = append(rb.Transactions, txn)
	}
	if !errors.Is(err, rlp.EOL) {
		return err
	}
	// end of Transactions
	if err := s.ListEnd(); err != nil {
		return err
	}
	// decode Uncles
	if err := decodeUncles(&rb.Uncles, s); err != nil {
		return err
	}
	// decode Withdrawals
	rb.Withdrawals = []*Withdrawal{}
	if err := decodeWithdrawals(&rb.Withdrawals, s); err != nil {
		return err
	}

	return s.ListEnd()
}

func (bfs BodyForStorage) payloadSize() (payloadSize, unclesLen, withdrawalsLen int) {
	payloadSize += rlp.U64Len(bfs.BaseUnsafeTxNum.U64())
	payloadSize += rlp.U64Len(uint64(bfs.TxCount))

	// size of Uncles
	unclesLen += EncodingSizeGenericList(bfs.Uncles)
	payloadSize += rlp.ListPrefixLen(unclesLen) + unclesLen

	// size of Withdrawals
	if bfs.Withdrawals != nil {
		withdrawalsLen += EncodingSizeGenericList(bfs.Withdrawals)
		payloadSize += rlp.ListPrefixLen(withdrawalsLen) + withdrawalsLen
	}

	return payloadSize, unclesLen, withdrawalsLen
}

func (bfs BodyForStorage) EncodeRLP(w io.Writer) error {
	payloadSize, unclesLen, withdrawalsLen := bfs.payloadSize()
	b := rlp.NewEncodingBuf()
	defer b.Release()

	// prefix
	if err := rlp.EncodeListPrefix(payloadSize, w, b[:]); err != nil {
		return err
	}

	// encode BaseTxId
	if err := rlp.Encode(w, bfs.BaseUnsafeTxNum); err != nil {
		return err
	}

	// encode TxCount
	if err := rlp.Encode(w, bfs.TxCount); err != nil {
		return err
	}

	// encode Uncles
	if err := encodeRLPGeneric(bfs.Uncles, unclesLen, w, b[:]); err != nil {
		return err
	}
	// encode Withdrawals
	// nil if pre-shanghai, empty slice if shanghai and no withdrawals in block, otherwise non-empty
	if bfs.Withdrawals != nil {
		if err := encodeRLPGeneric(bfs.Withdrawals, withdrawalsLen, w, b[:]); err != nil {
			return err
		}
	}

	return nil
}

func (bfs *BodyForStorage) DecodeRLP(s *rlp.Stream) error {
	_, err := s.List()
	if err != nil {
		return err
	}

	baseUnsafeTxNum, err := s.Uint64()
	if err != nil {
		return fmt.Errorf("read BaseUnsafeTxNum: %w", err)
	}
	txCount, err := s.Uint32()
	if err != nil {
		return fmt.Errorf("read TxCount: %w", err)
	}
	bfs.BaseUnsafeTxNum, bfs.TxCount = UnsafeTxNum(baseUnsafeTxNum), txCount
	if err := decodeUncles(&bfs.Uncles, s); err != nil {
		return err
	}
	bfs.Withdrawals = []*Withdrawal{}
	if err := decodeWithdrawals(&bfs.Withdrawals, s); err != nil {
		return err
	}
	return s.ListEnd()
}

func (b Body) EncodingSize() int {
	payloadSize, _, _, _ := b.payloadSize()
	return payloadSize
}

func (b Body) payloadSize() (payloadSize int, txsLen, unclesLen, withdrawalsLen int) {
	// size of Transactions
	txsLen += EncodingSizeGenericList(b.Transactions)
	payloadSize += rlp.ListPrefixLen(txsLen) + txsLen

	// size of Uncles
	unclesLen += EncodingSizeGenericList(b.Uncles)
	payloadSize += rlp.ListPrefixLen(unclesLen) + unclesLen

	// size of Withdrawals
	if b.Withdrawals != nil {
		withdrawalsLen += EncodingSizeGenericList(b.Withdrawals)
		payloadSize += rlp.ListPrefixLen(withdrawalsLen) + withdrawalsLen
	}

	return payloadSize, txsLen, unclesLen, withdrawalsLen
}

func (b Body) EncodeRLP(w io.Writer) error {
	payloadSize, txsLen, unclesLen, withdrawalsLen := b.payloadSize()

	buf := rlp.NewEncodingBuf()
	defer buf.Release()
	// prefix
	if err := rlp.EncodeListPrefix(payloadSize, w, buf[:]); err != nil {
		return err
	}
	// encode Transactions
	if err := encodeRLPGeneric(b.Transactions, txsLen, w, buf[:]); err != nil {
		return err
	}
	// encode Uncles
	if err := encodeRLPGeneric(b.Uncles, unclesLen, w, buf[:]); err != nil {
		return err
	}
	// encode Withdrawals
	if b.Withdrawals != nil {
		if err := encodeRLPGeneric(b.Withdrawals, withdrawalsLen, w, buf[:]); err != nil {
			return err
		}
	}
	return nil
}

func (b *Body) DecodeRLP(s *rlp.Stream) error {
	_, err := s.List()
	if err != nil {
		return err
	}
	// decode Transactions
	if err := decodeTxns(&b.Transactions, s); err != nil {
		return err
	}
	// decode Uncles
	if err := decodeUncles(&b.Uncles, s); err != nil {
		return err
	}
	// decode Withdrawals
	b.Withdrawals = []*Withdrawal{}
	if err := decodeWithdrawals(&b.Withdrawals, s); err != nil {
		return err
	}

	return s.ListEnd()
}

// NewBlock creates a new block. Header and body inputs are copied, while the
// immutable BAL sidecar is retained.
//
// The values of TxHash, UncleHash, ReceiptHash, Bloom, and WithdrawalHash
// in the header are ignored and set to the values derived from
// the given txs, uncles, receipts, and withdrawals.
func NewBlock(header *Header, txs []Transaction, uncles []*Header, receipts []*Receipt, withdrawals []*Withdrawal, bal *BlockAccessListSidecar) *Block {
	b := &Block{header: CopyHeader(header), bal: bal}

	// TODO: panic if len(txs) != len(receipts)
	if len(txs) == 0 {
		b.header.TxHash = empty.TxsHash
	} else {
		b.header.TxHash = DeriveSha(Transactions(txs))
		b.transactions = make(Transactions, len(txs))
		copy(b.transactions, txs)
	}

	if len(receipts) == 0 {
		b.header.ReceiptHash = empty.ReceiptsHash
		b.header.Bloom = Bloom{}
	} else {
		b.header.ReceiptHash = DeriveSha(Receipts(receipts))
		b.header.Bloom = CreateBloom(receipts)
	}

	if len(uncles) == 0 {
		b.header.UncleHash = empty.UncleHash
	} else {
		b.header.UncleHash = CalcUncleHash(uncles)
		b.uncles = make([]*Header, len(uncles))
		for i := range uncles {
			b.uncles[i] = CopyHeader(uncles[i])
		}
	}

	switch {
	case withdrawals == nil:
		b.header.WithdrawalsHash = nil
	case len(withdrawals) == 0:
		b.header.WithdrawalsHash = &empty.WithdrawalsHash
		b.withdrawals = make(Withdrawals, len(withdrawals))
	default:
		h := DeriveSha(Withdrawals(withdrawals))
		b.header.WithdrawalsHash = &h
		b.withdrawals = make(Withdrawals, len(withdrawals))
		for i, w := range withdrawals {
			wCopy := *w
			b.withdrawals[i] = &wCopy
		}
	}

	b.header.ParentBeaconBlockRoot = header.ParentBeaconBlockRoot
	b.header.mutable = false // Force immutability of block and header. Use `NewBlockForAsembling` if you need mutable block
	return b
}

// NewBlockForAsembling - creating new block - which allow mutation of fileds. Use it for block-assembly
func NewBlockForAsembling(header *Header, txs []Transaction, uncles []*Header, receipts []*Receipt, withdrawals []*Withdrawal, bal *BlockAccessListSidecar) *Block {
	b := NewBlock(header, txs, uncles, receipts, withdrawals, bal)
	b.header.mutable = true
	return b
}

// NewHeaderFromStorage caches hash, the key the header was read under, so Hash() does not hash
// the RLP again.
func NewHeaderFromStorage(hash common.Hash, header *Header) *Header {
	header.hash.Store(&hash)
	return header
}

// NewBlockFromStorage like NewBlock but used to create Block object when read it from DB
// in this case no reason to copy parts, or re-calculate headers fields - they are all stored in DB
func NewBlockFromStorage(hash common.Hash, header *Header, txs []Transaction, uncles []*Header, withdrawals []*Withdrawal, bal *BlockAccessListSidecar) *Block {
	header.hash.Store(&hash)
	b := &Block{header: header, transactions: txs, uncles: uncles, withdrawals: withdrawals, bal: bal}
	return b
}

// NewBlockFromStorageWithBinaryTxs is NewBlockFromStorage with a binaryTxs cache
// (its length must match txs) that lets RawBody() skip re-encoding the transactions.
func NewBlockFromStorageWithBinaryTxs(hash common.Hash, header *Header, txs []Transaction, binaryTxs BinaryTransactions, uncles []*Header, withdrawals []*Withdrawal, bal *BlockAccessListSidecar) *Block {
	header.hash.Store(&hash)
	b := &Block{header: header, transactions: txs, binaryTransactions: binaryTxs, uncles: uncles, withdrawals: withdrawals, bal: bal}
	return b
}

// NewBlockWithHeader creates a block with the given header data. The
// header data is copied, changes to header and to the field values
// will not affect the block.
func NewBlockWithHeader(header *Header, bal *BlockAccessListSidecar) *Block {
	return &Block{header: CopyHeader(header), bal: bal}
}

// NewBlockFromNetwork like NewBlock but used to create Block object when assembled from devp2p network messages
// when there is no reason to copy parts, or re-calculate headers fields.
func NewBlockFromNetwork(header *Header, body *Body, bal *BlockAccessListSidecar) *Block {
	b := &Block{
		header:       header,
		transactions: body.Transactions,
		uncles:       body.Uncles,
		withdrawals:  body.Withdrawals,
		bal:          bal,
	}
	return b
}

// CopyHeader creates a deep copy of a block header to prevent side effects from
// modifying a header variable.
func CopyHeader(h *Header) *Header {
	cpy := Header{} // note: do not copy hash atomic.Pointer
	cpy.ParentHash = h.ParentHash
	cpy.UncleHash = h.UncleHash
	cpy.Coinbase = h.Coinbase
	cpy.Root = h.Root
	cpy.TxHash = h.TxHash
	cpy.ReceiptHash = h.ReceiptHash
	cpy.Bloom = h.Bloom
	cpy.Difficulty = h.Difficulty
	cpy.Number = h.Number
	cpy.GasLimit = h.GasLimit
	cpy.GasUsed = h.GasUsed
	cpy.Time = h.Time
	if h.Extra != nil {
		cpy.Extra = make([]byte, len(h.Extra))
		copy(cpy.Extra, h.Extra)
	}
	cpy.MixDigest = h.MixDigest
	cpy.Nonce = h.Nonce
	cpy.AuRaStep = h.AuRaStep
	if h.AuRaSeal != nil {
		cpy.AuRaSeal = make([]byte, len(h.AuRaSeal))
		copy(cpy.AuRaSeal, h.AuRaSeal)
	}
	if h.BaseFee != nil {
		cpy.BaseFee = new(uint256.Int)
		cpy.BaseFee.Set(h.BaseFee)
	}
	if h.WithdrawalsHash != nil {
		cpy.WithdrawalsHash = new(common.Hash)
		cpy.WithdrawalsHash.SetBytes(h.WithdrawalsHash[:])
	}
	if h.BlobGasUsed != nil {
		blobGasUsed := *h.BlobGasUsed
		cpy.BlobGasUsed = &blobGasUsed
	}
	if h.ExcessBlobGas != nil {
		excessBlobGas := *h.ExcessBlobGas
		cpy.ExcessBlobGas = &excessBlobGas
	}
	if h.ParentBeaconBlockRoot != nil {
		cpy.ParentBeaconBlockRoot = new(common.Hash)
		cpy.ParentBeaconBlockRoot.SetBytes(h.ParentBeaconBlockRoot[:])
	}
	if h.RequestsHash != nil {
		cpy.RequestsHash = new(common.Hash)
		cpy.RequestsHash.SetBytes(h.RequestsHash[:])
	}
	if h.BlockAccessListHash != nil {
		cpy.BlockAccessListHash = new(common.Hash)
		cpy.BlockAccessListHash.SetBytes(h.BlockAccessListHash[:])
	}
	if h.SlotNumber != nil {
		slotNumber := *h.SlotNumber
		cpy.SlotNumber = &slotNumber
	}
	cpy.mutable = h.mutable
	return &cpy
}

// DecodeRLP decodes the Ethereum
func (b *Block) DecodeRLP(s *rlp.Stream) error {
	size, err := s.List()
	if err != nil {
		return err
	}
	b.size.Store(uint64(rlp.ListLen(int(size))))

	// decode header
	var h Header
	if err := h.DecodeRLP(s); err != nil {
		return err
	}
	b.header = &h

	// decode Transactions
	if err := decodeTxns((*[]Transaction)(&b.transactions), s); err != nil {
		return err
	}
	// decode Uncles
	if err := decodeUncles(&b.uncles, s); err != nil {
		return err
	}
	// decode Withdrawals
	b.withdrawals = []*Withdrawal{}
	if err := decodeWithdrawals(&b.withdrawals, s); err != nil {
		return err
	}
	return s.ListEnd()
}

func (b *Block) payloadSize() (payloadSize int, txsLen, unclesLen, withdrawalsLen int) {
	txsLen = EncodingSizeGenericList(b.transactions)
	payloadSize, unclesLen, withdrawalsLen = blockPayloadSize(b.header, txsLen, b.uncles, b.withdrawals)
	return payloadSize, txsLen, unclesLen, withdrawalsLen
}

// blockPayloadSize is the payload size of a block whose txn list content takes txsLen bytes.
func blockPayloadSize(header *Header, txsLen int, uncles []*Header, withdrawals []*Withdrawal) (payloadSize, unclesLen, withdrawalsLen int) {
	headerLen := header.EncodingSize()
	payloadSize += rlp.ListPrefixLen(headerLen) + headerLen
	payloadSize += rlp.ListPrefixLen(txsLen) + txsLen

	unclesLen = EncodingSizeGenericList(uncles)
	payloadSize += rlp.ListPrefixLen(unclesLen) + unclesLen

	if withdrawals != nil {
		withdrawalsLen = EncodingSizeGenericList(withdrawals)
		payloadSize += rlp.ListPrefixLen(withdrawalsLen) + withdrawalsLen
	}
	return payloadSize, unclesLen, withdrawalsLen
}

// BlockSizeWithTxnsLen is Size for a block read without its txns, whose encodings in the block's
// txn list take txsLen bytes (see TxnLenInBlock).
func BlockSizeWithTxnsLen(header *Header, txsLen int, uncles []*Header, withdrawals []*Withdrawal) uint64 {
	payloadSize, _, _ := blockPayloadSize(header, txsLen, uncles, withdrawals)
	return uint64(rlp.ListPrefixLen(payloadSize) + payloadSize)
}

// SplitTxnHashes returns b without its txns, the hashes of its txns and its size.
func SplitTxnHashes(b *Block) (*Block, []common.Hash, uint64) {
	txnHashes := make([]common.Hash, len(b.transactions))
	for i, txn := range b.transactions {
		txnHashes[i] = txn.Hash()
	}
	return NewBlockFromStorage(b.Hash(), b.header, nil, b.uncles, b.withdrawals, nil), txnHashes, uint64(b.Size())
}

// TxnLenInBlock is the length that the stored encoding of a txn takes in a block's txn list: a
// typed txn stored in its binary encoding is wrapped in an RLP string there.
func TxnLenInBlock(stored []byte) int {
	if len(stored) == 0 || stored[0] >= 0x80 {
		return len(stored)
	}
	return rlp.StringLen(stored)
}

func (b *Block) EncodingSize() int {
	payloadSize, _, _, _ := b.payloadSize()
	return payloadSize
}

// EncodeRLP serializes b into the Ethereum RLP block format.
func (b *Block) EncodeRLP(w io.Writer) error {
	payloadSize, txsLen, unclesLen, withdrawalsLen := b.payloadSize()

	buf := rlp.NewEncodingBuf()
	defer buf.Release()
	// prefix
	if err := rlp.EncodeListPrefix(payloadSize, w, buf[:]); err != nil {
		return err
	}
	// encode Header
	if err := b.header.EncodeRLP(w); err != nil {
		return err
	}
	// encode Transactions
	if err := encodeRLPGeneric(b.transactions, txsLen, w, buf[:]); err != nil {
		return err
	}
	// encode Uncles
	if err := encodeRLPGeneric(b.uncles, unclesLen, w, buf[:]); err != nil {
		return err
	}
	// encode Withdrawals
	if b.withdrawals != nil {
		if err := encodeRLPGeneric(b.withdrawals, withdrawalsLen, w, buf[:]); err != nil {
			return err
		}
	}

	return nil
}

func (b *Block) Uncles() []*Header          { return b.uncles }
func (b *Block) Transactions() Transactions { return b.transactions }

func (b *Block) Transaction(hash common.Hash) Transaction {
	for _, transaction := range b.transactions {
		if transaction.Hash() == hash {
			return transaction
		}
	}
	return nil
}

func (b *Block) Number() uint256.Int     { return b.header.Number }
func (b *Block) GasLimit() uint64        { return b.header.GasLimit }
func (b *Block) GasUsed() uint64         { return b.header.GasUsed }
func (b *Block) Difficulty() uint256.Int { return b.header.Difficulty }
func (b *Block) Time() uint64            { return b.header.Time }

func (b *Block) NumberU64() uint64        { return b.header.Number.Uint64() }
func (b *Block) MixDigest() common.Hash   { return b.header.MixDigest }
func (b *Block) Nonce() BlockNonce        { return b.header.Nonce }
func (b *Block) NonceU64() uint64         { return b.header.Nonce.Uint64() }
func (b *Block) Bloom() Bloom             { return b.header.Bloom }
func (b *Block) Coinbase() common.Address { return b.header.Coinbase }
func (b *Block) Root() common.Hash        { return b.header.Root }
func (b *Block) ParentHash() common.Hash  { return b.header.ParentHash }
func (b *Block) TxHash() common.Hash      { return b.header.TxHash }
func (b *Block) ReceiptHash() common.Hash { return b.header.ReceiptHash }
func (b *Block) UncleHash() common.Hash   { return b.header.UncleHash }
func (b *Block) Extra() []byte            { return bytes.Clone(b.header.Extra) }
func (b *Block) BaseFee() *uint256.Int {
	if b.header.BaseFee == nil {
		return nil
	}
	return b.header.BaseFee.Clone()
}
func (b *Block) WithdrawalsHash() *common.Hash       { return b.header.WithdrawalsHash }
func (b *Block) Withdrawals() Withdrawals            { return b.withdrawals }
func (b *Block) ParentBeaconBlockRoot() *common.Hash { return b.header.ParentBeaconBlockRoot }
func (b *Block) RequestsHash() *common.Hash          { return b.header.RequestsHash }
func (b *Block) BlockAccessListHash() *common.Hash   { return b.header.BlockAccessListHash }

// BlockAccessList returns the decoded EIP-7928 BAL sidecar.
func (b *Block) BlockAccessList() BlockAccessList { return b.bal.BlockAccessList() }

// BlockAccessListSidecar returns the block's immutable EIP-7928 sidecar.
func (b *Block) BlockAccessListSidecar() *BlockAccessListSidecar { return b.bal }

// Header returns a deep-copy of the entire block header using CopyHeader()
func (b *Block) Header() *Header       { return CopyHeader(b.header) }
func (b *Block) HeaderNoCopy() *Header { return b.header }

// Body returns the non-header content of the block.
func (b *Block) Body() *Body {
	return &Body{Transactions: b.transactions, Uncles: b.uncles, Withdrawals: b.withdrawals}
}

func (b *Block) SendersToTxs(senders []common.Address) {
	if len(senders) == 0 {
		return
	}
	for i, txn := range b.transactions {
		txn.SetSender(accounts.InternAddress(senders[i]))
	}
}

// rlpFromBinaryTxn returns a transaction's rlp.EncodeToBytes form given its
// binary (canonical EIP-2718) encoding: a typed txn (first byte < 0x80) is
// wrapped in an RLP string, a legacy txn (already an RLP list) is unchanged.
func rlpFromBinaryTxn(binaryTxn []byte) []byte {
	if len(binaryTxn) == 0 || binaryTxn[0] >= 0x80 {
		return binaryTxn
	}
	return appendRlpFromBinaryTxn(nil, binaryTxn)
}

// BinaryFromStoredTxn is the inverse of rlpFromBinaryTxn: it returns the binary (canonical
// EIP-2718) encoding of a stored transaction, a subslice of stored, without decoding its fields.
// Only the framing is checked, never a field's content, so this is weaker than DecodeTransaction:
// a record with the right envelope and field count but a non-canonical field is returned as it is.
func BinaryFromStoredTxn(stored []byte) ([]byte, error) {
	binary := stored
	if TypedTransactionMarshalledAsRlpString(stored) {
		content, rest, err := rlp.SplitString(stored)
		if err != nil {
			return nil, err
		}
		if len(rest) > 0 {
			return nil, fmt.Errorf("stored txn: %d bytes after the wrapped transaction", len(rest))
		}
		if len(content) == 0 || content[0] >= 0x80 {
			return nil, errors.New("stored txn: wrapped content is not a typed transaction")
		}
		binary = content
	}
	if err := checkTxnShape(binary); err != nil {
		return nil, err
	}
	return binary, nil
}

func AppendRlpFromStoredTxn(dst, stored []byte) ([]byte, error) {
	binary, err := BinaryFromStoredTxn(stored)
	if err != nil {
		return dst, err
	}
	if stored[0] >= 0x80 {
		return append(dst, stored...), nil
	}
	return appendRlpFromBinaryTxn(dst, binary), nil
}

func appendRlpFromBinaryTxn(dst, binaryTxn []byte) []byte {
	n := len(dst)
	size := rlp.StringLen(binaryTxn)
	dst = slices.Grow(dst, size)[:n+size]
	rlp.EncodeStringToBuf(binaryTxn, dst[n:])
	return dst
}

// txnFieldCount is how many RLP fields each transaction type carries. An unknown type is not
// listed, so checkTxnShape decodes it in full rather than guessing.
var txnFieldCount = map[byte]int{
	LegacyTxType:     9,
	AccessListTxType: 11,
	DynamicFeeTxType: 12,
	BlobTxType:       14,
	SetCodeTxType:    13,
	FrameTxType:      FrameTxPayloadFields,
}

// checkTxnShape reports whether binary is framed as one transaction of a type this code knows: the
// right number of well-formed RLP fields, and nothing after them. The fields are not read, so their
// contents are not checked. A type it does not know is decoded instead, so a new transaction type is
// served only once it is understood.
func checkTxnShape(binary []byte) error {
	if len(binary) == 0 {
		return errors.New("stored txn: empty")
	}
	txnType := byte(LegacyTxType)
	fields := binary
	if binary[0] < 0x80 { // EIP-2718 type byte, and legacy is the absence of one
		if binary[0] == LegacyTxType {
			return errors.New("stored txn: 0x00 is not a transaction type")
		}
		txnType, fields = binary[0], binary[1:]
	}
	want, known := txnFieldCount[txnType]
	if !known {
		_, err := DecodeTransaction(binary)
		return err
	}
	content, rest, err := rlp.SplitList(fields)
	if err != nil {
		return fmt.Errorf("stored txn: %w", err)
	}
	if len(rest) > 0 {
		return fmt.Errorf("stored txn: %d bytes after the field list", len(rest))
	}
	n := 0
	for len(content) > 0 {
		if n++; n > want {
			return fmt.Errorf("stored txn: type %d has more than %d fields", txnType, want)
		}
		if _, _, content, err = rlp.Split(content); err != nil {
			return fmt.Errorf("stored txn: field %d: %w", n-1, err)
		}
	}
	if n != want {
		return fmt.Errorf("stored txn: type %d has %d fields, want %d", txnType, n, want)
	}
	return nil
}

// BinaryRawBody is b with its transactions in their binary (canonical EIP-2718) encoding.
func (b *Body) BinaryRawBody() (*RawBody, error) {
	txs, err := MarshalTransactionsBinary(b.Transactions)
	if err != nil {
		return nil, err
	}
	return &RawBody{Transactions: txs, Uncles: b.Uncles, Withdrawals: b.Withdrawals}, nil
}

// RawBody creates a RawBody based on the block. It is not very efficient, so
// will probably be removed in favour of RawBlock. Also it panics
func (b *Block) RawBody() *RawBody {
	br := &RawBody{Transactions: make([][]byte, len(b.transactions)), Uncles: b.uncles, Withdrawals: b.withdrawals}
	// Re-wrap the cached binary encodings into their rlp.EncodeToBytes form —
	// cheaper than a full per-tx struct re-encode.
	if len(b.binaryTransactions) == len(b.transactions) {
		for i, binaryTxn := range b.binaryTransactions {
			br.Transactions[i] = rlpFromBinaryTxn(binaryTxn)
		}
		return br
	}
	for i, txn := range b.transactions {
		var err error
		br.Transactions[i], err = rlp.EncodeToBytes(txn)
		if err != nil {
			panic(err)
		}
	}
	return br
}

// RawBody creates a RawBody based on the body.
func (b *Body) RawBody() *RawBody {
	br := &RawBody{Transactions: make([][]byte, len(b.Transactions)), Uncles: b.Uncles, Withdrawals: b.Withdrawals}
	for i, txn := range b.Transactions {
		var err error
		br.Transactions[i], err = rlp.EncodeToBytes(txn)
		if err != nil {
			panic(err)
		}
	}
	return br
}

// Size returns the true RLP encoded storage size of the block, either by encoding
// and returning it, or returning a previously cached value.
func (b *Block) Size() common.StorageSize {
	if size := b.size.Load(); size > 0 {
		return common.StorageSize(size)
	}
	c := writeCounter(0)
	_ = rlp.Encode(&c, b)
	b.size.Store(uint64(c))
	return common.StorageSize(c)
}

// SanityCheck can be used to prevent that unbounded fields are
// stuffed with junk data to add processing overhead
func (b *Block) SanityCheck() error {
	return b.header.SanityCheck()
}

// HashCheck checks that transactions, receipts, uncles, and withdrawals hashes are correct.
func (b *Block) HashCheck(fullCheck bool) error {
	if err := b.Body().MatchesHeader(b.header); err != nil {
		return err
	}

	if fullCheck {
		// execution-spec-tests contain such scenarios where block has an invalid tx, but receiptHash is default (=EmptyRootHash)
		// the test is to see if tx is rejected in EL, but in mock_sentry.go, we have HashCheck() before block execution.
		// Since we want the tx execution to happen, we skip it here and bypass this guard.
		if len(b.transactions) > 0 && b.ReceiptHash() == empty.RootHash {
			return fmt.Errorf("block has empty receipt hash: %x but it includes %x transactions", b.ReceiptHash(), len(b.transactions))
		}
	}

	if len(b.transactions) == 0 && b.ReceiptHash() != empty.RootHash {
		return fmt.Errorf("block has non-empty receipt hash: %x but no transactions", b.ReceiptHash())
	}

	return nil
}

type writeCounter common.StorageSize

func (c *writeCounter) Write(b []byte) (int, error) {
	*c += writeCounter(len(b))
	return len(b), nil
}

func CalcUncleHash(uncles []*Header) common.Hash {
	if len(uncles) == 0 {
		return empty.UncleHash
	}
	return RlpHash(uncles)
}

func CopyTxs(in Transactions) Transactions {
	transactionsData, err := MarshalTransactionsBinary(in)
	if err != nil {
		panic(fmt.Errorf("MarshalTransactionsBinary failed: %w", err))
	}
	out, err := DecodeTransactions(transactionsData)
	if err != nil {
		panic(fmt.Errorf("DecodeTransactions failed: %w", err))
	}
	for i, txn := range in {
		switch txWrapper := txn.(type) {
		case *BlobTxWrapper:
			blobTx := out[i].(*BlobTx)
			out[i] = &BlobTxWrapper{
				Tx:             blobTx.copyData(),
				WrapperVersion: txWrapper.WrapperVersion,
				Commitments:    txWrapper.Commitments.copy(),
				Blobs:          txWrapper.Blobs.copy(),
				Proofs:         txWrapper.Proofs.copy(),
			}
		case *FrameTxWrapper:
			out[i] = &FrameTxWrapper{FrameTransaction: out[i].(*FrameTransaction), WrapperVersion: txWrapper.WrapperVersion, Blobs: txWrapper.Blobs.copy(), Commitments: txWrapper.Commitments.copy(), Proofs: txWrapper.Proofs.copy()}
		}
	}
	return out
}

// Copy creates a deep copy of the Block.
func (b *Block) Copy() *Block {
	uncles := make([]*Header, 0, len(b.uncles))
	for _, uncle := range b.uncles {
		uncles = append(uncles, CopyHeader(uncle))
	}

	var withdrawals []*Withdrawal
	if b.withdrawals != nil {
		withdrawals = make([]*Withdrawal, 0, len(b.withdrawals))
		for _, withdrawal := range b.withdrawals {
			wCopy := *withdrawal
			withdrawals = append(withdrawals, &wCopy)
		}
	}

	newB := &Block{
		header:       CopyHeader(b.header),
		uncles:       uncles,
		transactions: CopyTxs(b.transactions),
		withdrawals:  withdrawals,
		bal:          b.bal.copy(),
	}
	szCopy := b.size.Load()
	newB.size.Store(szCopy)
	return newB
}

// WithSeal returns a new block with the data from b but the header replaced with
// the sealed one.
func (b *Block) WithSeal(header *Header) *Block {
	headerCopy := CopyHeader(header)
	headerCopy.mutable = false
	headerCopy.hash.Store(nil) // invalidate cached hash
	return &Block{
		header:       headerCopy,
		transactions: b.transactions,
		uncles:       b.uncles,
		withdrawals:  b.withdrawals,
		bal:          b.bal,
	}
}

// WithBlockAccessListSidecar returns a block sharing b's immutable data with the supplied sidecar.
func (b *Block) WithBlockAccessListSidecar(bal *BlockAccessListSidecar) *Block {
	newB := &Block{
		header:             b.header,
		transactions:       b.transactions,
		uncles:             b.uncles,
		withdrawals:        b.withdrawals,
		bal:                bal,
		binaryTransactions: b.binaryTransactions,
	}
	newB.size.Store(b.size.Load())
	return newB
}

// Hash returns the keccak256 hash of b's header.
// The hash is computed on the first call and cached thereafter.
func (b *Block) Hash() common.Hash { return b.header.Hash() }

type Blocks []*Block

func DecodeOnlyTxMetadataFromBody(payload []byte) (baseUnsafeTxNum UnsafeTxNum, txCount uint32, err error) {
	pos, _, err := rlp.ParseList(payload, 0)
	if err != nil {
		return baseUnsafeTxNum, txCount, err
	}
	var btID uint64
	pos, btID, err = rlp.ParseU64(payload, pos)
	if err != nil {
		return baseUnsafeTxNum, txCount, err
	}
	baseUnsafeTxNum = UnsafeTxNum(btID)

	_, txCount, err = rlp.ParseU32(payload, pos)
	if err != nil {
		return baseUnsafeTxNum, txCount, err
	}
	return
}

type BlockWithReceipts struct {
	Block           *Block
	Receipts        Receipts
	Requests        FlatRequests
	BlockAccessList BlockAccessList
}

type rlpEncodable interface {
	EncodeRLP(w io.Writer) error
	EncodingSize() int
}

func EncodingSizeGenericList[T rlpEncodable](arr []T) (_len int) {
	for _, item := range arr {
		size := item.EncodingSize()
		_len += rlp.ListPrefixLen(size) + size
	}
	return
}

func encodeRLPGeneric[T rlpEncodable](arr []T, _len int, w io.Writer, b []byte) error {
	if err := rlp.EncodeListPrefix(_len, w, b); err != nil {
		return err
	}
	for _, item := range arr {
		if err := item.EncodeRLP(w); err != nil {
			return err
		}
	}
	return nil
}

func decodeTxns(appendList *[]Transaction, s *rlp.Stream) error {
	if _, err := s.List(); err != nil {
		return err
	}
	blobTxnsAreWrappedWithBlobs := false
	for s.MoreDataInList() {
		txn, err := DecodeRLPTransaction(s, blobTxnsAreWrappedWithBlobs)
		if err != nil {
			return err
		}
		*appendList = append(*appendList, txn)
	}
	return s.ListEnd()
}

func decodeUncles(appendList *[]*Header, s *rlp.Stream) error {
	if _, err := s.List(); err != nil {
		return err
	}
	for s.MoreDataInList() {
		var u Header
		if err := u.DecodeRLP(s); err != nil {
			return err
		}
		*appendList = append(*appendList, &u)
	}
	return s.ListEnd()
}

func decodeWithdrawals(appendList *[]*Withdrawal, s *rlp.Stream) error {
	if _, err := s.List(); err != nil {
		if errors.Is(err, rlp.EOL) {
			*appendList = nil
			return nil // EOL, check for ListEnd is in calling function
		}
		return fmt.Errorf("read Withdrawals: %w", err)
	}
	for s.MoreDataInList() {
		var w Withdrawal
		if err := w.DecodeRLP(s); err != nil {
			return err
		}
		*appendList = append(*appendList, &w)
	}
	return s.ListEnd()
}
