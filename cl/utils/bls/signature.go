package bls

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"runtime"
	"slices"
	"sync"

	blst "github.com/supranational/blst/bindings/go"

	"github.com/erigontech/erigon/cl/utils/threading"
)

// InfiniteSignature represents an infinite signature (G2 Point at Infinity).
var InfiniteSignature = [96]byte{0xC0}

// Length of a BLS signature
const (
	signatureLength = 96
	scalarBytes     = 32
	randBitsEntropy = 64
)

// blst_p1s_add puts min(n, 1024) points of scratch, 144 bytes each, on the C stack, and cgo threads
// get the libc default stack, 128 KiB on musl (https://github.com/supranational/blst/issues/142).
// One batch of 512 keys needs 72 KiB.
const (
	blstP1ScratchBytes    = 144
	muslThreadStackBytes  = 128 << 10
	maxPublicKeysPerBatch = 512
)

const _ = uint(muslThreadStackBytes - maxPublicKeysPerBatch*blstP1ScratchBytes)

// ETH2 uses BLS12381-G2 Curve
var eth2Curve = []byte("BLS_SIG_BLS12381G2_XMD:SHA-256_SSWU_RO_POP_")

// Signature wraps CGO object repressenting the signature.
type Signature struct {
	affine *blst.P2Affine
}

// NewSignatureFromBytes creates a new signature from a 96 bytes long slice.
func NewSignatureFromBytes(b []byte) (*Signature, error) {
	if len(b) != signatureLength {
		return nil, fmt.Errorf("bls(signature): invalid signature length. should be %d", signatureLength)
	}
	signature := new(blst.P2Affine).Uncompress(b)
	if signature == nil {
		return nil, ErrDeserializeSignature
	}
	// Group check signature. Do not check for infinity since an aggregated signature
	// could be infinite.
	if !signature.SigValidate(false) {
		return nil, ErrNotGroupSignature
	}
	return &Signature{affine: signature}, nil
}

// VerifyAggregate verify signature against many public keys.
func (s Signature) VerifyAggregate(msg []byte, publicKeys []PublicKey) bool {
	if len(publicKeys) == 0 || slices.Contains(publicKeys, nil) {
		return false
	}
	return s.affine.Verify(true, aggregatePublicKeys(publicKeys).ToAffine(), false, msg, eth2Curve)
}

func aggregatePublicKeys(publicKeys []PublicKey) *blst.P1 {
	chunkCount := (len(publicKeys) + maxPublicKeysPerBatch - 1) / maxPublicKeysPerBatch
	partials := make([]*blst.P1, chunkCount)
	workerCount := min(runtime.GOMAXPROCS(0), chunkCount)
	addChunks := func(worker int) {
		affines := make(blst.P1Affines, min(maxPublicKeysPerBatch, len(publicKeys)-worker*maxPublicKeysPerBatch))
		for chunk := worker; chunk < chunkCount; chunk += workerCount {
			start := chunk * maxPublicKeysPerBatch
			end := min(start+maxPublicKeysPerBatch, len(publicKeys))
			for i, publicKey := range publicKeys[start:end] {
				affines[i] = *publicKey
			}
			partials[chunk] = affines[:end-start].Add()
		}
	}
	if workerCount == 1 {
		addChunks(0)
	} else {
		var workers sync.WaitGroup
		for worker := range workerCount {
			workers.Go(func() { addChunks(worker) })
		}
		workers.Wait()
	}

	aggregate := partials[0]
	for _, partial := range partials[1:] {
		aggregate.AddAssign(partial)
	}
	return aggregate
}

// Verify verify signature against one public key.
func (s Signature) Bytes() []byte {
	return s.affine.Compress()
}

// Verify verify signature against one public key.
func (s Signature) Verify(msg []byte, pk PublicKey) bool {
	return s.affine.Verify(false, pk, false, msg, eth2Curve)
}

// decodePublicKeys decodes encoded[i] into publicKeys[i] for each i in indices, and leaves nil for a bad key.
func decodePublicKeys(publicKeys []PublicKey, encoded [][]byte, indices []int) {
	// A few workers instead of one goroutine per key: handing out every key from here is slower than no parallelism
	// when the CPU is busy, because this goroutine then waits for its turn at each key.
	workerCount := min(cap(publicKeyDecodeSlots), len(indices))
	decodeKeys := func(worker int) {
		for n := worker; n < len(indices); n += workerCount {
			i := indices[n]
			publicKeyDecodeSlots <- struct{}{}
			publicKeys[i], _ = NewPublicKeyFromBytes(encoded[i])
			<-publicKeyDecodeSlots
		}
	}
	if workerCount == 1 {
		decodeKeys(0)
	} else {
		var workers sync.WaitGroup
		for worker := range workerCount {
			workers.Go(func() { decodeKeys(worker) })
		}
		workers.Wait()
	}
}

// VerifyAggregate verify signature against many public keys.
func VerifyAggregate(signature []byte, msg []byte, publicKeysBytes [][]byte) (bool, error) {
	if len(publicKeysBytes) == 0 && bytes.Equal(InfiniteSignature[:], signature) {
		return true, nil
	}
	sig, err := NewSignatureFromBytes(signature)
	if err != nil {
		return false, err
	}

	publicKeys := make([]PublicKey, len(publicKeysBytes))
	_ = threading.ParallelChunks(len(publicKeysBytes), func(from, to int) error {
		for i := from; i < to; i++ {
			publicKeys[i], _ = cachedPublicKey(publicKeysBytes[i])
		}
		return nil
	})
	var uncached []int
	for i, publicKey := range publicKeys {
		if publicKey == nil {
			uncached = append(uncached, i)
		}
	}
	if len(uncached) > 0 {
		decodePublicKeys(publicKeys, publicKeysBytes, uncached)
	}
	if i := slices.Index(publicKeys, nil); i >= 0 {
		_, err := NewPublicKeyFromBytes(publicKeysBytes[i])
		return false, err
	}

	return sig.VerifyAggregate(msg, publicKeys), nil
}

// Verify verify signature against one public key.
func Verify(signature []byte, msg []byte, publicKeyBytes []byte) (bool, error) {
	sig, err := NewSignatureFromBytes(signature)
	if err != nil {
		return false, err
	}

	publicKey, err := NewPublicKeyFromBytes(publicKeyBytes)
	if err != nil {
		return false, err
	}

	return sig.Verify(msg, publicKey), nil
}

// VerifyMultipleSignatures verifies a non-singular set of signatures and its respective pubkeys and messages.
// This method provides a safe way to verify multiple signatures at once. We pick a number randomly from 1 to max
// uint64 and then multiply the signature by it. We continue doing this for all signatures and its respective pubkeys.
// S* = S_1 * r_1 + S_2 * r_2 + ... + S_n * r_n
// P'_{i,j} = P_{i,j} * r_i
// e(S*, G) = \prod_{i=1}^n \prod_{j=1}^{m_i} e(P'_{i,j}, M_{i,j})
// Using this we can verify multiple signatures safely.
func VerifyMultipleSignatures(sigs [][]byte, msgs [][]byte, pubKeys [][]byte) (bool, error) {
	valid, _, err := VerifyMultipleSignaturesDecompressed(sigs, msgs, pubKeys, nil)
	return valid, err
}

// VerifyMultipleSignaturesDecompressed is VerifyMultipleSignatures that also returns the signatures it decompressed when
// they are all valid, so a caller that keeps them, such as an aggregator, does not decompress them again.
// validatedKeys is nil or has one entry per signature; a non-nil entry must already be validated and is used instead of
// pubKeys[i].
func VerifyMultipleSignaturesDecompressed(sigs [][]byte, msgs [][]byte, pubKeys [][]byte, validatedKeys []PublicKey) (bool, []Signature, error) {
	if validatedKeys != nil && len(validatedKeys) != len(sigs) {
		return false, nil, fmt.Errorf("provided %d validated keys for %d signatures", len(validatedKeys), len(sigs))
	}
	if len(sigs) == 0 || len(pubKeys) == 0 {
		return false, nil, nil
	}
	rawSigs := new(blst.P2Affine).BatchUncompress(sigs)

	length := len(sigs)
	if length != len(pubKeys) || length != len(msgs) {
		return false, nil, fmt.Errorf("provided signatures, pubkeys and messages have differing lengths. S: %d, P: %d,M %d",
			length, len(pubKeys), len(msgs))
	}
	mulP1Aff := make([]*blst.P1Affine, length)
	rawMsgs := make([]blst.Message, length)

	for i := range length {
		if len(validatedKeys) > 0 && validatedKeys[i] != nil {
			mulP1Aff[i] = validatedKeys[i]
		} else {
			pk, err := newPublicKeyFromBytes(pubKeys[i], false)
			if err != nil {
				return false, nil, err
			}
			mulP1Aff[i] = pk
		}
		rawMsgs[i] = msgs[i]
	}
	if groups := groupByMessage(msgs); 2*len(groups) <= length {
		return decompressedIfValid(rawSigs, rawSigs != nil && verifyGroupedByMessage(sigs, rawSigs, mulP1Aff, groups))
	}
	// Secure source of RNG
	randLock := new(sync.Mutex)

	randFunc := func(scalar *blst.Scalar) {
		var rbytes [scalarBytes]byte
		randLock.Lock()
		rand.Read(rbytes[:])
		randLock.Unlock()
		// Protect against the generator returning 0. Since the scalar value is
		// derived from a big endian byte slice, we take the last byte.
		rbytes[len(rbytes)-1] |= 0x01
		scalar.FromBEndian(rbytes[:])
	}
	dummySig := new(blst.P2Affine)

	// Validate signatures since we uncompress them here. Public keys should already be validated.
	return decompressedIfValid(rawSigs, dummySig.MultipleAggregateVerify(rawSigs, true, mulP1Aff, false, rawMsgs, eth2Curve, randFunc, randBitsEntropy))
}

func decompressedIfValid(rawSigs []*blst.P2Affine, valid bool) (bool, []Signature, error) {
	if !valid {
		return false, nil, nil
	}
	decompressed := make([]Signature, len(rawSigs))
	for i, sig := range rawSigs {
		decompressed[i].affine = sig
	}
	return true, decompressed, nil
}

type messageGroup struct {
	msg     []byte
	members []int
}

func groupByMessage(msgs [][]byte) []messageGroup {
	var groups []messageGroup
	index := make(map[string]int)
	for i, msg := range msgs {
		g, ok := index[string(msg)]
		if !ok {
			g = len(groups)
			index[string(msg)] = g
			groups = append(groups, messageGroup{msg: msg})
		}
		groups[g].members = append(groups[g].members, i)
	}
	return groups
}

// verifyGroupedByMessage runs the same randomized check as MultipleAggregateVerify, but hashes and pairs each
// distinct message once: e(sum r_i*S_i, G) == prod_m e(sum_{i in m} r_i*P_i, H(m)). As there, every signature
// must be in G2 and an infinite signature adds nothing.
func verifyGroupedByMessage(compressedSigs [][]byte, sigs []*blst.P2Affine, pks []*blst.P1Affine, groups []messageGroup) bool {
	const scalarLen = randBitsEntropy / 8
	scalars := make([]byte, len(sigs)*scalarLen)
	rand.Read(scalars)
	weightedSigs := make([]*blst.P2Affine, 0, len(sigs))
	sigScalars := make([]byte, 0, len(scalars))
	for i, sig := range sigs {
		scalars[i*scalarLen] |= 1
		if bytes.Equal(compressedSigs[i], InfiniteSignature[:]) {
			continue
		}
		if !sig.SigValidate(false) {
			return false
		}
		weightedSigs = append(weightedSigs, sig)
		sigScalars = append(sigScalars, scalars[i*scalarLen:(i+1)*scalarLen]...)
	}

	groupPks := make([]*blst.P1Affine, len(groups))
	groupMsgs := make([]blst.Message, len(groups))
	for g, group := range groups {
		points := make([]*blst.P1Affine, len(group.members))
		pointScalars := make([]byte, 0, len(group.members)*scalarLen)
		for j, i := range group.members {
			points[j] = pks[i]
			pointScalars = append(pointScalars, scalars[i*scalarLen:(i+1)*scalarLen]...)
		}
		groupPks[g] = blst.P1AffinesMult(points, pointScalars, randBitsEntropy).ToAffine()
		groupMsgs[g] = group.msg
	}

	aggregate := new(blst.P2Affine)
	if len(weightedSigs) > 0 {
		aggregate = blst.P2AffinesMult(weightedSigs, sigScalars, randBitsEntropy).ToAffine()
	}
	return aggregate.AggregateVerify(false, groupPks, false, groupMsgs, eth2Curve)
}

func AggregateSignatures(sigs [][]byte) ([]byte, error) {
	if len(sigs) == 0 {
		return nil, ErrNoSignaturesToAggregate
	}

	agg := new(blst.P2Aggregate)
	mulP2 := make([]*blst.P2Affine, 0, len(sigs))
	for _, pubkey := range sigs {
		sigObj, err := NewSignatureFromBytes(pubkey)
		if err != nil {
			return nil, err
		}
		mulP2 = append(mulP2, sigObj.affine)
	}
	// No group check needed here since it is done in PublicKeyFromBytes
	// Note the checks could be moved from PublicKeyFromBytes into Aggregate
	// and take advantage of multi-threading.
	agg.Aggregate(mulP2, false)
	aggregate := agg.ToAffine().Compress()
	if bytes.Equal(aggregate, InfiniteSignature[:]) {
		return nil, ErrInfiniteAggregate
	}
	return aggregate, nil
}

// SignatureAggregator keeps a running aggregate in uncompressed form. It does not group-check
// added signatures, so it must only receive signatures that already passed verification.
type SignatureAggregator struct {
	agg blst.P2Aggregate
}

// AddValidated adds a compressed signature that has already passed signature verification.
func (a *SignatureAggregator) AddValidated(sig []byte) error {
	affine := new(blst.P2Affine).Uncompress(sig)
	if affine == nil {
		return ErrDeserializeSignature
	}
	a.agg.Add(affine, false)
	return nil
}

// Add adds a signature that has already passed signature verification.
func (a *SignatureAggregator) Add(sig *Signature) {
	a.agg.Add(sig.affine, false)
}

// Compressed returns the compressed aggregate of all added signatures.
func (a *SignatureAggregator) Compressed() [96]byte {
	return [96]byte(a.agg.ToAffine().Compress())
}
