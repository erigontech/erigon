package devvalidator

import (
	"fmt"

	"github.com/erigontech/erigon/cl/clparams/devgenesis"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
)

// ValidatorKey holds a BLS keypair and its on-chain validator index.
type ValidatorKey struct {
	PrivKey        *bls.PrivateKey
	PubKey         bls.PublicKey
	PubKeyBytes    [48]byte
	ValidatorIndex uint64 // set after resolving against beacon state
}

// LoadKeys derives the whole validator set from a seed and prepares it for
// signing. Validator indices are resolved later via the Beacon API.
func LoadKeys(seed string, count int) ([]*ValidatorKey, error) {
	return LoadKeysRange(seed, 0, count)
}

// LoadKeysRange derives the slice [offset, offset+count) of the set a seed
// defines.
//
// A fork's validator set is named once in its spec and every node joining the
// fork derives the same keys from it, so the slice a host runs has to be a
// disjoint range of that shared set. Two hosts running the same range sign
// every duty twice.
func LoadKeysRange(seed string, offset, count int) ([]*ValidatorKey, error) {
	if offset < 0 {
		return nil, fmt.Errorf("validator key offset %d is negative", offset)
	}
	if count <= 0 {
		return nil, fmt.Errorf("validator key count must be positive, got %d", count)
	}
	privKeys, err := devgenesis.DeriveKeyRange(seed, uint64(offset), count)
	if err != nil {
		return nil, err
	}

	keys := make([]*ValidatorKey, count)
	for i, priv := range privKeys {
		pub := priv.PublicKey()
		compressed := bls.CompressPublicKey(pub)
		var pubBytes [48]byte
		copy(pubBytes[:], compressed)

		keys[i] = &ValidatorKey{
			PrivKey:     priv,
			PubKey:      pub,
			PubKeyBytes: pubBytes,
		}
	}
	return keys, nil
}

// PubKeyToKey returns a map from compressed pubkey to ValidatorKey for fast lookup.
func PubKeyToKey(keys []*ValidatorKey) map[common.Bytes48]*ValidatorKey {
	m := make(map[common.Bytes48]*ValidatorKey, len(keys))
	for _, k := range keys {
		m[common.Bytes48(k.PubKeyBytes)] = k
	}
	return m
}
