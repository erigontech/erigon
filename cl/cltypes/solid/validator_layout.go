package solid

import (
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
)

var (
	errUnknownValidatorLen = errors.New("unknown validator record length")
	errShortHashBuffer     = errors.New("hash buffer too short")
)

// ValidatorLayout describes the record layout of one Validator container.
// The record tail is the same across layouts; only the key fields at the
// front differ.
type ValidatorLayout struct {
	PubKeySize int
	HasVrfRoot bool
}

const (
	validatorTailSize    = 32 + 8 + 1 + 8 + 8 + 8 + 8 // withdrawal credentials, balance, slashed, four epochs
	validatorVrfRootSize = 32

	// ValidatorSize is the BLS Validator record size.
	ValidatorSize = 48 + validatorTailSize
	// MaxValidatorSize bounds the record size of every registered layout.
	MaxValidatorSize = 32 + validatorVrfRootSize + validatorTailSize
)

var (
	blsValidatorLayout = ValidatorLayout{PubKeySize: 48}
	pqValidatorLayout  = ValidatorLayout{PubKeySize: 32, HasVrfRoot: true}
)

func (l ValidatorLayout) vrfRootSize() int {
	if l.HasVrfRoot {
		return validatorVrfRootSize
	}
	return 0
}

func (l ValidatorLayout) RecordSize() int {
	return l.PubKeySize + l.vrfRootSize() + validatorTailSize
}

func (l ValidatorLayout) HashLeafCount() int {
	if l.HasVrfRoot {
		return 9
	}
	return 8
}

// LayoutForRecordLen maps a record length back to its layout.
func LayoutForRecordLen(n int) (ValidatorLayout, bool) {
	switch n {
	case blsValidatorLayout.RecordSize():
		return blsValidatorLayout, true
	case pqValidatorLayout.RecordSize():
		return pqValidatorLayout, true
	}
	return ValidatorLayout{}, false
}

// LayoutForVersion returns the Validator layout of the given state version.
// Every version in production today uses the BLS layout; an unknown version is
// an error rather than a fallback.
func LayoutForVersion(version clparams.StateVersion) (ValidatorLayout, error) {
	if version > clparams.HighestStateVersion {
		return ValidatorLayout{}, fmt.Errorf("unknown state version %d", version)
	}
	return blsValidatorLayout, nil
}

// layoutForVersionInt validates an SSZ boundary version before narrowing it.
func layoutForVersionInt(version int) (ValidatorLayout, error) {
	if version < 0 || version > int(clparams.HighestStateVersion) {
		return ValidatorLayout{}, fmt.Errorf("unknown state version %d", version)
	}
	return LayoutForVersion(clparams.StateVersion(version))
}
