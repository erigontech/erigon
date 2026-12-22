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
// Every layout ends with the same tail; only the fields before it differ.
type ValidatorLayout struct {
	PubKeySize int
	// Izar selects the Izar ProgressiveContainer: version, XMSS key, VRF root,
	// execution address and max effective balance instead of withdrawal credentials.
	Izar bool
}

const (
	validatorTailSize                  = 8 + 1 + 8 + 8 + 8 + 8 // effective balance, slashed, four epochs
	validatorWithdrawalCredentialsSize = 32
	validatorVrfRootSize               = 40

	izarPubKeyOffset              = 1
	izarVrfRootOffset             = izarPubKeyOffset + 40
	izarExecutionAddressOffset    = izarVrfRootOffset + validatorVrfRootSize
	izarMaxEffectiveBalanceOffset = izarExecutionAddressOffset + 20
	izarHeadSize                  = izarMaxEffectiveBalanceOffset + 8

	// ValidatorSize is the BLS Validator record size.
	ValidatorSize = 48 + validatorWithdrawalCredentialsSize + validatorTailSize
	// ValidatorSizePQ is the Izar Validator record size.
	ValidatorSizePQ = izarHeadSize + validatorTailSize
	// MaxValidatorSize bounds the record size of every registered layout.
	MaxValidatorSize = ValidatorSizePQ
)

var (
	blsValidatorLayout = ValidatorLayout{PubKeySize: 48}
	pqValidatorLayout  = ValidatorLayout{PubKeySize: 40, Izar: true}
)

func (l ValidatorLayout) RecordSize() int {
	if l.Izar {
		return ValidatorSizePQ
	}
	return l.PubKeySize + validatorWithdrawalCredentialsSize + validatorTailSize
}

func (l ValidatorLayout) pubKeyOffset() int {
	if l.Izar {
		return izarPubKeyOffset
	}
	return 0
}

func (l ValidatorLayout) HashLeafCount() int {
	if l.Izar {
		return 11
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
func LayoutForVersion(version int) (ValidatorLayout, error) {
	if version < 0 || version > int(clparams.HighestStateVersion) {
		return ValidatorLayout{}, fmt.Errorf("unknown state version %d", version)
	}
	if version >= int(clparams.IzarVersion) {
		return pqValidatorLayout, nil
	}
	return blsValidatorLayout, nil
}
