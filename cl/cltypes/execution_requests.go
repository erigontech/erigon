package cltypes

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/hexutil"
)

var (
	_ solid.EncodableHashableSSZ = (*ExecutionRequests)(nil)
	_ ssz2.SizedObjectSSZ        = (*ExecutionRequests)(nil)
)

// ExecutionRequests groups execution-layer requests carried by a payload.
// Electra defines deposits, withdrawals, and consolidations; Gloas adds builder
// deposits and exits; Heze adds validator and builder PQ registrations; Izar adds
// preregistrations, voluntary exits and sweep thresholds.
type ExecutionRequests struct {
	Deposits        *solid.ListSSZ[*solid.DepositRequest]        `json:"deposits"`
	Withdrawals     *solid.ListSSZ[*solid.WithdrawalRequest]     `json:"withdrawals"`
	Consolidations  *solid.ListSSZ[*solid.ConsolidationRequest]  `json:"consolidations"`
	BuilderDeposits *solid.ListSSZ[*solid.BuilderDepositRequest] `json:"builder_deposits"`
	BuilderExits    *solid.ListSSZ[*solid.BuilderExitRequest]    `json:"builder_exits"`

	// Allocated from Heze only.
	ValidatorPQRegistrations *solid.ListSSZ[*solid.ValidatorPQRegistrationRequest] `json:"validator_pq_registrations"`
	BuilderPQRegistrations   *solid.ListSSZ[*solid.BuilderPQRegistrationRequest]   `json:"builder_pq_registrations"`

	// Allocated from Izar only.
	ValidatorPreregistrations *solid.ListSSZ[*solid.ValidatorPreregistrationRequest] `json:"validator_preregistrations,omitempty"`
	BuilderPreregistrations   *solid.ListSSZ[*solid.BuilderPreregistrationRequest]   `json:"builder_preregistrations,omitempty"`
	VoluntaryExits            *solid.ListSSZ[*solid.VoluntaryExitRequest]            `json:"voluntary_exits,omitempty"`
	SweepThresholds           *solid.ListSSZ[*solid.SetSweepThresholdRequest]        `json:"sweep_thresholds,omitempty"`

	cfg     *clparams.BeaconChainConfig
	version clparams.StateVersion
}

func NewExecutionRequests(cfg *clparams.BeaconChainConfig) *ExecutionRequests {
	return NewExecutionRequestsWithVersion(cfg, clparams.ElectraVersion)
}

func NewExecutionRequestsWithVersion(cfg *clparams.BeaconChainConfig, version clparams.StateVersion) *ExecutionRequests {
	if cfg == nil {
		panic("execution requests beacon config is nil")
	}
	e := &ExecutionRequests{cfg: cfg, version: version}
	e.ensureLists()
	return e
}

func (e *ExecutionRequests) effectiveVersion() clparams.StateVersion {
	if e.version == 0 {
		return clparams.ElectraVersion
	}
	return e.version
}

// Version returns the consensus version of the execution requests.
func (e *ExecutionRequests) Version() clparams.StateVersion {
	return e.effectiveVersion()
}

func (e *ExecutionRequests) isHeze() bool {
	return e.effectiveVersion() >= clparams.HezeVersion
}

func (e *ExecutionRequests) ensureLists() {
	if e.cfg == nil {
		panic("execution requests beacon config is nil")
	}
	progressive := e.effectiveVersion() >= clparams.GloasVersion
	if e.Deposits == nil && progressive {
		e.Deposits = solid.NewStaticProgressiveListSSZWithDecodeLimit[*solid.DepositRequest](progressiveRequestDecodeLimit(solid.SizeDepositRequest), solid.SizeDepositRequest)
	} else if e.Deposits == nil {
		e.Deposits = solid.NewStaticListSSZ[*solid.DepositRequest](int(e.cfg.MaxDepositRequestsPerPayload), solid.SizeDepositRequest)
	}
	if e.Withdrawals == nil && progressive {
		e.Withdrawals = solid.NewStaticProgressiveListSSZ[*solid.WithdrawalRequest](limitToInt(e.cfg.MaxWithdrawalRequestsPerPayload), solid.SizeWithdrawalRequest)
	} else if e.Withdrawals == nil {
		e.Withdrawals = solid.NewStaticListSSZ[*solid.WithdrawalRequest](int(e.cfg.MaxWithdrawalRequestsPerPayload), solid.SizeWithdrawalRequest)
	}
	if e.Consolidations == nil && progressive {
		e.Consolidations = solid.NewStaticProgressiveListSSZ[*solid.ConsolidationRequest](limitToInt(e.cfg.MaxConsolidationRequestsPerPayload), solid.SizeConsolidationRequest)
	} else if e.Consolidations == nil {
		e.Consolidations = solid.NewStaticListSSZ[*solid.ConsolidationRequest](int(e.cfg.MaxConsolidationRequestsPerPayload), solid.SizeConsolidationRequest)
	}
	if e.BuilderDeposits == nil && progressive {
		e.BuilderDeposits = solid.NewStaticProgressiveListSSZ[*solid.BuilderDepositRequest](limitToInt(e.cfg.MaxBuilderDepositRequestsPerPayload), solid.SizeBuilderDepositRequest)
	} else if e.BuilderDeposits == nil {
		e.BuilderDeposits = solid.NewStaticListSSZ[*solid.BuilderDepositRequest](int(e.cfg.MaxBuilderDepositRequestsPerPayload), solid.SizeBuilderDepositRequest)
	}
	if e.BuilderExits == nil && progressive {
		e.BuilderExits = solid.NewStaticProgressiveListSSZ[*solid.BuilderExitRequest](limitToInt(e.cfg.MaxBuilderExitRequestsPerPayload), solid.SizeBuilderExitRequest)
	} else if e.BuilderExits == nil {
		e.BuilderExits = solid.NewStaticListSSZ[*solid.BuilderExitRequest](int(e.cfg.MaxBuilderExitRequestsPerPayload), solid.SizeBuilderExitRequest)
	}
	if !e.isHeze() {
		return
	}
	if e.ValidatorPQRegistrations == nil {
		e.ValidatorPQRegistrations = newValidatorPQRegistrationRequests(e.cfg)
	}
	if e.BuilderPQRegistrations == nil {
		e.BuilderPQRegistrations = newBuilderPQRegistrationRequests(e.cfg)
	}
	if e.effectiveVersion() < clparams.IzarVersion {
		return
	}
	if e.ValidatorPreregistrations == nil {
		e.ValidatorPreregistrations = solid.NewStaticProgressiveListSSZWithDecodeLimit[*solid.ValidatorPreregistrationRequest](progressiveRequestDecodeLimit(solid.SizeValidatorPreregistrationRequest), solid.SizeValidatorPreregistrationRequest)
	}
	if e.BuilderPreregistrations == nil {
		e.BuilderPreregistrations = solid.NewStaticProgressiveListSSZWithDecodeLimit[*solid.BuilderPreregistrationRequest](progressiveRequestDecodeLimit(solid.SizeBuilderPreregistrationRequest), solid.SizeBuilderPreregistrationRequest)
	}
	if e.VoluntaryExits == nil {
		e.VoluntaryExits = solid.NewStaticProgressiveListSSZWithDecodeLimit[*solid.VoluntaryExitRequest](progressiveRequestDecodeLimit(solid.SizeVoluntaryExitRequest), solid.SizeVoluntaryExitRequest)
	}
	if e.SweepThresholds == nil {
		e.SweepThresholds = solid.NewStaticProgressiveListSSZWithDecodeLimit[*solid.SetSweepThresholdRequest](progressiveRequestDecodeLimit(solid.SizeSetSweepThresholdRequest), solid.SizeSetSweepThresholdRequest)
	}
}

// schema returns the request lists of e's fork. The lists keep their container positions in every fork, and each
// fork has a prefix of them.
func (e *ExecutionRequests) schema() []any {
	fields := []any{
		e.Deposits, e.Withdrawals, e.Consolidations, e.BuilderDeposits, e.BuilderExits,
		e.ValidatorPQRegistrations, e.BuilderPQRegistrations,
		e.ValidatorPreregistrations, e.BuilderPreregistrations, e.VoluntaryExits, e.SweepThresholds,
	}
	switch v := e.effectiveVersion(); {
	case v >= clparams.IzarVersion:
		return fields[:11]
	case v >= clparams.HezeVersion:
		return fields[:7]
	case v >= clparams.GloasVersion:
		return fields[:5]
	}
	return fields[:3]
}

func newValidatorPQRegistrationRequests(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*solid.ValidatorPQRegistrationRequest] {
	return solid.NewStaticProgressiveListSSZWithDecodeLimit[*solid.ValidatorPQRegistrationRequest](limitToInt(cfg.MaxValidatorPQRegistrationRequestsPerPayload), solid.SizeValidatorPQRegistrationRequest)
}

func newBuilderPQRegistrationRequests(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*solid.BuilderPQRegistrationRequest] {
	return solid.NewStaticProgressiveListSSZWithDecodeLimit[*solid.BuilderPQRegistrationRequest](limitToInt(cfg.MaxBuilderPQRegistrationRequestsPerPayload), solid.SizeBuilderPQRegistrationRequest)
}

func progressiveRequestDecodeLimit(bytesPerElement int) int {
	return int(clparams.MaxChunkSize) / bytesPerElement
}

func (e *ExecutionRequests) EncodingSizeSSZ() int {
	e.ensureLists()
	// Every field is a dynamic list, so each contributes a 4-byte offset.
	const dynamicOffsetSize = 4
	size := 0
	for _, field := range e.schema() {
		size += dynamicOffsetSize + field.(ssz2.SizedObjectSSZ).EncodingSizeSSZ()
	}
	return size
}

func (e *ExecutionRequests) EncodeSSZ(buf []byte) ([]byte, error) {
	e.ensureLists()
	return ssz2.MarshalSSZ(buf, e.schema()...)
}

func (e *ExecutionRequests) DecodeSSZ(buf []byte, version int) error {
	e.initializeDecodeLists(version)
	return ssz2.UnmarshalSSZ(buf, version, e.schema()...)
}

// DecodeSSZStrict decodes execution requests using canonical SSZ rules.
func (e *ExecutionRequests) DecodeSSZStrict(buf []byte, version int) error {
	e.initializeDecodeLists(version)
	return ssz2.UnmarshalSSZStrict(buf, version, e.schema()...)
}

func (e *ExecutionRequests) initializeDecodeLists(version int) {
	decodedVersion := clparams.StateVersion(version)
	if (e.effectiveVersion() >= clparams.GloasVersion) != (decodedVersion >= clparams.GloasVersion) {
		e.Deposits = nil
		e.Withdrawals = nil
		e.Consolidations = nil
		e.BuilderDeposits = nil
		e.BuilderExits = nil
	}
	if e.isHeze() != (decodedVersion >= clparams.HezeVersion) {
		e.ValidatorPQRegistrations = nil
		e.BuilderPQRegistrations = nil
	}
	if decodedVersion < clparams.IzarVersion {
		e.ValidatorPreregistrations = nil
		e.BuilderPreregistrations = nil
		e.VoluntaryExits = nil
		e.SweepThresholds = nil
	}
	e.version = decodedVersion
	e.ensureLists()
}

func (e *ExecutionRequests) HasPQRegistrations() bool {
	return (e.ValidatorPQRegistrations != nil && e.ValidatorPQRegistrations.Len() > 0) ||
		(e.BuilderPQRegistrations != nil && e.BuilderPQRegistrations.Len() > 0)
}

// ToGloas returns the Gloas-layout view of e, sharing its first five lists.
func (e *ExecutionRequests) ToGloas() *ExecutionRequests {
	return e.withVersion(clparams.GloasVersion)
}

// ToHeze returns the Heze-layout view of e, sharing the lists of the earlier layout. The PQ lists are shared when e is
// already Heze and empty otherwise.
func (e *ExecutionRequests) ToHeze() *ExecutionRequests {
	return e.withVersion(clparams.HezeVersion)
}

// ToIzar returns the Izar-layout view of e, sharing the lists of the earlier layout. The Izar lists are shared when e
// is already Izar and empty otherwise.
func (e *ExecutionRequests) ToIzar() *ExecutionRequests {
	return e.withVersion(clparams.IzarVersion)
}

func (e *ExecutionRequests) withVersion(version clparams.StateVersion) *ExecutionRequests {
	e.ensureLists()
	out := &ExecutionRequests{
		Deposits:        e.Deposits,
		Withdrawals:     e.Withdrawals,
		Consolidations:  e.Consolidations,
		BuilderDeposits: e.BuilderDeposits,
		BuilderExits:    e.BuilderExits,
		cfg:             e.cfg,
		version:         version,
	}
	if version >= clparams.HezeVersion {
		out.ValidatorPQRegistrations = e.ValidatorPQRegistrations
		out.BuilderPQRegistrations = e.BuilderPQRegistrations
	}
	if version >= clparams.IzarVersion {
		out.ValidatorPreregistrations = e.ValidatorPreregistrations
		out.BuilderPreregistrations = e.BuilderPreregistrations
		out.VoluntaryExits = e.VoluntaryExits
		out.SweepThresholds = e.SweepThresholds
	}
	out.ensureLists()
	return out
}

func (e *ExecutionRequests) Clone() clonable.Clonable {
	e.ensureLists()
	out := NewExecutionRequestsWithVersion(e.cfg, e.effectiveVersion())
	e.Deposits.Range(func(_ int, request *solid.DepositRequest, _ int) bool {
		if request == nil {
			return true
		}
		copied := *request
		out.Deposits.Append(&copied)
		return true
	})
	e.Withdrawals.Range(func(_ int, request *solid.WithdrawalRequest, _ int) bool {
		if request == nil {
			return true
		}
		copied := *request
		out.Withdrawals.Append(&copied)
		return true
	})
	e.Consolidations.Range(func(_ int, request *solid.ConsolidationRequest, _ int) bool {
		if request == nil {
			return true
		}
		copied := *request
		out.Consolidations.Append(&copied)
		return true
	})
	e.BuilderDeposits.Range(func(_ int, request *solid.BuilderDepositRequest, _ int) bool {
		if request == nil {
			return true
		}
		copied := *request
		out.BuilderDeposits.Append(&copied)
		return true
	})
	e.BuilderExits.Range(func(_ int, request *solid.BuilderExitRequest, _ int) bool {
		if request == nil {
			return true
		}
		copied := *request
		out.BuilderExits.Append(&copied)
		return true
	})
	if !e.isHeze() {
		return out
	}
	e.ValidatorPQRegistrations.Range(func(_ int, request *solid.ValidatorPQRegistrationRequest, _ int) bool {
		if request == nil {
			return true
		}
		copied := *request
		out.ValidatorPQRegistrations.Append(&copied)
		return true
	})
	e.BuilderPQRegistrations.Range(func(_ int, request *solid.BuilderPQRegistrationRequest, _ int) bool {
		if request == nil {
			return true
		}
		copied := *request
		out.BuilderPQRegistrations.Append(&copied)
		return true
	})
	if e.effectiveVersion() >= clparams.IzarVersion {
		appendRequestCopies(out.ValidatorPreregistrations, e.ValidatorPreregistrations)
		appendRequestCopies(out.BuilderPreregistrations, e.BuilderPreregistrations)
		appendRequestCopies(out.VoluntaryExits, e.VoluntaryExits)
		appendRequestCopies(out.SweepThresholds, e.SweepThresholds)
	}
	return out
}

func appendRequestCopies[T any, P interface {
	*T
	solid.EncodableHashableSSZ
}](dst, src *solid.ListSSZ[P]) {
	src.Range(func(_ int, request P, _ int) bool {
		if request != nil {
			copied := *request
			dst.Append(&copied)
		}
		return true
	})
}

func (e *ExecutionRequests) HashSSZ() ([32]byte, error) {
	e.ensureLists()
	if e.effectiveVersion() < clparams.GloasVersion {
		return merkle_tree.HashTreeRoot(e.schema()...)
	}
	fields := e.schema()
	var roots [11]any
	for i, field := range fields {
		root, err := field.(interface{ ProgressiveHashSSZ() ([32]byte, error) }).ProgressiveHashSSZ()
		if err != nil {
			return [32]byte{}, err
		}
		roots[i] = root[:]
	}
	return merkle_tree.ProgressiveContainerRootAll(roots[:len(fields)]...)
}

func (e *ExecutionRequests) Static() bool {
	return false
}

func (e *ExecutionRequests) validateForConfig(cfg *clparams.BeaconChainConfig) error {
	if err := e.validateListsPresent(); err != nil {
		return err
	}
	if err := e.Withdrawals.ValidateBounds(int(cfg.MaxWithdrawalRequestsPerPayload)); err != nil {
		return fmt.Errorf("withdrawals: %w", err)
	}
	if err := e.Consolidations.ValidateBounds(int(cfg.MaxConsolidationRequestsPerPayload)); err != nil {
		return fmt.Errorf("consolidations: %w", err)
	}
	if err := e.BuilderDeposits.ValidateBounds(int(cfg.MaxBuilderDepositRequestsPerPayload)); err != nil {
		return fmt.Errorf("builder deposits: %w", err)
	}
	if err := e.BuilderExits.ValidateBounds(int(cfg.MaxBuilderExitRequestsPerPayload)); err != nil {
		return fmt.Errorf("builder exits: %w", err)
	}
	if e.isHeze() {
		if err := e.ValidatorPQRegistrations.ValidateBounds(int(cfg.MaxValidatorPQRegistrationRequestsPerPayload)); err != nil {
			return fmt.Errorf("validator pq registrations: %w", err)
		}
		if err := e.BuilderPQRegistrations.ValidateBounds(int(cfg.MaxBuilderPQRegistrationRequestsPerPayload)); err != nil {
			return fmt.Errorf("builder pq registrations: %w", err)
		}
	}
	if e.effectiveVersion() >= clparams.IzarVersion {
		if err := e.ValidatorPreregistrations.ValidateBounds(int(cfg.MaxValidatorPreregistrationRequestsPerPayload)); err != nil {
			return fmt.Errorf("validator preregistrations: %w", err)
		}
		if err := e.BuilderPreregistrations.ValidateBounds(int(cfg.MaxBuilderPreregistrationRequestsPerPayload)); err != nil {
			return fmt.Errorf("builder preregistrations: %w", err)
		}
		if err := e.VoluntaryExits.ValidateBounds(int(cfg.MaxVoluntaryExitRequestsPerPayload)); err != nil {
			return fmt.Errorf("voluntary exits: %w", err)
		}
		if err := e.SweepThresholds.ValidateBounds(int(cfg.MaxSetSweepThresholdRequestsPerPayload)); err != nil {
			return fmt.Errorf("sweep thresholds: %w", err)
		}
	}
	return e.validateListElements()
}

func (e *ExecutionRequests) validateListsPresent() error {
	if e.Deposits == nil {
		return errors.New("nil deposit requests")
	}
	if e.Withdrawals == nil {
		return errors.New("nil withdrawal requests")
	}
	if e.Consolidations == nil {
		return errors.New("nil consolidation requests")
	}
	if e.BuilderDeposits == nil {
		return errors.New("nil builder deposit requests")
	}
	if e.BuilderExits == nil {
		return errors.New("nil builder exit requests")
	}
	if e.isHeze() {
		if e.ValidatorPQRegistrations == nil {
			return errors.New("nil validator pq registration requests")
		}
		if e.BuilderPQRegistrations == nil {
			return errors.New("nil builder pq registration requests")
		}
	}
	if e.effectiveVersion() >= clparams.IzarVersion && (e.ValidatorPreregistrations == nil || e.BuilderPreregistrations == nil || e.VoluntaryExits == nil || e.SweepThresholds == nil) {
		return errors.New("nil pq execution requests")
	}
	return nil
}

func (e *ExecutionRequests) validateListElements() error {
	if err := solid.RangeErr(e.Deposits, rejectNilRequest("deposit", func(request *solid.DepositRequest) bool { return request == nil })); err != nil {
		return err
	}
	if err := solid.RangeErr(e.Withdrawals, rejectNilRequest("withdrawal", func(request *solid.WithdrawalRequest) bool { return request == nil })); err != nil {
		return err
	}
	if err := solid.RangeErr(e.Consolidations, rejectNilRequest("consolidation", func(request *solid.ConsolidationRequest) bool { return request == nil })); err != nil {
		return err
	}
	if err := solid.RangeErr(e.BuilderDeposits, rejectNilRequest("builder deposit", func(request *solid.BuilderDepositRequest) bool { return request == nil })); err != nil {
		return err
	}
	if err := solid.RangeErr(e.BuilderExits, rejectNilRequest("builder exit", func(request *solid.BuilderExitRequest) bool { return request == nil })); err != nil {
		return err
	}
	if !e.isHeze() {
		return nil
	}
	if err := solid.RangeErr(e.ValidatorPQRegistrations, rejectNilRequest("validator pq registration", func(request *solid.ValidatorPQRegistrationRequest) bool { return request == nil })); err != nil {
		return err
	}
	if err := solid.RangeErr(e.BuilderPQRegistrations, rejectNilRequest("builder pq registration", func(request *solid.BuilderPQRegistrationRequest) bool { return request == nil })); err != nil {
		return err
	}
	if e.effectiveVersion() < clparams.IzarVersion {
		return nil
	}
	if err := solid.RangeErr(e.ValidatorPreregistrations, rejectNilRequest("validator preregistration", func(request *solid.ValidatorPreregistrationRequest) bool { return request == nil })); err != nil {
		return err
	}
	if err := solid.RangeErr(e.BuilderPreregistrations, rejectNilRequest("builder preregistration", func(request *solid.BuilderPreregistrationRequest) bool { return request == nil })); err != nil {
		return err
	}
	if err := solid.RangeErr(e.VoluntaryExits, rejectNilRequest("voluntary exit", func(request *solid.VoluntaryExitRequest) bool { return request == nil })); err != nil {
		return err
	}
	return solid.RangeErr(e.SweepThresholds, rejectNilRequest("sweep threshold", func(request *solid.SetSweepThresholdRequest) bool { return request == nil }))
}

func (e *ExecutionRequests) validateForPersistence(cfg *clparams.BeaconChainConfig) error {
	if err := e.validateListsPresent(); err != nil {
		return err
	}
	if err := e.Deposits.ValidateBounds(progressiveRequestDecodeLimit(solid.SizeDepositRequest)); err != nil {
		return fmt.Errorf("deposits exceed decoder resource limit: %w", err)
	}
	if err := e.Withdrawals.ValidateBounds(limitToInt(cfg.MaxWithdrawalRequestsPerPayload)); err != nil {
		return fmt.Errorf("withdrawals exceed decoder resource limit: %w", err)
	}
	if err := e.Consolidations.ValidateBounds(limitToInt(cfg.MaxConsolidationRequestsPerPayload)); err != nil {
		return fmt.Errorf("consolidations exceed decoder resource limit: %w", err)
	}
	if err := e.BuilderDeposits.ValidateBounds(limitToInt(cfg.MaxBuilderDepositRequestsPerPayload)); err != nil {
		return fmt.Errorf("builder deposits exceed decoder resource limit: %w", err)
	}
	if err := e.BuilderExits.ValidateBounds(limitToInt(cfg.MaxBuilderExitRequestsPerPayload)); err != nil {
		return fmt.Errorf("builder exits exceed decoder resource limit: %w", err)
	}
	if e.isHeze() {
		if err := e.ValidatorPQRegistrations.ValidateBounds(int(cfg.MaxValidatorPQRegistrationRequestsPerPayload)); err != nil {
			return fmt.Errorf("validator pq registrations exceed decoder resource limit: %w", err)
		}
		if err := e.BuilderPQRegistrations.ValidateBounds(int(cfg.MaxBuilderPQRegistrationRequestsPerPayload)); err != nil {
			return fmt.Errorf("builder pq registrations exceed decoder resource limit: %w", err)
		}
	}
	if e.effectiveVersion() >= clparams.IzarVersion {
		if err := e.ValidatorPreregistrations.ValidateBounds(progressiveRequestDecodeLimit(solid.SizeValidatorPreregistrationRequest)); err != nil {
			return fmt.Errorf("validator preregistrations exceed decoder resource limit: %w", err)
		}
		if err := e.BuilderPreregistrations.ValidateBounds(progressiveRequestDecodeLimit(solid.SizeBuilderPreregistrationRequest)); err != nil {
			return fmt.Errorf("builder preregistrations exceed decoder resource limit: %w", err)
		}
		if err := e.VoluntaryExits.ValidateBounds(progressiveRequestDecodeLimit(solid.SizeVoluntaryExitRequest)); err != nil {
			return fmt.Errorf("voluntary exits exceed decoder resource limit: %w", err)
		}
		if err := e.SweepThresholds.ValidateBounds(progressiveRequestDecodeLimit(solid.SizeSetSweepThresholdRequest)); err != nil {
			return fmt.Errorf("sweep thresholds exceed decoder resource limit: %w", err)
		}
	}
	return e.validateListElements()
}

func rejectNilRequest[T solid.EncodableHashableSSZ](name string, isNil func(T) bool) func(int, T, int) error {
	return func(i int, request T, _ int) error {
		if isNil(request) {
			return fmt.Errorf("nil %s request at index %d", name, i)
		}
		return nil
	}
}

func (e *ExecutionRequests) UnmarshalJSON(b []byte) error {
	e.ensureLists()
	newDeposits := solid.NewStaticListSSZ[*solid.DepositRequest](int(e.cfg.MaxDepositRequestsPerPayload), solid.SizeDepositRequest)
	newWithdrawals := solid.NewStaticListSSZ[*solid.WithdrawalRequest](int(e.cfg.MaxWithdrawalRequestsPerPayload), solid.SizeWithdrawalRequest)
	newConsolidations := solid.NewStaticListSSZ[*solid.ConsolidationRequest](int(e.cfg.MaxConsolidationRequestsPerPayload), solid.SizeConsolidationRequest)
	newBuilderDeposits := solid.NewStaticListSSZ[*solid.BuilderDepositRequest](int(e.cfg.MaxBuilderDepositRequestsPerPayload), solid.SizeBuilderDepositRequest)
	newBuilderExits := solid.NewStaticListSSZ[*solid.BuilderExitRequest](int(e.cfg.MaxBuilderExitRequestsPerPayload), solid.SizeBuilderExitRequest)
	newValidatorPQRegistrations := newValidatorPQRegistrationRequests(e.cfg)
	newBuilderPQRegistrations := newBuilderPQRegistrationRequests(e.cfg)
	if e.effectiveVersion() >= clparams.GloasVersion {
		newDeposits = solid.NewStaticProgressiveListSSZWithDecodeLimit[*solid.DepositRequest](progressiveRequestDecodeLimit(solid.SizeDepositRequest), solid.SizeDepositRequest)
		newWithdrawals = solid.NewStaticProgressiveListSSZ[*solid.WithdrawalRequest](limitToInt(e.cfg.MaxWithdrawalRequestsPerPayload), solid.SizeWithdrawalRequest)
		newConsolidations = solid.NewStaticProgressiveListSSZ[*solid.ConsolidationRequest](limitToInt(e.cfg.MaxConsolidationRequestsPerPayload), solid.SizeConsolidationRequest)
		newBuilderDeposits = solid.NewStaticProgressiveListSSZ[*solid.BuilderDepositRequest](limitToInt(e.cfg.MaxBuilderDepositRequestsPerPayload), solid.SizeBuilderDepositRequest)
		newBuilderExits = solid.NewStaticProgressiveListSSZ[*solid.BuilderExitRequest](limitToInt(e.cfg.MaxBuilderExitRequestsPerPayload), solid.SizeBuilderExitRequest)
	}
	c := struct {
		Deposits        *solid.ListSSZ[*solid.DepositRequest]        `json:"deposits"`
		Withdrawals     *solid.ListSSZ[*solid.WithdrawalRequest]     `json:"withdrawals"`
		Consolidations  *solid.ListSSZ[*solid.ConsolidationRequest]  `json:"consolidations"`
		BuilderDeposits *solid.ListSSZ[*solid.BuilderDepositRequest] `json:"builder_deposits"`
		BuilderExits    *solid.ListSSZ[*solid.BuilderExitRequest]    `json:"builder_exits"`

		ValidatorPQRegistrations *solid.ListSSZ[*solid.ValidatorPQRegistrationRequest] `json:"validator_pq_registrations"`
		BuilderPQRegistrations   *solid.ListSSZ[*solid.BuilderPQRegistrationRequest]   `json:"builder_pq_registrations"`
	}{
		Deposits:        newDeposits,
		Withdrawals:     newWithdrawals,
		Consolidations:  newConsolidations,
		BuilderDeposits: newBuilderDeposits,
		BuilderExits:    newBuilderExits,

		ValidatorPQRegistrations: newValidatorPQRegistrations,
		BuilderPQRegistrations:   newBuilderPQRegistrations,
	}
	if err := json.Unmarshal(b, &c); err != nil {
		return err
	}
	c.Deposits = coalesceExecutionRequestList(c.Deposits, newDeposits)
	c.Withdrawals = coalesceExecutionRequestList(c.Withdrawals, newWithdrawals)
	c.Consolidations = coalesceExecutionRequestList(c.Consolidations, newConsolidations)
	c.BuilderDeposits = coalesceExecutionRequestList(c.BuilderDeposits, newBuilderDeposits)
	c.BuilderExits = coalesceExecutionRequestList(c.BuilderExits, newBuilderExits)
	c.ValidatorPQRegistrations = coalesceExecutionRequestList(c.ValidatorPQRegistrations, newValidatorPQRegistrations)
	c.BuilderPQRegistrations = coalesceExecutionRequestList(c.BuilderPQRegistrations, newBuilderPQRegistrations)
	if err := solid.RangeErr(c.Deposits, func(i int, request *solid.DepositRequest, _ int) error {
		if request == nil {
			return fmt.Errorf("deposit request %d is null", i)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := solid.RangeErr(c.Withdrawals, func(i int, request *solid.WithdrawalRequest, _ int) error {
		if request == nil {
			return fmt.Errorf("withdrawal request %d is null", i)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := solid.RangeErr(c.Consolidations, func(i int, request *solid.ConsolidationRequest, _ int) error {
		if request == nil {
			return fmt.Errorf("consolidation request %d is null", i)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := solid.RangeErr(c.BuilderDeposits, func(i int, request *solid.BuilderDepositRequest, _ int) error {
		if request == nil {
			return fmt.Errorf("builder deposit request %d is null", i)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := solid.RangeErr(c.BuilderExits, func(i int, request *solid.BuilderExitRequest, _ int) error {
		if request == nil {
			return fmt.Errorf("builder exit request %d is null", i)
		}
		return nil
	}); err != nil {
		return err
	}

	e.Deposits = c.Deposits
	e.Withdrawals = c.Withdrawals
	e.Consolidations = c.Consolidations
	e.BuilderDeposits = c.BuilderDeposits
	e.BuilderExits = c.BuilderExits
	if e.isHeze() {
		e.ValidatorPQRegistrations = c.ValidatorPQRegistrations
		e.BuilderPQRegistrations = c.BuilderPQRegistrations
	}
	e.ensureLists()
	if e.effectiveVersion() < clparams.GloasVersion && (e.BuilderDeposits.Len() > 0 || e.BuilderExits.Len() > 0) {
		return errors.New("builder execution requests before gloas")
	}
	if !e.isHeze() && (c.ValidatorPQRegistrations.Len() > 0 || c.BuilderPQRegistrations.Len() > 0) {
		return errors.New("pq registration execution requests before heze")
	}
	if e.effectiveVersion() < clparams.IzarVersion {
		return nil
	}
	e.ValidatorPreregistrations, e.BuilderPreregistrations, e.VoluntaryExits, e.SweepThresholds = nil, nil, nil, nil
	e.ensureLists()
	pq := struct {
		ValidatorPreregistrations *solid.ListSSZ[*solid.ValidatorPreregistrationRequest] `json:"validator_preregistrations"`
		BuilderPreregistrations   *solid.ListSSZ[*solid.BuilderPreregistrationRequest]   `json:"builder_preregistrations"`
		VoluntaryExits            *solid.ListSSZ[*solid.VoluntaryExitRequest]            `json:"voluntary_exits"`
		SweepThresholds           *solid.ListSSZ[*solid.SetSweepThresholdRequest]        `json:"sweep_thresholds"`
	}{e.ValidatorPreregistrations, e.BuilderPreregistrations, e.VoluntaryExits, e.SweepThresholds}
	if err := json.Unmarshal(b, &pq); err != nil {
		return err
	}
	return e.validateListElements()
}

func coalesceExecutionRequestList[T solid.EncodableHashableSSZ](list, empty *solid.ListSSZ[T]) *solid.ListSSZ[T] {
	if list == nil {
		return empty
	}
	return list
}

func (e *ExecutionRequests) MarshalJSON() ([]byte, error) {
	e.ensureLists()
	if e.effectiveVersion() < clparams.GloasVersion {
		return json.Marshal(struct {
			Deposits       *solid.ListSSZ[*solid.DepositRequest]       `json:"deposits"`
			Withdrawals    *solid.ListSSZ[*solid.WithdrawalRequest]    `json:"withdrawals"`
			Consolidations *solid.ListSSZ[*solid.ConsolidationRequest] `json:"consolidations"`
		}{
			Deposits:       e.Deposits,
			Withdrawals:    e.Withdrawals,
			Consolidations: e.Consolidations,
		})
	}
	return json.Marshal(struct {
		Deposits                  *solid.ListSSZ[*solid.DepositRequest]                  `json:"deposits"`
		Withdrawals               *solid.ListSSZ[*solid.WithdrawalRequest]               `json:"withdrawals"`
		Consolidations            *solid.ListSSZ[*solid.ConsolidationRequest]            `json:"consolidations"`
		BuilderDeposits           *solid.ListSSZ[*solid.BuilderDepositRequest]           `json:"builder_deposits"`
		BuilderExits              *solid.ListSSZ[*solid.BuilderExitRequest]              `json:"builder_exits"`
		ValidatorPQRegistrations  *solid.ListSSZ[*solid.ValidatorPQRegistrationRequest]  `json:"validator_pq_registrations,omitempty"`
		BuilderPQRegistrations    *solid.ListSSZ[*solid.BuilderPQRegistrationRequest]    `json:"builder_pq_registrations,omitempty"`
		ValidatorPreregistrations *solid.ListSSZ[*solid.ValidatorPreregistrationRequest] `json:"validator_preregistrations,omitempty"`
		BuilderPreregistrations   *solid.ListSSZ[*solid.BuilderPreregistrationRequest]   `json:"builder_preregistrations,omitempty"`
		VoluntaryExits            *solid.ListSSZ[*solid.VoluntaryExitRequest]            `json:"voluntary_exits,omitempty"`
		SweepThresholds           *solid.ListSSZ[*solid.SetSweepThresholdRequest]        `json:"sweep_thresholds,omitempty"`
	}{
		Deposits:                  e.Deposits,
		Withdrawals:               e.Withdrawals,
		Consolidations:            e.Consolidations,
		BuilderDeposits:           e.BuilderDeposits,
		BuilderExits:              e.BuilderExits,
		ValidatorPQRegistrations:  e.ValidatorPQRegistrations,
		BuilderPQRegistrations:    e.BuilderPQRegistrations,
		ValidatorPreregistrations: e.ValidatorPreregistrations,
		BuilderPreregistrations:   e.BuilderPreregistrations,
		VoluntaryExits:            e.VoluntaryExits,
		SweepThresholds:           e.SweepThresholds,
	})
}

func DecodeExecutionRequestsList(cfg *clparams.BeaconChainConfig, requests []hexutil.Bytes, version clparams.StateVersion) (*ExecutionRequests, error) {
	out := NewExecutionRequestsWithVersion(cfg, version)
	lastType := -1
	for i, request := range requests {
		if len(request) <= 1 {
			return nil, fmt.Errorf("execution request %d has no request data", i)
		}
		requestType := int(request[0])
		if requestType <= lastType {
			return nil, fmt.Errorf("execution request type %d is not strictly ascending", request[0])
		}
		lastType = requestType
		data := request[1:]
		switch request[0] {
		case byte(cfg.DepositRequestType):
			if err := out.Deposits.DecodeSSZ(data, int(version)); err != nil {
				return nil, err
			}
		case byte(cfg.WithdrawalRequestType):
			if err := out.Withdrawals.DecodeSSZ(data, int(version)); err != nil {
				return nil, err
			}
		case byte(cfg.ConsolidationRequestType):
			if err := out.Consolidations.DecodeSSZ(data, int(version)); err != nil {
				return nil, err
			}
		case byte(cfg.BuilderDepositRequestType):
			if version < clparams.GloasVersion {
				return nil, errors.New("builder deposit request before gloas")
			}
			if err := out.BuilderDeposits.DecodeSSZ(data, int(version)); err != nil {
				return nil, err
			}
		case byte(cfg.BuilderExitRequestType):
			if version < clparams.GloasVersion {
				return nil, errors.New("builder exit request before gloas")
			}
			if err := out.BuilderExits.DecodeSSZ(data, int(version)); err != nil {
				return nil, err
			}
		case byte(cfg.ValidatorPQRegistrationRequestType):
			if !version.IsHezeLineage() {
				return nil, errors.New("validator pq registration request before heze")
			}
			if err := out.ValidatorPQRegistrations.DecodeSSZ(data, int(version)); err != nil {
				return nil, err
			}
		case byte(cfg.BuilderPQRegistrationRequestType):
			if !version.IsHezeLineage() {
				return nil, errors.New("builder pq registration request before heze")
			}
			if err := out.BuilderPQRegistrations.DecodeSSZ(data, int(version)); err != nil {
				return nil, err
			}
		case byte(cfg.ValidatorPreregistrationRequestType):
			if version < clparams.IzarVersion {
				return nil, errors.New("validator preregistration request before izar")
			}
			if err := out.ValidatorPreregistrations.DecodeSSZ(data, int(version)); err != nil {
				return nil, err
			}
		case byte(cfg.BuilderPreregistrationRequestType):
			if version < clparams.IzarVersion {
				return nil, errors.New("builder preregistration request before izar")
			}
			if err := out.BuilderPreregistrations.DecodeSSZ(data, int(version)); err != nil {
				return nil, err
			}
		case byte(cfg.VoluntaryExitRequestType):
			if version < clparams.IzarVersion {
				return nil, errors.New("voluntary exit request before izar")
			}
			if err := out.VoluntaryExits.DecodeSSZ(data, int(version)); err != nil {
				return nil, err
			}
		case byte(cfg.SweepThresholdRequestType):
			if version < clparams.IzarVersion {
				return nil, errors.New("sweep threshold request before izar")
			}
			if err := out.SweepThresholds.DecodeSSZ(data, int(version)); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("unknown execution request type %d", request[0])
		}
	}
	return out, nil
}

func ComputeExecutionRequestHash(executionRequests []hexutil.Bytes) common.Hash {
	sha := sha256.New()
	for _, r := range executionRequests {
		hi := sha256.Sum256(r)
		sha.Write(hi[:])
	}
	h := common.BytesToHash(sha.Sum(nil))
	return h
}
