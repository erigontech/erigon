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

package lifecycle

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/validation"
)

// stubValidator is a minimal Validator for tests: returns a configured
// error and tracks call count.
type stubValidator struct {
	name  string
	err   error
	calls int
}

func (s *stubValidator) Name() string { return s.name }
func (s *stubValidator) Validate(_ *snapshot.FileEntry, _ validation.ContentSource) error {
	s.calls++
	return s.err
}

// stubStepValidator tracks call count + file-list snapshot for batch tests.
type stubStepValidator struct {
	name      string
	err       error
	calls     int
	lastFiles []*snapshot.FileEntry
}

func (s *stubStepValidator) Name() string { return s.name }
func (s *stubStepValidator) ValidateStep(_ context.Context, files []*snapshot.FileEntry) error {
	s.calls++
	s.lastFiles = files
	return s.err
}

func TestBuildOnBatchValidation_StepCompleteAdvancesAtomically(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	primary := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kv", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	dep := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kvi", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	_ = inv.AddFile(primary)
	_ = inv.AddFile(dep)

	v := &stubStepValidator{name: "presence"}
	err := BuildOnBatchValidation(validation.StepChain{v}, inv, nil)(context.Background(), primary)
	require.NoError(t, err)
	require.Equal(t, 1, v.calls, "batch validator runs once for the step")
	require.Len(t, v.lastFiles, 2, "validator received both step-siblings")

	for _, name := range []string{primary.Name, dep.Name} {
		state, _ := inv.LifecycleState(name)
		require.Equal(t, snapshot.LifecycleAdvertisable, state,
			"step-sibling %q must advance atomically", name)
	}
}

// The production path is the batch one, so a step that passes has to leave the
// declaration on every file of the step, not just on the one that triggered it.
func TestBuildOnBatchValidation_RecordsWhatThePassDeclares(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	primary := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kv", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	dep := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kvi", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	_ = inv.AddFile(primary)
	_ = inv.AddFile(dep)

	chain := validation.StepChain{&stubStepValidator{name: "presence"}}
	require.NoError(t, BuildOnBatchValidation(chain, inv, nil)(context.Background(), primary))

	for _, name := range []string{primary.Name, dep.Name} {
		declared, ok := inv.Attestation(name)
		require.True(t, ok)
		require.Equal(t, snapshot.AttestationUnvouched, declared,
			"a structural step chain passed over %q, which vouches for nothing", name)
	}
}

func TestBuildOnBatchValidation_IncompleteStepNoOps(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	primary := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kv", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	// Sibling still at Downloaded — step is not complete.
	dep := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kvi", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleDownloaded, Local: true,
	}
	_ = inv.AddFile(primary)
	_ = inv.AddFile(dep)

	v := &stubStepValidator{name: "presence"}
	require.NoError(t, BuildOnBatchValidation(validation.StepChain{v}, inv, nil)(context.Background(), primary))
	require.Equal(t, 0, v.calls,
		"step incomplete (sibling below Indexed) → batch validator does not run")

	state, _ := inv.LifecycleState(primary.Name)
	require.Equal(t, snapshot.LifecycleIndexed, state,
		"primary stays at Indexed waiting for siblings")
}

func TestBuildOnBatchValidation_ValidationFailureLeavesStepAtIndexed(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	primary := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kv", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	dep := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kvi", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	_ = inv.AddFile(primary)
	_ = inv.AddFile(dep)

	wantErr := errors.New("simulated batch failure")
	v := &stubStepValidator{name: "presence", err: wantErr}
	err := BuildOnBatchValidation(validation.StepChain{v}, inv, nil)(context.Background(), primary)
	require.ErrorIs(t, err, wantErr)

	for _, name := range []string{primary.Name, dep.Name} {
		state, _ := inv.LifecycleState(name)
		require.Equal(t, snapshot.LifecycleIndexed, state,
			"validation failure leaves the step at Indexed; sweep retries")
	}
}

func TestBuildOnBatchValidation_SingletonAdvancesDirectly(t *testing.T) {
	t.Parallel()
	// Non-stepped file (caplin / meta / salt) — has no step-siblings,
	// advances individually.
	inv := snapshot.NewInventory()
	e := &snapshot.FileEntry{
		Name: "erigondb.toml", Kind: snapshot.KindMeta,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	_ = inv.AddFile(e)

	v := &stubStepValidator{name: "presence"}
	require.NoError(t, BuildOnBatchValidation(validation.StepChain{v}, inv, nil)(context.Background(), e))

	state, _ := inv.LifecycleState(e.Name)
	require.Equal(t, snapshot.LifecycleAdvertisable, state,
		"singletons skip the batch path and advance directly")
	require.Equal(t, 0, v.calls,
		"batch validator is not invoked for singletons")
}

func TestBuildOnBatchValidation_MinimumAdvancesBeforeExtras(t *testing.T) {
	t.Parallel()
	// Step has minimum (.kv + .kvi) Indexed AND extras (.v) still
	// Downloaded — minimum should advance to Advertisable, extras
	// should stay at Downloaded.
	inv := snapshot.NewInventory()
	primary := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kv", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	primaryAcc := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kvi", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	extras := &snapshot.FileEntry{
		Name: "v1.0-accountsHistory.0-256.v", Domain: snapshot.DomainAccounts, Kind: snapshot.KindHistory,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleDownloaded, Local: true,
	}
	require.NoError(t, inv.AddFile(primary))
	require.NoError(t, inv.AddFile(primaryAcc))
	require.NoError(t, inv.AddFile(extras))

	v := &stubStepValidator{name: "presence"}
	require.NoError(t, BuildOnBatchValidation(validation.StepChain{v}, inv, nil)(context.Background(), primary))

	// Minimum advanced.
	state, _ := inv.LifecycleState(primary.Name)
	require.Equal(t, snapshot.LifecycleAdvertisable, state, "primary advances")
	state, _ = inv.LifecycleState(primaryAcc.Name)
	require.Equal(t, snapshot.LifecycleAdvertisable, state, "accessor advances")

	// Extras did NOT advance.
	state, _ = inv.LifecycleState(extras.Name)
	require.Equal(t, snapshot.LifecycleDownloaded, state,
		"extras stay at Downloaded; not yet ready for batch validation")

	require.Equal(t, 1, v.calls,
		"chain ran once across the minimum subset")
}

func TestBuildOnBatchValidation_ExtrasAdvanceOnSecondPass(t *testing.T) {
	t.Parallel()
	// Minimum already at Advertisable from a previous handler invocation;
	// extras now at Indexed → second pass advances extras.
	inv := snapshot.NewInventory()
	primary := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kv", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleAdvertisable, Local: true, Advertisable: true,
	}
	primaryAcc := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kvi", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleAdvertisable, Local: true, Advertisable: true,
	}
	extras := &snapshot.FileEntry{
		Name: "v1.0-accountsHistory.0-256.v", Domain: snapshot.DomainAccounts, Kind: snapshot.KindHistory,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	require.NoError(t, inv.AddFile(primary))
	require.NoError(t, inv.AddFile(primaryAcc))
	require.NoError(t, inv.AddFile(extras))

	v := &stubStepValidator{name: "presence"}
	require.NoError(t, BuildOnBatchValidation(validation.StepChain{v}, inv, nil)(context.Background(), extras))

	state, _ := inv.LifecycleState(extras.Name)
	require.Equal(t, snapshot.LifecycleAdvertisable, state,
		"extras advance once full step is Indexed")
	require.Len(t, v.lastFiles, 1, "chain runs across extras-only on second pass")
}

func TestBuildOnBatchValidation_BothPassesInOneCall(t *testing.T) {
	t.Parallel()
	// All files at Indexed simultaneously. Single handler invocation
	// fires both passes: minimum first (advances minimum), then extras
	// (advances extras).
	inv := snapshot.NewInventory()
	files := []*snapshot.FileEntry{
		{Name: "v1.0-accounts.0-256.kv", Domain: snapshot.DomainAccounts, FromStep: 0, ToStep: 256, State: snapshot.LifecycleIndexed, Local: true},
		{Name: "v1.0-accounts.0-256.kvi", Domain: snapshot.DomainAccounts, FromStep: 0, ToStep: 256, State: snapshot.LifecycleIndexed, Local: true},
		{Name: "v1.0-accountsHistory.0-256.v", Domain: snapshot.DomainAccounts, Kind: snapshot.KindHistory, FromStep: 0, ToStep: 256, State: snapshot.LifecycleIndexed, Local: true},
	}
	for _, f := range files {
		require.NoError(t, inv.AddFile(f))
	}

	v := &stubStepValidator{name: "presence"}
	require.NoError(t, BuildOnBatchValidation(validation.StepChain{v}, inv, nil)(context.Background(), files[0]))

	for _, f := range files {
		state, _ := inv.LifecycleState(f.Name)
		require.Equal(t, snapshot.LifecycleAdvertisable, state)
	}
	require.Equal(t, 2, v.calls, "chain runs twice — once per pass")
}

func TestBuildOnBatchValidation_BlockStepWaitsForCommitmentBinding(t *testing.T) {
	t.Parallel()
	// Block-domain step (empty Domain) at Indexed but no commitment
	// binding registered yet → handler returns nil, files stay at
	// Indexed. This is the "block files wait until verified via
	// commitment" semantics — no quarantine, no advance, just wait.
	inv := snapshot.NewInventory()
	headers := &snapshot.FileEntry{
		Name: "v1.1-000900-001000-headers.seg",
		// Block files have empty Domain. They populate the block axis
		// (FromBlock/ToBlock); FromStep/ToStep stay zero until a
		// commitment binding establishes the step.
		FromBlock: 900_000, ToBlock: 1_000_000,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	headersIdx := &snapshot.FileEntry{
		Name:      "v1.1-000900-001000-headers.idx",
		FromBlock: 900_000, ToBlock: 1_000_000,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	require.NoError(t, inv.AddFile(headers))
	require.NoError(t, inv.AddFile(headersIdx))

	v := &stubStepValidator{name: "presence"}
	require.NoError(t, BuildOnBatchValidation(validation.StepChain{v}, inv, nil)(context.Background(), headers))

	// Files stay at Indexed — no binding means no verification possible.
	state, _ := inv.LifecycleState(headers.Name)
	require.Equal(t, snapshot.LifecycleIndexed, state,
		"block files wait at Indexed until a commitment binding covers their range")
	require.Equal(t, 0, v.calls,
		"validator chain doesn't run when waiting for binding")
}

func TestBuildOnBatchValidation_BlockStepAdvancesAfterBindingRegistered(t *testing.T) {
	t.Parallel()
	// Same setup as the wait test, but with a commitment binding
	// registered FIRST. Now the block step is verifiable; the chain
	// runs and the step advances.
	inv := snapshot.NewInventory()

	// Commitment validator would have registered (step, block) for a
	// step covering blocks up to (or beyond) 1_000_000. We simulate
	// that by registering a binding directly.
	inv.RegisterStepBlockBoundary(1024 /* commitment ToStep */, 1_000_000 /* block at end */)

	headers := &snapshot.FileEntry{
		Name:      "v1.1-000900-001000-headers.seg",
		FromBlock: 900_000, ToBlock: 1_000_000,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	headersIdx := &snapshot.FileEntry{
		Name:      "v1.1-000900-001000-headers.idx",
		FromBlock: 900_000, ToBlock: 1_000_000,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	require.NoError(t, inv.AddFile(headers))
	require.NoError(t, inv.AddFile(headersIdx))

	v := &stubStepValidator{name: "presence"}
	require.NoError(t, BuildOnBatchValidation(validation.StepChain{v}, inv, nil)(context.Background(), headers))

	for _, name := range []string{headers.Name, headersIdx.Name} {
		state, _ := inv.LifecycleState(name)
		require.Equal(t, snapshot.LifecycleAdvertisable, state,
			"%s should advance once commitment binding covers its range", name)
	}
	require.GreaterOrEqual(t, v.calls, 1,
		"validator chain runs once binding is registered")
}

func TestBuildOnBatchValidation_EmptyChainAcceptsCompleteStep(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	primary := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kv", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	dep := &snapshot.FileEntry{
		Name: "v1.0-accounts.0-256.kvi", Domain: snapshot.DomainAccounts,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	_ = inv.AddFile(primary)
	_ = inv.AddFile(dep)

	require.NoError(t, BuildOnBatchValidation(nil, inv, nil)(context.Background(), primary))

	for _, name := range []string{primary.Name, dep.Name} {
		state, _ := inv.LifecycleState(name)
		require.Equal(t, snapshot.LifecycleAdvertisable, state)
	}
}

func TestBuildOnValidation_EmptyChainAdvancesUnconditionally(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	e := &snapshot.FileEntry{
		Name: "a.kv", Domain: snapshot.DomainAccounts,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	_ = inv.AddFile(e)

	require.NoError(t, BuildOnValidation(nil, nil, inv, nil)(context.Background(), e))

	state, _ := inv.LifecycleState("a.kv")
	require.Equal(t, snapshot.LifecycleAdvertisable, state,
		"empty chain accepts everything; entry must advance")
}

// A pass has to leave behind what it declared, or the manifest cannot tell a
// producer that checked structure and does not vouch from one that said
// nothing.
func TestBuildOnValidation_RecordsWhatThePassDeclares(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	e := &snapshot.FileEntry{
		Name: "a.kv", Domain: snapshot.DomainAccounts,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	_ = inv.AddFile(e)

	declared, ok := inv.Attestation("a.kv")
	require.True(t, ok)
	require.Equal(t, snapshot.AttestationUndeclared, declared,
		"nothing has run, so the entry declares nothing")

	chain := validation.Chain{&stubValidator{name: "range-ordering"}}
	require.NoError(t, BuildOnValidation(chain, nil, inv, nil)(context.Background(), e))

	declared, ok = inv.Attestation("a.kv")
	require.True(t, ok)
	require.Equal(t, snapshot.AttestationUnvouched, declared,
		"a structural chain passed, which vouches for nothing")
}

func TestBuildOnValidation_PassingChainAdvances(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	e := &snapshot.FileEntry{
		Name: "a.kv", Domain: snapshot.DomainAccounts,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	_ = inv.AddFile(e)

	v1 := &stubValidator{name: "name-not-empty"}
	v2 := &stubValidator{name: "range-ordering"}
	chain := validation.Chain{v1, v2}

	require.NoError(t, BuildOnValidation(chain, nil, inv, nil)(context.Background(), e))

	state, _ := inv.LifecycleState("a.kv")
	require.Equal(t, snapshot.LifecycleAdvertisable, state)
	require.Equal(t, 1, v1.calls)
	require.Equal(t, 1, v2.calls)
}

func TestBuildOnValidation_FailingChainHaltsAtIndexed(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	e := &snapshot.FileEntry{
		Name: "a.kv", Domain: snapshot.DomainAccounts,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	_ = inv.AddFile(e)

	wantErr := errors.New("file too small")
	v := &stubValidator{name: "size-matches-torrent", err: wantErr}
	chain := validation.Chain{v}

	err := BuildOnValidation(chain, nil, inv, nil)(context.Background(), e)
	require.Error(t, err)
	require.ErrorIs(t, err, wantErr)
	// Failing validator's name is in the error message per Chain.Validate.
	require.Contains(t, err.Error(), "size-matches-torrent")

	// State stays at Indexed for the next sweep to retry.
	state, _ := inv.LifecycleState("a.kv")
	require.Equal(t, snapshot.LifecycleIndexed, state)
}

func TestBuildOnValidation_ContentSourceFactoryFires(t *testing.T) {
	t.Parallel()
	// Verify that contentFor is invoked once per validation call and
	// the produced ContentSource flows into the validator. Confirms
	// the wiring; ContentSource semantics are tested in the validation
	// package itself.
	inv := snapshot.NewInventory()
	e := &snapshot.FileEntry{
		Name: "a.kv", Domain: snapshot.DomainAccounts,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	_ = inv.AddFile(e)

	contentCalled := 0
	expectedContent := validation.BytesContent("hello")

	contentFor := func(entry *snapshot.FileEntry) validation.ContentSource {
		contentCalled++
		require.Equal(t, "a.kv", entry.Name)
		return expectedContent
	}

	v := &contentAssertingValidator{expected: expectedContent}
	chain := validation.Chain{v}

	require.NoError(t, BuildOnValidation(chain, contentFor, inv, nil)(
		context.Background(), e,
	))
	require.Equal(t, 1, contentCalled,
		"contentFor must be invoked exactly once per handler call")
	require.True(t, v.received, "validator must receive the content from contentFor")
}

// contentAssertingValidator records that it received the expected
// ContentSource. Used by TestBuildOnValidation_ContentSourceFactoryFires.
type contentAssertingValidator struct {
	expected validation.ContentSource
	received bool
}

func (v *contentAssertingValidator) Name() string { return "content-asserter" }
func (v *contentAssertingValidator) Validate(_ *snapshot.FileEntry, content validation.ContentSource) error {
	if content != nil {
		v.received = true
	}
	return nil
}

func TestBuildOnBatchValidation_BlockRangeAdvancesWhenTheBindingFallsInsideIt(t *testing.T) {
	t.Parallel()
	// The frontier range: the newest validated commitment step records
	// state part-way through block 963_036, so the only binding anchors
	// inside [900_000, 1_000_000) rather than at its end. That
	// commitment file cannot advertise until this .seg does, so making
	// the range wait for a binding at ToBlock holds both back until a
	// later step lands.
	inv := snapshot.NewInventory()
	inv.RegisterStepBlockBoundary(390, 963_036)

	headers := &snapshot.FileEntry{
		Name:      "v1.1-000900-001000-headers.seg",
		FromBlock: 900_000, ToBlock: 1_000_000,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	headersIdx := &snapshot.FileEntry{
		Name:      "v1.1-000900-001000-headers.idx",
		FromBlock: 900_000, ToBlock: 1_000_000,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	require.NoError(t, inv.AddFile(headers))
	require.NoError(t, inv.AddFile(headersIdx))

	v := &stubStepValidator{name: "presence"}
	require.NoError(t, BuildOnBatchValidation(validation.StepChain{v}, inv, nil)(context.Background(), headers))

	for _, name := range []string{headers.Name, headersIdx.Name} {
		state, _ := inv.LifecycleState(name)
		require.Equal(t, snapshot.LifecycleAdvertisable, state,
			"%s holds the anchor block of a validated step and should advance", name)
	}
}

func TestBuildOnBatchValidation_BlockRangeBeyondTheNewestAnchorStillWaits(t *testing.T) {
	t.Parallel()
	// Accepting an anchor inside a range must not accept a range that
	// starts after the newest anchor: nothing attests those blocks yet,
	// and no commitment file is waiting on them either.
	inv := snapshot.NewInventory()
	inv.RegisterStepBlockBoundary(390, 963_036)

	headers := &snapshot.FileEntry{
		Name:      "v1.1-001000-001100-headers.seg",
		FromBlock: 1_000_000, ToBlock: 1_100_000,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	require.NoError(t, inv.AddFile(headers))

	v := &stubStepValidator{name: "presence"}
	require.NoError(t, BuildOnBatchValidation(validation.StepChain{v}, inv, nil)(context.Background(), headers))

	state, _ := inv.LifecycleState(headers.Name)
	require.Equal(t, snapshot.LifecycleIndexed, state,
		"a range starting past the newest anchor has nothing attesting it")
	require.Equal(t, 0, v.calls, "validator chain doesn't run for an unattested range")
}

// A standalone inverted index (logaddrs, logtopics, tracesfrom, tracesto) is a
// state file whose role names no domain. It carries a step range, so it belongs
// to its step's group and the step chain must gate it — dispatching on the
// domain alone sends it down the singleton path, where it reaches Advertisable
// without the chain running at all.
func TestBuildOnBatchValidation_AStandaloneIndexIsGatedByItsStep(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	primary := &snapshot.FileEntry{
		Name: "v1.0-logaddrs.0-256.ef", Kind: snapshot.KindIdx,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	accessor := &snapshot.FileEntry{
		Name: "v1.0-logaddrs.0-256.efi", Kind: snapshot.KindAccessor,
		FromStep: 0, ToStep: 256,
		State: snapshot.LifecycleIndexed, Local: true,
	}
	require.NoError(t, inv.AddFile(primary))
	require.NoError(t, inv.AddFile(accessor))

	v := &stubStepValidator{name: "presence", err: errors.New("step rejected")}
	err := BuildOnBatchValidation(validation.StepChain{v}, inv, nil)(context.Background(), primary)
	require.Error(t, err, "the step chain must gate a standalone index")

	state, _ := inv.LifecycleState(primary.Name)
	require.Equal(t, snapshot.LifecycleIndexed, state,
		"a rejected step must not leave the index Advertisable")
}
