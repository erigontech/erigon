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

package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// CommitmentDomainValidator full-path testing requires a real
// TemporalRoDB with an aggregator that has a populated commitment
// domain — substantial fixture setup. The validator's full path is
// exercised end-to-end via the hoodi smoke run on a real
// publisher/consumer pair (see docs/plans/20260504-v2-operational-
// guide.md). These unit tests cover the shape: short-circuit on
// non-commitment domains, nil-safety on dependencies.

func TestCommitmentDomainValidator_NonCommitmentStepIsNoOp(t *testing.T) {
	t.Parallel()
	// Validator with nil dependencies — would panic if it tried to
	// open a tx. Non-commitment domains must short-circuit before
	// reaching the DB. The validator introspects files[0].Domain.
	v := CommitmentDomainValidator{}

	for _, domain := range []snapshot.Domain{
		snapshot.DomainAccounts,
		snapshot.DomainStorage,
		snapshot.DomainCode,
	} {
		files := []*snapshot.FileEntry{
			{Domain: domain, FromStep: 0, ToStep: 256},
		}
		err := v.ValidateStep(context.Background(), files)
		require.NoError(t, err,
			"non-commitment domain (%v) must short-circuit without reaching DB", domain)
	}
	// Empty file list also short-circuits.
	require.NoError(t, v.ValidateStep(context.Background(), nil))
}

func TestCommitmentDomainValidator_CommitmentStepRequiresDB(t *testing.T) {
	t.Parallel()
	// Commitment step with nil DB → explicit error, not a panic.
	v := CommitmentDomainValidator{}
	files := []*snapshot.FileEntry{
		{Domain: snapshot.DomainCommitment, FromStep: 0, ToStep: 256},
	}
	err := v.ValidateStep(context.Background(), files)
	require.Error(t, err)
	require.Contains(t, err.Error(), "nil DB")
}

func TestCommitmentDomainValidator_Name(t *testing.T) {
	t.Parallel()
	v := CommitmentDomainValidator{}
	require.Equal(t, "commitment_domain_state_at_end", v.Name())
}

// fakeStepValidator simulates the per-file accept/reject pattern of
// CommitmentDomainValidator without the DB infrastructure. Used to
// exercise seedLatestCommitmentBinding's candidate-iteration logic.
type fakeStepValidator struct {
	// acceptStep is the ToStep value the validator accepts; everything
	// else returns an error. Mirrors the production case where some
	// commitment files (e.g. mid-block written ones) are rejected.
	acceptStep uint64
	// fired is the names the validator was actually invoked on, in
	// order — lets tests assert iteration order.
	fired []string
	// onAccept (optional) registers a binding when validation passes,
	// mirroring the real CommitmentDomainValidator's side effect.
	onAccept func(toStep uint64)
}

func (f *fakeStepValidator) ValidateStep(_ context.Context, files []*snapshot.FileEntry) error {
	if len(files) == 0 {
		return nil
	}
	f.fired = append(f.fired, files[0].Name)
	if files[0].ToStep == f.acceptStep {
		if f.onAccept != nil {
			f.onAccept(files[0].ToStep)
		}
		return nil
	}
	return errStepRejected
}

var errStepRejected = simpleErr("rejected")

type simpleErr string

func (e simpleErr) Error() string { return string(e) }

// TestSeedLatestCommitmentBinding_FallsBackThroughCandidates exercises
// the candidate-iteration logic: bootstrap seeder must try commitment
// files in descending ToStep order and stop at the first one that
// validates. On the 2026-05-06 mainnet publisher run, the latest two
// commitment files were rejected (mid-block written) and the third
// passed — without the fallback no binding got registered, so the
// block-step wait gate stayed closed for every block file.
func TestSeedLatestCommitmentBinding_FallsBackThroughCandidates(t *testing.T) {
	t.Parallel()

	inv := snapshot.NewInventory()
	for _, e := range []*snapshot.FileEntry{
		{Domain: snapshot.DomainCommitment, FromStep: 0, ToStep: 256, Name: "v1.1-commitment.0-256.kv"},
		{Domain: snapshot.DomainCommitment, FromStep: 256, ToStep: 512, Name: "v1.1-commitment.256-512.kv"},
		{Domain: snapshot.DomainCommitment, FromStep: 512, ToStep: 768, Name: "v1.1-commitment.512-768.kv"},
	} {
		require.NoError(t, inv.AddFile(e))
	}

	v := &fakeStepValidator{
		acceptStep: 512, // middle candidate accepts
		onAccept: func(toStep uint64) {
			inv.RegisterStepBlockBoundary(toStep, 100_000)
		},
	}
	seedLatestCommitmentBinding(context.Background(), inv, v, nil)

	// Iteration is descending by ToStep: 768 (rejected) → 512 (accepted).
	// 256 must NOT be tried because 512 succeeded.
	require.Equal(t,
		[]string{"v1.1-commitment.512-768.kv", "v1.1-commitment.256-512.kv"},
		v.fired,
		"seeder should iterate descending and stop on first success")
	require.Len(t, inv.StepBlockBoundaries(), 1,
		"successful candidate registers exactly one binding")
}

// TestSeedLatestCommitmentBinding_AllCandidatesFail: when no candidate
// validates, the seeder must NOT register any binding (block-step gate
// stays closed; lifecycle's normal flow is responsible for producing a
// fresh commitment).
func TestSeedLatestCommitmentBinding_AllCandidatesFail(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Domain: snapshot.DomainCommitment, FromStep: 0, ToStep: 256,
		Name: "v1.1-commitment.0-256.kv",
	}))

	v := &fakeStepValidator{acceptStep: 9999} // matches nothing in inventory
	seedLatestCommitmentBinding(context.Background(), inv, v, nil)

	require.Empty(t, inv.StepBlockBoundaries(),
		"no binding should be registered when every candidate fails")
}

// TestSeedLatestCommitmentBinding_EmptyInventoryIsNoOp: a fresh
// consumer datadir has no commitment files yet — seeder must
// short-circuit cleanly.
func TestSeedLatestCommitmentBinding_EmptyInventoryIsNoOp(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	v := &fakeStepValidator{}
	seedLatestCommitmentBinding(context.Background(), inv, v, nil)
	require.Empty(t, v.fired)
	require.Empty(t, inv.StepBlockBoundaries())
}

// TestPausedCommitmentCache_GetPutForget exercises the cache's basic
// contract.
func TestPausedCommitmentCache_GetPutForget(t *testing.T) {
	t.Parallel()
	c := NewPausedCommitmentCache()

	_, ok := c.Get("missing.kv")
	require.False(t, ok)

	c.Put("a.kv", integrity.CommitmentRootInfo{TxNum: 8970, BlockNum: 25049601, BlockMaxTxNum: 1234567890})
	got, ok := c.Get("a.kv")
	require.True(t, ok)
	require.Equal(t, uint64(25049601), got.BlockNum)

	c.Forget("a.kv")
	_, ok = c.Get("a.kv")
	require.False(t, ok)
}

// TestPausedCommitmentCache_NilSafe verifies the nil receiver no-ops
// (the cache is optional; tests/tools without one must not crash).
func TestPausedCommitmentCache_NilSafe(t *testing.T) {
	t.Parallel()
	var c *PausedCommitmentCache
	_, ok := c.Get("any")
	require.False(t, ok)
	c.Put("any", integrity.CommitmentRootInfo{})
	c.Forget("any")
}

// TestCommitmentDomainValidator_RegisterBindingBreaksDeadlock verifies
// that registerBinding records the (step, block) binding from a Phase-A
// commitment record alone — independent of whether the commitment file
// itself reaches Advertisable.
//
// This is the deadlock break: a partial-block commitment pauses until
// its anchor block's .seg is Advertisable, and that .seg needs this
// binding to advance. Deferring binding registration until the pause
// clears locks the pair forever, so the test asserts the predicate
// lifecycle.runBlockGroup actually gates on — the range holding the
// anchor, not the anchor alone.
func TestCommitmentDomainValidator_RegisterBindingBreaksDeadlock(t *testing.T) {
	t.Parallel()

	inv := snapshot.NewInventory()
	const name = "v2.0-commitment.2496-2512.kv"
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Domain: snapshot.DomainCommitment, FromStep: 2496, ToStep: 2512, Name: name,
	}))

	v := CommitmentDomainValidator{Inventory: inv}
	// Partial-block record: TxNum inside the anchor block, not at its
	// boundary — this is the case that pauses in ValidateStep.
	info := integrity.CommitmentRootInfo{
		BlockNum:      10_883_292,
		TxNum:         981_249_999,
		BlockMinTxNum: 981_249_800,
		BlockMaxTxNum: 981_250_135,
	}
	require.True(t, info.PartialBlock(), "fixture must be a partial-block record")

	v.registerBinding(name, 2512, info)

	step, ok := inv.BlockToStep(10_883_292)
	require.True(t, ok, "partial-block commitment must register its binding even while paused")
	require.Equal(t, uint64(2512), step)

	// Recording the binding is only half of it: the .seg that holds the
	// anchor has to become attestable, and its range ends well past the
	// anchor block.
	step, ok = inv.BlockToStep(10_880_000)
	require.True(t, ok, "the block range holding the anchor must become attestable")
	require.Equal(t, uint64(2512), step)

	var got *snapshot.FileEntry
	for _, e := range inv.AllDomainFiles(snapshot.DomainCommitment) {
		if e.Name == name {
			got = e
		}
	}
	require.NotNil(t, got)
	require.True(t, got.Anchors.IsPartialBlock, "anchors stamped, marked partial-block")
	require.Equal(t, uint64(10_883_292), got.Anchors.AtBlock)
}

// TestCommitmentDomainValidator_RegisterBindingNilInventory verifies the
// helper no-ops when no inventory is wired (tools/tests may omit it).
func TestCommitmentDomainValidator_RegisterBindingNilInventory(t *testing.T) {
	t.Parallel()
	v := CommitmentDomainValidator{}
	v.registerBinding("v2.0-commitment.0-256.kv", 256, integrity.CommitmentRootInfo{BlockNum: 1})
}

// TestQuarantineCorruptStateFileFamily pins the boot-time quarantine
// contract for Bug #3: when safeExtractCommitmentRecord catches a panic
// (integrity.ErrCommitmentRecordInvalid), the whole on-disk file family
// sharing the .kv stem — the .kv itself, its accessors (.bt, .kvei,
// .kvi), and each of those + .torrent sidecars — must be renamed to
// <name>.corrupt so the next retire produces a fresh version and no
// runtime read touches the bad bytes. Sibling files (different stem)
// must NOT be touched.
func TestQuarantineCorruptStateFileFamily(t *testing.T) {
	t.Parallel()
	snapDir := t.TempDir()
	domainDir := filepath.Join(snapDir, "domain")
	require.NoError(t, os.MkdirAll(domainDir, 0o755))

	targetStem := "v2.1-commitment.300-301"
	targetFamily := []string{
		targetStem + ".kv",
		targetStem + ".kv.torrent",
		targetStem + ".bt",
		targetStem + ".bt.torrent",
		targetStem + ".kvei",
		targetStem + ".kvei.torrent",
	}
	// Sibling: a healthy commitment file whose stem overlaps in prefix
	// digits (300-301 vs 301-302) — quarantine must not touch it. Exact
	// stem match is required.
	sibling := "v2.1-commitment.301-302.kv"
	sidecarSibling := "v2.1-commitment.301-302.kv.torrent"
	// Also a wholly unrelated file that shouldn't move.
	unrelated := "v2.1-accounts.300-301.kv"

	for _, f := range append(append([]string{}, targetFamily...), sibling, sidecarSibling, unrelated) {
		require.NoError(t, os.WriteFile(filepath.Join(domainDir, f), []byte("test"), 0o644))
	}

	quarantineCorruptStateFileFamily(snapDir, targetFamily[0], "test", nil, log.New())

	// Every file in the target family is now <name>.corrupt.
	for _, f := range targetFamily {
		orig := filepath.Join(domainDir, f)
		_, statErr := os.Stat(orig)
		require.True(t, os.IsNotExist(statErr), "expected %s to be renamed away; got stat err=%v", f, statErr)

		corrupt := orig + ".corrupt"
		_, statErr = os.Stat(corrupt)
		require.NoError(t, statErr, "expected quarantined %s to exist", corrupt)
	}

	// Sibling + unrelated files untouched.
	for _, f := range []string{sibling, sidecarSibling, unrelated} {
		_, statErr := os.Stat(filepath.Join(domainDir, f))
		require.NoError(t, statErr, "quarantine must not touch %s", f)
		_, statErr = os.Stat(filepath.Join(domainDir, f+".corrupt"))
		require.True(t, os.IsNotExist(statErr), "quarantine must not create .corrupt for %s", f)
	}
}

// TestQuarantineCorruptStateFileFamily_Idempotent guards against a
// double-quarantine on repeat boots: a file already carrying the
// .corrupt suffix must not be re-renamed to .corrupt.corrupt.
func TestQuarantineCorruptStateFileFamily_Idempotent(t *testing.T) {
	t.Parallel()
	snapDir := t.TempDir()
	domainDir := filepath.Join(snapDir, "domain")
	require.NoError(t, os.MkdirAll(domainDir, 0o755))

	stem := "v2.1-commitment.300-301"
	require.NoError(t, os.WriteFile(filepath.Join(domainDir, stem+".kv.corrupt"), []byte("test"), 0o644))

	quarantineCorruptStateFileFamily(snapDir, stem+".kv", "test", nil, log.New())

	_, statErr := os.Stat(filepath.Join(domainDir, stem+".kv.corrupt"))
	require.NoError(t, statErr, "existing .corrupt file must be left alone")
	_, statErr = os.Stat(filepath.Join(domainDir, stem+".kv.corrupt.corrupt"))
	require.True(t, os.IsNotExist(statErr), "must not double-quarantine to .corrupt.corrupt")
}

// Producers disagree on the spelling of a state file's name: the lifecycle
// scan registers layout paths, Provider normalises to the bare basename, and
// the quarantine is driven from whichever spelling the inventory held. A
// quarantine that matches names by string prefix moves nothing when handed a
// layout path, and the entry is dropped from the inventory either way — which
// is the orphan the disk-clean assertion counts.
func TestQuarantineCorruptStateFileFamily_TakesTheSetWhateverTheSpelling(t *testing.T) {
	t.Parallel()
	for _, spelling := range []string{
		"v2.1-commitment.300-301.kv",
		"domain/v2.1-commitment.300-301.kv",
	} {
		t.Run(spelling, func(t *testing.T) {
			t.Parallel()
			snapDir := t.TempDir()
			domainDir := filepath.Join(snapDir, "domain")
			require.NoError(t, os.MkdirAll(domainDir, 0o755))

			stem := "v2.1-commitment.300-301"
			family := []string{stem + ".kv", stem + ".kv.torrent", stem + ".kvi", stem + ".kvi.torrent"}
			for _, f := range family {
				require.NoError(t, os.WriteFile(filepath.Join(domainDir, f), []byte("test"), 0o644))
			}

			quarantineCorruptStateFileFamily(snapDir, spelling, "test", nil, log.New())

			for _, f := range family {
				orig := filepath.Join(domainDir, f)
				_, err := os.Stat(orig)
				require.True(t, os.IsNotExist(err), "%s was left on disk", f)
				_, err = os.Stat(orig + ".corrupt")
				require.NoError(t, err, "%s was not quarantined", f)
			}
		})
	}
}

// Quarantine says the local bytes are not to be trusted, so a good copy has to
// come from somewhere else. Dropping the entry claims the name for a local
// producer, and with the claim standing nothing can deliver: the builder will
// not produce a name a peer publishes, and the downloader will not fetch a name
// a producer owns.
func TestQuarantineLeavesTheSetFetchable(t *testing.T) {
	t.Parallel()
	snapDir := t.TempDir()
	domainDir := filepath.Join(snapDir, "domain")
	require.NoError(t, os.MkdirAll(domainDir, 0o755))

	const name = "v2.0-accounts.410-411.kv"
	require.NoError(t, os.WriteFile(filepath.Join(domainDir, name), []byte("bad bytes"), 0o644))

	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Name:     name,
		Domain:   snapshot.Domain("accounts"),
		FromStep: 410,
		ToStep:   411,
		Local:    true,
	}))
	require.False(t, inv.IsProducing(name), "a file present in the set is not in flux")

	quarantineCorruptStateFileFamily(snapDir, name, "test", inv, log.New())

	require.NoFileExists(t, filepath.Join(domainDir, name), "the corrupt bytes are moved aside")
	require.False(t, inv.IsProducing(name),
		"a quarantine owes no rebuild, so it must not leave the name owned by a producer")
}
