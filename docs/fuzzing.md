# Fuzzing

Erigon is fuzz-tested at the parsing and decoding boundaries that handle
untrusted input (peer messages, RLP/ABI payloads, on-disk codecs). This page
explains what is fuzzed, how to run the fuzzers locally, the nightly CI job, and
the [OSS-Fuzz](https://github.com/google/oss-fuzz) integration that runs them
continuously.

## Background

A fuzzer feeds randomly mutated inputs into a function looking for panics,
hangs, or assertion failures. Erigon uses Go's built-in
[native fuzzing](https://go.dev/doc/security/fuzz/) (`func FuzzXxx(f *testing.F)`
in `*_test.go` files) — no external tooling or build tags required.

Two things run these fuzzers:

- **The Go toolchain locally / in CI** (`go test -fuzz`) — see below.
- **OSS-Fuzz**, Google's continuous fuzzing service, which builds them into
  libFuzzer binaries and fuzzes them around the clock on dedicated
  infrastructure, reporting bugs to the Erigon maintainers.

## Fuzz targets

| Package | Fuzzers |
|---|---|
| `cl/persistence/blob_storage` | `FuzzParsePackHeader` |
| `db/datastruct/fusefilter` | `FuzzReaderOnBytes`, `FuzzReaderShardedOnBytes`, `FuzzWriterRoundTrip` |
| `db/recsplit/eliasfano16` | `FuzzSingleEliasFano`, `FuzzDoubleEliasFano` |
| `db/recsplit/eliasfano32` | `FuzzSingleEliasFano`, `FuzzDoubleEliasFano` |
| `db/recsplit` | `FuzzRecSplit` |
| `db/seg` | `FuzzCompress`, `FuzzDecompressMatch` |
| `db/seg/patricia` | `FuzzPatricia`, `FuzzLongestMatch` |
| `execution/abi` | `FuzzABI` |
| `execution/commitment/eip8297` | `FuzzPBinBitPathCodec` |
| `execution/commitment/v3/pbt` | `FuzzPBinProcessMatchesOracle` |
| `execution/commitment/nibbles` | `FuzzHexCompactRoundtrip` |
| `execution/types` | `FuzzRLP` |
| `execution/vm` | `FuzzPrecompiledContracts` |
| `execution/vm/runtime` | `FuzzVmRuntime` |
| `txnprovider/txpool` | `FuzzParseTx`, `FuzzPooledTransactions66`, `FuzzGetPooledTransactions66`, `FuzzOnNewBlocks` |

Each target keeps a committed seed corpus under its package's
`testdata/fuzz/<FuzzName>/`. These seeds are replayed as ordinary unit tests by
`go test ./...` (no `-fuzz` flag), so the seed corpus is already a regression
guard in the normal test suite.

## Running locally

Run one target with active mutation, either via the Makefile helper:

```bash
make fuzz PKG=./db/seg FUZZ=FuzzCompress FUZZTIME=30s   # FUZZTIME defaults to 60s
```

or directly with `go test`:

```bash
go test ./db/seg/ -run '^$' -fuzz '^FuzzCompress$' -fuzztime 30s
```

- `-run '^$'` disables the normal tests so only the fuzzer runs.
- `-fuzz` takes a single regexp matching one target in that package.
- Newly discovered "interesting" inputs are cached under
  `$(go env GOCACHE)/fuzz`; a crashing input is written to the package's
  `testdata/fuzz/<FuzzName>/` so it can be committed and replayed.
- A `FAIL` whose only detail is `context deadline exceeded`, with no file written
  under `testdata/fuzz/`, is the fuzzing engine misreporting the end of the
  `fuzztime` window, not a finding — rerun it
  ([golang/go#75804](https://github.com/golang/go/issues/75804), fixed in Go
  1.27). The nightly workflow recognises and ignores that exact signature;
  anything else is a real failure.

Replay just the seed + discovered corpus (no mutation), e.g. to reproduce a
crash file someone committed:

```bash
go test ./db/seg/ -run '^FuzzCompress$'
```

## Nightly CI

`TestEngineApiReorgSchedules` generates bounded schedules of extension, branch
changes, fork bounces, restart, pruning and invalid payloads. It compares every
resulting head with a branch executed without reorgs, including state, history,
canonical metadata and transaction indexes. CI runs the fixed schedules with both
the legacy parallel trie and commitment V3. The incremental bounce and restart
case disables commitment from block access lists. It checks that catch-up batches
commitment across blocks in `make test-all` and computes it per block in the
unwind workflow. The nightly workflow runs 100 additional seeds.

These node integration tests use a seeded generator because file builds and
restarts can exceed Go's native fuzz worker limit of ten seconds per input.
The failing subtest name contains its seed. This example replays `seed_123`.

```bash
ERIGON_REORG_SEED=123 go test ./execution/engineapi -run '^TestEngineApiReorgSchedules$/^seed_' -count=1 -timeout=10m
```

The default is one seed. Prefix the command with `ERIGON_REORG_CASES=3` to run
seeds 123, 124 and 125. If a shard times out, CI labels the seed that was running
when the shared time limit expired. That seed may pass on its own.

[`.github/workflows/test-fuzz.yml`](../.github/workflows/test-fuzz.yml) runs
every target nightly (03:00 UTC) on a free GitHub-hosted runner, each for a
short `fuzztime`, with a per-target corpus kept for 30 days as a `fuzz-corpus-<target>`
artifact. Each run continues from the newest artifact of its ref. It can also be triggered manually
(`workflow_dispatch`) with a custom `fuzztime` for a deeper ad-hoc run.

This is intentionally **not** part of the PR/merge CI gate: seed-corpus
regression is already covered by the normal test suite, and putting mutation
fuzzing on the gate would make it flaky (a newly found crash would fail
unrelated PRs).

On a scheduled failure the workflow:

1. uploads each crash's minimized reproducer as a `fuzz-crash-<target>`
   artifact on the run;
2. opens or updates a tracking issue labelled `nightly-fuzz`;
3. posts a Discord alert if the `DISCORD_WEBHOOK` repository secret is set
   (it no-ops quietly otherwise).

## OSS-Fuzz integration

The continuous integration with OSS-Fuzz lives in the
[`google/oss-fuzz`](https://github.com/google/oss-fuzz) repository under
`projects/erigon/` (`project.yaml`, `Dockerfile`, `build.sh`) — **not** in this
repo, to avoid drift with upstream's tooling. The `build.sh` there wires the
same native fuzzers up via `compile_native_go_fuzzer`.

- Project: https://github.com/google/oss-fuzz/tree/master/projects/erigon
- Onboarding PR: https://github.com/google/oss-fuzz/pull/15642
- OSS-Fuzz Go guide: https://google.github.io/oss-fuzz/getting-started/new-project-guide/go-lang/

Bugs found by OSS-Fuzz are reported privately to the project contacts and made
public after the standard 90-day disclosure window.

> **Note:** the `txnprovider/txpool` targets link the MDBX C library. They run
> in local/nightly CI fine, but are deferred in the upstream `build.sh` until
> validated under the OSS-Fuzz sanitizer toolchain.

## Adding a new fuzzer

1. Write `func FuzzXxx(f *testing.F)` in a `*_test.go` file, seeding it with
   `f.Add(...)` calls.
2. Commit a small seed corpus under `testdata/fuzz/FuzzXxx/` if useful.
3. Add the target to the matrix in
   [`.github/workflows/test-fuzz.yml`](../.github/workflows/test-fuzz.yml).
4. Add a `compile_native_go_fuzzer` line to `projects/erigon/build.sh` in the
   OSS-Fuzz repo (separate PR) so it is fuzzed continuously.

New fuzzers are **not** picked up automatically by either CI or OSS-Fuzz — both
lists are explicit.

## When a fuzzer finds a crash

A fuzz crash is a real failure. Investigate and fix it — do not skip the test or
delete the crash corpus (see the test-skip policy in the root `CLAUDE.md`).
Commit the reproducing input under `testdata/fuzz/<FuzzName>/` so the fix is
verified and the case stays covered.
