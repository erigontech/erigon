# Snapshot file names: one spelling, and how to check it

Written after a day lost to an index being rebuilt over a downloaded
one, where three of the wrong answers came from reasoning about names
instead of reading them.

## The invariant, measured

A torrent's metadata name **is the file's path relative to the
snapshots root**. Measured across every kind present in a hoodi
archive and a hoodi minimal datadir:

| suffix | lives in | torrent metadata name |
|---|---|---|
| `.seg` `.idx` | top level, **and** `caplin/` | the relative path, including `caplin/` |
| `.kv` `.kvi` `.kvei` `.bt` | `domain/` | `domain/<name>` |
| `.v` | `history/` | `history/<name>` |
| `.ef` | `idx/` | `idx/<name>` |
| `.vi` `.efi` | `accessor/` | `accessor/<name>` |
| `.toml` `.txt` `.json` | top level | bare |

Bare at the top level, prefixed below it. No exceptions found.

## Rules

1. **The relative path is the name.** Not the leaf, not the absolute
   path. Anything keyed by file name keys by the path relative to the
   snapshots root, because that is what a torrent carries and what
   registration passes.
2. **Normalise toward that spelling, never away from it.** Taking a
   basename to "simplify" a key loses the directory and silently
   misses every file below the root.
3. **A name→directory mapping cannot switch on the suffix alone.**
   `.seg` and `.idx` have two homes, top level and `caplin/`. A
   suffix switch necessarily answers one of them wrongly.
4. **Conversions must be idempotent.** A name may already carry its
   prefix. `RelPathForName` is idempotent by design; anything new has
   to be, or double-prefixing follows.
5. **Confirm a spelling against the data, not the code.** The
   authority is the `.torrent` sidecar and the directory listing.
   Reading two call sites and comparing the expressions is how the
   wrong answer gets written down as a finding.

## The open defect this found

`SubdirForName` switches on suffix and has no caplin case, so for
`caplin/<name>.seg` and `caplin/<name>.idx` it returns `""` and
`RelPathForName` yields the bare name. The torrent carries
`caplin/<name>`, so **every lookup keyed through `RelPathForName`
misses for caplin files** — including the downloader's
`dropTorrentByNameLocked` and the index-build download check.

Shown directly:

```
on disk:  caplin/v1.1-000000-000050-ActiveValidatorIndicies.seg
torrent:  caplin/v1.1-000000-000050-ActiveValidatorIndicies.seg
RelPath:  v1.1-000000-000050-ActiveValidatorIndicies.seg
```

`snaptype.IsCaplinType(Enum)` already exists, so the fix is to
classify by parsed type rather than by suffix. Upstream did exactly
that in `#26879` ("use registered Caplin types instead of name
prefixes"), which this branch does not carry — so prefer taking that
over writing a second, divergent answer.

## How to re-run the check

Walk a datadir, read each `.torrent`'s `name` field, and compare it to
the sidecar's own path relative to the snapshots root. Any row where
they differ is a file some component cannot find.
