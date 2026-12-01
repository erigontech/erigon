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

## There are two naming domains, and a bridge

A pass over every name conversion found that the codebase does not use
one spelling. It uses two, deliberately:

| domain | spelling | where it is set |
|---|---|---|
| inventory, lifecycle, set | **bare basename** | `provider.go` `addBootstrapFile`, `set.go` `memberKey` |
| downloader, torrent, disk | **path relative to the snapshots root** | the `.torrent` metadata |

The inventory normalises to a basename on purpose — two producers
reach it by different routes and have to converge on one key. The
comment at `provider.go:505` says so.

So the bridge between the domains is `RelPathForName` going out to the
downloader and `filepath.Base` coming back. **The bridge is the thing
that has to be right**, and it is the thing caplin breaks.

## Rules

1. **Know which domain you are in before you key anything.** An
   inventory name is a basename; a downloader or disk name is a
   relative path. A lookup that crosses domains without converting
   misses silently, and a miss looks exactly like "no such file".
2. **Convert at the boundary, explicitly.** `RelPathForName` going
   out, `filepath.Base` coming back. Never compare a name from one
   domain against a key from the other.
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

Because the bridge runs through `SubdirForName`, any file it cannot
place breaks the conversion in both directions.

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
