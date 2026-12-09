# Caplin consensus spec tests

## PQ mainnet

With `GITHUB_TOKEN` set to a token with Actions read access, run from the repository root:

```sh
make test-fixtures-cl-pq
make -C cl/spectest pq
```

To use an already unpacked tarball, set `CL_PQ_SPECTEST_DIR` to the directory containing `tests/mainnet/pq` instead of running the Make target.

The test builds only with the `spectest_pq` tag, which the `pq` target sets, so the other spectest targets do not need the PQ fixtures.

The test checks per-runner case counts, file count and total unpacked bytes against the pinned artifact. The `pq` target also checks the skip status and reason of all 1,334 cases. A skipped case does not establish PQ conformance: its handler has not been implemented yet ([B1.1](https://github.com/erigontech/erigon/issues/27571), [PQ observer plan](https://github.com/erigontech/erigon/issues/27191)).
