# Caplin consensus spec tests

## PQ mainnet

With `GITHUB_TOKEN` set to a token with Actions read access, run from the repository root:

```sh
make test-fixtures-cl-pq
go test -count=1 -tags spectest -run '^TestPQCaseCounts$' -v ./cl/spectest
```

To use an already unpacked tarball, set `CL_PQ_SPECTEST_DIR` to the directory containing `tests/mainnet/pq` instead of running the Make target.

The test checks case counts against the pinned artifact. A skipped case does not establish PQ conformance: its handler has not been implemented yet ([B1.1](https://github.com/erigontech/erigon/issues/27571), [PQ observer plan](https://github.com/erigontech/erigon/issues/27191)).
