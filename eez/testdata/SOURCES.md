# EEZ test data

Vectors and recordings consumed by the `eez/...` tests. Every expected value was produced outside Erigon: by the EEZ Solidity contracts, by the reference client, or read back from a chain. Files are vendored unchanged unless stated.

## vectors/

| File | Origin | Produced by |
|---|---|---|
| `rolling_hash_vectors.json` | `eez-association/eez-rollup0` at `a270a06a92131d1987d49903a4174eef04ce959c`, `crates/eez-protocol/tests/fixtures/` | `contracts/test/RollingHashVectors.t.sol` against `eez-core-protocol` `855fe0602484750861b4c31502a1a91355d33ed6` |
| `public_inputs_hash_vectors.json` | same | `contracts/test/PublicInputsHashVectors.t.sol` against the same revision |

Both files carry `schemaVersion`, `protocolCommit` and `solidityOracle`; the loaders in `eez/internal/testfixtures` reject any other values. `protocolCommit` is rewritten to `84a5b5207880f192a6a5896cbfe0bac5249db47f`, the revision 699169 and 916969 run: both oracles, and `CallHashVectors.t.sol`, pass unchanged against it (Foundry 1.8.5, solc 0.8.34), so every expected value holds there. The inputs of the rolling-hash vectors are fixed by the Solidity oracle, not by the file: rollup updates `[(1, 0x…11), (2^64-1, 0x…22)]`, proxy entry hash `0x…33`, call hash `0x…44`, return data `0xaabbcc`, static results `(true, 0xaabbcc)` then `(false, 0xdeadbeef)`.

License: `MIT OR Apache-2.0` (eez-rollup0).

`native-profile-v1.json` is `crates/eez-control-rpc/conformance/native-profile-v1.json` of `eez-association/eez-rollupX` at `d0130ab931fcdb264d0822707fc1ef5889122f6f`, the revision 699169 and 916969 run. Per its notes, its expected bytes were built by hand-written Python ABI and RLP encoders and cross-checked with Foundry `cast` 1.7.1; they are encodings, not execution outcomes. The loader requires format 1, validation version 7 and history envelope version 1.

License: `MIT` (eez-rollupX).

`unsafe_block_announcement_vectors.json.gz`, gzip-compressed with `gzip -9 -n`, holds known answers for the unsafe-block announcement of Rollup0 App. D.6 (`specs-draft` `2c6d346`), which publishes none: the domain tag App. D.6 states; for one key, the first development account of Hardhat and Anvil (`0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266`), on chain ids 6290, 1 and 2^64, the signed message, the `r || s || v` signature and the envelope; the first signature with the other `v`, which recovers another producer; and 26 envelopes for chain 6290 that each break one rule. `unsafe_block_announcement_vectors.go` beside it, a `//go:build ignore` program, produced them with `github.com/decred/dcrd/dcrec/secp256k1/v4` v4.4.1 (RFC 6979 signatures with low s, and recovery), `golang.org/x/crypto/sha3` v0.58.0 (Keccak-256) and RLP written out in it; Erigon signs with libsecp256k1 and hashes with `fastkeccak`. From the repository root, `go run ./eez/testdata/vectors/unsafe_block_announcement_vectors.go | gzip -9 -n > eez/testdata/vectors/unsafe_block_announcement_vectors.json.gz` regenerates the file; decompressed, its SHA-256 is `10936a67f0470da9f7b2adfe75e25cc3d2ff9439bf75486e03c2c647f7a1b5da`. Two pure-Python secp256k1 implementations with RFC 6979, one hashing with pycryptodome 3.23.0 and one with its own Keccak-f[1600], reproduced every valid vector and recovered the key from the high-s twin; they are not vendored.

`signed_head_p2p_v0.json.gz` is Appendix A, the test vector, of `docs/sequencer-p2p-spec.md` (signed heads and their gossip, v0) in `eez-association/eez-rollup0` at `c61f1e0f79008090d8ee39693a66f8269753364e`, transcribed from its tables and annotated hex listings: the key, chain id, registry and claim it signs; the 612-byte block, its hash, the EIP-712 domain separator and signing hash; the RFC 6979 signature; the 763-byte envelope RLP; the topic and the message id. It is gzip-compressed with `gzip -9 -n`; decompressed, its SHA-256 is `fceacefb750962e8ae5b39ad6522ae3753243fda67d32091ec3b693af5ebce12`. Upstream pins the same values in the `spec_vector` test of `crates/eez-p2p/src/wire.rs`. The block hash, signing hash, signature and message id are checked against Erigon's own computation of them, so a transcription error fails the tests.

License: `MIT OR Apache-2.0` (eez-rollup0).

`evm-golden/execution.json` is `stateless-ecdsa/testing/evm-golden/execution.json` of `eez-association/provers` at `b8a44fc934bfc654db0a21feb8ebc595cf0a8b17`, the `provers` submodule of `eez-association/eez-rollup0` at `d15778bf`; its SHA-256 is `8fcc4cb855f002a3f66401d9ef476baabbfc16a0b04494470c003b8ab858a7aa`. Per its README, `cargo test -p eez-prover-evm --test golden -- --ignored regenerate` recorded it on that workspace's revm EVM, and eez-rollup0's node EVM replays it unchanged. Nine scenarios, each a genesis, blocks in consensus RLP and per block either `invalid` or the post-state root, receipts root, logs bloom and gas used; the blocks' own headers carry placeholder roots and share one parent hash.

License: `MIT` (provers).

## windows/

Recorded L2 block windows with their execution witnesses, from `eez-association/eez-rollup0` at `a270a06a92131d1987d49903a4174eef04ce959c`, `crates/eez-prover-stateless/tests/fixtures/<name>/`. Each directory keeps the upstream `README.md` describing its recording. Blocks are consensus RLP (`debug_getRawBlock`), witnesses are reth `debug_executionWitness` results, `oracle.json` and `blocks.json` hold values read back from the chain or the reference signer.

| Window | L2 chain id | Content |
|---|---|---|
| `stateless-block-13` | 1 | one empty block; expected hash and state root are asserted by the upstream stateless tests |
| `stateless-checkpoint-2175` | 1 | one block with three transactions and per-transaction state roots; predates the native system transaction |
| `nonzero-outbound-630` | 1 | blocks 626 to 630 settled by one batch; the five-field `CrossChainCallExecuted` event makes it a rejection vector; `postbatch.json` uses a pre-855fe06 layout |
| `captured-devnet-window-84` | 6290 | blocks 79 to 84 settled by an anchor-only batch on a Kurtosis devnet; `postbatch.hex` is in the 855fe06 layout |

License: `MIT OR Apache-2.0` (eez-rollup0).

`captured-devnet-window-468` and `captured-devnet-anchor-402` are from `NethermindEth/nethermind` at `a4cf778e119f29a1a5b6c138788ea3cadfd6262a` (`feature/eez-l2-execution`), `src/Nethermind/Nethermind.Eez.Test/Fixtures/<name>/`. Per that directory's README they were recorded on 2026-10-13 from a Kurtosis devnet of eez-rollup0 `fede75fc185f11a0b330de999dbffeae6d49d777` with core protocol `855fe06`; blocks come from `debug_getRawBlock`, witnesses from `debug_executionWitness`, calldata and proofs from the mined L1 transactions, the public inputs hash from the signer's `window_signed` record, and `chain-config.json` from the devnet genesis, `feeCollector` included.

| Window | L2 chain id | Content |
|---|---|---|
| `captured-devnet-window-468` | 6290 | blocks 463 to 468; block 468 carries two `loadExecutionTable` system transactions each followed by a user transaction, then an `executeIncomingCrossChainCall` system transaction |
| `captured-devnet-anchor-402` | 6290 | blocks 397 to 402 settled by an anchor-only batch; block 397 carries an ordinary transaction |

License: `LGPL-3.0-only` (nethermind).

`captured-devnet-inbound-624`, `captured-devnet-outbound-630`, `captured-devnet-outbound-678` and `captured-devnet-mixed-774` were recorded on 2026-11-27 from a Kurtosis devnet of eez-rollup0 `4e806552a2abe1f8eca50e3a0ce5a0c32ddda5af` (deployment and `eez-proof-signer` images built locally) with core protocol `143d87e62cade98bfc122d612638dcaaf1c85633`, an Erigon sequencer and composer at `afe4da2c5a` sequencing the chain. Blocks come from Erigon's `debug_getRawBlock`, witnesses from its `eez_executionWitnessByNumber`, `postbatch.hex` is the mined L1 transaction's input, `shared_public_input` its `BatchPosted` event, `l1_parent_hash` and `l1_timestamp` its inclusion block, `public_inputs_hash` the reference signer's `window_signed` record, and `chain-config.json` the `config` of the devnet genesis. Each batch is live (`blockNumber` 2^64 − 1).

| Window | L2 chain id | Content |
|---|---|---|
| `captured-devnet-inbound-624` | 6290 | blocks 607 to 624; block 624 carries one `executeIncomingCrossChainCall` system transaction, a bridge deposit |
| `captured-devnet-outbound-630` | 6290 | blocks 625 to 630; block 630 carries one `loadExecutionTable` system transaction and its user transaction, a withdrawal |
| `captured-devnet-outbound-678` | 6290 | blocks 673 to 678; block 678 carries four outbound pairs; its posting creates the L1 proxies they call through |
| `captured-devnet-mixed-774` | 6290 | blocks 769 to 774; block 774 carries four outbound pairs, then four inbound deliveries |

`native-devnet-inbound-204`, `native-devnet-mixed-210` and `native-devnet-outbound-216` were recorded on 2026-12-15 from a Kurtosis devnet of eez-rollup0 `d15778bff8eb65608f0d45385d96c3bd05487c1c` (node, `eez-proof-signer` and deployment images built locally, explorers off) with core protocol `143d87e62cade98bfc122d612638dcaaf1c85633`, its single-process `eez-node` composing, under two `cross-chain-wave.sh` waves in mixed mode. Blocks come from reth's `debug_getRawBlock`, witnesses from its `debug_executionWitness`, `postbatch.hex` is the mined L1 transaction's input, `shared_public_input` its `BatchPosted` event, `l1_parent_hash` and `l1_timestamp` its inclusion block, `public_inputs_hash` the `recomputed_public_inputs_hash` of the reference signer's `window_signed` record, `proof_system` and `attester` the deployment's, `proof_system_vkey` the rollup manager's `verificationKey(proof_system)` on L1, and `chain-config.json` the `config` of the deployed L2 genesis. Each batch is live. `native-devnet-pure-1062` and `native-devnet-siblings-1128` come from the same devnet and day, recorded alike: 1062 after a `cross-chain-wave.sh` wave in `mixed-pure` mode, 1128 after a transaction calling `setSameValueTwice(79)` on the wave's L2 `SetterWrapper`, sent to the composer's L2 front.

| Window | L2 chain id | Content |
|---|---|---|
| `native-devnet-inbound-204` | 6290 | blocks 199 to 204; block 204 carries three type-0x45 `executeIncomingCrossChainCall` deliveries |
| `native-devnet-mixed-210` | 6290 | blocks 205 to 210; block 210 carries two type-0x45 loads, each before its user transaction, then a delivery |
| `native-devnet-outbound-216` | 6290 | blocks 211 to 216; block 216 carries two type-0x45 loads, each before its user transaction |
| `native-devnet-pure-1062` | 6290 | blocks 1057 to 1062, after a `mixed-pure` wave; block 1059 carries an ordinary transaction, block 1062 three type-0x45 deliveries |
| `native-devnet-siblings-1128` | 6290 | blocks 1123 to 1128; block 1128 carries one type-0x45 load of two rows before its user transaction, `setSameValueTwice(79)` on the wave's L2 `SetterWrapper`, two L2-to-L1 calls settled in one entry and one DA bracket |

License: `MIT OR Apache-2.0` (eez-rollup0).

## chiado/

`anchor-23507949.json` is a settlement mined on the eez.dev Chiado testnet (L1 Gnosis Chiado, chain id 10200; L2 chain id 699069), read from `https://eez.dev/rpc/l1` on 2026-10-14. The file is curated, not a raw RPC dump:

- `transaction`: the settling transaction from `eth_getTransactionByBlockHashAndIndex`. It is a type-3 transaction carrying one blob; the blob is not recorded.
- `logs` and `receiptStatus`: from `eth_getTransactionReceipt`.
- `stateAtBlock`: `eth_call` results at block 23507949 for `signer()` on the proof system, `verificationKey(address)` and `threshold()` on the rollup manager, and `rollups(1)` on the registry.

The loader test rebuilds the transaction from its fields and requires the mined hash and the recovered sender.

`rollup-created-23413747.json` is the `RollupCreated` log registering rollup 1, from `eth_getLogs` on `https://rpc.chiadochain.net` on 2026-10-14; `https://gnosis-chiado-rpc.publicnode.com` returned the same log. `https://eez.dev/rpc/l1` no longer serves that range.

`header-23507949.rlp.hex` is the consensus RLP of the header of the settling block, rebuilt with Erigon's `types.Header` from `eth_getBlockByNumber` on `https://rpc.chiadochain.net` on 2026-10-14 and checked to hash to `l1BlockHash`; `https://gnosis-chiado-rpc.publicnode.com` returned the same header.

`blob-23507949-0.hex` is the blob the settlement carries, from `/eth/v1/beacon/blob_sidecars/25306518` on `https://rpc-gbc.chiadochain.net` on 2026-10-14. The file holds its first two field elements; the other 4094 are zero. The loader test recomputes the KZG commitment and requires the transaction's versioned hash.

## rollupx/

`eezdev-699069/replay-0-2250.json.gz` is fixture `rollupx/eezdev-699069` of `NethermindEth/nethermind` at `6d2b31d907e86a6cf243e9f0351f45f5918eed23` (`feature/eez-l2-execution`), `src/Nethermind/Nethermind.Eez.Test/Fixtures/rollupx/eezdev-699069/`, its `replay-0-2250.json` gzip-compressed with `gzip -9 -n`; decompressed, its SHA-256 is `6815ec581ed88eedada5a53e09bb485907139311f7d8a170b7af851314717096`. Per that repository's fixture README it holds independently recorded public testnet data of eez.dev (L1 Gnosis Chiado; L2 chain id 699069): the first fourteen accepted batches with their L1 headers, logs, posting transactions and the blobs of their beacon slots (trailing zeros trimmed), and the hashes of L2 blocks 0 to 2250. Its `genesis.json` is `eez/networks/chiado-699069-genesis.json`.

License: `LGPL-3.0-only` (nethermind).

`chiado-699169/blocks-0-2600.hex.gz` and `chiado-916969/blocks-0-770.hex.gz` are the first L2 blocks of the eez-rollupX v0.1 networks on Chiado, eez.dev (699169) and eez.asuscomm.com (916969), from genesis: `debug_getRawBlock` of `https://eez.dev/rpc/l2` and `https://eez.asuscomm.com/rpc/l2` (reth v2.7.0-3d592ec) on 2026-10-29, one 0x-prefixed hex block per line, gzip-compressed. The loader requires the hash `eth_getBlockByNumber` served for the last block: `0x2e4b3f30a9c03fad6d12252b940803a090b26ba24d17447c3651c4a19d4b54f1` for 699169 block 2600, `0x78f2c1113228ca31132d09dd13104526a0d388da347cb705a2869e41bb978617` for 916969 block 770. They carry history updates from block 3, native deliveries from blocks 475 and 300, and outbound pairs from blocks 2555 and 345.

`chiado-699169/l1-23731489-23731968.json.gz` and `chiado-916969/l1-23731445-23731589.json.gz` are the L1 side of the first 31 settlements of 699169 and the first 12 of 916969, read on 2026-10-29: every header from the network's L1 reference to its last batch's block and the registry's logs from its first batch on, by `eth_getBlockByNumber` and `eth_getLogs` of an Erigon archive Chiado node; the batches' posting transactions by `eth_getTransactionByHash` of the same node; their blobs, trailing zeros trimmed, from `https://rpc-gbc.chiadochain.net`, each checked against its versioned hash; and the hashes of the L2 blocks up to the last batch's time, by `eth_getBlockByNumber` of the networks' L2 RPCs.

`tables/baseline_static_batch.hex` and `tables/baseline_terminal_source.hex` are `crates/eez-protocol/tests/call_patterns/fixtures/` of `eez-association/eez-rollupX` at `8ca0bf23461123dbf15a6e6b929249bfe71f7e7a`, unchanged: hex `abi.encode` of an `EvmBatch`. Per `historical_static_replay.rs` beside them, the first is frozen from `c702f90da19cc149890d0a17a4ef6c200dcb6a21` (protocol `84a5b5207880f192a6a5896cbfe0bac5249db47f`), the anchor and host of an L2 call to L1 that reads the L2 back twice with equal static calls, which baseline verification and native settlement binding accepted; the second is the L2 source table of an L2 transaction whose two equal calls to L1 both fail, as the baseline built it.

`chiado-699169/tip-v1.json.zst` is what `eez tip --chain=eez-chiado --settlements=1 --record` read on 2026-12-16 from `https://rpc.chiadochain.net` (L1), `https://rpc-gbc.chiadochain.net` (beacon) and `https://eez.dev/rpc/l2` (reth v2.11.0-b9abbcc): the answers by endpoint, method and parameters, zstd-compressed JSON. It holds the newest settlement then, in L1 block 24493535, of L2 blocks 4216086 to 4216235, posted with operations version `0x01`, with the blocks and their execution witnesses; block 4216235's hash is `0x8e1295a9cc3fc4ba8618fb795a9662537c978b20cb4c329a7caabbd7a37c3831`.

License: `MIT` (eez-rollupX).

## conformance/

`rollup0-transcripts.json.gz` and `rollup0-limits-transcripts.json.gz` are `crates/eez-control-rpc/conformance/rollup0-transcripts.json` and `rollup0-limits-transcripts.json` of `eez-association/eez-rollup0` at `d15778bff8eb65608f0d45385d96c3bd05487c1c`, gzip-compressed with `gzip -9 -n`; decompressed, their SHA-256 are `9933693591b927ed1f9af6e81630d5ffe96a07a0b2b3e35d0ed55a6a73bc2507` and `9acf394f6e1eaa8976b759eb2dea9fc8e7b75a9d29db610a8a352b21a3188d5e`. Per that directory's `README.md` they are `prove.v1.Prover/ProveStream` requests and replies recorded from the reference stateless signer over window `captured-devnet-window-84`: 22 cases, 353 requests and 352 replies, as protobuf payloads without the gRPC length prefix. Their `Finalize` requests carry the mined `postAndVerifyBatch` calldata, proof included.

License: `MIT` (eez-rollup0, workspace `Cargo.toml`).

## SHA-256

| File | SHA-256 |
|---|---|
| `conformance/rollup0-limits-transcripts.json.gz` | `2a15b57577a23444d81dd0fd42bce75491a1d8a7e4572b60d3594ae2ff8f1e65` |
| `conformance/rollup0-transcripts.json.gz` | `539ee524f9de6f1d295c348381306716f409866b451658ba1d379e5b86d1e7af` |
| `chiado/anchor-23507949.json` | `9253ff31da86cbb86177d4058583a72223a5a7da162f6bd2d6d0187cd73a939d` |
| `chiado/blob-23507949-0.hex` | `384eaae16ad11854a0b1b83c2ff67542b7903b86ecd1ee189444699242b76f40` |
| `chiado/header-23507949.rlp.hex` | `b6c2ffc4aea6c879093cd6bf111dddf24807997d1b1b6bda485953950b22d373` |
| `chiado/rollup-created-23413747.json` | `986dbf338aa6ed9b8bae098578d5421665aa298caddc72095ce7aa0cca2a953d` |
| `rollupx/chiado-699169/l1-23731489-23731968.json.gz` | `092105abd787aa955c97acda2aadfeb542b60365a6fbfb2661a946468e8b8eba` |
| `rollupx/chiado-699169/blocks-0-2600.hex.gz` | `10cbd741d8d5ed0ed77f392829e45c8e4b30a64f1258fe38262266fe3e5102f1` |
| `rollupx/chiado-699169/tip-v1.json.zst` | `80da998205652fd45c23530967f6a5e98d87a3cfddaf8281f5fc0e992c2d07c1` |
| `rollupx/chiado-916969/blocks-0-770.hex.gz` | `7baf18765a4e74fe78214f416f9ee8ec31529542980a3d495ba1e2b81104bacd` |
| `rollupx/chiado-916969/l1-23731445-23731589.json.gz` | `1d14be06abf94ea69220b3c55a8c399774be24d03887e769729304daa4f356d1` |
| `rollupx/tables/baseline_static_batch.hex` | `76eb708a5e9ff85f602b2d92b9e25d846b8021c44352db7b45cfca5f0be97bf4` |
| `rollupx/tables/baseline_terminal_source.hex` | `5dc61661988455f2007c1c4eb656c9b077949a5e9ed347d5ea49ff2da0260f78` |
| `rollupx/eezdev-699069/replay-0-2250.json.gz` | `3beb797895731d8584d44f77b16e30fd0623f82ac01f6a2f5732d74d65c798ff` |
| `vectors/native-profile-v1.json` | `e34194f2a2cba5151f27fb3964be1c6a22961a3ad7a11ff46d66668e9d966276` |
| `vectors/public_inputs_hash_vectors.json` | `de9db9f53bd2cc5be7547ca6cd8dee15aea2e0d23c074b9aff3954e2245dc38a` |
| `vectors/rolling_hash_vectors.json` | `b51799b28cb1e2fcfc5c70b3c19168daa5e60dacd08793b57e6cfedcd969d43e` |
| `vectors/signed_head_p2p_v0.json.gz` | `c4060e5d5801e39d63e4780e95044b1922d1b05da27676f69404132426f67712` |
| `vectors/unsafe_block_announcement_vectors.go` | `44ece4fa5a64e96efea79314d9517a0e5cdacf64ce00fce9c824c020cd759e27` |
| `vectors/unsafe_block_announcement_vectors.json.gz` | `e0dfa34a21920562242bdea7788f959f2514ec514303a4fca5b73b2ad6a2f175` |
| `windows/captured-devnet-anchor-402/block-397.rlp.hex` | `f7768c77f78a57ee124aceef59fac0a9e6c5a06203cf4c000ea94e6d63f2cb88` |
| `windows/captured-devnet-anchor-402/block-398.rlp.hex` | `b8f2164643d5a87278f6e5e9d0ef11eb588123d9ec00ddc5c05f9d9113170d79` |
| `windows/captured-devnet-anchor-402/block-399.rlp.hex` | `8b6eefefcffe93192d3cda9078d9cd64361a43503719e6e1d14f758406acb603` |
| `windows/captured-devnet-anchor-402/block-400.rlp.hex` | `cc588f6861efc20d652fba1a4d00151b45e1fa2e93944613159389c83b94ee95` |
| `windows/captured-devnet-anchor-402/block-401.rlp.hex` | `cbfeb38c3022df71e753c20926b3e934201ac62b6e72f5d61a85fb79999472fd` |
| `windows/captured-devnet-anchor-402/block-402.rlp.hex` | `f207e00687d8f8e907552e4fe071db2c9d3430083202331eb5df9513d03d4717` |
| `windows/captured-devnet-anchor-402/blocks.json` | `708c3f1d2584177e1a44cb87f3aa56128c2f7ba95002630c9a40ac63c70e1e8f` |
| `windows/captured-devnet-anchor-402/chain-config.json` | `c759838528f082b2f4ace53abecdd6f11793abddc79e5446e19370a2c9773a57` |
| `windows/captured-devnet-anchor-402/oracle.json` | `faba65ff998a551e9a2b2af17d6907faecca5b4dd6108000496db3db52e46eea` |
| `windows/captured-devnet-anchor-402/postbatch.hex` | `7c577dd7f8d7a2ddc0c47810b8ef422a6ebdb9dc2992340679cff067cf064602` |
| `windows/captured-devnet-anchor-402/witness-397.json` | `54ee695be31a1475913c09719141ae885cb89fab645fe72c1001ad6a6c99eeb0` |
| `windows/captured-devnet-anchor-402/witness-398.json` | `a8e89a4c856401f2d86fa072ea7fe9f01b2d69f1635421cc2b0e64afc3c990af` |
| `windows/captured-devnet-anchor-402/witness-399.json` | `c5aec5c0e893b00773b0922fcb5c1d762378e2968b9ef848999b901eafba7939` |
| `windows/captured-devnet-anchor-402/witness-400.json` | `4543d691c7ef7dda7686a3e7d571e85bf94b0e550db786d90590cbd754afa358` |
| `windows/captured-devnet-anchor-402/witness-401.json` | `ca31f3eb843add112356cbc48d5e76a17365f77a0c5645568c049525a8b83ee7` |
| `windows/captured-devnet-anchor-402/witness-402.json` | `c27c1e9be61fb1906d566319b73d1d44144c40704e3b5852e44c8035b3ce292a` |
| `windows/captured-devnet-inbound-624/block-607.rlp.hex` | `07493f65e9797b3372df83b9547508d151f031cad64bc90007756cde08a00566` |
| `windows/captured-devnet-inbound-624/block-608.rlp.hex` | `8757251c4eb2f423ac074a1ca64c784a7d8e17543e6238b5d5ea50261772077a` |
| `windows/captured-devnet-inbound-624/block-609.rlp.hex` | `2790b63461cc410085aae3d304b8d97f7a45eda5b0486a4f36b441bf301ff447` |
| `windows/captured-devnet-inbound-624/block-610.rlp.hex` | `ccb18764eb46290d7bb39842e86ada552ac5cc8757f5da0f7202bb4ebe1c6be6` |
| `windows/captured-devnet-inbound-624/block-611.rlp.hex` | `6b874c2ca605073edb54db4e13611827d40d745ea89910c62d1df8f7bdd08a4b` |
| `windows/captured-devnet-inbound-624/block-612.rlp.hex` | `dd2711b0921e9a19041ae49c4c68e013405fd7448d436e0130e0254db3c53d19` |
| `windows/captured-devnet-inbound-624/block-613.rlp.hex` | `b3348dbff4e8df6c50c68537b1b4600c6688c2f9dcaa076725f2657c532ae120` |
| `windows/captured-devnet-inbound-624/block-614.rlp.hex` | `3916c5bcb5febcc83448cedbef8a0c248516d2557619b97ad0bffe82ccbdc76f` |
| `windows/captured-devnet-inbound-624/block-615.rlp.hex` | `9dbd9314e417f22cc8e5432e862f4a11662eb264cc9f5d80cc19498b3b71fe2c` |
| `windows/captured-devnet-inbound-624/block-616.rlp.hex` | `15cda16711ea245986f5b6e54599f3ac5da8ba98d51fada29b4647e4ae6c2637` |
| `windows/captured-devnet-inbound-624/block-617.rlp.hex` | `288c9ed6b44804c80562ebb127167a5c6608a9dfc8677491d913e7c36776f24c` |
| `windows/captured-devnet-inbound-624/block-618.rlp.hex` | `7943f6df6449d357ca65fef873746d4048fc7df81a3c1b466fdd2aa745359ca4` |
| `windows/captured-devnet-inbound-624/block-619.rlp.hex` | `5a34c4f39a12ffdd38e9b2104e853b9eb90d2060729634eb264437e6c767d04e` |
| `windows/captured-devnet-inbound-624/block-620.rlp.hex` | `7a8a8218d334d4e27deafed4641ed8c5bdd5552e1dd0d85b23635d7064dedf17` |
| `windows/captured-devnet-inbound-624/block-621.rlp.hex` | `de117e9847bee2b81c714061e9ad5c6890afb6c2692935e1ae3aab611c9b05e4` |
| `windows/captured-devnet-inbound-624/block-622.rlp.hex` | `d0d7c92388489e4d37e1dd9f0c13fbdd9f897c69dfe42de26006079e92a22821` |
| `windows/captured-devnet-inbound-624/block-623.rlp.hex` | `4ff656c80f9ef7aee85411aa8dd1b8a91e657cb706ea9dfad2e373eab3ddae2a` |
| `windows/captured-devnet-inbound-624/block-624.rlp.hex` | `794553af62c6456248a08b4962c569b44d5a9b88fe6807c5b16c95021f804e12` |
| `windows/captured-devnet-inbound-624/blocks.json` | `88197a87a9638febf43f42ed43ff18cc4dcea66964f079bad7103fa21cf9db57` |
| `windows/captured-devnet-inbound-624/chain-config.json` | `338a0f59cd11be9c4316c678d8e0430186a017d78184fcbe9de602b192c32d9b` |
| `windows/captured-devnet-inbound-624/oracle.json` | `6abc848f6c5011b9e315a53a7a69513df2390e4e1f9127d2728b5c6f0a283bb9` |
| `windows/captured-devnet-inbound-624/postbatch.hex` | `c4656472bf0ab8cdc5c9b84e22f819d22384ce6b5374bd4388838c5d42b640bb` |
| `windows/captured-devnet-inbound-624/witness-607.json` | `4dc4a77c3a313124a4c26d5a5610d8474cdac0b54c2c9aa0c3cbcd7701718f4a` |
| `windows/captured-devnet-inbound-624/witness-608.json` | `45c3c47156830fc67cc14bdc4e5f411f871f5810b11c5c461c14dc3c1c424985` |
| `windows/captured-devnet-inbound-624/witness-609.json` | `0abd4eebc3d6f4826cff966d836ec6e974f8238a68af8853d1f97812e512c454` |
| `windows/captured-devnet-inbound-624/witness-610.json` | `035a483c9eeace9d42d23e9d23b8d59d82e7d819145461a519eeda350c0f410b` |
| `windows/captured-devnet-inbound-624/witness-611.json` | `817d26a7877bf8a487b037c21e468ff8bac8471b738c599f3c83ba4899dc182f` |
| `windows/captured-devnet-inbound-624/witness-612.json` | `95fbaf522c4fda4f8895b27ad3b141d64f8dbfc3e1bc7a144c19c1e4084771b5` |
| `windows/captured-devnet-inbound-624/witness-613.json` | `450eda5365fac8cb561ad12ca9096ff1290cb55fc2a72867958320264dfa24d6` |
| `windows/captured-devnet-inbound-624/witness-614.json` | `7ca589d5691df09e71caa8b6e303cb800ccb3ae32ea21a4aa236c00ae701f6b3` |
| `windows/captured-devnet-inbound-624/witness-615.json` | `d4c9ff8a14adb0192934334e3f8ea68f32c4eb491deaf022a1312eb2d519767e` |
| `windows/captured-devnet-inbound-624/witness-616.json` | `a9c6728042d4f4f6555be0c8e19d6e95eeca5e51c4dc83204a4c3aed742b802c` |
| `windows/captured-devnet-inbound-624/witness-617.json` | `943e3bc0d49d1f465a68eb7bdca31d727af0f234d522e8806836ae7f865a3416` |
| `windows/captured-devnet-inbound-624/witness-618.json` | `212cccb20823c1d8473bb959a01525ea07d4dc271440750eeeab1dc7f92e80b2` |
| `windows/captured-devnet-inbound-624/witness-619.json` | `c2bc3c2984827806572c5d32596e709405630b3c9ca431e32d5225213c8543c0` |
| `windows/captured-devnet-inbound-624/witness-620.json` | `b5ffce0220ac307aa76c085afe1f2b214eee6dfa65787a6a61d7a73de8f52cfc` |
| `windows/captured-devnet-inbound-624/witness-621.json` | `3523817a265cef85bb19c3ed1f649770abd7f0b70deb2cd93c3df2eec4f64c68` |
| `windows/captured-devnet-inbound-624/witness-622.json` | `61e5fec56c5e306a5ef04775236c22512939f76b3eee4e621d5ee58f6ae5876f` |
| `windows/captured-devnet-inbound-624/witness-623.json` | `9293e6565c4afaa622b24586b81b9eb09033a97085c1e3e40a8816fff9ced4ff` |
| `windows/captured-devnet-inbound-624/witness-624.json` | `51f63bdcdfad167d86b723b24bb12751fd50fd0a265bbb4711bc9a1fb3b01d3d` |
| `windows/captured-devnet-mixed-774/block-769.rlp.hex` | `0c8a1f68c8077ef6bba5f3217e0dafd10902b9a4c3f408840381900f2f1415fb` |
| `windows/captured-devnet-mixed-774/block-770.rlp.hex` | `01729393fa42661b34591c93d615fd29c37c871a45b08052d49b026ee4bc5fe7` |
| `windows/captured-devnet-mixed-774/block-771.rlp.hex` | `ceeed92e49a2aa13647572c5fb5a852f6f7ca7777a809769358bddc5a94878b8` |
| `windows/captured-devnet-mixed-774/block-772.rlp.hex` | `04e2a60f6662f00964c1051a8e630f83975adb83347de5552dcab5ddd2b3b535` |
| `windows/captured-devnet-mixed-774/block-773.rlp.hex` | `0af07b3773d25b6c54e6298c057052ef79cb982bc097ea4d25a8d15afe32e5b6` |
| `windows/captured-devnet-mixed-774/block-774.rlp.hex` | `9301115ac82884ed9cbb71bf961a8d0d2e65016adc7269c8faa83ed1a5fad18d` |
| `windows/captured-devnet-mixed-774/blocks.json` | `8d8780f1068f1299b041a07c0ae27a12e2fa30a22e9bfac542c9ca1e0862456b` |
| `windows/captured-devnet-mixed-774/chain-config.json` | `338a0f59cd11be9c4316c678d8e0430186a017d78184fcbe9de602b192c32d9b` |
| `windows/captured-devnet-mixed-774/oracle.json` | `784d96cc4933b411e3453405c7e33239a63d4b7261826393babd08a09c7f517f` |
| `windows/captured-devnet-mixed-774/postbatch.hex` | `aa1f357043bf31ebb9e0e890024006c2b285874170aa95449e40344a45919f5f` |
| `windows/captured-devnet-mixed-774/witness-769.json` | `4aaca7c6ff9e8729d46357c59f0d6beababce92c19759b278bb38a4ffa47fbf5` |
| `windows/captured-devnet-mixed-774/witness-770.json` | `3b2768bfb9d582c27d0a8e28094db0378145f7e47c095a80619fe7d1ca56baf4` |
| `windows/captured-devnet-mixed-774/witness-771.json` | `f8168a57d16703098375f7125645d46fcb7d5f683073ae098ee389b54ba34621` |
| `windows/captured-devnet-mixed-774/witness-772.json` | `85092938d0ea8b729b48e3ee709c0dae5679822052c82340b4c9279a97d9441f` |
| `windows/captured-devnet-mixed-774/witness-773.json` | `683c035345d88dcb52d505e8ed5c008edfd4bc99375dda6f531f34a674354fce` |
| `windows/captured-devnet-mixed-774/witness-774.json` | `da9a460e832202af8c80922e3da4e8153e599c81c40bba58df6c9476e5bceb16` |
| `windows/captured-devnet-outbound-630/block-625.rlp.hex` | `cb5869adc95d5b7b211ac7905ec4a4926729c6f41409b465a37e28e3d1e4839e` |
| `windows/captured-devnet-outbound-630/block-626.rlp.hex` | `d57f67509b8cadf91ffc2a381fc05be7810a298441ebbac6dc40dee1ba846e0e` |
| `windows/captured-devnet-outbound-630/block-627.rlp.hex` | `bddc9109ce5125a34a1367b93417e9845d9f5553765fe4e169b1a46b7aa0d39b` |
| `windows/captured-devnet-outbound-630/block-628.rlp.hex` | `a6df34866ff75392091815fdff73d96177b38db8f044fc649d7dbc33ab7f1b39` |
| `windows/captured-devnet-outbound-630/block-629.rlp.hex` | `0f73654d0131797f7a1c24cd7c459904775b0cb3b82351452ddb4fd6f216151a` |
| `windows/captured-devnet-outbound-630/block-630.rlp.hex` | `83588296da37a388652019d37233bde7aac455ebbba29fbf536b8ab327c0b2e6` |
| `windows/captured-devnet-outbound-630/blocks.json` | `108a5725fad29584d19cc8bf9ad4fe90c2e3724bea9d28e44922a95672be69bd` |
| `windows/captured-devnet-outbound-630/chain-config.json` | `338a0f59cd11be9c4316c678d8e0430186a017d78184fcbe9de602b192c32d9b` |
| `windows/captured-devnet-outbound-630/oracle.json` | `7348f5f8ef667c45ec5bbb98ce2810f47191f335ce59e8c7909edcd7345ed225` |
| `windows/captured-devnet-outbound-630/postbatch.hex` | `848c41e531fb66c7c79d6eb7a954ad50fc63d916744b64bac76981ccba01b44f` |
| `windows/captured-devnet-outbound-630/witness-625.json` | `1f23b8ff9364fc96d848b1b1d9226d94e9133a4e8bdf3fa2ddab3a087ac1dbac` |
| `windows/captured-devnet-outbound-630/witness-626.json` | `edfb2b90b9a70791c5a4f2bc4043490301e07ba3fff951f19a6ed504be48871a` |
| `windows/captured-devnet-outbound-630/witness-627.json` | `5230597b134d95f63e1413f0eaa3f1245dfb12aa7ed6243962ee043b2f7741c1` |
| `windows/captured-devnet-outbound-630/witness-628.json` | `bf59b9ab150b0c039e13ffb11df4ef2b16b8eb2e53de5cd77751a0863f682d05` |
| `windows/captured-devnet-outbound-630/witness-629.json` | `15d403fa103bb2bd464311a3f78bc9910204828f1109320d2917566dd2ecd92c` |
| `windows/captured-devnet-outbound-630/witness-630.json` | `2640f7bd958e1d90d66074c429bed2beb214b3ca05a5079eebd28717daa3f928` |
| `windows/captured-devnet-outbound-678/block-673.rlp.hex` | `859ea0260615838f1fec9f47eb9427b48d3e2390b7e1bdad184cbd265a80780b` |
| `windows/captured-devnet-outbound-678/block-674.rlp.hex` | `5925d6756cfbbceb6841b57b149d3ededadf7a43e0868c4581f05338352d6673` |
| `windows/captured-devnet-outbound-678/block-675.rlp.hex` | `67fa6d3becee210aae11ecdaf25dba5f1a79bb9d4ea6739d3168e6d3a5185cf2` |
| `windows/captured-devnet-outbound-678/block-676.rlp.hex` | `be1fe0a3bb113a70de755935e2925862a55a88fe22e4facf41c15be6c572c9de` |
| `windows/captured-devnet-outbound-678/block-677.rlp.hex` | `e559bf59038e980f447ce25fbd43869e8d86844f50b3e8f65acd9f1ce87a50da` |
| `windows/captured-devnet-outbound-678/block-678.rlp.hex` | `3186fbe0182854b0ca8e5068205467b924c9681f6292dc0601ad5492800f77dc` |
| `windows/captured-devnet-outbound-678/blocks.json` | `512fb2830d4cafa6804ce8a76655d191297550be3022f626233b1315b59c51f4` |
| `windows/captured-devnet-outbound-678/chain-config.json` | `338a0f59cd11be9c4316c678d8e0430186a017d78184fcbe9de602b192c32d9b` |
| `windows/captured-devnet-outbound-678/oracle.json` | `83ca42ed3aa9691364d280ddb7de4d1ac849e7e5fe3585a4c75f160e3e48849b` |
| `windows/captured-devnet-outbound-678/postbatch.hex` | `8fa9d3999c67cb46ac1fc654bf4c9160ee6c6f030672fce1e8a64d0573e087b9` |
| `windows/captured-devnet-outbound-678/witness-673.json` | `edff72594bfd87787dd8d3275893afd08403461a62744d00a5e6d08ab7cf543f` |
| `windows/captured-devnet-outbound-678/witness-674.json` | `5d081df7463cab0896ae6c7091a89c92eaa53f5e4f3e8610c3e716d3244c0496` |
| `windows/captured-devnet-outbound-678/witness-675.json` | `33faa2a0fc8eabeb2c74a313d1cd90366265d1b44152fd73ca675562d55cf423` |
| `windows/captured-devnet-outbound-678/witness-676.json` | `78eaf78cfbdfa7c475eb7175fa32f618dd0152af41423fbae8b3ea9e4645bd83` |
| `windows/captured-devnet-outbound-678/witness-677.json` | `8940eaf08bc6bf79e6f567ba1ae88f8152cf77afd9e59ee271bfbdd53aed7534` |
| `windows/captured-devnet-outbound-678/witness-678.json` | `d242063642ee7f2cf4414d0352031a9ee7d2371c10727c7ab3cfa89ce17b125e` |
| `windows/captured-devnet-window-468/block-463.rlp.hex` | `a3eb3f4510e780f5993396e886e5f224da301b791f3e7c2d673b066bbbc32870` |
| `windows/captured-devnet-window-468/block-464.rlp.hex` | `03f07cabab4d8f370fd9a02b360fcef964b5abf6f60f5eaff79ce20c9649ac71` |
| `windows/captured-devnet-window-468/block-465.rlp.hex` | `859ab41ebe69bce58719d866e89cd66d485b0cc36af523251263afd486c03562` |
| `windows/captured-devnet-window-468/block-466.rlp.hex` | `93e37b0f2658edbed25003fc9c4d27eaa57c04e68630950ba7db067d32b9be3e` |
| `windows/captured-devnet-window-468/block-467.rlp.hex` | `fb698844bab08afa8425a5281e89014aecd825e2517abed14dcdc1da085f2748` |
| `windows/captured-devnet-window-468/block-468.rlp.hex` | `5d31a8d3c2cfe2b0a6ebe0f7ee84fd0c50175a9e06e3f521893d3c10306bab8c` |
| `windows/captured-devnet-window-468/blocks.json` | `aec5e73b97149fa49314ebd5aa02117c26068f410a8d8a2adfbfcc300d90d2d1` |
| `windows/captured-devnet-window-468/chain-config.json` | `c759838528f082b2f4ace53abecdd6f11793abddc79e5446e19370a2c9773a57` |
| `windows/captured-devnet-window-468/oracle.json` | `876169eb3bbb6e4d3988614398d87284ab1c5cb06ee7e8911720bbc62a7eed94` |
| `windows/captured-devnet-window-468/postbatch.hex` | `aec963c8f50a25ddaeefe8b8c4775d48e1f5ebfdd2bef18d41086d8cb4d27a19` |
| `windows/captured-devnet-window-468/witness-463.json` | `ca78ae9d9583b58b96a24cd70813b20a3fd674023aed51aa6b56eeea4afbd263` |
| `windows/captured-devnet-window-468/witness-464.json` | `18aad20e567035717bb97da0747a7ca8fe5f04440cc1ff177ce8c5981423d530` |
| `windows/captured-devnet-window-468/witness-465.json` | `51d4c75567e91c6ec5bc96c60e2774feb5f75b14a5fe09bab17281d178f9b26f` |
| `windows/captured-devnet-window-468/witness-466.json` | `58bd65b6694538f760c5a568aa1d53ff8d210c01361736123711a3966a3f21c6` |
| `windows/captured-devnet-window-468/witness-467.json` | `7db50e6ca33c9419f12d1cde8707570aade821fd24f3aeababb89bb009b0da1e` |
| `windows/captured-devnet-window-468/witness-468.json` | `c3cd6648b6ee8031dac117c48dc154f2a3897d987620fa6d64b4771b76e2e7bb` |
| `windows/captured-devnet-window-84/README.md` | `d356d9d06c28ad34f07d92a32e6931633ef6ef802fdec82e9f45a22bebb1ae6e` |
| `windows/captured-devnet-window-84/block-79.rlp.hex` | `a2f068c120cc0646ecd58b0febfaecdd0c1fbcefa52aaf5a3dd46ff1332879e3` |
| `windows/captured-devnet-window-84/block-80.rlp.hex` | `53ec098c1c770f05d6d373dc80fc4bf22083d607d0b3f6d13aafce5ac847eaa2` |
| `windows/captured-devnet-window-84/block-81.rlp.hex` | `6e82bfa5ebe75b2b23ead165d867acc729145874c288215b1e2c5324202c3723` |
| `windows/captured-devnet-window-84/block-82.rlp.hex` | `3bac34f3d7ce0b5f41128731da95209018c350ac56f56e4b95ff6f2097e2f5e2` |
| `windows/captured-devnet-window-84/block-83.rlp.hex` | `982efd014dcbd8c64f3cc78851f02b31f246812a9c3816ca6b95cb04ff66c2b6` |
| `windows/captured-devnet-window-84/block-84.rlp.hex` | `c3dfec8b3d0cccd5dbcb14677aabc96d211acbc33bfc4ba7b52a4e08de573397` |
| `windows/captured-devnet-window-84/blocks.json` | `9a664e98af8cdcce684fa267d5e0040dcfa94771aacafdb257926872d9c35e5c` |
| `windows/captured-devnet-window-84/chain-config.json` | `b087a71ea36c29953f7391c1cc085562b0eef4bba600e8b9ba5ac8cfd439be73` |
| `windows/captured-devnet-window-84/oracle.json` | `367962245f1a411c4e5c8ba8d94854c804d95875ce0a76a150197a5c4d470757` |
| `windows/captured-devnet-window-84/postbatch.hex` | `635b4311578179566f3f12bf028073b2795fc730c0759aa196d4664320d3634d` |
| `windows/captured-devnet-window-84/witness-79.json` | `8426e2288256ce76fd7c399c96c44221a968723399066c75feecb79061184086` |
| `windows/captured-devnet-window-84/witness-80.json` | `94b6dbfdc8694ff66515c10f389226d8fc986214811435040da88fc3ece480d4` |
| `windows/captured-devnet-window-84/witness-81.json` | `70a927cb648623d04aed4b63709728747656082f344ac49215de55fd685fa0fb` |
| `windows/captured-devnet-window-84/witness-82.json` | `db03d1e04377923faabbdcf0ab5a11b384f1b01f1c6d2ebb8b60b6fa25e0a095` |
| `windows/captured-devnet-window-84/witness-83.json` | `263c1f58d821d5e8830b69023052038e02d5fa6490ae88f6c7a42879e6bb41a2` |
| `windows/captured-devnet-window-84/witness-84.json` | `91af945cd242354dd3f1555cde11ca46ae415b4a60f1497d71366521dd45a0d0` |
| `windows/nonzero-outbound-630/README.md` | `bdd5648ae51a51e53161c86d7adc4ce1b14cc7f66ae2a82e927b325d010724ae` |
| `windows/nonzero-outbound-630/block-626.rlp.hex` | `b5efdd1b01cd7ea7c6e6d3d3f00c08ad022da0abf727fd29fdcb965d16a04ce9` |
| `windows/nonzero-outbound-630/block-627.rlp.hex` | `9d40bc3db9f7f02e6daceca6298171a5b10c1a0c98219a61f515213d87ae2401` |
| `windows/nonzero-outbound-630/block-628.rlp.hex` | `327edc4cafc094b7833c4b9be5e7c78c3e57629493912b0667b917254b3b7478` |
| `windows/nonzero-outbound-630/block-629.rlp.hex` | `6df2ac8f35d73ac40d2c86760b3e3998cd850eee40e6adb1b936d0446bcac895` |
| `windows/nonzero-outbound-630/block-630.rlp.hex` | `eff2ac965cceac48220e942248c6b2fbbd30a2c4ba47c14075858228ccd32d48` |
| `windows/nonzero-outbound-630/chain-config.json` | `324ea9532f8d6fe23f47d2aad7fb7063e97e8d2b2e6442b9f2ea1f067a74010a` |
| `windows/nonzero-outbound-630/oracle.json` | `93225bdd40bfd9f95c27c5ae7f4e699a785e5554652c8ccd0c11dfea7284a00b` |
| `windows/nonzero-outbound-630/postbatch.json` | `15988b7c9b9b4318908a77001ddbbc3b849fc01ae0a3dd89efb9d39294076081` |
| `windows/nonzero-outbound-630/witness-626.json` | `ae9fe2da966793ebf17c8fa7f100ebe914aeaafb75c313c5774b3d04ecea47db` |
| `windows/nonzero-outbound-630/witness-627.json` | `250d732f3b4473c04db60a9ded52940b7d63c85d9cab1e141f3af734db87e34f` |
| `windows/nonzero-outbound-630/witness-628.json` | `a2500c5eec5eedf8b1249e4562b6cc16a286973b0f1abda96fae07340831b57a` |
| `windows/nonzero-outbound-630/witness-629.json` | `0ded2d0ab5a2d613b8fee458912c62eaea402fab619a5bdbce10c767d7795464` |
| `windows/nonzero-outbound-630/witness-630.json` | `036529a75aba9d1d5bb12765ec8f023ae00d7008014cc6908f59ef6372dfaddf` |
| `windows/stateless-block-13/README.md` | `a8ed743e4d9ae3ebd7fcef0e77cfdb8879b3211b32c2683847a5af885cc44174` |
| `windows/stateless-block-13/block-13.rlp` | `453bed17bc61adf760335855eb93c727049fa63143d426c466e3bbf45adc31d7` |
| `windows/stateless-block-13/chain-config.json` | `324ea9532f8d6fe23f47d2aad7fb7063e97e8d2b2e6442b9f2ea1f067a74010a` |
| `windows/stateless-block-13/witness-13.json` | `5dc43bf664d222f333e72e211271adca779eee546a3e53c43af2f54ea884c9e1` |
| `windows/stateless-checkpoint-2175/README.md` | `73b9899c8757dd2a718c0171e12a1633f7653eefcff2fbbd420ecdb691eacd96` |
| `windows/stateless-checkpoint-2175/checkpoint-block-2175.rlp.hex` | `7fc805299f6f1214d14ebe597e37eb01917a511998f071f2c76569399ae36abe` |
| `windows/stateless-checkpoint-2175/checkpoint-chain-config.json` | `324ea9532f8d6fe23f47d2aad7fb7063e97e8d2b2e6442b9f2ea1f067a74010a` |
| `windows/stateless-checkpoint-2175/checkpoint-oracle-2175.json` | `f6fcf9fb12eab0eb0bd32ef676c7218fe0e697c36a7e704aad6deba423fbd45c` |
| `windows/stateless-checkpoint-2175/checkpoint-witness-2175.json` | `64f0017d4316ab2de04a45da27ebc819c0b2483b4acc82e40605ce7787dee533` |
