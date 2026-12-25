---
title: "TxPool"
description: "The txpool module: managing the pending transaction pool as a standalone service."
sidebar_position: 2
---

# TxPool

The transaction pool, also known as the mempool, is a dynamic storage area where pending transactions are held before being confirmed and added to the blockchain. Each node on the Ethereum network maintains its own local transaction pool, which is combined with others to form the global pool.

In Erigon, the TxPool is a dedicated API namespace that stores pending and queued transactions in local memory. Its primary function is to manage transactions waiting to be included in a block.

The TxPool component is typically run as an internal Erigon component, but it can also be operated as a separate process, providing flexibility in transaction management.

## TxPool as an internal Erigon component

TxPool is run as an internal Erigon component by default.

## TxPool as a separate process (experimental)

Running an external TxPool can provide a more secure, scalable, and flexible transaction management solution, which can be particularly beneficial in high-performance or high-availability Ethereum node deployments.

1. Before the TxPool can be used as a separate process, the executable must be built:

```bash
cd erigon
make txpool
```

2. Together with the external TxPool, [Sentry](sentry) and the [RPC Daemon](rpc-daemon) must also be compiled and run separately.

```bash
make sentry
```

```bash
make rpcdaemon
```

3. Now Erigon and other services can be started as separate processes

```sh
./build/bin/erigon --txpool.disable --private.api.addr=localhost:9090 --datadir=<your datadir> --http=false
```

If the components run on different devices, `localhost` is no longer the right address on either side.

On the Erigon host, bind the internal gRPC endpoint to an interface the other components can reach — `--private.api.addr=<erigon_lan_ip>:9090` — since it defaults to `127.0.0.1:9090`. Bind it to a private interface, never `0.0.0.0`: the endpoint serves the remote database interface and is not authenticated by default, so it must not be reachable from a public network.

On each of the other hosts, point the same flag at Erigon rather than at themselves: the `txpool` and `rpcdaemon` commands below use `--private.api.addr` as the address they dial, so `localhost:9090` has to become `<erigon_lan_ip>:9090`. `--sentry.api.addr` and `--txpool.api.addr` point in whichever direction the binary reading them needs: the `sentry` command binds `--sentry.api.addr` and `txpool` dials it, and the `txpool` command binds `--txpool.api.addr` and `rpcdaemon` dials it. Bind each one to a reachable private address on the host that serves it, and give the hosts that connect that same address.

`--datadir` does not follow that pattern, and on `rpcdaemon` it is the one flag to drop. For `sentry` and `txpool` it names their *own* working directory on their own host — `txpool` keeps its database in `<datadir>/txpool` — so it stays. On `rpcdaemon` it means the opposite: it is the same-machine optimisation that makes the daemon read Erigon's `chaindata/` and snapshots directly instead of over gRPC (`RemoteServices` in `cmd/rpcdaemon/cli/config.go`, which logs *"if you run RPCDaemon on same machine with Erigon add --datadir option"*). Pointed at a host that has no Erigon datadir it fails on the missing salt files rather than falling back to the remote connection. A remote `rpcdaemon` therefore keeps every other flag: `--private.api.addr` pointed at Erigon and `--txpool.api.addr` at the TxPool host. Left out, `--txpool.api.addr` defaults to the value of `--private.api.addr`, and the daemon dials Erigon instead of the external TxPool.

```sh
./build/bin/sentry --sentry.api.addr=localhost:9091 --datadir=<your datadir>
```

```sh
./build/bin/txpool --private.api.addr=localhost:9090 --sentry.api.addr=localhost:9091 --txpool.api.addr=localhost:9094 --datadir=<your datadir>
```

```sh
./build/bin/rpcdaemon --private.api.addr=localhost:9090 --datadir=<your datadir> --txpool.api.addr=localhost:9094
```

## Delegated (EIP-7702) senders

An account with an active EIP-7702 delegation may have only one ordinary transaction in the pool, and it must use the account's current nonce. A further transaction, or one with a nonce gap, is rejected with `in-flight transaction limit reached for delegated account` or `gapped-nonce transaction from delegated account`. Replacing the pooled transaction at the same nonce is still allowed, subject to the usual price bump (`--txpool.pricebump`, and `--txpool.blobpricebump` for blob transactions). When an account becomes delegated, its pooled ordinary transactions are cut back to at most one on the next block. No flag changes the one-transaction limit.

Under EIP-7851, a delegated account can retire its original ECDSA key by running `SETSELFDELEGATE` in its wallet code. An account without code can retire its key when it installs its first wallet through an EIP-8141 frame transaction. The pool then rejects ordinary transactions signed by that key and evicts any it already holds. The account can still submit frame transactions, as can accounts with deployed contract code.

A pending EIP-7702 authorization signed by the retired key can still reserve the account's nonce. The pool rejects a frame transaction at that nonce while the reservation is active. [Nonce reservation issue](https://github.com/erigontech/erigon/issues/27708)

The public pool rejects a frame transaction if its validation prefix attempts `SETSELFDELEGATE`.

## Flags explanation

* `--txpool.disable`: This flag disables the internal transaction pool (TxPool) and block producer (default: `false`). When running the TxPool as a separate process, this flag is used to prevent the internal TxPool from interfering with the external one.
* `--private.api.addr=localhost:9090`: This flag sets the address and port for the private API. The private API is used for internal communication between Erigon components (default: `127.0.0.1:9090`).
* `--datadir=<your datadir>`: The working directory of the process reading it, not a single shared path. For Erigon it is the node's own datadir; for `sentry` and `txpool` it is where that component keeps its own files (`txpool` uses `<datadir>/txpool`); for `rpcdaemon` it additionally selects direct local access to Erigon's databases and is therefore only valid when the daemon runs on the Erigon host.
* `--http=false`: This flag disables the HTTP API server in Erigon (default: `true`). When running the TxPool as a separate process, this flag is used to prevent the internal HTTP server from interfering with the external TxPool.
* `--sentry.api.addr=localhost:9091`: This flag sets the address and port for the Sentry API. The Sentry API is used for communication between the TxPool and the Sentry.
* `--txpool.api.addr=localhost:9094`: This flag sets the address and port for the TxPool API (default: use value of `--private.api.addr`). The TxPool API is used for communication between the TxPool and other Erigon components.
* `--pprof`: Enable the pprof HTTP server (default: `false`)
* `--pprof.addr 0.0.0.0`: This flag sets the address for the pprof HTTP server (default: `127.0.0.1`). The pprof server is used for profiling and debugging Erigon. By setting this flag to `0.0.0.0`, the pprof server is made accessible from outside the local machine.

## Command Line Options

To display available options for TxPool, run:

```bash
./build/bin/txpool --help
```

The `--help` flag listing is reproduced below for your convenience.

```text
./build/bin/txpool --help
Launch external Transaction Pool instance - same as built-into Erigon, but as independent Process

Usage:
  txpool [flags]

Flags:
      --datadir string                     Data directory for the databases (default "/home/user/.local/share/erigon")
      --db.writemap                        Enable WRITE_MAP feature for fast database writes and fast commit times (default true)
  -h, --help                               help for txpool
      --log.console.json                   Format console logs with JSON
      --log.console.verbosity string       Set the log level for console logs (default "info")
      --log.delays                         Enable block delay logging
      --log.dir.disable                    disable disk logging
      --log.dir.json                       Format file logs with JSON
      --log.dir.path string                Path to store user and error logs to disk
      --log.dir.prefix string              The file name prefix for logs stored to disk
      --log.dir.verbosity string           Set the log verbosity for logs stored to disk (default "info")
      --log.json                           Format console logs with JSON
      --metrics                            Enable metrics collection and reporting
      --metrics.addr string                Enable stand-alone metrics HTTP server listening interface (default "127.0.0.1")
      --metrics.port int                   Metrics HTTP server listening port (default 6061)
      --pprof                              Enable the pprof HTTP server
      --pprof.addr string                  pprof HTTP server listening interface (default "127.0.0.1")
      --pprof.cpuprofile string            Write CPU profile to the given file
      --pprof.port int                     pprof HTTP server listening port (default 6060)
      --private.api.addr string            execution service <host>:<port> (default "localhost:9090")
      --sentry.api.addr strings            comma separated sentry addresses '<host>:<port>,<host>:<port>' (default [localhost:9091])
      --tls.cacert string                  CA certificate for client side TLS handshake
      --tls.cert string                    certificate for client side TLS handshake
      --tls.key string                     key file for client side TLS handshake
      --trace string                       Write execution trace to the given file
      --txpool.accountslots uint           Per-sender spam threshold for ordinary transactions received from peers (default 16)
      --txpool.api.addr string             txpool service <host>:<port> (default "localhost:9094")
      --txpool.blobpricebump uint          Price bump percentage to replace an existing blob (type-3) transaction (default 100)
      --txpool.blobslots uint              Max allowed total number of blobs (within type-3 txs) per account (default 48)
      --txpool.commit.every duration       How often transactions should be committed to the storage (default 15s)
      --txpool.globalbasefeeslots int      Maximum number of non-executable transactions where only not enough baseFee (default 30000)
      --txpool.globalqueue int             Maximum number of non-executable transaction slots for all accounts (default 10000)
      --txpool.globalslots int             Maximum number of executable transaction slots for all accounts (default 10000)
      --txpool.gossip.disable              Disabling p2p gossip of txs. Any txs received by p2p - will be dropped. Some networks like 'Optimism execution engine'/'Optimistic Rollup' - using it to protect against MEV attacks
      --txpool.newpeer.announcements uint  Maximum number of transaction hashes announced to a newly connected peer, pending first, then base-fee; queued are never announced (0 = no limit) (default 4096)
      --txpool.pricebump uint              Price bump percentage to replace an already existing transaction (default 10)
      --txpool.pricelimit uint             Minimum gas price (fee cap) limit to enforce for acceptance into the pool (default 1)
      --txpool.totalblobpoollimit uint     Total limit of number of all blobs in txs within the txpool (default 480)
      --txpool.trace.senders strings       Comma separated list of addresses, whose transactions will traced in transaction pool with debug printing
      --verbosity string                   Set the log level for console logs (default "info")
```
