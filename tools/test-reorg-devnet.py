#!/usr/bin/env python3
"""Move one node (the witness) from branch A to B and back to A.

After the network reconnects, compare receipts and account proofs across nodes
before and after restarting the witness's execution client. Check that the
network keeps producing and finalizing blocks.
"""

import argparse
from contextlib import ExitStack
import json
import http.client
import os
from pathlib import Path
import re
import subprocess
import time
import urllib.error
import urllib.request


# Each block costs one RPC call. Allow headroom above the 600 blocks
# possible in an hour with six-second slots.
MAX_RECEIPT_SCAN_BLOCKS = 1024


class RPCUnavailable(RuntimeError):
    pass


def request(url, data=None, method=None):
    body = None if data is None else json.dumps(data).encode()
    req = urllib.request.Request(url, body, {"Content-Type": "application/json"}, method=method)
    with urllib.request.urlopen(req, timeout=10) as response:
        return json.load(response)


def rpc(url, method, *params):
    response = request(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
    if "error" in response:
        raise RPCUnavailable(f"{url} {method}: {response['error']}")
    return response["result"]


def wait(description, check, timeout=600):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (urllib.error.URLError, TimeoutError, ConnectionError,
                json.JSONDecodeError, http.client.IncompleteRead, RPCUnavailable) as error:
            last = error
        time.sleep(2)
    raise AssertionError(f"Timed out: {description}; last response error: {last}")


def retry(description, operation):
    # Empty or null responses can be valid; only transport/RPC errors need a retry.
    return wait(description, lambda: (operation(),), timeout=60)[0]


def same_block(blocks):
    return all(block is not None for block in blocks) and len({block["hash"] for block in blocks}) == 1


def check_block_receipts(header, rows):
    height = header["number"]
    assert [r["transactionHash"] for r in rows] == header["transactions"], f"receipt transactions differ at {height}"
    for i, row in enumerate(rows):
        location = row["blockHash"], row["blockNumber"], row["transactionIndex"]
        assert location == (header["hash"], height, hex(i)), f"receipt {i} at {height} points to {location}"


def verify_account_proofs(state_root, proofs):
    verifier = os.environ.get("REORG_PROOF_VERIFIER")
    command = [verifier] if verifier else ["go", "run", "./tools/verify-reorg-proofs"]
    result = subprocess.run(
        command, cwd=Path(__file__).resolve().parents[1],
        input=json.dumps({"stateRoot": state_root, "proofs": proofs}), text=True, stderr=subprocess.PIPE,
    )
    assert result.returncode == 0, f"account proof verification at {state_root} failed: {result.stderr.strip()}"


def run(enclave):
    if not re.fullmatch(r"[A-Za-z0-9-]{1,60}", enclave):
        raise ValueError("Kurtosis enclave name must be 1 to 60 ASCII letters, digits or hyphens")
    kurtosis = os.environ.get("KURTOSIS", "kurtosis")

    def cli(command, *resources):
        # Kurtosis allows enclave names to start with a hyphen.
        args = [kurtosis, *command, "--", enclave, *resources]
        return subprocess.check_output(args, text=True, timeout=180).strip()

    def docker(*args):
        return subprocess.check_output(["docker", *args], text=True, timeout=180).strip()

    def endpoint(service, port):
        number = int(cli(("port", "print", "--format=number"), service, port))
        return f"http://127.0.0.1:{number}"

    clients = ["lighthouse", "lighthouse", "teku", "teku", "lighthouse", "lighthouse"]
    node_ids = range(1, len(clients) + 1)
    branch_a_node, branch_b_node, witness = 1, 3, 5
    execution = [endpoint(f"el-{i}-erigon-{client}", "ws-rpc")
                 for i, client in enumerate(clients, 1)]
    consensus = [endpoint(f"cl-{i}-{client}-erigon", "http") for i, client in enumerate(clients, 1)]
    disruptoor = endpoint("disruptoor", "http")

    def block(node, number="latest"):
        result = rpc(execution[node-1], "eth_getBlockByNumber", number, False)
        if result is None:
            raise RPCUnavailable(f"node {node}: block {number} is not available")
        return result

    def finalized_checkpoints(minimum_epoch=0):
        checkpoints = []
        for url in consensus:
            finalized = request(url + "/eth/v1/beacon/states/head/finality_checkpoints")["data"]["finalized"]
            epoch = int(finalized["epoch"])
            if epoch < minimum_epoch:
                return []
            checkpoints.append((epoch, finalized["root"]))
        return checkpoints

    def common_finality(minimum_epoch):
        checkpoints = finalized_checkpoints(minimum_epoch)
        if len(set(checkpoints)) == 1:
            return [epoch for epoch, _ in checkpoints]

    def branch_weight(node, block_hash):
        nodes = request(consensus[node-1] + "/eth/v1/debug/fork_choice")["fork_choice_nodes"]
        for entry in nodes:
            if entry["execution_block_hash"] == block_hash:
                return int(entry["weight"])
        raise RPCUnavailable(f"node {node}: fork choice has no block {block_hash}")

    def blocks_at_common_height(minimum):
        # Nodes can briefly disagree at the tip. Sample two blocks behind the
        # slowest head and let callers compare hashes to see which nodes agree.
        height = min(int(block(node)["number"], 16) for node in node_ids) - 2
        if height < minimum:
            return None
        return [block(node, hex(height)) for node in node_ids]

    def converged(minimum):
        blocks = blocks_at_common_height(minimum)
        return blocks if blocks and same_block(blocks) and blocks[0]["transactions"] else None

    def check_state(blocks):
        height = blocks[0]["number"]
        assert len({b["stateRoot"] for b in blocks}) == 1, f"state root disagreement at {height}"
        receipts = retry(f"receipts at {height}", lambda: [rpc(url, "eth_getBlockReceipts", height) for url in execution])
        assert receipts[0], f"no transaction workload at {height}"
        assert all(rows == receipts[0] for rows in receipts), f"receipt disagreement at {height}"
        for header, rows in zip(blocks, receipts, strict=True):
            check_block_receipts(header, rows)

        addresses = {row["from"] for row in receipts[0]}
        addresses.update(row["to"] for row in receipts[0] if row["to"])
        addresses.update(row["contractAddress"] for row in receipts[0] if row["contractAddress"])
        account_proofs = {}
        for address in sorted(addresses):
            proofs = retry(f"proofs for {address} at {height}",
                           lambda: [rpc(url, "eth_getProof", address, [], height) for url in execution])
            assert all(proof == proofs[0] for proof in proofs), f"state disagreement for {address} at {height}"
            account_proofs[address] = proofs[0]
        verify_account_proofs(blocks[0]["stateRoot"], account_proofs)

    partitioned = False

    def partition(groups):
        nonlocal partitioned
        rule = {
            "name": "reorg-test",
            "groups": [{"node-index": group, "client-type": ["execution", "beacon"]} for group in groups],
            "scope": ["el_p2p", "cl_p2p"],
            "symmetric": True,
        }
        payload = {"partitions": [rule]}
        with ExitStack() as resume:
            # Disruptoor clears old rules before installing replacements. Pause
            # beacon clients during that gap, keeping their network namespaces alive.
            if partitioned:
                containers = docker("ps", "-q", "--filter", f"label=com.kurtosistech.enclave-name={enclave}",
                                    "--filter", "label=com.kurtosistech.custom.ethereum-package.client-type=beacon").split()
                assert len(containers) == len(clients), f"expected {len(clients)} beacon containers, found {containers}"
                for container in containers:
                    docker("pause", container)
                    resume.callback(docker, "unpause", container)
            retry("install network partition", lambda: request(disruptoor + "/v1/state", payload, "PUT"))
            partitioned = True

    stopped_validators = set()

    def validators(node, *, running):
        cli(("service", "start" if running else "stop"), f"vc-{node}-erigon-{clients[node-1]}")
        if running:
            stopped_validators.discard(node)
        else:
            stopped_validators.add(node)

    wait("initial finality on every CL", lambda: common_finality(2), timeout=1200)
    common = wait("common canonical chain", lambda: converged(1))
    common_height = int(common[0]["number"], 16)

    # Of six equal validator groups, one starts on A and two on B. The witness
    # only observes. Even with A's two reserves, neither isolated branch has
    # the four groups needed for finality.
    witness_on_a = [[branch_a_node, 2, witness, 6], [branch_b_node, 4]]
    witness_on_b = [[branch_a_node, 2, 6], [branch_b_node, 4, witness]]
    try:
        for node in (2, witness, 6):
            validators(node, running=False)
        partition(witness_on_a)
        print(json.dumps({"phase": "partition", "groups": witness_on_a, "split_at": common_height}), flush=True)

        def split_heads():
            heads = blocks_at_common_height(common_height + 3)
            if heads is None:
                return None
            if not all(same_block([heads[node-1] for node in group]) for group in witness_on_a):
                return None
            if heads[branch_a_node-1]["hash"] == heads[branch_b_node-1]["hash"]:
                return None
            if any(int(heads[group[0]-1]["gasUsed"], 16) == 0 for group in witness_on_a):
                return None
            return heads

        split_blocks = wait("two live branches with transactions", split_heads, timeout=1200)
        split_height_hex = split_blocks[0]["number"]
        split_height = int(split_height_hex, 16)
        branch_a_hash = split_blocks[branch_a_node-1]["hash"]
        branch_b = split_blocks[branch_b_node-1]
        branch_b_hash = branch_b["hash"]

        partition(witness_on_b)
        wait("witness switches from A to B", lambda: block(witness, split_height_hex)["hash"] == branch_b_hash)

        def witness_b_receipts():
            rows = rpc(execution[witness-1], "eth_getBlockReceipts", split_height_hex)
            if rows and rows == rpc(execution[branch_b_node-1], "eth_getBlockReceipts", split_height_hex):
                return rows

        receipts_b = wait("witness serves B's receipts", witness_b_receipts)
        check_block_receipts(branch_b, receipts_b)
        print(json.dumps({
            "phase": "A_to_B", "height": split_height_hex, "old": branch_a_hash, "new": branch_b_hash,
        }), flush=True)

        for node in (2, 6):
            validators(node, running=True)
        # The reserve validators may be running before their votes affect fork choice.
        wait("A has greater fork-choice weight than B",
             lambda: branch_weight(branch_a_node, branch_a_hash) > branch_weight(witness, branch_b_hash))

        partition(witness_on_a)
        wait("witness returns from B to A", lambda: block(witness, split_height_hex)["hash"] == branch_a_hash)
        block_a = retry("read branch A", lambda: block(branch_a_node, split_height_hex))
        assert block_a["hash"] == branch_a_hash, "A's original branch was lost"
        block_b = retry("read branch B", lambda: block(branch_b_node, split_height_hex))
        assert block_b["hash"] == branch_b_hash, "B's original branch was lost"
        print(json.dumps({
            "phase": "B_to_A", "height": split_height_hex, "old": branch_b_hash, "new": branch_a_hash,
        }), flush=True)
    finally:
        with ExitStack() as restore:
            for node in stopped_validators:
                restore.callback(validators, node, running=True)
            retry("clear network partition", lambda: request(disruptoor + "/v1/state/clear", {}, "POST"))

    def read_witness_receipts():
        missing_receipts = set()
        receipts_by_block = {}
        for tx_hash in branch_b["transactions"]:
            receipt = rpc(execution[witness-1], "eth_getTransactionReceipt", tx_hash)
            if receipt is None:
                missing_receipts.add(tx_hash)
                continue
            receipt_hash = receipt.get("transactionHash")
            assert receipt_hash == tx_hash, f"receipt for {tx_hash} names {receipt_hash}"
            receipts_by_block.setdefault(receipt["blockNumber"], []).append(receipt)
        return receipts_by_block, missing_receipts

    def find_receipt_mismatch(agreed_height, witness_head, receipts_by_block, missing_receipts):
        for number, receipts in receipts_by_block.items():
            # Rechecking the recorded head cannot detect a reorg above it.
            # Retry with a fresh head so every receipt is covered by that check.
            height = int(number, 16)
            if height > witness_head:
                raise RPCUnavailable(f"receipt at block {height} is above the recorded witness head {witness_head}")
            canonical = block(witness, number)
            source = branch_a_node
            # Use A as an independent check whenever it has the same block.
            # Near the tip, A may be behind or on a different fork.
            if height > agreed_height:
                peer = rpc(execution[branch_a_node-1], "eth_getBlockByNumber", number, False)
                if not same_block([canonical, peer]):
                    source = witness
            # The peer may switch forks between the header and receipt lookups.
            expected = rpc(execution[source-1], "eth_getBlockReceipts", canonical["hash"])
            if expected is None:
                raise RPCUnavailable(f"node {source}: receipts at {number} are not available")
            check_block_receipts(canonical, expected)
            source_name = "branch A" if source == branch_a_node else "witness"
            for receipt in receipts:
                tx_hash = receipt["transactionHash"]
                index = int(receipt["transactionIndex"], 16)
                if not 0 <= index < len(expected) or receipt != expected[index]:
                    return f"receipt for {tx_hash} differs from {source_name} block receipts at {number}[{index}]"

        if missing_receipts:
            # A missing receipt is valid unless the transaction was mined again on A.
            # Scan only up to the witness head recorded before the queries. A later
            # block could include the transaction after its receipt lookup.
            block_count = witness_head - common_height
            if block_count > MAX_RECEIPT_SCAN_BLOCKS:
                raise AssertionError(
                    f"receipt scan requires {block_count} blocks, limit is {MAX_RECEIPT_SCAN_BLOCKS} "
                    f"(common height {common_height}, witness head {witness_head})"
                )
            for offset in range(block_count):
                number = common_height + 1 + offset
                source = branch_a_node if number <= agreed_height else witness
                canonical = block(source, hex(number))
                for tx_hash in canonical["transactions"]:
                    if tx_hash in missing_receipts:
                        return f"missing receipt for {tx_hash} in canonical block {number}"

    def check_discarded_transactions(phase, agreed_height):
        def check():
            head = block(witness)
            witness_head = int(head["number"], 16)
            receipts_by_block, missing_receipts = read_witness_receipts()
            mismatch = find_receipt_mismatch(agreed_height, witness_head, receipts_by_block, missing_receipts)
            # The RPCs can span a reorg. Recheck the original height so a
            # normal extension of the chain doesn't invalidate the comparison.
            if not same_block([head, block(witness, head["number"])]):
                return False
            assert mismatch is None, mismatch
            return {
                "phase": phase,
                "witness_head": head["number"],
                "remined": len(branch_b["transactions"]) - len(missing_receipts),
                "null_receipts": len(missing_receipts),
            }

        result = wait("check discarded transactions on a stable witness chain", check, timeout=60)
        print(json.dumps(result), flush=True)

    def check_restored_branch(phase, agreed_height):
        blocks = retry(f"restored block at {split_height_hex}",
                       lambda: [block(node, split_height_hex) for node in node_ids])
        for node, header in zip(node_ids, blocks, strict=True):
            assert header["hash"] == branch_a_hash, (
                f"node {node} lost the restored branch at {split_height_hex}: {header['hash']} != {branch_a_hash}"
            )
        check_state(blocks)
        check_discarded_transactions(phase, agreed_height)

    healed = wait("healed chain advances", lambda: converged(split_height + 6))
    healed_height = int(healed[0]["number"], 16)
    check_restored_branch("before_restart", healed_height)

    service = f"el-{witness}-erigon-{clients[witness-1]}"
    cli(("service", "stop"), service)
    cli(("service", "start"), service)
    execution[witness-1] = endpoint(service, "ws-rpc")
    recovery_height = max(healed_height, split_height + 12)
    catchup_blocks = wait("restarted witness EL catches up", lambda: converged(recovery_height))
    check_restored_branch("at_catchup", int(catchup_blocks[0]["number"], 16))
    check_state(catchup_blocks)

    # A lagging node can catch up even if the network has stalled. Require a
    # block and a finalized checkpoint newer than any node had at catch-up.
    head_after_recovery = retry("heads after recovery", lambda: max(int(block(node)["number"], 16) for node in node_ids))
    finalized_after_recovery = max(epoch for epoch, _ in retry("finality after recovery", finalized_checkpoints))
    new_blocks = wait("new execution blocks after recovery", lambda: converged(head_after_recovery + 1))
    check_state(new_blocks)
    check_discarded_transactions("new_blocks", int(new_blocks[0]["number"], 16))

    finalized = wait("common finalized checkpoint after recovery",
                     lambda: common_finality(finalized_after_recovery + 1), timeout=1200)
    print(json.dumps({"phase": "recovered", "height": new_blocks[0]["number"], "finalized": finalized}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("enclave")
    run(parser.parse_args().enclave)
