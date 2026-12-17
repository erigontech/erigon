import importlib.util
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
import unittest
from unittest.mock import Mock, patch
from urllib.parse import urlsplit


spec = importlib.util.spec_from_file_location("reorg", Path(__file__).with_name("test-reorg-devnet.py"))
reorg = importlib.util.module_from_spec(spec)
spec.loader.exec_module(reorg)

# The devnet requests no storage slots. Use the trie fixture's account proof at its original state root.
PROOF_FIXTURE = Path(__file__).resolve().parents[1] / "execution/commitment/trie/proofResponse.json"
ACCOUNT_PROOF = dict(json.loads(PROOF_FIXTURE.read_text()), storageProof=[])
STATE_ROOT = "0x21054df428c339643677a514d1df8414d114b5a858aeb45b7dc9698b189c5ddf"
WITNESS_ID = 5
WITNESS_INDEX = WITNESS_ID - 1
COMMON_HEIGHT = 18
HEAD_AT_CATCHUP = 110
FINALIZED_AT_CATCHUP = (5, 6, 7, 5, 6, 5)


def empty_tip(block):
    if block and block["hash"] == "A-110":
        return dict(block, hash="other-110", transactions=[])
    return block


class ReorgRecoveryTests(unittest.TestCase):
    def run_recovery(self, *, next_height=114, next_epoch=8, rpc_overrides=None,
                     witness_overrides=None, restarted_witness_overrides=None, remined_height=29,
                     fail_clear=False):
        enclave = "-reorg-test"
        services_by_port = {}
        branches = ["A"] * 6
        partitioned = healed = False
        finalized_reads = 0
        elapsed = 0
        running_beacons = set(range(1, 7))
        stopped_validators = set()
        self.addCleanup(self.assertFalse, stopped_validators)
        votes_ready = False
        restarted_at = None
        # One transaction from B's split block returns at another height and index on A.
        split_height = 28
        remined_tx = f"tx-A-{remined_height}-1"

        def head(node):
            if restarted_at is not None:
                # The witness catches up before the next blocks are produced.
                if elapsed == restarted_at and node == WITNESS_INDEX:
                    return 100
                if elapsed >= restarted_at + 4:
                    return next_height
            if healed:
                return HEAD_AT_CATCHUP
            if partitioned:
                return split_height + 2
            return COMMON_HEIGHT + 2

        def block_at(node, height):
            block_hash = f"{branches[node]}-{height}"
            transactions = [f"tx-{block_hash}-0", f"tx-{block_hash}-1"]
            if branches[node] == "B" and height == split_height:
                transactions[0] = remined_tx
            return {
                "number": hex(height), "hash": block_hash, "stateRoot": STATE_ROOT,
                "transactions": transactions, "gasUsed": "0x1",
            }

        def receipts_at(node, height):
            block = block_at(node, height)
            return [{
                "blockHash": block["hash"], "blockNumber": block["number"],
                "transactionHash": tx, "transactionIndex": hex(i),
                "status": "0x1", "gasUsed": "0x5208", "logs": [],
                "from": ACCOUNT_PROOF["address"], "to": ACCOUNT_PROOF["address"], "contractAddress": None,
            } for i, tx in enumerate(block["transactions"])]

        def cli(command, **kwargs):
            nonlocal restarted_at
            if command[0] == "docker":
                if command[1] == "ps":
                    return "\n".join(f"beacon-{node}" for node in range(1, 7))
                node = int(command[2].split("-")[1])
                if command[1] == "pause":
                    running_beacons.remove(node)
                elif command[1] == "unpause":
                    running_beacons.add(node)
                else:
                    self.fail(f"unexpected Docker command: {command}")
                return ""
            if command[1:3] == ["port", "print"]:
                self.assertEqual(["--format=number", "--", enclave], command[3:6])
                port = 10000 + len(services_by_port)
                services_by_port[port] = command[6]
                return str(port)
            self.assertEqual("service", command[1])
            self.assertEqual(["--", enclave], command[3:5])
            if command[5].startswith("vc-"):
                if command[2] == "stop":
                    stopped_validators.add(command[5])
                else:
                    stopped_validators.remove(command[5])
            if command[2] == "start" and command[5].startswith("el-"):
                restarted_at = elapsed
            return ""

        def request(url, data=None, method=None):
            nonlocal partitioned, healed, finalized_reads
            endpoint = urlsplit(url)
            self.assertEqual(("http", "127.0.0.1"), (endpoint.scheme, endpoint.hostname))
            service = services_by_port[endpoint.port]
            operation = data.get("method") if data and "method" in data else url.rsplit("/", 1)[-1]
            if url.endswith("/v1/state"):
                groups = data["partitions"][0]["groups"]
                returning = branches[WITNESS_INDEX] == "B" and WITNESS_ID in groups[0]["node-index"]
                if partitioned and (running_beacons or (returning and not votes_ready)):
                    # Model the loss of A if beacons can gossip during a rule change
                    # or the witness returns before A has enough votes.
                    branches[:] = ["B"] * 6
                previous = branches[:]
                partitioned = True
                for group in groups:
                    nodes = group["node-index"]
                    for node in nodes:
                        branches[node - 1] = previous[0] if 1 in nodes else "B"
                return {}
            if url.endswith("/v1/state/clear"):
                if fail_clear:
                    raise ConnectionError("Disruptoor unavailable")
                healed = True
                branches[:] = ["A"] * 6
                return {}

            node = int(service.split("-")[1]) - 1
            overrides = restarted_witness_overrides if restarted_at is not None else witness_overrides
            witness_override = overrides.get(operation) if node == WITNESS_INDEX and overrides else None
            if url.endswith("/debug/fork_choice"):
                weight = "1"
                if node == 0 and votes_ready:
                    weight = "3"
                elif node == WITNESS_INDEX:
                    weight = "2"
                return {"fork_choice_nodes": [{
                    "execution_block_hash": f"{branches[node]}-{split_height}",
                    "weight": weight,
                }]}
            if url.endswith("/finality_checkpoints"):
                epoch = 2
                if restarted_at is not None:
                    epoch = FINALIZED_AT_CATCHUP[node] if finalized_reads < len(FINALIZED_AT_CATCHUP) else next_epoch
                    finalized_reads += 1
                checkpoint = {"epoch": str(epoch), "root": f"0x{epoch:064x}"}
                if witness_override:
                    checkpoint = witness_override(checkpoint)
                return {"data": {"finalized": checkpoint}}

            method, params = data["method"], data["params"]
            if method == "eth_getBlockByNumber":
                latest = head(node)
                height = latest if params[0] == "latest" else int(params[0], 16)
                result = block_at(node, height) if height <= latest else None
            elif method == "eth_getBlockReceipts":
                selector = params[0]
                height = int(selector, 16) if selector.startswith("0x") else int(selector.rsplit("-", 1)[1])
                result = receipts_at(node, height)
            elif method == "eth_getProof":
                result = ACCOUNT_PROOF
            elif method == "eth_getTransactionReceipt":
                mined = params[0] == remined_tx and remined_height <= head(node)
                result = receipts_at(node, remined_height)[1] if mined else None
            else:
                self.fail(f"unexpected RPC method: {method}")
            if rpc_overrides and method in rpc_overrides:
                result = rpc_overrides[method](result)
            if witness_override:
                result = witness_override(result)
            return {"result": result}

        def sleep(seconds):
            nonlocal elapsed, votes_ready
            elapsed += seconds
            votes_ready = True

        output = io.StringIO()
        with (patch.object(reorg.subprocess, "check_output", cli),
              patch.object(reorg, "request", request),
              patch.object(reorg.time, "monotonic", lambda: elapsed),
              patch.object(reorg.time, "sleep", sleep),
              redirect_stdout(output)):
            reorg.run(enclave)
        self.assertEqual(set(range(1, 7)), running_beacons)
        return json.loads(output.getvalue().splitlines()[-1])

    def test_validators_restart_even_if_clearing_partition_fails(self):
        with self.assertRaisesRegex(AssertionError, "Timed out: clear network partition"):
            self.run_recovery(fail_clear=True)

    def test_witness_must_serve_branch_b_receipts(self):
        for name, change in [
            ("missing", lambda rows: []),
            ("wrong status", lambda rows: [dict(row, status="0x0") for row in rows]),
        ]:
            with self.subTest(name=name), self.assertRaisesRegex(AssertionError, "Timed out: .*receipts"):
                self.run_recovery(witness_overrides={
                    "eth_getBlockReceipts": lambda rows: change(rows) if rows[0]["blockHash"] == "B-28" else rows,
                })

    def test_witness_must_agree_with_other_nodes(self):
        for method, change, error in [
            ("eth_getBlockReceipts", lambda rows: [dict(row, status="0x0") for row in rows], "receipt disagreement"),
            ("eth_getProof", lambda proof: dict(proof, nonce="0x99"), "state disagreement"),
            ("eth_getBlockByNumber", lambda block: dict(block, stateRoot="0x" + "ff" * 32), "state root disagreement"),
        ]:
            with self.subTest(method=method), self.assertRaisesRegex(AssertionError, error):
                self.run_recovery(restarted_witness_overrides={method: change})

    def test_recovery_rejects_only_catching_up_to_existing_blocks(self):
        with self.assertRaisesRegex(AssertionError, "Timed out: .*execution"):
            self.run_recovery(next_height=HEAD_AT_CATCHUP)

    def test_recovery_checks_new_execution_state(self):
        result = self.run_recovery()
        self.assertEqual("recovered", result["phase"])
        self.assertGreater(int(result["height"], 16), HEAD_AT_CATCHUP)

    def test_recovery_rejects_wrong_receipt_in_new_block(self):
        def wrong_status(rows):
            if int(rows[0]["blockNumber"], 16) > HEAD_AT_CATCHUP:
                rows[0]["status"] = "0x0"
            return rows

        with self.assertRaisesRegex(AssertionError, "receipt disagreement"):
            self.run_recovery(restarted_witness_overrides={"eth_getBlockReceipts": wrong_status})

    def test_recovery_requires_a_new_common_finalized_checkpoint(self):
        witness_checkpoint = Mock(side_effect=lambda checkpoint: checkpoint)
        with self.assertRaisesRegex(AssertionError, "Timed out: .*finalized"):
            self.run_recovery(next_epoch=max(FINALIZED_AT_CATCHUP),
                              restarted_witness_overrides={"finality_checkpoints": witness_checkpoint})
        # The first node stays below the target. Only the baseline needs to query the witness.
        self.assertEqual(1, witness_checkpoint.call_count)

        for field, change in {
            "root": lambda checkpoint: dict(checkpoint, root="0x" + "ab" * 32),
            "epoch": lambda checkpoint: dict(checkpoint, epoch=str(int(checkpoint["epoch"]) + 1)),
        }.items():
            with self.subTest(field=field), self.assertRaisesRegex(AssertionError, "Timed out: .*finalized"):
                self.run_recovery(restarted_witness_overrides={"finality_checkpoints": change})

    def test_recovery_rejects_receipts_that_do_not_match_the_block(self):
        for name, change in {
            "discarded block": lambda rows: [dict(row, blockHash="discarded") for row in rows],
            "wrong transaction order": lambda rows: rows[::-1],
            "missing transaction": lambda rows: rows[:1],
            "wrong index": lambda rows: [dict(row, transactionIndex="0x0") for row in rows],
            "wrong block number": lambda rows: [dict(rows[0], blockNumber="0x0"), *rows[1:]],
        }.items():
            for block_hash in ("A-28", "B-28", "A-29"):
                with self.subTest(name=name, block=block_hash), self.assertRaisesRegex(AssertionError, "receipt"):
                    self.run_recovery(rpc_overrides={
                        "eth_getBlockReceipts": lambda rows: change(rows) if rows[0]["blockHash"] == block_hash else rows,
                    })

    def test_recovery_rejects_wrong_receipt_for_discarded_transaction(self):
        for name, fields in {
            "another transaction": {"transactionHash": "some-other-tx"},
            "another transaction's index": {"transactionIndex": "0x0"},
            "index past end of block": {"transactionIndex": "0x2"},
            "negative index": {"transactionIndex": "-0x1"},
            "discarded block": {"blockHash": "discarded"},
            "wrong execution status": {"status": "0x0"},
            "wrong gas used": {"gasUsed": "0x1"},
            "stale logs": {"logs": [{"data": "0x12"}]},
        }.items():
            with self.subTest(name=name), self.assertRaisesRegex(AssertionError, "receipt"):
                self.run_recovery(rpc_overrides={
                    "eth_getTransactionReceipt": lambda row: dict(row, **fields) if row is not None else None,
                })

    def test_recovery_requires_receipt_for_remined_transaction(self):
        for height in (27, 29):
            with self.subTest(height=height), self.assertRaisesRegex(AssertionError, "missing receipt for tx-A-"):
                self.run_recovery(remined_height=height, rpc_overrides={
                    "eth_getTransactionReceipt": lambda row: None,
                })

    def test_missing_receipt_scan_limit(self):
        last_height = COMMON_HEIGHT + 1024
        with self.assertRaisesRegex(AssertionError, f"missing receipt for tx-A-{last_height}-1"):
            self.run_recovery(next_height=last_height, remined_height=last_height,
                              restarted_witness_overrides={"eth_getTransactionReceipt": lambda row: None})

        with self.assertRaisesRegex(AssertionError, "receipt scan requires 1025 blocks, limit is 1024"):
            self.run_recovery(next_height=last_height + 1)

    def test_restart_preserves_winning_block_at_split_height(self):
        def stale_split_block(block):
            return dict(block, hash="B-28") if block and block["hash"] == "A-28" else block

        with self.assertRaisesRegex(AssertionError, "restored branch"):
            self.run_recovery(restarted_witness_overrides={"eth_getBlockByNumber": stale_split_block})

    def test_restart_cannot_hide_missing_receipt_at_witness_tip(self):
        # The witness has reached 110, but the common block check stops at 108.
        for height in (109, 110):
            error = f"missing receipt for tx-A-{height}-1"
            with self.subTest(height=height), self.assertRaisesRegex(AssertionError, error):
                self.run_recovery(remined_height=height,
                                  witness_overrides={"eth_getTransactionReceipt": lambda row: None})

    def test_witness_reorg_during_receipt_check(self):
        def simulate(*, enters_chain, missing_receipt=False):
            mined = not enters_chain

            def receipt(row):
                nonlocal mined
                if row is None:
                    return None
                # Replace the tip just after answering the first lookup.
                result = row if mined and not missing_receipt else None
                mined = enters_chain
                return result

            self.run_recovery(remined_height=110, witness_overrides={
                "eth_getBlockByNumber": lambda block: block if mined else empty_tip(block),
                "eth_getTransactionReceipt": receipt,
                "eth_getBlockReceipts": lambda rows: [] if not mined and rows[0]["blockHash"] == "A-110" else rows,
            })

        simulate(enters_chain=True)
        simulate(enters_chain=False)
        with self.assertRaisesRegex(AssertionError, "missing receipt for tx-A-110-1"):
            simulate(enters_chain=True, missing_receipt=True)

    def test_witness_rechecks_receipts_above_recorded_head(self):
        def simulate(*, replaced):
            receipt_read = False

            def witness_block(block):
                # The witness reaches 110 during the first receipt lookup.
                if not receipt_read and block["hash"] == "A-110":
                    return {"number": hex(109), "hash": "A-109"}
                return empty_tip(block) if replaced else block

            def receipt(row):
                nonlocal receipt_read
                if row is None or (receipt_read and replaced):
                    return None
                receipt_read = True
                return row if replaced else dict(row, status="0x0")

            self.run_recovery(remined_height=110, witness_overrides={
                "eth_getBlockByNumber": witness_block,
                "eth_getTransactionReceipt": receipt,
                "eth_getBlockReceipts": lambda rows: [] if replaced and rows[0]["blockHash"] == "A-110" else rows,
            })

        simulate(replaced=True)
        with self.assertRaisesRegex(AssertionError, "receipt for tx-A-110-1 differs from branch A"):
            simulate(replaced=False)

    def test_reference_peer_reorg_during_receipt_check(self):
        rpc = reorg.rpc
        changed_peer = None

        def change_tip(url, method, *params):
            nonlocal changed_peer
            if changed_peer is None and method == "eth_getBlockReceipts" and params[0] in ("A-110", hex(110)):
                # The peer replaced the shared tip with an empty block after
                # returning its header. The old hash is no longer canonical.
                changed_peer = url
                return None if params[0] == "A-110" else []
            result = rpc(url, method, *params)
            if url == changed_peer and method == "eth_getBlockByNumber":
                return empty_tip(result)
            return result

        with patch.object(reorg, "rpc", change_tip):
            self.run_recovery(remined_height=110)

    def test_missing_receipt_during_reference_peer_reorg(self):
        beyond_witness_head = 200

        def simulate(remined_height):
            rpc = reorg.rpc
            witness_url = None

            def change_peer(url, method, *params):
                nonlocal witness_url
                result = rpc(url, method, *params)
                if method == "eth_getTransactionReceipt":
                    witness_url = url
                # The nodes agreed at 108, then the peer replaced that block
                # while the witness was answering receipt queries.
                if witness_url and method == "eth_getBlockByNumber" and params[0] == hex(108):
                    if url != witness_url:
                        result = dict(result, hash="other-108", transactions=[f"tx-A-{beyond_witness_head}-1"])
                    witness_url = None
                return result

            with patch.object(reorg, "rpc", change_peer):
                self.run_recovery(remined_height=remined_height,
                                  witness_overrides={"eth_getTransactionReceipt": lambda row: None})

        with self.subTest("mined only on the peer"):
            simulate(beyond_witness_head)
        error = "missing receipt for tx-A-108-1 in canonical block 108"
        with self.subTest("mined only on the witness"), self.assertRaisesRegex(AssertionError, error):
            simulate(108)

    def test_witness_may_have_a_different_tip_before_restart(self):
        self.run_recovery(remined_height=110, witness_overrides={
            "eth_getBlockByNumber": empty_tip,
            "eth_getTransactionReceipt": lambda row: None,
        })

    def test_remined_receipt_on_a_different_witness_tip(self):
        # Both tips include the transaction, but their receipts name different blocks.
        def other_tip(row):
            if row and row["blockHash"] == "A-110":
                return dict(row, blockHash="other-110")
            return row

        overrides = {
            "eth_getBlockByNumber": lambda b: dict(b, hash="other-110") if b["hash"] == "A-110" else b,
            "eth_getBlockReceipts": lambda rows: [other_tip(row) for row in rows],
            "eth_getTransactionReceipt": other_tip,
        }
        self.run_recovery(remined_height=110, witness_overrides=overrides)

        overrides["eth_getTransactionReceipt"] = lambda row: dict(other_tip(row), status="0x0") if row else None
        with self.assertRaisesRegex(AssertionError, "receipt for tx-A-110-1 differs from witness"):
            self.run_recovery(remined_height=110, witness_overrides=overrides)

    def test_restart_requires_receipts_at_catchup_and_in_new_blocks(self):
        for height in (108, 110, 112):
            error = f"missing receipt for tx-A-{height}-1"
            with self.subTest(height=height), self.assertRaisesRegex(AssertionError, error):
                self.run_recovery(remined_height=height,
                                  restarted_witness_overrides={"eth_getTransactionReceipt": lambda row: None})

    def test_restart_checks_remined_receipt_against_winning_peer(self):
        # Check both a settled block and a shared tip above the last agreed height.
        for height in (29, 114):
            tx_hash = f"tx-A-{height}-1"

            def stale_receipt(row):
                return dict(row, status="0x0") if row and row["transactionHash"] == tx_hash else row

            error = f"receipt for {tx_hash} differs from branch A"
            with self.subTest(height=height), self.assertRaisesRegex(AssertionError, error):
                self.run_recovery(remined_height=height, restarted_witness_overrides={
                    "eth_getTransactionReceipt": stale_receipt,
                    "eth_getBlockReceipts": lambda rows: [stale_receipt(row) for row in rows],
                })

    def test_recovery_rejects_proofs_that_do_not_match_the_block(self):
        for name, method, change in [
            ("null proof", "eth_getProof", lambda proof: None),
            ("wrong balance", "eth_getProof", lambda proof: dict(proof, balance="0x1")),
            ("wrong root", "eth_getBlockByNumber", lambda block: dict(block, stateRoot="0x" + "ff" * 32)),
            ("wrong address", "eth_getBlockReceipts", lambda rows: [dict(row, to="0x" + "22" * 20) for row in rows]),
        ]:
            with self.subTest(name=name), self.assertRaisesRegex(AssertionError, "proof"):
                self.run_recovery(rpc_overrides={method: change})


if __name__ == "__main__":
    unittest.main()
