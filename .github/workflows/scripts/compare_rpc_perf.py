#!/usr/bin/env python3
"""Compare the rpc_perf JSON reports of several clients as a Markdown summary.

Reads every ``<client>-<label>-result.json`` under ``--results-dir`` and prints the
version of each client that reports one (``clientVersion``), then an
overview for each of p50, p90, p95 and max, with the latency of each client and the
status of Erigon per test label and QPS step, then, per test label and QPS step, the
p50, p95 and max latency of each client, followed by its rows by method (mixed, run with
--verbose) or by subscription measure (eth_subscribe), when the reports have them.
The fan-out measures of eth_subscribe (how long the node takes to send one notification
to every connection) and its vs first newHeads measures (how long after the first head of the
block a log or receipt of the block reaches a connection) also get overview rows, one per client
class when the pattern has them, since the latency of the test itself is mostly the block import
time. The newHeads latency (from the block timestamp, so with the consensus
client and the block execution) gets one overview row for all the classes: it is the wait a user sees.
The vs newHeads measures (after the head on the same connection)
are only in the class table: a node that sends the heads late looks fast there. The receipts measures of a client that sends the receipts of a block one
notification each, instead of one list per block, are shown as (value)! and left out of the fastest
and of the Erigon status: with no end-of-block marker, a subscriber cannot know when the last one has arrived.
A test whose pattern splits the connections into client classes gets, after the overviews,
a legend of the classes and the measures and a table with the measures of each class.
The status of Erigon comes from its diff, in %, from the fastest other client, the same on
both sides: within +-5% is even (white), from 30% on is a clear lead or lag (double green, double red);
errors or no Erigon result are a cross.
After the overviews, when the reports have the resources of the client process (node), a table with
its CPU and one with its memory at the highest QPS of each test, with the same status rule. The memory
is the anonymous RSS: the total RSS includes the mapped files, so it is only shown, with its parts, as
the max of the run. The eth_subscribe tests are left out of both tables: their load is so low that the
CPU is the block processing. The CPU and the memory at every QPS are in the details.
p50, p90 and p95 are the median over the repetitions, max is the worst one.
HTTP is the share of requests answered with HTTP 200, RPC the share of requests
answered with a result and no JSON-RPC error; both are the worst over the repetitions.
A QPS step that rpc_perf recorded with an error (the client died) is dead; every QPS step
of a pattern that a client did not run because it was left out at a barrier is excluded;
every QPS step of a client of ``--clients`` with no report at all (its job ended before
uploading them) is lost.
"""
import argparse
import glob
import json
import os
import statistics

CLIENT_ORDER = ["erigon", "geth", "nethermind", "reth"]
STATUS_PARITY = 5
STATUS_GAP = 30
RPC_TOLERANCE = 0.01


def load_results(root):
    results = {}
    excluded = []
    for path in sorted(glob.glob(os.path.join(root, "**", "*-result.json"), recursive=True)):
        with open(path, encoding="utf-8") as fh:
            report = json.load(fh)
        client = report["configuration"]["testingDaemon"]
        label = os.path.basename(path)[len(client) + 1:-len("-result.json")]
        if report.get("excluded"):
            excluded.append((label, client))
            continue
        for step in report["results"]:
            nodes = [r["node"] for r in step.get("testRepetitions") or [] if r.get("node")]
            if step.get("error"):
                stats = {"failed": "dead", "error": step["error"]}
                results.setdefault(label, {}).setdefault(client, {})[step["qps"]] = stats
                add_resources(stats, nodes)
                continue
            reps = [r["vegetaReport"] for r in step["testRepetitions"]]
            stats = results.setdefault(label, {}).setdefault(client, {})[step["qps"]] = {
                "p50": statistics.median(r["latencies"]["50th"] for r in reps) / 1e6,
                "p95": statistics.median(r["latencies"]["95th"] for r in reps) / 1e6,
                "max": max(r["latencies"]["max"] for r in reps) / 1e6,
                "success": min(r["success"] for r in reps),
                "rpc_success": min(r["rpcSuccessRatio"] for r in step["testRepetitions"]),
            }
            if all("90th" in r["latencies"] for r in reps):
                stats["p90"] = statistics.median(r["latencies"]["90th"] for r in reps) / 1e6
            add_resources(stats, nodes)
            apis = load_apis(step["testRepetitions"])
            if apis:
                stats["apis"] = apis
    for label, client in excluded:
        steps = {q for c in results.get(label, {}).values() for q in c}
        results.setdefault(label, {})[client] = {q: {"failed": "excluded"} for q in steps}
    return results


def add_resources(stats, nodes):
    """Add the CPU, in % of one thread, and the max RSS with its anonymous and file parts, in GiB, of the
    client process, when the repetitions have them."""
    cpu = [100 * n["cpuSeconds"] / n["seconds"] for n in nodes if n["seconds"] > 0]
    if cpu:
        stats["cpu"] = statistics.median(cpu)
    for key, field in (("rss", "rssMaxBytes"), ("anon", "rssAnonMaxBytes"), ("file", "rssFileMaxBytes")):
        values = [n[field] for n in nodes if field in n]
        if values:
            stats[key] = max(values) / 2**30


def load_patterns(root):
    """Return the pattern of every test whose pattern splits the connections into client classes."""
    patterns = {}
    for path in sorted(glob.glob(os.path.join(root, "**", "*-result.json"), recursive=True)):
        with open(path, encoding="utf-8") as fh:
            report = json.load(fh)
        client = report["configuration"]["testingDaemon"]
        pattern = report["configuration"].get("pattern") or {}
        if pattern.get("clients"):
            patterns.setdefault(os.path.basename(path)[len(client) + 1:-len("-result.json")], pattern)
    return patterns


def load_versions(root):
    versions = {}
    for path in sorted(glob.glob(os.path.join(root, "**", "*-result.json"), recursive=True)):
        with open(path, encoding="utf-8") as fh:
            configuration = json.load(fh)["configuration"]
        if configuration.get("clientVersion"):
            versions[configuration["testingDaemon"]] = configuration["clientVersion"]
    return versions


def render_versions(versions):
    rows = [f"| {c} | {versions[c]} |" for c in sorted(versions, key=lambda c: (client_rank(c), c))]
    return "\n".join(["| Client | Version |", "|---|---|"] + rows + [""])


def load_apis(repetitions):
    """Merge the rows by method or by subscription measure of the repetitions, as the step stats."""
    rows = {}
    for r in repetitions:
        for name, row in r.get("apis", {}).items():
            rows.setdefault(name, []).append(row)
    apis = {}
    for name, reps in rows.items():
        apis[name] = {
            "p50": statistics.median(r["latencies"]["50th"] for r in reps) / 1e6,
            "p95": statistics.median(r["latencies"]["95th"] for r in reps) / 1e6,
            "max": max(r["latencies"]["max"] for r in reps) / 1e6,
            "requests": sum(r["requests"] for r in reps),
            "errors": sum(r["errors"] for r in reps),
        }
        if all("90th" in r["latencies"] for r in reps):
            apis[name]["p90"] = statistics.median(r["latencies"]["90th"] for r in reps) / 1e6
    return apis


# All the classes get the head of a block at the same time, so the overview has only the row of all the connections.
NEWHEADS_LATENCY = "newHeads latency"


def overview_results(results):
    """Add to the results a test per fan-out or vs first newHeads measure and one for newHeads latency,
    as "<label> <measure>", for the overview only."""
    out = dict(results)
    for label, clients in results.items():
        names = {n for steps in clients.values() for s in steps.values() for n in s.get("apis", {})
                 if "fan-out" in n or "vs first newHeads" in n}
        picked = [n for n in names if not any(other.startswith(n + " ") for other in names)]
        if any(NEWHEADS_LATENCY in s.get("apis", {}) and any(not n.startswith("newHeads ") for n in s["apis"])
               for steps in clients.values() for s in steps.values()):
            picked.append(NEWHEADS_LATENCY)
        for name in picked:
            out[f"{label} {name}"] = {c: {qps: measure_step(s, name) for qps, s in steps.items()}
                                      for c, steps in clients.items()}
    return out


def measure_step(step, name):
    if is_failed(step):
        return step
    api = step.get("apis", {}).get(name)
    if api is None:
        return None
    measure = {k: api[k] for k in ("p50", "p90", "p95", "max") if k in api}
    measure["success"] = 1
    measure["rpc_success"] = 1 - api["errors"] / max(api["requests"], 1)
    if is_per_receipt(step, name):
        measure["per_receipt"] = True
    return measure


def is_per_receipt(step, measure):
    """Report whether measure is of the receipts of a client that sends them one notification each."""
    return (measure.startswith("transactionReceipts ")
            and any(n.startswith("transactionReceipts per receipt") for n in step.get("apis", {})))


MEASURE_LEGEND = [
    "- **latency**: arrival minus the block timestamp, the wait from the start of the slot as a user sees it: "
    "block propagation, consensus client, execution, forkchoice and delivery.",
    "- **fan-out**: arrival minus the first arrival of the same event on any connection, the time the node "
    "takes to send one notification to every subscriber, plus the time the notification waits in rpc_perf: "
    "compare it only between the clients of the same run.",
    "- **vs first newHeads**: arrival of a log or receipt minus the first arrival of the head of the same block on "
    "any connection: how long a client waits for its logs and receipts once the node starts to announce the block.",
    "- **vs newHeads**: arrival of a log or receipt minus the arrival of the head of the same block on the same "
    "connection, the filtering and encoding of the logs and receipts after the head; a node that sends the heads late "
    "looks fast here, so it is not in the overview.",
]
PER_RECEIPT_LEGEND = ("- **per receipt**: a client that sends the receipts of a block one notification each, "
                      "shown as (value)!: the arrival of the last one minus the first.")
PER_RECEIPT_MARK = ("( )! not compared: the client sends the receipts of a block one notification each, with no "
                    "end-of-block marker, so a subscriber cannot know when the last one has arrived; its value "
                    "is the arrival of the last one, known only after the test.")
TYPE_ORDER = ["newHeads", "logs", "transactionReceipts"]
MEASURE_ORDER = ["latency", "fan-out", "vs first newHeads", "vs newHeads", "per receipt"]


def measure_rank(measure):
    typ, kind = measure.split(" ", 1)
    return (TYPE_ORDER.index(typ) if typ in TYPE_ORDER else len(TYPE_ORDER),
            MEASURE_ORDER.index(kind) if kind in MEASURE_ORDER else len(MEASURE_ORDER), measure)


def render_classes(results, patterns):
    """Return, per test with client classes, the legend and the measures of each class."""
    lines = []
    for label in sorted(patterns):
        if label not in results:
            continue
        clients = sorted(results[label], key=lambda c: (client_rank(c), c))
        classes = [c["name"] for c in patterns[label]["clients"]]
        shares = ", ".join(f"{c['name']} {c['share']}%" for c in patterns[label]["clients"])
        lines += [f"### {label}: client classes and measures", "",
                  f"Client classes, share of the connections: {shares}.", "",
                  f"Pattern: {patterns[label].get('description', '')}"]
        lines += ["", "Measures, p50 / p95 in ms, * fastest p50:"] + MEASURE_LEGEND
        if any(n.startswith("transactionReceipts per receipt") for c in results[label].values()
               for s in c.values() for n in s.get("apis", {})):
            lines.append(PER_RECEIPT_LEGEND)
        for qps in sorted({q for c in clients for q in results[label][c]}, key=float):
            steps = {c: results[label][c].get(qps) or {} for c in clients}
            apis = {c: s.get("apis", {}) for c, s in steps.items()}
            lines += ["", f"{qps} connections", "",
                      "| Class | Measure | " + " | ".join(clients) + " |",
                      "|---|---|" + "---:|" * len(clients)]
            for cls in classes:
                measures = {n[:-len(cls) - 1] for a in apis.values() for n in a if n.endswith(" " + cls)}
                for measure in sorted(measures, key=measure_rank):
                    rows = {c: a.get(f"{measure} {cls}") for c, a in apis.items()}
                    per_receipt = {c for c, r in rows.items() if r and is_per_receipt(steps[c], measure)}
                    rpc_success = {c: 1 - r["errors"] / max(r["requests"], 1) for c, r in rows.items() if r}
                    best_rpc = max((ok for c, ok in rpc_success.items() if c not in per_receipt),
                                   default=max(rpc_success.values(), default=1))
                    erred = {c for c, ok in rpc_success.items() if ok < best_rpc - RPC_TOLERANCE}
                    best = min((r["p50"] for c, r in rows.items() if r and c not in per_receipt | erred),
                               default=None)
                    cells = [steps[c]["failed"] if is_failed(steps[c]) else
                             "err" if c in erred else
                             f"({r['p50']:.2f})! / ({r['p95']:.2f})" if c in per_receipt else
                             f"{r['p50']:.2f}{'*' if r['p50'] == best else ''} / {r['p95']:.2f}" if r else "-"
                             for c, r in rows.items()]
                    lines.append(f"| {cls} | {measure} | " + " | ".join(cells) + " |")
        lines.append("")
    return "\n".join(lines)


def add_lost(results, clients):
    """Mark every qps step of the clients with no report at all as lost, and return them."""
    lost = [c for c in clients if not any(c in label for label in results.values())]
    for label in results:
        steps = {q for c in results[label].values() for q in c}
        for client in lost:
            results[label][client] = {q: {"failed": "lost"} for q in steps}
    return lost


def is_failed(step):
    return step is not None and "failed" in step


def client_rank(client):
    return CLIENT_ORDER.index(client) if client in CLIENT_ORDER else len(CLIENT_ORDER)


def all_succeeded(step, best_rpc):
    """Some requests of a pattern can fail on every client, so RPC errors count only above those of the best client."""
    return step["success"] >= 1 and step["rpc_success"] >= best_rpc - RPC_TOLERANCE


def erigon_status(erigon, next_best, best_rpc, percentile):
    """Return the diff of Erigon from the fastest other client, in %, and the status it gives.

    The status is decided on the diff as shown, rounded to the unit, so that the reader sees
    the same number that sets the color: within +-STATUS_PARITY% is even, from STATUS_GAP% on
    is a clear lead or lag, on either side.
    """
    if erigon is None or is_failed(erigon) or not all_succeeded(erigon, best_rpc):
        return "-", "❌"
    if erigon.get("per_receipt"):
        return "-", "-"
    if next_best is None:
        return "-", "🟢"
    if next_best == 0:
        return "-", "🔴🔴" if erigon[percentile] else "⚪"
    diff = round((erigon[percentile] / next_best - 1) * 100)
    if diff <= -STATUS_GAP:
        status = "🟢🟢"
    elif diff < -STATUS_PARITY:
        status = "🟢"
    elif diff <= STATUS_PARITY:
        status = "⚪"
    elif diff < STATUS_GAP:
        status = "🔴"
    else:
        status = "🔴🔴"
    return f"{diff:+d}%", status


def latency_cell(step, best, best_rpc, percentile):
    if step is None:
        return "- "
    if is_failed(step):
        return step["failed"] + " "
    if not all_succeeded(step, best_rpc):
        return "err "
    if step.get("per_receipt"):
        return f"({step[percentile]:.2f})!"
    return f"{step[percentile]:.2f}" + ("*" if step[percentile] == best else " ")


def render_overview(results, percentile):
    """Return a plain-text code block, readable in the GitHub summary and pasteable into Discord.

    Only the Erigon status at the end of each row is not ASCII: emoji and symbols have no fixed
    width in Discord, so anywhere else they would break the alignment of the columns.
    """
    clients = sorted({c for label in results for c in results[label]}, key=lambda c: (client_rank(c), c))
    rows = []
    marked = False
    for label in sorted(results):
        for qps in sorted({q for c in results[label] for q in results[label][c]}, key=float):
            steps = {c: results[label][c].get(qps) for c in clients if c in results[label]}
            marked = marked or any(s and s.get("per_receipt") for s in steps.values())
            alive = {c: s for c, s in steps.items() if s and not is_failed(s)}
            best_rpc = max((s["rpc_success"] for s in alive.values() if not s.get("per_receipt")),
                           default=max((s["rpc_success"] for s in alive.values()), default=1))
            ok = {c: s[percentile] for c, s in alive.items()
                  if all_succeeded(s, best_rpc) and not s.get("per_receipt")}
            best = min(ok.values()) if ok else None
            others = {c: v for c, v in ok.items() if c != "erigon"}
            vs = min(others, key=others.get, default=None)
            cells = [latency_cell(steps.get(c), best, best_rpc, percentile) for c in clients]
            diff, status = erigon_status(steps.get("erigon"), others.get(vs), best_rpc, percentile)
            rows.append((status, [label, qps] + cells + [diff, vs if diff != "-" else "-"]))

    lines = ["```",
             f"{percentile} latency in ms, lower is better. * fastest, - no result,",
             "err HTTP errors or RPC errors > 1% above the best client, dead the client died,",
             "excluded left out at a barrier, lost no results from the client's job.",
             f"diff the {percentile} latency of Erigon against vs, the fastest other client without errors, - not compared.",
             f"Erigon status on {percentile}, at the end of the row, from the diff:",
             f"🟢🟢 faster by >= {STATUS_GAP}%, 🟢 faster by > {STATUS_PARITY}% or no other client to compare,",
             f"⚪ within +-{STATUS_PARITY}%, 🔴 slower by > {STATUS_PARITY}%, 🔴🔴 slower by >= {STATUS_GAP}%,",
             "❌ errors or no Erigon result.",
             *([PER_RECEIPT_MARK] if marked else []),
             ""]
    lines += table_lines(clients, rows)
    lines += ["```", ""]
    return "\n".join(lines)


def table_lines(clients, rows):
    """Return the header and the rows, each one a status and its cells, aligned in columns."""
    header = ["Test", "QPS"] + [c + " " for c in clients] + ["diff", "vs"]
    widths = [max(len(r[i]) for r in [header] + [cells for _, cells in rows]) for i in range(len(header))]

    def line(cells):
        return " ".join(c.ljust(w) if i in (0, len(header) - 1) else c.rjust(w)
                        for i, (c, w) in enumerate(zip(cells, widths)))

    return [line(header)] + [f"{line(cells)} {status}" for status, cells in rows]


def resource_rows(results, clients, key, fmt):
    """Return the rows of a resource of the client process at the highest QPS of each test."""
    rows = []
    for label in sorted(results):
        if label.startswith("eth_subscribe"):
            continue
        qps = max((q for steps in results[label].values() for q in steps), key=float, default=None)
        steps = {c: results[label][c].get(qps) for c in results[label]}
        alive = {c: s for c, s in steps.items() if s and not is_failed(s)}
        if not any(key in s for s in alive.values()):
            continue
        best_rpc = max(s["rpc_success"] for s in alive.values())
        ok = {c: s[key] for c, s in alive.items() if key in s and all_succeeded(s, best_rpc)}
        lowest = min(ok, key=ok.get, default=None)
        others = {c: v for c, v in ok.items() if c != "erigon"}
        vs = min(others, key=others.get, default=None)
        cells = []
        for c in clients:
            s = steps.get(c)
            if c in ok:
                cells.append(fmt(ok[c]) + ("*" if c == lowest else " "))
            elif s and is_failed(s):
                cells.append(s["failed"] + " ")
            else:
                cells.append("err " if s and not all_succeeded(s, best_rpc) else "- ")
        erigon = steps.get("erigon") if "erigon" in ok else None
        diff, status = erigon_status(erigon, others.get(vs), best_rpc, key)
        rows.append((status, [label, qps] + cells + [diff, vs if diff != "-" else "-"]))
    return rows


def resource_legend(name):
    return ["* lowest, - no result,",
            "err HTTP errors or RPC errors > 1% above the best client, dead the client died,",
            "excluded left out at a barrier, lost no results from the client's job.",
            f"diff the {name} of Erigon against vs, the lowest other client without errors, - not compared.",
            f"Erigon status on the {name}, at the end of the row, from the diff:",
            f"🟢🟢 less by >= {STATUS_GAP}%, 🟢 less by > {STATUS_PARITY}% or no other client to compare,",
            f"⚪ within +-{STATUS_PARITY}%, 🔴 more by > {STATUS_PARITY}%, 🔴🔴 more by >= {STATUS_GAP}%,",
            f"❌ errors or no Erigon {name}.",
            ""]


def render_cpu(results):
    """Return the CPU of each client at the highest QPS of each test, as a plain-text code block like
    the overviews, or None when no report has it."""
    clients = sorted({c for label in results for c in results[label]}, key=lambda c: (client_rank(c), c))
    rows = resource_rows(results, clients, "cpu", lambda v: f"{v:.0f}%")
    if not rows:
        return None
    lines = ["```",
             "CPU of the client process at the highest QPS of each test, lower is better.",
             "100% = 1 thread fully used, block processing included."]
    return "\n".join(lines + resource_legend("CPU") + table_lines(clients, rows) + ["```", ""])


def render_memory(results):
    """Return the memory of each client at the highest QPS of each test and the max of the run, as a
    plain-text code block like the overviews, or None when no report has it."""
    clients = sorted({c for label in results for c in results[label]}, key=lambda c: (client_rank(c), c))
    rows = resource_rows(results, clients, "anon", lambda v: f"{v:.1f}")
    totals = [[name] + [f"{max(values):.1f}" if values else "-" for values in
                        ([s[key] for steps in results.values() for s in steps.get(c, {}).values() if key in s]
                         for c in clients)]
              for name, key in (("RSS", "rss"), ("anonymous", "anon"), ("mapped files", "file"))]
    if all(v == "-" for total in totals for v in total[1:]):
        return None
    lines = ["```"]
    if rows:
        lines += ["Memory of the client process at the highest QPS of each test, max in GiB, lower is better.",
                  "Anonymous RSS: heap, stacks and the caches the client allocates, not the mapped files.",
                  "The client is not restarted between the tests: a test can keep memory of the previous ones."]
        lines += resource_legend("memory") + table_lines(clients, rows) + [""]
    lines.append("Max of the run in GiB, failed steps included, each on its own, not compared:")
    for cells in [[""] + clients] + totals:
        lines.append(" ".join([cells[0].ljust(12)] + [v.rjust(max(len(c), 6)) for v, c in zip(cells[1:], clients)]))
    return "\n".join(lines + ["```", ""])


def render(results):
    lines = []
    for label in sorted(results):
        clients = sorted(results[label], key=lambda c: (client_rank(c), c))
        steps = sorted({q for c in clients for q in results[label][c]}, key=float)
        lines += [f"<details><summary>{label}</summary>", "",
                  "| QPS | Client | p50 (ms) | p95 (ms) | max (ms) | HTTP | RPC | CPU | Mem (GiB) |",
                  "|---:|---|---:|---:|---:|---:|---:|---:|---:|"]
        for qps in steps:
            for client in clients:
                s = results[label][client].get(qps)
                if is_failed(s):
                    detail = f"{s['failed']}: {s['error'].splitlines()[0]}" if "error" in s else s["failed"]
                    lines.append(f"| {qps} | {client} | {detail} | | | | | | |")
                elif s:
                    cpu = f"{s['cpu']:.0f}%" if "cpu" in s else "-"
                    memory = f"{s['anon']:.1f}" if "anon" in s else "-"
                    lines.append(f"| {qps} | {client} | {s['p50']:.2f} | {s['p95']:.2f} | {s['max']:.2f} "
                                 f"| {s['success']:.2%} | {s['rpc_success']:.2%} | {cpu} | {memory} |")
        lines += render_apis(results[label], clients, steps)
        lines += ["", "</details>", ""]
    return "\n".join(lines)


def render_apis(clients_steps, clients, steps):
    rows = []
    for qps in steps:
        apis = {c: clients_steps[c].get(qps, {}).get("apis", {}) for c in clients}
        for name in sorted({n for a in apis.values() for n in a}):
            rows += [f"| {qps} | {name} | {c} | {a['p50']:.2f} | {a['p95']:.2f} | {a['max']:.2f} "
                     f"| {a['requests']} | {a['errors']} |" for c in clients if (a := apis[c].get(name))]
    if not rows:
        return []
    return ["", "| QPS | API | Client | p50 (ms) | p95 (ms) | max (ms) | Requests | Errors |",
            "|---:|---|---|---:|---:|---:|---:|---:|"] + rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", required=True)
    parser.add_argument("--clients", default="", help="comma-separated clients of the run")
    args = parser.parse_args()
    clients = [c for c in args.clients.split(",") if c]
    results = load_results(args.results_dir)
    print("## RPC Performance Comparison (latest block)\n")
    for client in add_lost(results, clients):
        print(f"⚠️ {client}: no results, its job ended before uploading them (e.g. the runner was lost).\n")
    versions = load_versions(args.results_dir)
    if versions:
        print(render_versions(versions))
    overview = overview_results(results)
    steps = [s for clients in overview.values() for qps in clients.values() for s in qps.values() if s]
    overviews = [render_overview(overview, percentile) for percentile in ("p50", "p90", "p95", "max")
                 if all(percentile in s for s in steps if not is_failed(s))]
    overviews += [table for table in (render_cpu(results), render_memory(results)) if table]
    classes = render_classes(results, load_patterns(args.results_dir))
    print("\n".join(overviews + ([classes] if classes else []) + [render(results)]) if results else "No results found.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
