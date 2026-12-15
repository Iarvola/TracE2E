#!/usr/bin/env python3
"""Run Trace2E provenance-scaling experiments over SSH."""

import argparse
import concurrent.futures
import csv
import datetime
import ipaddress
import json
from pathlib import Path, PurePosixPath
import select
import shlex
import statistics
import subprocess
import sys
import time
import uuid


def ssh_command(node, args, timeout):
    remote = shlex.join(["timeout", "--kill-after=5s", f"{timeout}s", *map(str, args)])
    return ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "--", node["host"], remote]


def start(node, args, timeout, stdin=subprocess.DEVNULL):
    return subprocess.Popen(
        ssh_command(node, args, timeout),
        stdin=stdin,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        bufsize=0,
    )


def finish(process, timeout, input_data=None):
    try:
        stdout, stderr = process.communicate(input=input_data, timeout=timeout + 10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.communicate()
        raise RuntimeError("SSH command timed out") from None
    if process.returncode:
        raise RuntimeError(f"SSH command failed ({process.returncode}): {stderr.decode(errors='replace')}")
    if stderr:
        print(stderr.decode(errors="replace"), file=sys.stderr, end="")
    return stdout.decode()


def run(node, args, timeout):
    return finish(start(node, args, timeout), timeout)


def worker_command(config, node, *args):
    url = node.get("middleware_url", "http://[::1]:50051")
    return ["env", f"TRACE2E_MIDDLEWARE_URL={url}", config["binary"], *map(str, args)]


def ready(process, timeout):
    readable, _, _ = select.select([process.stdout], [], [], timeout)
    if not readable:
        raise RuntimeError("timed out waiting for worker readiness")
    line = process.stdout.readline()
    if line != b"READY\n":
        if process.poll() is not None:
            _, stderr = process.communicate()
            raise RuntimeError(f"worker did not become ready: {stderr.decode(errors='replace')}")
        raise RuntimeError(f"unexpected worker readiness: {line!r}")


def stop(process):
    if process is not None and process.poll() is None:
        process.terminate()
        try:
            process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()


def validate(config):
    for key in ("binary", "workdir", "worker_revision", "middleware_revision", "receiver", "sources", "cases"):
        if key not in config:
            raise ValueError(f"missing configuration key: {key}")
    for key in ("worker_revision", "middleware_revision"):
        if not isinstance(config[key], str) or not config[key].strip():
            raise ValueError(f"{key} must describe the deployed revision")
    for key in ("binary", "workdir"):
        if not isinstance(config[key], str) or not PurePosixPath(config[key]).is_absolute():
            raise ValueError(f"{key} must be an absolute path")
    nodes = [config["receiver"], *config["sources"]]
    for node in nodes:
        for key in ("host", "address", "interface"):
            if not isinstance(node.get(key), str) or not node[key] or node[key].startswith("-"):
                raise ValueError(f"each node needs a valid {key}")
        if any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-" for c in node["interface"]):
            raise ValueError("invalid interface name")
        if ipaddress.ip_address(node["address"]).version != 4:
            raise ValueError("node addresses must be IPv4 addresses")
        if "middleware_url" in node and not isinstance(node["middleware_url"], str):
            raise ValueError("middleware_url must be a string")
    if len({n["host"] for n in nodes}) != len(nodes) or len({n["address"] for n in nodes}) != len(nodes):
        raise ValueError("node hosts and addresses must be distinct")
    for key, default in (("port", 19091), ("samples", 100), ("warmup", 10), ("repetitions", 3), ("timeout", 600)):
        value = config.setdefault(key, default)
        if type(value) is not int or value < (0 if key == "warmup" else 1):
            raise ValueError(f"{key} must be a positive integer" if key != "warmup" else "warmup must be nonnegative")
    if config["port"] > 65535:
        raise ValueError("port must be at most 65535")
    if not isinstance(config["cases"], list) or not config["cases"]:
        raise ValueError("cases must be a nonempty list")
    for case in config["cases"]:
        for key in ("sources", "files", "clients"):
            if type(case.get(key)) is not int or case[key] < (1 if key == "clients" else 0):
                raise ValueError(f"invalid case {key}")
        if case["sources"] > len(config["sources"]):
            raise ValueError("case requests more sources than configured")
        if (case["sources"] == 0 and case["files"] != 0) or (0 < case["files"] < case["sources"]) or (case["sources"] > 0 and case["files"] == 0):
            raise ValueError("use zero sources and files, or at least one file per source")


def counters(node, timeout):
    base = f"/sys/class/net/{node['interface']}/statistics"
    values = run(node, ["cat", f"{base}/rx_bytes", f"{base}/tx_bytes"], timeout).splitlines()
    if len(values) != 2:
        raise RuntimeError(f"invalid interface counters on {node['host']}")
    return {"rx_bytes": int(values[0]), "tx_bytes": int(values[1])}


def parse_references(output):
    result = []
    for line in output.splitlines():
        parts = line.split("\t")
        if len(parts) != 4 or parts[0] != "REF" or parts[2] not in ("file", "other"):
            raise RuntimeError(f"invalid provenance response: {line!r}")
        result.append({"node": parts[1], "kind": parts[2], "path": parts[3]})
    return result


def verify_references(refs, sources, prefixes, counts, receiver):
    actual_nodes = {r["node"] for r in refs} - {receiver["address"]}
    expected_nodes = {node["address"] for node in sources}
    if actual_nodes != expected_nodes:
        raise RuntimeError(f"remote provenance nodes {sorted(actual_nodes)} != expected {sorted(expected_nodes)}")
    for node, prefix, count in zip(sources, prefixes, counts):
        paths = {r["path"] for r in refs if r["node"] == node["address"] and r["kind"] == "file"}
        expected = {f"{prefix}-{i}" for i in range(count)}
        if not expected.issubset(paths):
            raise RuntimeError(f"missing {len(expected - paths)} source file references from {node['host']}")


def percentile(sorted_samples, percentile_value):
    index = max(0, (len(sorted_samples) * percentile_value + 99) // 100 - 1)
    return sorted_samples[index]


def preflight(config):
    result = {}
    hashes = set()
    for node in [config["receiver"], *config["sources"]]:
        timeout = config["timeout"]
        run(node, ["test", "-d", config["workdir"]], timeout)
        run(node, ["test", "-w", config["workdir"]], timeout)
        canonical = run(node, ["readlink", "-e", config["workdir"]], timeout).strip()
        if canonical != config["workdir"]:
            raise RuntimeError(f"workdir on {node['host']} must be its canonical path: {canonical}")
        identity = run(node, worker_command(config, node, "check"), timeout).strip()
        if identity != f"NODE\t{node['address']}":
            raise RuntimeError(f"middleware on {node['host']} returned unexpected identity {identity!r}")
        binary_hash = run(node, ["sha256sum", config["binary"]], timeout).split()[0]
        hashes.add(binary_hash)
        result[node["host"]] = {
            "worker_sha256": binary_hash,
            "uname": run(node, ["uname", "-a"], timeout).strip(),
            "middleware_identity": node["address"],
            "interface_counters": counters(node, timeout),
        }
    if len(hashes) != 1:
        raise RuntimeError("worker binaries differ across nodes")
    return result


def run_case(config, case, case_index, repetition, output_dir, run_id):
    timeout = config["timeout"]
    receiver = config["receiver"]
    sources = config["sources"][:case["sources"]]
    nodes = [receiver, *sources]
    tag = f"trace2e-bench-{run_id}-{case_index}-{repetition}"
    output_file = str(PurePosixPath(config["workdir"]) / f"{tag}-result")
    prefixes = [str(PurePosixPath(config["workdir"]) / f"{tag}-source-{i}") for i in range(len(sources))]
    counts = [case["files"] // len(sources) + (i < case["files"] % len(sources)) for i in range(len(sources))]
    address = f"{receiver['address']}:{config['port']}"
    processes = []
    receiver_started = False
    try:
        setup_start = time.monotonic_ns()
        server = start(receiver, worker_command(config, receiver, "receive", address, len(sources), output_file), timeout)
        processes.append(server)
        ready(server, timeout)
        receiver_started = True
        senders = []
        for node, prefix, count in zip(sources, prefixes, counts):
            sender = start(node, worker_command(config, node, "send", address, prefix, count), timeout)
            senders.append(sender)
            processes.append(sender)
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(senders))) as pool:
            for result in pool.map(lambda p: finish(p, timeout), senders):
                if result:
                    raise RuntimeError(f"unexpected sender output: {result!r}")
        finish(server, timeout)
        refs = parse_references(run(receiver, worker_command(config, receiver, "inspect", output_file), timeout))
        verify_references(refs, sources, prefixes, counts, receiver)
        setup_elapsed = time.monotonic_ns() - setup_start
        workers = []
        for _ in range(case["clients"]):
            measurement = start(receiver, worker_command(config, receiver, "measure", output_file, config["warmup"], config["samples"]), timeout, subprocess.PIPE)
            workers.append(measurement)
            processes.append(measurement)
        for worker in workers:
            ready(worker, timeout)
        before = {n["host"]: counters(n, timeout) for n in nodes}
        start_time = time.monotonic_ns()
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(workers)) as pool:
            outputs = list(pool.map(lambda p: finish(p, timeout, b"GO\n"), workers))
        elapsed = time.monotonic_ns() - start_time
        after = {n["host"]: counters(n, timeout) for n in nodes}
        samples = [[int(line) for line in output.splitlines()] for output in outputs]
        if any(len(s) != config["samples"] or any(v <= 0 for v in s) for s in samples):
            raise RuntimeError("worker returned invalid sample count or latency")
        flat = sorted(value for client in samples for value in client)
        traffic = {}
        for node in nodes:
            host = node["host"]
            traffic[host] = {key: after[host][key] - before[host][key] for key in ("rx_bytes", "tx_bytes")}
            if any(value < 0 for value in traffic[host].values()):
                raise RuntimeError(f"interface counters decreased on {host}")
        stem = f"case-{case_index}-rep-{repetition}"
        with (output_dir / f"{stem}-samples.csv").open("x", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(["client", "sample", "latency_ns"])
            for client, values in enumerate(samples):
                writer.writerows((client, i, value) for i, value in enumerate(values))
        result = {
            "case": case, "repetition": repetition, "references": refs, "interface_bytes": traffic,
            "setup_elapsed_ns": setup_elapsed, "coordinator_elapsed_ns": elapsed, "operations": len(flat),
            "operations_per_second": len(flat) * 1_000_000_000 / elapsed,
            "median_ns": statistics.median(flat), "p95_ns": percentile(flat, 95), "p99_ns": percentile(flat, 99),
        }
        (output_dir / f"{stem}.json").write_text(json.dumps(result, indent=2) + "\n")
        print(f"{stem}: {len(refs)} references, median {result['median_ns'] / 1e6:.3f} ms, p95 {result['p95_ns'] / 1e6:.3f} ms", flush=True)
    finally:
        had_error = sys.exc_info()[0] is not None
        for process in processes:
            stop(process)
        if receiver_started:
            try:
                run(receiver, worker_command(config, receiver, "remove", output_file), timeout)
            except (OSError, RuntimeError) as error:
                if not had_error:
                    raise
                print(f"cleanup failed: {error}", file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("--output", type=Path, required=True, help="new directory for results")
    args = parser.parse_args()
    config = json.loads(args.config.read_text())
    validate(config)
    args.output.mkdir(parents=True, exist_ok=False)
    run_id = uuid.uuid4().hex
    manifest = {"run_id": run_id, "started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(), "config": config, "status": "running"}
    manifest_path = args.output / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    try:
        manifest["nodes"] = preflight(config)
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
        for case_index, case in enumerate(config["cases"]):
            for repetition in range(config["repetitions"]):
                run_case(config, case, case_index, repetition, args.output, run_id)
        manifest["status"] = "completed"
    except Exception as error:
        manifest["status"] = "failed"
        manifest["error"] = str(error)
        raise
    finally:
        if manifest["status"] == "running":
            manifest["status"] = "interrupted"
        manifest["finished_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, json.JSONDecodeError) as error:
        print(f"benchmark failed: {error}", file=sys.stderr)
        sys.exit(1)
