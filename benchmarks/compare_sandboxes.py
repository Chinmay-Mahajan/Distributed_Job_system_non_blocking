#!/usr/bin/env python3
"""
compare_sandboxes.py - Comprehensive Cross-Engine Performance Benchmark Suite

Benchmarks all major sandbox engines of Sandboxed Job Execution Broker (v2) on an
identical, realistic, multi-category workload mix:
  1. Docker Pre-Warmed Standby Pool  (--docker)
  2. Native Linux Namespaces         (--nsjail)
  3. Hardened Copy-on-Write Zygote   (--zygote)

Workload Categories (all executed identically across every engine):
  [cpu_burner]      Heavy CPU integer math & prime sieve up to 40,000
  [meaningful_work] Structured JSON/log ETL, regex extraction & word-frequency analytics
  [huge_matmul]     NumPy 250x250 dense float64 matrix multiplication + trace/norm
  [heavy_imports]   Multi-module stdlib + NumPy import stress & statistical summary
  [leetcode_dijkstra] High-constraint LeetCode graph problem: Dijkstra on 2,000 nodes / 10,000 edges
  [leetcode_lis_dp]   High-constraint LeetCode DP problem: O(N log N) LIS on N = 50,000 elements

Usage:
    # Full 120s-per-engine benchmark across Docker, Nsjail, and Zygote:
    python3 benchmarks/compare_sandboxes.py

    # Custom clients, in-flight slots, duration, and engines:
    python3 benchmarks/compare_sandboxes.py --clients 16 --in-flight 2 --duration 120 --modes docker,nsjail,zygote

    # Quick 15-second comparison between Nsjail and Zygote:
    python3 benchmarks/compare_sandboxes.py --clients 16 --in-flight 2 --duration 15 --modes nsjail,zygote
"""

import argparse
import asyncio
import json
import math
import os
import resource
import socket
import subprocess
import sys
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple

PROJECT_ROOT = Path(__file__).resolve().parent.parent
BINARY_PATH = PROJECT_ROOT / "target" / "release" / "distributed_jobv2"

# ==============================================================================
# REALISTIC MULTI-CATEGORY BENCHMARK WORKLOADS
# ==============================================================================

WORKLOADS: List[Tuple[str, str]] = [
    # 1. Time-consuming CPU burner loop (Sieve + modular exponentiation)
    (
        "cpu_burner",
        """
n = 40000
sieve = bytearray(b"\\x01") * (n + 1)
sieve[0:2] = b"\\x00\\x00"
for p in range(2, int(n ** 0.5) + 1):
    if sieve[p]:
        sieve[p*p:n+1:p] = b"\\x00" * ((n - p*p) // p + 1)
primes = [i for i, v in enumerate(sieve) if v]
acc = 0
for i, p in enumerate(primes):
    acc = (acc + pow(p, 3, 1000000007) * (i + 1)) % 1000000007
print(len(primes), acc)
""".strip(),
    ),
    # 2. Meaningful real-world work (structured JSON ETL + regex + aggregation)
    (
        "meaningful_work",
        """
import json, re, collections
records = [
    {"user": f"u_{i % 75}", "path": f"/api/v2/items/{i % 200}", "ms": (i * 37) % 450, "msg": f"ERR_CODE_{i % 12} latency={(i*13)%99}ms"}
    for i in range(1200)
]
raw = json.dumps(records)
parsed = json.loads(raw)
pat = re.compile(r"ERR_CODE_(\\d+) latency=(\\d+)ms")
by_user = collections.defaultdict(list)
err_counts = collections.Counter()
for r in parsed:
    by_user[r["user"]].append(r["ms"])
    m = pat.search(r["msg"])
    if m:
        err_counts[m.group(1)] += int(m.group(2))
top_user = max(by_user.items(), key=lambda kv: sum(kv[1]))[0]
print(top_user, len(err_counts), sum(err_counts.values()))
""".strip(),
    ),
    # 3. Huge Matrix Multiplication (250x250 dense matrix multiplication = 15.6M MACs in NumPy)
    (
        "huge_matmul",
        """
import numpy as np
rng = np.random.default_rng(42)
A = rng.integers(0, 100, size=(250, 250), dtype=np.int64)
B = rng.integers(0, 100, size=(250, 250), dtype=np.int64)
C = A @ B
print(int(np.trace(C)), int(C.sum()))
""".strip(),
    ),
    # 4. Heavy Multi-Module Imports + Statistical Pipeline
    (
        "heavy_imports",
        """
import math, json, re, collections, itertools, functools, statistics, hashlib, heapq
import numpy as np
data = np.linspace(1.0, 1000.0, 5000)
vals = [math.sin(x) * math.log1p(x) for x in data[:1000]]
digest = hashlib.sha256(json.dumps([round(v, 4) for v in vals[:50]]).encode()).hexdigest()[:16]
print(round(statistics.mean(vals), 5), round(statistics.stdev(vals), 5), digest)
""".strip(),
    ),
    # 5. LeetCode High-Constraint Algorithm #1: Dijkstra Shortest Path (N=2,000, E=10,000)
    (
        "leetcode_dijkstra",
        """
import heapq
N = 2000
adj = [[] for _ in range(N)]
for u in range(N):
    for k in range(1, 6):
        v = (u * 31 + k * 97) % N
        w = ((u + k * 17) % 50) + 1
        adj[u].append((v, w))
dist = [10**18] * N
dist[0] = 0
pq = [(0, 0)]
while pq:
    d, u = heapq.heappop(pq)
    if d > dist[u]:
        continue
    for v, w in adj[u]:
        nd = d + w
        if nd < dist[v]:
            dist[v] = nd
            heapq.heappush(pq, (nd, v))
reachable = [d for d in dist if d < 10**18]
print(len(reachable), max(reachable), sum(reachable) % 1000000007)
""".strip(),
    ),
    # 6. LeetCode High-Constraint Algorithm #2: O(N log N) Longest Increasing Subsequence (N=50,000)
    (
        "leetcode_lis_dp",
        """
import bisect
N = 50000
x = 1234567
tails = []
for _ in range(N):
    x = (1103515245 * x + 12345) & 0x7FFFFFFF
    val = x % 100000
    idx = bisect.bisect_left(tails, val)
    if idx == len(tails):
        tails.append(val)
    else:
        tails[idx] = val
print(len(tails), tails[-1])
""".strip(),
    ),
]


# ==============================================================================
# METRICS & PERCENTILE HELPERS
# ==============================================================================

def percentile(sorted_vals: List[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = max(0, math.ceil(p * len(sorted_vals)) - 1)
    return sorted_vals[idx]


def avg(vals: List[float]) -> float:
    return sum(vals) / len(vals) if vals else 0.0


def fmt_latency_row(label: str, vals: List[float]) -> str:
    s = sorted(vals)
    return (
        f"  {label:<26} "
        f"{avg(s):>7.1f}ms "
        f"{percentile(s, 0.50):>7.1f}ms "
        f"{percentile(s, 0.90):>7.1f}ms "
        f"{percentile(s, 0.95):>7.1f}ms "
        f"{percentile(s, 0.99):>7.1f}ms "
        f"{(s[-1] if s else 0.0):>7.1f}ms"
    )


# ==============================================================================
# BROKER LIFECYCLE MANAGEMENT
# ==============================================================================

def ensure_release_binary(rebuild: bool = False):
    if rebuild or not BINARY_PATH.exists():
        print("[*] Building release broker binary (cargo build --release)...")
        subprocess.run(
            ["cargo", "build", "--release"],
            cwd=str(PROJECT_ROOT),
            check=True,
        )


def wait_for_port(host: str, port: int, proc: subprocess.Popen, timeout_s: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return False  # Broker exited prematurely — fail fast
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.15)
    return False


def ensure_nsjail_container():
    if sys.platform == "darwin":
        res = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
        )
        if "nsjail-dev" not in res.stdout.splitlines():
            print("[*] Starting stopped 'nsjail-dev' container...")
            subprocess.run(["docker", "start", "nsjail-dev"], check=False)


def start_broker(mode: str, host: str, port: int, workers: Optional[int], server_mode: str) -> subprocess.Popen:
    if mode in ("nsjail", "zygote"):
        ensure_nsjail_container()

    cmd = [
        str(BINARY_PATH),
        f"--{mode}",
        "--bind", f"{host}:{port}",
        f"--{server_mode}",
    ]
    if workers is not None:
        cmd.extend(["--workers", str(workers)])
    else:
        cmd.append("--auto")

    proc = subprocess.Popen(
        cmd,
        cwd=str(PROJECT_ROOT),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    if not wait_for_port(host, port, proc, timeout_s=35.0):
        proc.terminate()
        out = ""
        try:
            out, _ = proc.communicate(timeout=3)
        except Exception:
            proc.kill()
        raise RuntimeError(f"Broker failed to start in --{mode} mode on {host}:{port}.\nOutput:\n{out}")

    # Give Docker pre-warmed pool a brief moment to finish warming standby containers
    if mode == "docker":
        time.sleep(2.5)
    return proc


def cleanup_docker_sandbox_containers():
    """Remove any leftover prewarmed/job Docker containers after stopping a --docker broker."""
    for prefix in ("distjob-warm-", "distjob-job-"):
        res = subprocess.run(
            ["docker", "ps", "-aq", "--filter", f"name={prefix}"],
            capture_output=True,
            text=True,
        )
        ids = res.stdout.split()
        if ids:
            subprocess.run(["docker", "rm", "-f", *ids], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def stop_broker(proc: subprocess.Popen, mode: str = ""):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    if mode == "docker":
        cleanup_docker_sandbox_containers()
    time.sleep(0.5)


# ==============================================================================
# ASYNC BENCHMARK CLIENT
# ==============================================================================

class BenchClient:
    def __init__(self, idx: int, host: str, port: int, in_flight: int):
        self.idx = idx
        self.host = host
        self.port = port
        self.in_flight = in_flight
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self.lock = asyncio.Lock()
        self.secret_key: str = ""
        self.seq = idx  # stagger starting workload across clients

    async def connect(self):
        self.reader, self.writer = await asyncio.open_connection(
            self.host, self.port, limit=2 * 1024 * 1024
        )
        reg = await self._rpc({"action": "REGISTER"})
        if reg.get("status") != "ok":
            raise RuntimeError(f"Client {self.idx} REGISTER failed: {reg}")
        self.secret_key = reg["secret_key"]

    async def close(self):
        if self.writer:
            self.writer.close()
            try:
                await self.writer.wait_closed()
            except Exception:
                pass

    async def _rpc(self, payload: dict) -> dict:
        assert self.writer and self.reader
        raw = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        async with self.lock:
            self.writer.write(raw)
            await self.writer.drain()
            line = await self.reader.readline()
        if not line:
            raise RuntimeError("Broker closed connection")
        return json.loads(line.decode("utf-8"))

    async def worker_loop(self, stop_time: float, metrics: dict):
        # Pace polling per slot so total polls per client stay safely below 25 polls/sec
        base_poll = max(0.050, self.in_flight / 18.0)

        while time.monotonic() < stop_time:
            self.seq += 1
            category, code = WORKLOADS[self.seq % len(WORKLOADS)]

            t0 = time.perf_counter()
            try:
                sub = await self._rpc({
                    "action": "SUBMIT",
                    "secret_key": self.secret_key,
                    "language": "python3",
                    "code": code,
                    "timeout_secs": 15,
                })
            except Exception:
                metrics["errors"] += 1
                await asyncio.sleep(0.1)
                continue

            if sub.get("status") != "ok":
                msg = str(sub).lower()
                if "rate limit" in msg or "queue" in msg:
                    metrics["rejected"] += 1
                else:
                    metrics["errors"] += 1
                await asyncio.sleep(0.05)
                continue

            job_id = sub["job_id"]
            metrics["submitted"] += 1

            poll_sleep = base_poll
            terminal = None
            while time.monotonic() < stop_time + 20.0:
                await asyncio.sleep(poll_sleep)
                try:
                    poll = await self._rpc({
                        "action": "POLL",
                        "secret_key": self.secret_key,
                        "job_id": job_id,
                    })
                except Exception:
                    metrics["errors"] += 1
                    break

                res = poll.get("result") if isinstance(poll.get("result"), dict) else poll
                status = res.get("status") if isinstance(res, dict) else None
                if status in ("Done", "Failed", "TimedOut"):
                    terminal = res
                    break
                poll_sleep = min(0.20, poll_sleep * 1.25)

            if terminal is None:
                metrics["timeouts"] += 1
                continue

            e2e_ms = (time.perf_counter() - t0) * 1000.0
            status = terminal.get("status")
            metrics["completed"] += 1
            if status == "Done":
                metrics["succeeded"] += 1
            elif status == "TimedOut":
                metrics["timeouts"] += 1
            else:
                metrics["failed"] += 1

            metrics["client_ms"].append(e2e_ms)

            created_at = terminal.get("created_at_ms")
            completed_at = terminal.get("completed_at_ms")
            exec_dur = terminal.get("execution_duration_ms")
            if created_at is not None and completed_at is not None and exec_dur is not None:
                server_ms = max(0.0, float(completed_at - created_at))
                exec_ms = float(exec_dur)
                queue_ms = max(0.0, server_ms - exec_ms)

                metrics["server_ms"].append(server_ms)
                metrics["exec_ms"].append(exec_ms)
                metrics["queue_ms"].append(queue_ms)
                metrics["by_category"][category]["exec_ms"].append(exec_ms)
                metrics["by_category"][category]["e2e_ms"].append(e2e_ms)
                metrics["by_category"][category]["count"] += 1
                if status != "Done":
                    metrics["by_category"][category]["errors"] += 1


async def run_mode_benchmark(
    mode: str,
    host: str,
    port: int,
    num_clients: int,
    in_flight: int,
    duration: int,
) -> dict:
    clients = [BenchClient(i, host, port, in_flight) for i in range(num_clients)]
    await asyncio.gather(*(c.connect() for c in clients))

    metrics = {
        "mode": mode,
        "submitted": 0,
        "completed": 0,
        "succeeded": 0,
        "failed": 0,
        "timeouts": 0,
        "rejected": 0,
        "errors": 0,
        "queue_ms": [],
        "exec_ms": [],
        "server_ms": [],
        "client_ms": [],
        "by_category": {
            cat: {"count": 0, "errors": 0, "exec_ms": [], "e2e_ms": []}
            for cat, _ in WORKLOADS
        },
    }

    r_start = resource.getrusage(resource.RUSAGE_SELF)
    t_start = time.monotonic()
    stop_time = t_start + duration

    tasks = []
    for c in clients:
        for _ in range(in_flight):
            tasks.append(asyncio.create_task(c.worker_loop(stop_time, metrics)))

    async def progress_reporter():
        while time.monotonic() < stop_time:
            await asyncio.sleep(2.0)
            elapsed = time.monotonic() - t_start
            rate = metrics["completed"] / max(elapsed, 0.001)
            sys.stdout.write(
                f"\r  [{mode.upper():<6}] {elapsed:5.1f}s / {duration}s | "
                f"Done: {metrics['completed']:5d} ({rate:6.1f} jobs/s) | "
                f"Fail: {metrics['failed']} | TO: {metrics['timeouts']} | Rej: {metrics['rejected']}   "
            )
            sys.stdout.flush()

    prog = asyncio.create_task(progress_reporter())
    await asyncio.gather(*tasks)
    prog.cancel()

    wall_s = time.monotonic() - t_start
    r_end = resource.getrusage(resource.RUSAGE_SELF)
    user_cpu = r_end.ru_utime - r_start.ru_utime
    sys_cpu = r_end.ru_stime - r_start.ru_stime

    await asyncio.gather(*(c.close() for c in clients))
    print()

    goodput = metrics["completed"] / max(wall_s, 0.001)
    success_rate = (metrics["succeeded"] / max(metrics["completed"], 1)) * 100.0

    metrics["wall_s"] = wall_s
    metrics["goodput"] = goodput
    metrics["success_rate"] = success_rate
    metrics["gen_cpu_pct"] = ((user_cpu + sys_cpu) / max(wall_s, 0.001)) * 100.0
    metrics["gen_user_cpu"] = user_cpu
    metrics["gen_sys_cpu"] = sys_cpu
    return metrics


def print_mode_report(m: dict, clients: int, in_flight: int):
    mode = m["mode"].upper()
    print("=" * 84)
    print(f"  ENGINE REPORT: {mode} SANDBOX")
    print("=" * 84)
    print(f"  Duration:          {m['wall_s']:.2f} s  |  Concurrency: {clients} clients x {in_flight} in-flight = {clients * in_flight} slots")
    print(f"  Total Submitted:   {m['submitted']}")
    print(f"  Total Completed:   {m['completed']}  ({m['goodput']:.2f} jobs/s goodput)")
    print(f"  Succeeded / Fail:  {m['succeeded']} ok / {m['failed']} failed / {m['timeouts']} timed out ({m['success_rate']:.2f}% success)")
    print(f"  Rejections / Errs: {m['rejected']} admission rejections / {m['errors']} client/transport errors")
    print("-" * 84)
    print(f"  {'Latency Section':<26} {'Avg':>9} {'p50':>9} {'p90':>9} {'p95':>9} {'p99':>9} {'Max':>9}")
    print("  " + "-" * 80)
    print(fmt_latency_row("Queue Latency (Wait)", m["queue_ms"]))
    print(fmt_latency_row("Execution Latency (Run)", m["exec_ms"]))
    print(fmt_latency_row("Server Total (Q + Exec)", m["server_ms"]))
    print(fmt_latency_row("Client Turnaround (E2E)", m["client_ms"]))
    print("-" * 84)
    print(f"  {'Workload Category':<22} {'Count':>7} {'Err':>5} {'Avg Exec':>10} {'p50 Exec':>10} {'p95 Exec':>10} {'Avg E2E':>10}")
    print("  " + "-" * 80)
    for cat, _ in WORKLOADS:
        c = m["by_category"][cat]
        ex = sorted(c["exec_ms"])
        e2e = sorted(c["e2e_ms"])
        print(
            f"  {cat:<22} {c['count']:>7} {c['errors']:>5} "
            f"{avg(ex):>8.1f}ms {percentile(ex, 0.50):>8.1f}ms "
            f"{percentile(ex, 0.95):>8.1f}ms {avg(e2e):>8.1f}ms"
        )
    print("-" * 84)
    print(
        f"  Generator Overhead: {m['gen_cpu_pct']:.2f}% of 1 core "
        f"(user={m['gen_user_cpu']:.2f}s, sys={m['gen_sys_cpu']:.2f}s)"
    )
    print("=" * 84)


def print_comparison_table(results: List[dict]):
    print("\n" + "#" * 92)
    print("  FINAL HEAD-TO-HEAD SANDBOX COMPARISON")
    print("#" * 92)
    baseline = results[0]["goodput"] if results else 1.0
    print(
        f"  {'Engine':<10} {'Goodput':>12} {'Speedup':>9} {'Success%':>9} "
        f"{'Avg Exec':>10} {'p50 Exec':>10} {'p95 Exec':>10} {'p99 Exec':>10}"
    )
    print("  " + "-" * 88)
    for m in results:
        ex = sorted(m["exec_ms"])
        speedup = m["goodput"] / max(baseline, 0.001)
        print(
            f"  {m['mode'].upper():<10} {m['goodput']:>9.2f}/s {speedup:>8.2f}x {m['success_rate']:>8.2f}% "
            f"{avg(ex):>8.1f}ms {percentile(ex, 0.50):>8.1f}ms "
            f"{percentile(ex, 0.95):>8.1f}ms {percentile(ex, 0.99):>8.1f}ms"
        )
    print("#" * 92 + "\n")


def save_json_report(results: List[dict], args) -> Path:
    out_dir = Path(__file__).resolve().parent
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_path = out_dir / f"benchmark_results_{ts}.json"

    compact = []
    for m in results:
        ex = sorted(m["exec_ms"])
        q = sorted(m["queue_ms"])
        sv = sorted(m["server_ms"])
        cl = sorted(m["client_ms"])
        compact.append({
            "mode": m["mode"],
            "wall_s": round(m["wall_s"], 3),
            "submitted": m["submitted"],
            "completed": m["completed"],
            "succeeded": m["succeeded"],
            "failed": m["failed"],
            "timeouts": m["timeouts"],
            "rejected": m["rejected"],
            "errors": m["errors"],
            "goodput_jobs_per_sec": round(m["goodput"], 2),
            "success_rate_pct": round(m["success_rate"], 2),
            "latency_ms": {
                "queue": {"avg": round(avg(q), 2), "p50": round(percentile(q, 0.5), 2), "p95": round(percentile(q, 0.95), 2), "p99": round(percentile(q, 0.99), 2)},
                "exec": {"avg": round(avg(ex), 2), "p50": round(percentile(ex, 0.5), 2), "p95": round(percentile(ex, 0.95), 2), "p99": round(percentile(ex, 0.99), 2)},
                "server": {"avg": round(avg(sv), 2), "p50": round(percentile(sv, 0.5), 2), "p95": round(percentile(sv, 0.95), 2), "p99": round(percentile(sv, 0.99), 2)},
                "client_e2e": {"avg": round(avg(cl), 2), "p50": round(percentile(cl, 0.5), 2), "p95": round(percentile(cl, 0.95), 2), "p99": round(percentile(cl, 0.99), 2)},
            },
            "by_category": {
                cat: {
                    "count": m["by_category"][cat]["count"],
                    "errors": m["by_category"][cat]["errors"],
                    "avg_exec_ms": round(avg(m["by_category"][cat]["exec_ms"]), 2),
                    "p95_exec_ms": round(percentile(sorted(m["by_category"][cat]["exec_ms"]), 0.95), 2),
                }
                for cat, _ in WORKLOADS
            },
        })

    payload = {
        "timestamp": ts,
        "config": {
            "clients": args.clients,
            "in_flight": args.in_flight,
            "duration_secs": args.duration,
            "modes": args.modes,
            "workers": args.workers or "auto",
            "server_mode": args.server_mode,
        },
        "results": compact,
    }
    out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return out_path


def main():
    parser = argparse.ArgumentParser(
        description="Cross-Engine Performance Benchmark Suite (Docker vs Nsjail vs Zygote)"
    )
    parser.add_argument("--clients", type=int, default=16, help="Concurrent tenant connections (default: 16)")
    parser.add_argument("--in-flight", type=int, default=2, help="In-flight jobs per client (default: 2)")
    parser.add_argument("--duration", type=int, default=120, help="Benchmark duration in seconds PER engine (default: 120)")
    parser.add_argument(
        "--modes",
        default="docker,nsjail,zygote",
        help="Comma-separated sandbox modes to benchmark (default: docker,nsjail,zygote)",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Broker bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=7055, help="Broker bind port for benchmark runs (default: 7055)")
    parser.add_argument("--workers", type=int, default=None, help="Explicit worker count (default: --auto)")
    parser.add_argument("--server-mode", choices=["async", "sync"], default="async", help="Broker networking model (default: async)")
    parser.add_argument("--rebuild", action="store_true", help="Force cargo build --release before running")
    parser.add_argument("--no-save", action="store_true", help="Skip saving JSON results file")
    args = parser.parse_args()

    modes = [m.strip().lower() for m in args.modes.split(",") if m.strip()]
    for m in modes:
        if m not in ("docker", "nsjail", "zygote"):
            print(f"[ERROR] Invalid mode '{m}'. Choose from: docker, nsjail, zygote")
            sys.exit(1)

    ensure_release_binary(rebuild=args.rebuild)

    print("=" * 84)
    print("  SANDBOXED JOB EXECUTION BROKER — CROSS-ENGINE BENCHMARK SUITE")
    print("=" * 84)
    print(f"  Modes to test:     {', '.join(m.upper() for m in modes)}")
    print(f"  Duration/Engine:   {args.duration} seconds")
    print(f"  Concurrency:       {args.clients} clients x {args.in_flight} in-flight = {args.clients * args.in_flight} slots")
    print(f"  Workloads (6):     {', '.join(cat for cat, _ in WORKLOADS)}")
    print(f"  Broker Target:     {args.host}:{args.port} (--{args.server_mode}, workers={args.workers or 'auto'})")
    print("=" * 84)

    all_results: List[dict] = []
    for idx, mode in enumerate(modes):
        port = args.port + idx
        print(f"\n[*] Launching broker in --{mode} mode on {args.host}:{port}...")
        proc = start_broker(mode, args.host, port, args.workers, args.server_mode)
        try:
            print(f"[*] Running {args.duration}s workload against --{mode}...")
            metrics = asyncio.run(
                run_mode_benchmark(mode, args.host, port, args.clients, args.in_flight, args.duration)
            )
            all_results.append(metrics)
            print_mode_report(metrics, args.clients, args.in_flight)
        finally:
            print(f"[*] Stopping --{mode} broker...")
            stop_broker(proc, mode=mode)

    if len(all_results) > 1:
        print_comparison_table(all_results)

    if not args.no_save and all_results:
        saved = save_json_report(all_results, args)
        print(f"[✓] Saved structured benchmark report to: {saved}")


if __name__ == "__main__":
    main()
