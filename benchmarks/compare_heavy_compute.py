#!/usr/bin/env python3
"""
compare_heavy_compute.py - Heavy Compute (10^8 - 10^9 Ops/Job) Cross-Engine Benchmark Suite

Same automated flow as compare_sandboxes.py (Docker vs Nsjail vs Zygote), but with
genuinely heavy CPU-bound workloads (~350ms - 550ms of pure compute per job on Apple Silicon)
to test how the three sandboxes converge when actual computation dominates startup overhead.

Workload Categories (all calibrated to pass cleanly within 128MB RLIMIT_AS across all 3 engines):
  1. [gigantic_matmul]        1000x1000 dense int64 NumPy matmul (10^9 = 1 BILLION multiply-adds)
  2. [heavy_python_loop]      5,000,000-iteration pure Python LCG + XOR + bitmix CPU burner
  3. [massive_prime_crypto]   Prime sieve to 5,000,000 + 250,000 modular exponentiations (pow(p, 65537, mod))
  4. [leetcode_heavy_dijkstra] Max-constraint Dijkstra shortest path: N=80,000 nodes, E=480,000 edges
  5. [leetcode_heavy_lis_dp]   Max-constraint O(N log N) LIS DP: N=1,500,000 elements

Usage:
    # Full 120s-per-engine heavy compute comparison across Docker, Nsjail, and Zygote:
    python3 -u benchmarks/compare_heavy_compute.py --modes docker,nsjail,zygote --clients 16 --in-flight 2 --duration 120

    # Custom workers / duration:
    python3 -u benchmarks/compare_heavy_compute.py --modes docker,nsjail,zygote --clients 16 --in-flight 2 --duration 60 --workers 16
"""

import argparse
import asyncio
import json
import math
import resource
import socket
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import List, Optional, Tuple

PROJECT_ROOT = Path(__file__).resolve().parent.parent
BINARY_PATH = PROJECT_ROOT / "target" / "release" / "distributed_jobv2"

# ==============================================================================
# HEAVY COMPUTE WORKLOADS (10^8 - 10^9 OPS PER JOB, ~350-550ms PURE CPU EACH)
# ==============================================================================

HEAVY_WORKLOADS: List[Tuple[str, str]] = [
    # 1. 1,000 x 1,000 Dense Matrix Multiplication = 10^9 (1 BILLION) int64 MACs (~500ms pure CPU)
    (
        "gigantic_matmul",
        """
import numpy as np
rng = np.random.default_rng(42)
A = rng.integers(0, 10, size=(1000, 1000), dtype=np.int64)
B = rng.integers(0, 10, size=(1000, 1000), dtype=np.int64)
C = A @ B
print(int(np.trace(C)), int(C.sum()))
""".strip(),
    ),
    # 2. Pure Python Tight CPU Burner: 5,000,000 LCG + bitwise XOR iterations (~480ms pure CPU)
    (
        "heavy_python_loop",
        """
x = 1
acc = 0
for _ in range(5000000):
    x = (x * 1103515245 + 12345) & 0x7FFFFFFF
    acc ^= x
print(acc, x)
""".strip(),
    ),
    # 3. Prime Sieve to 5,000,000 + 250,000 RSA-style modular exponentiations (~400ms pure CPU)
    (
        "massive_prime_crypto",
        """
n = 5000000
s = bytearray(b"\\x01") * (n + 1)
s[0:2] = b"\\x00\\x00"
for p in range(2, int(n ** 0.5) + 1):
    if s[p]:
        s[p*p:n+1:p] = b"\\x00" * ((n - p*p) // p + 1)
mod = 1000000007
acc = 0
count = 0
for i, v in enumerate(s):
    if v:
        acc = (acc + pow(i, 65537, mod)) % mod
        count += 1
        if count == 250000:
            break
print(count, acc)
""".strip(),
    ),
    # 4. High-Constraint LeetCode Graph: Dijkstra on N=80,000 nodes, E=480,000 edges (~350ms pure CPU)
    (
        "leetcode_heavy_dijkstra",
        """
import heapq
N = 80000
adj = [[] for _ in range(N)]
for u in range(N):
    for k in range(1, 7):
        adj[u].append(((u * 31 + k * 97) % N, ((u + k * 17) % 50) + 1))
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
    # 5. High-Constraint LeetCode DP: O(N log N) LIS on N=1,500,000 elements (~420ms pure CPU)
    (
        "leetcode_heavy_lis_dp",
        """
import bisect
N = 1500000
x = 1234567
tails = []
for _ in range(N):
    x = (1103515245 * x + 12345) & 0x7FFFFFFF
    v = x % 1000000
    i = bisect.bisect_left(tails, v)
    if i == len(tails):
        tails.append(v)
    else:
        tails[i] = v
print(len(tails), tails[-1])
""".strip(),
    ),
]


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


def ensure_release_binary(rebuild: bool = False):
    if rebuild or not BINARY_PATH.exists():
        print("[*] Building release broker binary (cargo build --release)...")
        subprocess.run(["cargo", "build", "--release"], cwd=str(PROJECT_ROOT), check=True)


def wait_for_port(host: str, port: int, proc: subprocess.Popen, timeout_s: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return False
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.15)
    return False


def ensure_nsjail_container():
    if sys.platform == "darwin":
        res = subprocess.run(["docker", "ps", "--format", "{{.Names}}"], capture_output=True, text=True)
        if "nsjail-dev" not in res.stdout.splitlines():
            print("[*] Starting stopped 'nsjail-dev' container...")
            subprocess.run(["docker", "start", "nsjail-dev"], check=False)


def cleanup_docker_sandbox_containers():
    for prefix in ("distjob-warm-", "distjob-job-"):
        res = subprocess.run(
            ["docker", "ps", "-aq", "--filter", f"name={prefix}"],
            capture_output=True,
            text=True,
        )
        ids = res.stdout.split()
        if ids:
            subprocess.run(["docker", "rm", "-f", *ids], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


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

    if mode == "docker":
        time.sleep(2.5)
    return proc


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


class HeavyBenchClient:
    def __init__(self, idx: int, host: str, port: int, in_flight: int, job_timeout: int):
        self.idx = idx
        self.host = host
        self.port = port
        self.in_flight = in_flight
        self.job_timeout = job_timeout
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self.lock = asyncio.Lock()
        self.secret_key: str = ""
        self.seq = idx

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
        base_poll = max(0.080, self.in_flight / 16.0)

        while time.monotonic() < stop_time:
            self.seq += 1
            category, code = HEAVY_WORKLOADS[self.seq % len(HEAVY_WORKLOADS)]

            t0 = time.perf_counter()
            try:
                sub = await self._rpc({
                    "action": "SUBMIT",
                    "secret_key": self.secret_key,
                    "language": "python3",
                    "code": code,
                    "timeout_secs": self.job_timeout,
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
            while time.monotonic() < stop_time + self.job_timeout + 10.0:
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
                poll_sleep = min(0.25, poll_sleep * 1.25)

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
    job_timeout: int,
) -> dict:
    clients = [HeavyBenchClient(i, host, port, in_flight, job_timeout) for i in range(num_clients)]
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
            for cat, _ in HEAVY_WORKLOADS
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
                f"Done: {metrics['completed']:5d} ({rate:6.2f} jobs/s) | "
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

    metrics["wall_s"] = wall_s
    metrics["goodput"] = metrics["completed"] / max(wall_s, 0.001)
    metrics["success_rate"] = (metrics["succeeded"] / max(metrics["completed"], 1)) * 100.0
    metrics["gen_cpu_pct"] = ((user_cpu + sys_cpu) / max(wall_s, 0.001)) * 100.0
    metrics["gen_user_cpu"] = user_cpu
    metrics["gen_sys_cpu"] = sys_cpu
    return metrics


def print_mode_report(m: dict, clients: int, in_flight: int):
    mode = m["mode"].upper()
    print("=" * 88)
    print(f"  HEAVY COMPUTE REPORT: {mode} SANDBOX (10^8 - 10^9 OPS/JOB)")
    print("=" * 88)
    print(f"  Duration:          {m['wall_s']:.2f} s  |  Concurrency: {clients} clients x {in_flight} in-flight = {clients * in_flight} slots")
    print(f"  Total Submitted:   {m['submitted']}")
    print(f"  Total Completed:   {m['completed']}  ({m['goodput']:.2f} jobs/s goodput)")
    print(f"  Succeeded / Fail:  {m['succeeded']} ok / {m['failed']} failed / {m['timeouts']} timed out ({m['success_rate']:.2f}% success)")
    print(f"  Rejections / Errs: {m['rejected']} admission rejections / {m['errors']} client/transport errors")
    print("-" * 88)
    print(f"  {'Latency Section':<26} {'Avg':>9} {'p50':>9} {'p90':>9} {'p95':>9} {'p99':>9} {'Max':>9}")
    print("  " + "-" * 84)
    print(fmt_latency_row("Queue Latency (Wait)", m["queue_ms"]))
    print(fmt_latency_row("Execution Latency (Run)", m["exec_ms"]))
    print(fmt_latency_row("Server Total (Q + Exec)", m["server_ms"]))
    print(fmt_latency_row("Client Turnaround (E2E)", m["client_ms"]))
    print("-" * 88)
    print(f"  {'Heavy Workload':<26} {'Count':>7} {'Err':>5} {'Avg Exec':>10} {'p50 Exec':>10} {'p95 Exec':>10} {'Avg E2E':>10}")
    print("  " + "-" * 84)
    for cat, _ in HEAVY_WORKLOADS:
        c = m["by_category"][cat]
        ex = sorted(c["exec_ms"])
        e2e = sorted(c["e2e_ms"])
        print(
            f"  {cat:<26} {c['count']:>7} {c['errors']:>5} "
            f"{avg(ex):>8.1f}ms {percentile(ex, 0.50):>8.1f}ms "
            f"{percentile(ex, 0.95):>8.1f}ms {avg(e2e):>8.1f}ms"
        )
    print("-" * 88)
    print(
        f"  Generator Overhead: {m['gen_cpu_pct']:.2f}% of 1 core "
        f"(user={m['gen_user_cpu']:.2f}s, sys={m['gen_sys_cpu']:.2f}s)"
    )
    print("=" * 88)


def print_comparison_table(results: List[dict]):
    print("\n" + "#" * 92)
    print("  FINAL HEAD-TO-HEAD HEAVY COMPUTE COMPARISON (10^8 - 10^9 OPS/JOB)")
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
    out_path = out_dir / f"benchmark_results_heavy_{ts}.json"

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
                for cat, _ in HEAVY_WORKLOADS
            },
        })

    payload = {
        "timestamp": ts,
        "suite": "heavy_compute_1e8_1e9",
        "config": {
            "clients": args.clients,
            "in_flight": args.in_flight,
            "duration_secs": args.duration,
            "job_timeout_secs": args.job_timeout,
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
        description="Heavy Compute (10^8 - 10^9 Ops/Job) Cross-Engine Benchmark Suite"
    )
    parser.add_argument("--clients", type=int, default=16, help="Concurrent tenant connections (default: 16)")
    parser.add_argument("--in-flight", type=int, default=2, help="In-flight jobs per client (default: 2)")
    parser.add_argument("--duration", type=int, default=120, help="Benchmark duration in seconds PER engine (default: 120)")
    parser.add_argument("--job-timeout", type=int, default=30, help="Per-job timeout in seconds (default: 30)")
    parser.add_argument("--modes", default="docker,nsjail,zygote", help="Comma-separated modes (default: docker,nsjail,zygote)")
    parser.add_argument("--host", default="127.0.0.1", help="Broker bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=7065, help="Base bind port (default: 7065)")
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

    print("=" * 88)
    print("  SANDBOXED JOB EXECUTION BROKER — HEAVY COMPUTE BENCHMARK (10^8 - 10^9 OPS/JOB)")
    print("=" * 88)
    print(f"  Modes to test:     {', '.join(m.upper() for m in modes)}")
    print(f"  Duration/Engine:   {args.duration} seconds (per-job timeout: {args.job_timeout}s)")
    print(f"  Concurrency:       {args.clients} clients x {args.in_flight} in-flight = {args.clients * args.in_flight} slots")
    print(f"  Workloads (5):     {', '.join(cat for cat, _ in HEAVY_WORKLOADS)}")
    print(f"  Broker Target:     {args.host}:{args.port} (--{args.server_mode}, workers={args.workers or 'auto'})")
    print("=" * 88)

    all_results: List[dict] = []
    for idx, mode in enumerate(modes):
        port = args.port + idx
        print(f"\n[*] Launching broker in --{mode} mode on {args.host}:{port}...")
        proc = start_broker(mode, args.host, port, args.workers, args.server_mode)
        try:
            print(f"[*] Running {args.duration}s heavy compute workload against --{mode}...")
            metrics = asyncio.run(
                run_mode_benchmark(mode, args.host, port, args.clients, args.in_flight, args.duration, args.job_timeout)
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
        print(f"[✓] Saved heavy compute report to: {saved}")


if __name__ == "__main__":
    main()
