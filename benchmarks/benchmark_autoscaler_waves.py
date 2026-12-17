#!/usr/bin/env python3
"""
Sandboxed Job Execution Broker (v2) — Wave Load, Orphan Handoff & L1/L2 Cache-Miss Benchmark
============================================================================================
Drives realistic multi-wave traffic against the HAProxy + Redis + Zygote cluster managed by
the parallel CAS-guarded Rust autoscaler (`target/release/autoscaler`), mixing:
  - Genuine persistent clients (CPU/algorithmic workloads + polite polling)
  - High-frequency pollers (aggressive polling stressing async loop & L1->L2 demotion)
  - Reconnect-preserving clients (keep the SAME secret_key across broker scale-down stops)

Measures and reports:
  1. Per-wave throughput, success rate, active node count, and scaling timeline
  2. Orphaned job execution (jobs submitted to draining brokers & adopted by healthy peers)
  3. L1 Cache Hit vs. L1 Cache Miss (L2 Redis fallback + write-through) latency penalty
  4. Genuine vs. High-Frequency poll latency & rate-limit behavior
"""

import argparse
import concurrent.futures
import json
import os
import random
import signal
import socket
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
COMPOSE_FILE = os.path.join(ROOT, "cluster", "docker-compose.cluster.yml")
AUTOSCALER_BIN = os.path.join(ROOT, "target", "release", "autoscaler")

# Mixed realistic Python workloads (fast enough for high throughput, heavy enough to create real queue pressure)
WORKLOADS = {
    "cpu_burner": (
        "s = 0\n"
        "for i in range(400_000):\n"
        "    s += (i * 31) ^ (i >> 3)\n"
        "print(s)"
    ),
    "meaningful_work": (
        "import hashlib\n"
        "h = b'seed'\n"
        "for _ in range(18_000):\n"
        "    h = hashlib.sha256(h).digest()\n"
        "print(h.hex()[:12])"
    ),
    "matmul_numpy": (
        "import numpy as np\n"
        "rng = np.random.default_rng(42)\n"
        "a = rng.random((180, 180))\n"
        "b = rng.random((180, 180))\n"
        "print(round(float((a @ b).sum()), 2))"
    ),
    "io_sleep_work": (
        "import time, math\n"
        "time.sleep(0.35)\n"
        "print(int(sum(math.sqrt(i) for i in range(1, 5000))))"
    ),
    "dijkstra_algo": (
        "import heapq\n"
        "n = 250\n"
        "g = [[] for _ in range(n)]\n"
        "for u in range(n):\n"
        "    for k in range(1, 7):\n"
        "        v = (u * 7 + k * 13) % n\n"
        "        g[u].append((v, (u + v + k) % 29 + 1))\n"
        "dist = [10**9] * n\n"
        "dist[0] = 0\n"
        "pq = [(0, 0)]\n"
        "while pq:\n"
        "    d, u = heapq.heappop(pq)\n"
        "    if d > dist[u]: continue\n"
        "    for v, w in g[u]:\n"
        "        if d + w < dist[v]:\n"
        "            dist[v] = d + w\n"
        "            heapq.heappush(pq, (dist[v], v))\n"
        "print(dist[-1])"
    ),
}
WORKLOAD_NAMES = list(WORKLOADS.keys())


def percentile(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return s[idx]


def http_get_json(port, path, timeout=0.6):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


def query_redis_orphan_len():
    """Check if any jobs remain stranded in Redis orphan_jobs list."""
    try:
        out = subprocess.run(
            ["docker", "exec", "distjob-redis", "redis-cli", "-n", "2", "LLEN", "orphan_jobs"],
            capture_output=True,
            text=True,
            timeout=3,
        )
        if out.returncode == 0:
            return int(out.stdout.strip())
    except Exception:
        pass
    return None


class MetricsCollector:
    """Thread-safe collector for wave metrics, orphan handoff tracking, and L1/L2 cache latency."""

    def __init__(self):
        self.lock = threading.Lock()
        self.jobs_submitted = 0
        self.jobs_done = 0
        self.jobs_failed = 0
        self.jobs_timed_out = 0
        self.transport_reconnects = 0
        self.submit_errors = 0

        # Orphaned job tracking:
        # 1) Jobs submitted while at least one broker was actively draining
        self.submitted_during_drain = 0
        self.completed_during_drain = 0
        # 2) Jobs whose owning connection was disconnected by a draining broker's `docker stop`,
        #    yet completed seamlessly on a healthy peer when polled after reconnect!
        self.survived_broker_stop_orphan_jobs = 0
        self.lost_on_broker_stop_jobs = 0

        # Latency buckets (milliseconds)
        self.e2e_latencies_ms = []
        self.submit_latencies_ms = []

        # Cache latency tracking:
        # - l1_hit_poll_ms: normal POLL on warm connection (secret_key already in broker's L1 RAM)
        # - l1_miss_reconnect_ms: FIRST request (POLL or SUBMIT) right after reconnecting to a new broker
        #   with the SAME secret_key (misses new broker's L1 -> hits shared L2 Redis -> write-through to L1)
        # - post_miss_l1_hit_ms: SECOND request immediately after a reconnect miss (proves L1 write-through)
        # - high_freq_poll_ms: aggressive poller RTT (captures L1 hits + L2 rate-limit demotion)
        self.l1_hit_poll_ms = []
        self.l1_miss_reconnect_ms = []
        self.post_miss_l1_hit_ms = []
        self.high_freq_poll_ms = []
        self.high_freq_polls_total = 0
        self.genuine_polls_total = 0
        self.poll_errors = 0

        # Per-wave snapshots
        self.wave_reports = []
        self.scaling_events = []

    def record_scaling_event(self, elapsed_s, line):
        with self.lock:
            self.scaling_events.append({"t": round(elapsed_s, 2), "event": line})


class PersistentBrokerClient:
    """
    Persistent TCP client that registers ONCE, keeps its secret_key across broker
    drains/restarts, and measures L1 cache-miss latency on the first RPC after reconnect.
    """

    def __init__(self, host, port, metrics: MetricsCollector, is_high_freq=False):
        self.host = host
        self.port = port
        self.metrics = metrics
        self.is_high_freq = is_high_freq
        self.sock = None
        self.rfile = None
        self.secret_key = None
        self.needs_l1_miss_measurement = False
        self.needs_post_miss_hit_measurement = False
        self.connect()

    def connect(self):
        self.close()
        self.sock = socket.create_connection((self.host, self.port), timeout=12.0)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.rfile = self.sock.makefile("r", encoding="utf-8")

    def close(self):
        try:
            if self.rfile:
                self.rfile.close()
        except Exception:
            pass
        try:
            if self.sock:
                self.sock.close()
        except Exception:
            pass
        self.sock = None
        self.rfile = None

    def _rpc(self, payload):
        t0 = time.perf_counter()
        raw = (json.dumps(payload) + "\n").encode()
        self.sock.sendall(raw)
        line = self.rfile.readline()
        rtt_ms = (time.perf_counter() - t0) * 1000.0
        if not line:
            raise EOFError("Broker closed socket (likely scaled down / stopped)")
        return json.loads(line.strip()), rtt_ms

    def reconnect_keeping_key(self):
        """Reconnect to HAProxy keeping the SAME secret_key (triggers L1 miss -> L2 Redis lookup)."""
        for attempt in range(6):
            try:
                self.connect()
                with self.metrics.lock:
                    self.metrics.transport_reconnects += 1
                if self.secret_key is not None:
                    self.needs_l1_miss_measurement = True
                    self.needs_post_miss_hit_measurement = False
                return True
            except Exception:
                time.sleep(0.15 * (attempt + 1))
        return False

    def register(self):
        resp, _ = self._rpc({"action": "REGISTER"})
        if resp.get("status") != "ok":
            raise RuntimeError(f"REGISTER failed: {resp}")
        self.secret_key = resp["secret_key"]
        return self.secret_key

    def _record_cache_rtt(self, rtt_ms, is_poll=False):
        with self.metrics.lock:
            if self.needs_l1_miss_measurement:
                self.metrics.l1_miss_reconnect_ms.append(rtt_ms)
                self.needs_l1_miss_measurement = False
                self.needs_post_miss_hit_measurement = True
            elif self.needs_post_miss_hit_measurement:
                self.metrics.post_miss_l1_hit_ms.append(rtt_ms)
                self.needs_post_miss_hit_measurement = False
            elif is_poll:
                if self.is_high_freq:
                    self.metrics.high_freq_poll_ms.append(rtt_ms)
                else:
                    self.metrics.l1_hit_poll_ms.append(rtt_ms)

    def submit(self, code, timeout_secs=20):
        payload = {
            "action": "SUBMIT",
            "secret_key": self.secret_key,
            "language": "python",
            "code": code,
            "timeout_secs": timeout_secs,
        }
        reconnected = False
        for _ in range(3):
            try:
                resp, rtt_ms = self._rpc(payload)
                self._record_cache_rtt(rtt_ms, is_poll=False)
                if resp.get("status") == "ok":
                    with self.metrics.lock:
                        self.metrics.submit_latencies_ms.append(rtt_ms)
                    return resp["job_id"], reconnected
                # If rate-limited or queue full, brief backoff and retry
                time.sleep(0.08)
            except (EOFError, ConnectionResetError, BrokenPipeError, OSError):
                reconnected = True
                if not self.reconnect_keeping_key():
                    break
        with self.metrics.lock:
            self.metrics.submit_errors += 1
        return None, reconnected

    def poll_until_done(self, job_id, poll_interval_s=0.10, timeout_s=35.0):
        """Poll until terminal state; transparently reconnects if owning broker stopped mid-job."""
        deadline = time.time() + timeout_s
        survived_disconnect = False
        while time.time() < deadline:
            try:
                resp, rtt_ms = self._rpc({
                    "action": "POLL",
                    "secret_key": self.secret_key,
                    "job_id": job_id,
                })
                self._record_cache_rtt(rtt_ms, is_poll=True)
                with self.metrics.lock:
                    if self.is_high_freq:
                        self.metrics.high_freq_polls_total += 1
                    else:
                        self.metrics.genuine_polls_total += 1

                status = resp.get("status")
                if status in ("Done", "Failed", "TimedOut"):
                    return status, survived_disconnect
                if status == "error":
                    # Could be transient or expired
                    with self.metrics.lock:
                        self.metrics.poll_errors += 1
                    if "not found" in resp.get("error", "").lower():
                        return "Lost", survived_disconnect
            except (EOFError, ConnectionResetError, BrokenPipeError, OSError):
                survived_disconnect = True
                if not self.reconnect_keeping_key():
                    return "Lost", survived_disconnect
                continue

            time.sleep(poll_interval_s)
        return "TimeoutWait", survived_disconnect


def poll_cluster_health():
    """Scrape all 5 broker metrics ports to inspect active nodes and whether any is draining."""
    active_nodes = 0
    draining_nodes = []
    total_q = 0
    total_run = 0
    for idx in range(5):
        port = 9091 + idx
        try:
            m = http_get_json(port, "/metrics", timeout=0.35)
            active_nodes += 1
            total_q += m.get("queued_jobs", 0)
            total_run += m.get("in_flight_jobs", 0)
            if m.get("draining"):
                draining_nodes.append(f"broker-{idx + 1}")
        except Exception:
            pass
    return active_nodes, draining_nodes, total_q, total_run


def run_wave(
    wave_idx,
    name,
    duration_s,
    genuine_clients,
    high_freq_clients,
    cluster_port,
    metrics: MetricsCollector,
    client_pool,
    cluster_draining_flag,
    stagger_new_clients=False,
    prefer_newest_clients=False,
):
    """Run one load wave with a mix of genuine clients + high-frequency pollers."""
    print(
        f"\n--- WAVE {wave_idx}: {name} "
        f"(duration={duration_s}s | genuine={genuine_clients} | high_freq_pollers={high_freq_clients}) ---"
    )
    wave_start = time.time()
    wave_end = wave_start + duration_s

    # Snapshot counters before wave
    with metrics.lock:
        start_done = metrics.jobs_done
        start_fail = metrics.jobs_failed + metrics.jobs_timed_out
        start_reconnects = metrics.transport_reconnects
        start_orphans_survived = metrics.survived_broker_stop_orphan_jobs

    total_needed = genuine_clients + high_freq_clients

    # Pick existing clients (prefer_newest_clients picks sockets that landed on broker-2..5
    # during the spike wave so scale-down genuinely hits live persistent sockets!).
    if prefer_newest_clients and len(client_pool) >= total_needed and total_needed > 0:
        active_clients = client_pool[-total_needed:]
    else:
        active_clients = list(client_pool[:total_needed])

    new_clients_needed = max(0, total_needed - len(active_clients))
    # Split new arrivals into immediate batch (triggers scale-up) + staggered batch
    # (arrives 2.5s later once broker-2..5 are READY so HAProxy distributes them across all nodes).
    immediate_new = new_clients_needed if not stagger_new_clients else (new_clients_needed // 2)
    delayed_new = new_clients_needed - immediate_new

    for _ in range(immediate_new):
        c = PersistentBrokerClient("127.0.0.1", cluster_port, metrics, is_high_freq=False)
        c.register()
        client_pool.append(c)
        active_clients.append(c)

    delayed_clients_slots = [None] * delayed_new
    pool_lock = threading.Lock()

    def worker_fn(slot_idx: int, existing_client, delay_s: float, is_hf: bool):
        if delay_s > 0:
            time.sleep(delay_s)
            if time.time() >= wave_end:
                return
        if existing_client is None:
            try:
                client = PersistentBrokerClient("127.0.0.1", cluster_port, metrics, is_high_freq=is_hf)
                client.register()
                with pool_lock:
                    client_pool.append(client)
            except Exception:
                return
        else:
            client = existing_client
            client.is_high_freq = is_hf

        rng = random.Random(wave_idx * 1000 + slot_idx)
        poll_interval = 0.008 if client.is_high_freq else 0.11

        while time.time() < wave_end:
            wname = rng.choice(WORKLOAD_NAMES)
            code = WORKLOADS[wname]
            t_submit = time.perf_counter()
            was_draining = cluster_draining_flag[0]

            job_id, _ = client.submit(code, timeout_secs=25)
            if not job_id:
                continue

            with metrics.lock:
                metrics.jobs_submitted += 1
                if was_draining:
                    metrics.submitted_during_drain += 1

            status, survived_disconnect = client.poll_until_done(
                job_id, poll_interval_s=poll_interval, timeout_s=35.0
            )
            e2e_ms = (time.perf_counter() - t_submit) * 1000.0

            with metrics.lock:
                if status == "Done":
                    metrics.jobs_done += 1
                    metrics.e2e_latencies_ms.append(e2e_ms)
                    if was_draining:
                        metrics.completed_during_drain += 1
                    if survived_disconnect:
                        metrics.survived_broker_stop_orphan_jobs += 1
                elif status == "TimedOut":
                    metrics.jobs_timed_out += 1
                else:
                    metrics.jobs_failed += 1
                    if survived_disconnect:
                        metrics.lost_on_broker_stop_jobs += 1

            # Genuine clients pause slightly between jobs during low waves
            if not client.is_high_freq and genuine_clients <= 4:
                time.sleep(0.15)

    if total_needed > 0:
        with concurrent.futures.ThreadPoolExecutor(max_workers=total_needed) as ex:
            futs = []
            for i, c in enumerate(active_clients):
                futs.append(ex.submit(worker_fn, i, c, 0.0, i >= genuine_clients))
            for j in range(delayed_new):
                slot_idx = len(active_clients) + j
                futs.append(ex.submit(worker_fn, slot_idx, None, 2.8, slot_idx >= genuine_clients))
            for f in futs:
                f.result()
    else:
        # Pure idle cooldown wave — let autoscaler drain!
        time.sleep(duration_s)

    elapsed = time.time() - wave_start
    nodes, draining, q, run = poll_cluster_health()
    with metrics.lock:
        w_done = metrics.jobs_done - start_done
        w_fail = (metrics.jobs_failed + metrics.jobs_timed_out) - start_fail
        w_reconn = metrics.transport_reconnects - start_reconnects
        w_orphans = metrics.survived_broker_stop_orphan_jobs - start_orphans_survived
        summary = {
            "wave": wave_idx,
            "name": name,
            "duration_s": round(elapsed, 2),
            "genuine_clients": genuine_clients,
            "high_freq_clients": high_freq_clients,
            "jobs_done": w_done,
            "jobs_failed": w_fail,
            "throughput_rps": round(w_done / max(elapsed, 0.01), 2),
            "end_active_nodes": nodes,
            "end_draining_nodes": draining,
            "reconnects": w_reconn,
            "survived_broker_stop_orphans": w_orphans,
        }
        metrics.wave_reports.append(summary)

    print(
        f"  [Wave {wave_idx} Done] {w_done} ok / {w_fail} fail ({summary['throughput_rps']:.1f} jobs/s) | "
        f"Active Nodes: {nodes}/5 | Reconnects: {w_reconn} | Survived Broker Stop: {w_orphans}"
    )


def main():
    parser = argparse.ArgumentParser(
        description="Multi-Wave Autoscaler, Orphan Handoff & L1/L2 Cache-Miss Benchmark"
    )
    parser.add_argument("--cluster-port", type=int, default=7100, help="HAProxy frontend port (default: 7100)")
    parser.add_argument("--peak-clients", type=int, default=24, help="Peak genuine clients in spike waves (default: 24)")
    parser.add_argument("--hf-pollers", type=int, default=6, help="High-frequency poller clients in spike waves (default: 6)")
    parser.add_argument("--wave-scale", type=float, default=1.0, help="Multiplier for wave durations (default: 1.0)")
    parser.add_argument("--no-manage-autoscaler", action="store_true", help="Attach to already-running cluster & autoscaler")
    args = parser.parse_args()

    metrics = MetricsCollector()
    autoscaler_proc = None
    bench_t0 = time.time()
    stop_monitor = threading.Event()
    cluster_draining_flag = [False]
    node_count_samples = []

    print("=" * 88)
    print("  SANDBOXED JOB EXECUTION BROKER (v2) — WAVE AUTOSCALER & CACHE-MISS BENCHMARK")
    print("=" * 88)
    print(f"  Cluster Target:    127.0.0.1:{args.cluster_port} (HAProxy -> Redis -> 1..5 Zygote Brokers)")
    print(f"  Peak Concurrency:  {args.peak_clients} genuine clients + {args.hf_pollers} high-freq pollers")
    print(f"  Managed Scaler:    {not args.no_manage_autoscaler} ({os.path.basename(AUTOSCALER_BIN)})")
    print("=" * 88)

    try:
        if not args.no_manage_autoscaler:
            if not os.path.exists(AUTOSCALER_BIN):
                print(f"[!] Autoscaler binary not found at {AUTOSCALER_BIN}. Run: cargo build --release --bin autoscaler")
                sys.exit(1)

            # Start cleanly
            subprocess.run(["docker", "compose", "-f", COMPOSE_FILE, "down"], capture_output=True)
            autoscaler_proc = subprocess.Popen(
                [
                    AUTOSCALER_BIN,
                    "--boot",
                    "--cluster-port", str(args.cluster_port),
                    "--min-nodes", "1",
                    "--max-nodes", "5",
                    "--per-node-capacity", "4",
                    "--interval", "2.0",
                    "--cooldown", "6.0",
                    "--drain-timeout", "35",
                    "--scale-down-streak", "2",
                ],
                cwd=ROOT,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )

            ready = threading.Event()

            def read_autoscaler():
                for line in autoscaler_proc.stdout:
                    line = line.rstrip("\n")
                    elapsed = time.time() - bench_t0
                    if any(tag in line for tag in ("[BOOT]", "[READY]", "[DRAIN]", "[RESCUE]", "[STOPPED]", "SCALE UP", "SCALE DOWN")):
                        metrics.record_scaling_event(elapsed, line)
                        print(f"  [scaler +{elapsed:5.1f}s] {line}")
                    if "Cluster ready with" in line:
                        ready.set()

            threading.Thread(target=read_autoscaler, daemon=True).start()
            print("[*] Booting minimal cluster via Rust autoscaler...")
            if not ready.wait(timeout=45.0):
                raise RuntimeError("Rust autoscaler failed to boot cluster within 45s")

        # Background monitor tracking active/draining brokers every 0.5s
        def cluster_monitor():
            while not stop_monitor.is_set():
                nodes, draining, q, run = poll_cluster_health()
                cluster_draining_flag[0] = len(draining) > 0
                node_count_samples.append((round(time.time() - bench_t0, 1), nodes, len(draining), q, run))
                time.sleep(0.5)

        threading.Thread(target=cluster_monitor, daemon=True).start()

        # Define realistic wave profile:
        #   Wave 1: Light warm-up (1 node steady)
        #   Wave 2: Heavy spike (triggers parallel jump 1 -> 4/5) + high-freq pollers
        #   Wave 3: Trough / scale-down drain (triggers parallel drain + persistent-socket orphan handoff!)
        #   Wave 4: Second burst (triggers mid-drain rescue or fast re-scale + L1 cache misses on reconnect!)
        #   Wave 5: Idle cooldown (drains cleanly back to 1 node)
        s = args.wave_scale
        waves = [
            ("Warm-up (Low Load)", int(8 * s), 3, 1, False, False),
            ("Wave 1 Spike (Parallel Jump Scale-Up)", int(16 * s), args.peak_clients, args.hf_pollers, True, False),
            ("Trough / Drain (Persistent Sockets + Orphan Handoff)", int(14 * s), 3, 1, False, True),
            ("Wave 2 Spike (Mid-Drain Rescue / Reconnect L1 Misses)", int(14 * s), args.peak_clients, args.hf_pollers, True, False),
            ("Idle Cooldown (Scale-Down to Min Nodes)", int(14 * s), 0, 0, False, False),
        ]

        client_pool = []
        for i, (wname, dur, g_cnt, hf_cnt, stagger, prefer_newest) in enumerate(waves, start=1):
            run_wave(
                i, wname, max(2, dur), g_cnt, hf_cnt,
                args.cluster_port, metrics, client_pool, cluster_draining_flag,
                stagger_new_clients=stagger,
                prefer_newest_clients=prefer_newest,
            )

        for c in client_pool:
            c.close()

        stop_monitor.set()
        stranded_orphans = query_redis_orphan_len()

        # ------------------------------------------------------------------
        # FINAL REPORT
        # ------------------------------------------------------------------
        l1_hit_avg = statistics.mean(metrics.l1_hit_poll_ms) if metrics.l1_hit_poll_ms else 0.0
        l1_hit_p50 = percentile(metrics.l1_hit_poll_ms, 50)
        l1_hit_p95 = percentile(metrics.l1_hit_poll_ms, 95)

        l1_miss_avg = statistics.mean(metrics.l1_miss_reconnect_ms) if metrics.l1_miss_reconnect_ms else 0.0
        l1_miss_p50 = percentile(metrics.l1_miss_reconnect_ms, 50)
        l1_miss_p95 = percentile(metrics.l1_miss_reconnect_ms, 95)

        post_miss_avg = statistics.mean(metrics.post_miss_l1_hit_ms) if metrics.post_miss_l1_hit_ms else 0.0
        post_miss_p50 = percentile(metrics.post_miss_l1_hit_ms, 50)

        hf_avg = statistics.mean(metrics.high_freq_poll_ms) if metrics.high_freq_poll_ms else 0.0
        hf_p50 = percentile(metrics.high_freq_poll_ms, 50)
        hf_p95 = percentile(metrics.high_freq_poll_ms, 95)

        miss_penalty_avg = max(0.0, l1_miss_avg - l1_hit_avg) if metrics.l1_miss_reconnect_ms else 0.0
        miss_penalty_p50 = max(0.0, l1_miss_p50 - l1_hit_p50) if metrics.l1_miss_reconnect_ms else 0.0

        total_jobs = metrics.jobs_done + metrics.jobs_failed + metrics.jobs_timed_out
        success_pct = (metrics.jobs_done / max(total_jobs, 1)) * 100.0

        print("\n" + "=" * 88)
        print("  WAVE AUTOSCALER BENCHMARK — FINAL REPORT")
        print("=" * 88)
        print(f"  Total Jobs:            {metrics.jobs_done} ok / {metrics.jobs_failed} failed / {metrics.jobs_timed_out} timed out ({success_pct:.2f}% success)")
        print(f"  Poll Operations:       {metrics.genuine_polls_total} genuine polls | {metrics.high_freq_polls_total} high-freq polls | {metrics.poll_errors} poll errs")
        print(f"  E2E Job Latency:       avg={statistics.mean(metrics.e2e_latencies_ms):.1f}ms | p50={percentile(metrics.e2e_latencies_ms, 50):.1f}ms | p95={percentile(metrics.e2e_latencies_ms, 95):.1f}ms | p99={percentile(metrics.e2e_latencies_ms, 99):.1f}ms")
        print("-" * 88)
        print("  ORPHANED JOB & DRAIN RESILIENCE")
        print("-" * 88)
        print(f"  Transport Reconnects:           {metrics.transport_reconnects} (auto-reconnected with same secret_key)")
        print(f"  Jobs Submitted During Drain:    {metrics.submitted_during_drain} (completed: {metrics.completed_during_drain})")
        print(f"  Survived Broker Stop (Orphan):  {metrics.survived_broker_stop_orphan_jobs} completed / {metrics.lost_on_broker_stop_jobs} lost")
        print(f"  Stranded in Redis orphan_jobs:  {stranded_orphans if stranded_orphans is not None else 'N/A'} (0 = all adopted & executed)")
        print("-" * 88)
        print("  L1 / L2 AUTH CACHE LATENCY BREAKDOWN (RPC Round-Trip Time)")
        print("-" * 88)
        print(f"  {'Metric':<38} {'Count':>7} {'Avg':>9} {'p50':>9} {'p95':>9}")
        print(f"  {'-'*76}")
        print(f"  {'Genuine POLL (Warm L1 Hit)':<38} {len(metrics.l1_hit_poll_ms):>7} {l1_hit_avg:>8.2f}ms {l1_hit_p50:>8.2f}ms {l1_hit_p95:>8.2f}ms")
        print(f"  {'1st RPC After Reconnect (L1 Miss->L2)':<38} {len(metrics.l1_miss_reconnect_ms):>7} {l1_miss_avg:>8.2f}ms {l1_miss_p50:>8.2f}ms {l1_miss_p95:>8.2f}ms")
        print(f"  {'2nd RPC After Reconnect (L1 Warmed)':<38} {len(metrics.post_miss_l1_hit_ms):>7} {post_miss_avg:>8.2f}ms {post_miss_p50:>8.2f}ms {percentile(metrics.post_miss_l1_hit_ms, 95):>8.2f}ms")
        print(f"  {'High-Freq Poller (L1 + L2 Demotion)':<38} {len(metrics.high_freq_poll_ms):>7} {hf_avg:>8.2f}ms {hf_p50:>8.2f}ms {hf_p95:>8.2f}ms")
        print(f"  {'-'*76}")
        print(f"  Measured L1 Cache-Miss Penalty:        avg=+{miss_penalty_avg:.2f}ms | p50=+{miss_penalty_p50:.2f}ms")
        print("-" * 88)
        print("  PER-WAVE SUMMARY")
        print("-" * 88)
        print(f"  {'Wave':<48} {'Done':>6} {'Fail':>5} {'Jobs/s':>8} {'Nodes':>6} {'Reconn':>7}")
        print(f"  {'-'*84}")
        for w in metrics.wave_reports:
            label = f"W{w['wave']}: {w['name']}"[:47]
            print(f"  {label:<48} {w['jobs_done']:>6} {w['jobs_failed']:>5} {w['throughput_rps']:>7.1f} {w['end_active_nodes']:>6} {w['reconnects']:>7}")
        print("=" * 88)

        # Save JSON report
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        out_path = os.path.join(ROOT, "benchmarks", f"benchmark_results_waves_{ts}.json")
        report_data = {
            "timestamp": ts,
            "config": vars(args),
            "totals": {
                "jobs_done": metrics.jobs_done,
                "jobs_failed": metrics.jobs_failed,
                "jobs_timed_out": metrics.jobs_timed_out,
                "success_pct": round(success_pct, 2),
                "genuine_polls": metrics.genuine_polls_total,
                "high_freq_polls": metrics.high_freq_polls_total,
                "transport_reconnects": metrics.transport_reconnects,
                "submitted_during_drain": metrics.submitted_during_drain,
                "completed_during_drain": metrics.completed_during_drain,
                "survived_broker_stop_orphan_jobs": metrics.survived_broker_stop_orphan_jobs,
                "lost_on_broker_stop_jobs": metrics.lost_on_broker_stop_jobs,
                "stranded_orphans_in_redis": stranded_orphans,
            },
            "cache_latency_ms": {
                "l1_hit_avg": round(l1_hit_avg, 3),
                "l1_hit_p50": round(l1_hit_p50, 3),
                "l1_hit_p95": round(l1_hit_p95, 3),
                "l1_miss_avg": round(l1_miss_avg, 3),
                "l1_miss_p50": round(l1_miss_p50, 3),
                "l1_miss_p95": round(l1_miss_p95, 3),
                "post_miss_l1_hit_avg": round(post_miss_avg, 3),
                "post_miss_l1_hit_p50": round(post_miss_p50, 3),
                "high_freq_poll_avg": round(hf_avg, 3),
                "high_freq_poll_p50": round(hf_p50, 3),
                "high_freq_poll_p95": round(hf_p95, 3),
                "measured_l1_miss_penalty_avg": round(miss_penalty_avg, 3),
                "measured_l1_miss_penalty_p50": round(miss_penalty_p50, 3),
            },
            "waves": metrics.wave_reports,
            "scaling_events": metrics.scaling_events,
        }
        with open(out_path, "w") as f:
            json.dump(report_data, f, indent=2)
        print(f"[✓] Saved wave benchmark report to: {out_path}")

    finally:
        stop_monitor.set()
        if autoscaler_proc is not None:
            autoscaler_proc.send_signal(signal.SIGINT)
            try:
                autoscaler_proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                autoscaler_proc.kill()
            subprocess.run(["docker", "compose", "-f", COMPOSE_FILE, "down"], capture_output=True)


if __name__ == "__main__":
    main()
