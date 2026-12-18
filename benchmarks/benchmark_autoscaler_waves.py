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
import collections
import concurrent.futures
import http.client
import json
import os
import random
import re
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

        # Ground-truth cache latency tracking via broker `X-Cache-Status: L1-HIT | L2-MISS` header
        self.l1_hit_poll_ms = []
        self.l2_miss_rpc_ms = []
        self.l1_hit_submit_ms = []
        self.high_freq_poll_ms = []
        self.high_freq_polls_total = 0
        self.genuine_polls_total = 0
        self.poll_errors = 0

        # Per-wave snapshots & time-series buckets (1-second resolution from traffic start)
        self.t0 = time.time()
        self.wave_reports = []
        self.wave_spans = []
        self.scaling_events = []
        self.scale_markers = []  # list of (t_s, kind, short_label)
        self.ts_jobs_done = collections.defaultdict(int)
        self.ts_e2e_lat_ms = collections.defaultdict(list)
        self.ts_submit_lat_ms = collections.defaultdict(list)
        self.ts_poll_lat_ms = collections.defaultdict(list)

    def reset_t0(self):
        with self.lock:
            self.t0 = time.time()

    def elapsed(self):
        return max(0.0, time.time() - self.t0)

    def record_scaling_event(self, elapsed_s, line):
        with self.lock:
            self.scaling_events.append({"t": round(elapsed_s, 2), "event": line})
            m_up = re.search(r"SCALE UP (\+\d+) \((\d+ -> \d+)", line)
            m_dn = re.search(r"SCALE DOWN (-\d+) \((\d+ -> \d+)", line)
            m_rs = re.search(r"SPIKE RESCUE (\+\d+)", line)
            if m_up:
                self.scale_markers.append((elapsed_s, "up", f"UP {m_up.group(2)}"))
            elif m_dn:
                self.scale_markers.append((elapsed_s, "down", f"DOWN {m_dn.group(2)}"))
            elif m_rs:
                self.scale_markers.append((elapsed_s, "rescue", f"RESCUE {m_rs.group(1)}"))


class PersistentBrokerClient:
    """
    Persistent HTTP/1.1 keep-alive client speaking L7 REST to HAProxy (`mode http`).
    Registers ONCE and keeps the SAME secret_key across all requests; HAProxy balances
    every individual POST/GET across all healthy brokers with zero TCP connection pinning!
    """

    def __init__(self, host, port, metrics: MetricsCollector, is_high_freq=False):
        self.host = host
        self.port = port
        self.metrics = metrics
        self.is_high_freq = is_high_freq
        self.conn = None
        self.secret_key = None
        self.needs_l1_miss_measurement = False
        self.needs_post_miss_hit_measurement = False
        self.connect()

    def connect(self):
        self.close()
        self.conn = http.client.HTTPConnection(self.host, self.port, timeout=12.0)
        self.conn.connect()
        if self.conn.sock:
            self.conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def close(self):
        try:
            if self.conn:
                self.conn.close()
        except Exception:
            pass
        self.conn = None

    def _http(self, method, path, body_obj=None, include_auth=True):
        headers = {"Connection": "keep-alive"}
        if include_auth and self.secret_key:
            headers["Authorization"] = f"Bearer {self.secret_key}"
        body = None
        if body_obj is not None:
            body = json.dumps(body_obj).encode()
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(body))

        t0 = time.perf_counter()
        self.conn.request(method, path, body=body, headers=headers)
        resp = self.conn.getresponse()
        raw = resp.read()
        rtt_ms = (time.perf_counter() - t0) * 1000.0
        status_code = resp.status
        cache_status = resp.getheader("X-Cache-Status")
        parsed = json.loads(raw.decode()) if raw else {}
        return status_code, parsed, rtt_ms, cache_status

    def reconnect_keeping_key(self):
        """Reconnect HTTP keep-alive socket to HAProxy keeping the SAME secret_key."""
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
                time.sleep(0.12 * (attempt + 1))
        return False

    def register(self):
        for attempt in range(5):
            try:
                code, resp, _, _ = self._http("POST", "/v1/register", body_obj=None, include_auth=False)
                if code == 200 and resp.get("status") == "ok":
                    self.secret_key = resp["secret_key"]
                    return self.secret_key
            except (http.client.HTTPException, EOFError, ConnectionResetError, BrokenPipeError, OSError):
                self.connect()
            time.sleep(0.2 * (attempt + 1))
        raise RuntimeError("POST /v1/register failed after 5 attempts")

    def _record_cache_rtt(self, rtt_ms, cache_status, is_poll=False):
        with self.metrics.lock:
            if cache_status == "L2-MISS":
                self.metrics.l2_miss_rpc_ms.append(rtt_ms)
            elif cache_status == "L1-HIT":
                if is_poll:
                    if self.is_high_freq:
                        self.metrics.high_freq_poll_ms.append(rtt_ms)
                    else:
                        self.metrics.l1_hit_poll_ms.append(rtt_ms)
                else:
                    self.metrics.l1_hit_submit_ms.append(rtt_ms)

    def submit(self, code, timeout_secs=20):
        payload = {
            "language": "python",
            "code": code,
            "timeout_secs": timeout_secs,
        }
        reconnected = False
        for _ in range(3):
            try:
                status_code, resp, rtt_ms, cache_status = self._http("POST", "/v1/jobs", body_obj=payload)
                self._record_cache_rtt(rtt_ms, cache_status, is_poll=False)
                if status_code in (200, 202) and resp.get("status") == "ok":
                    with self.metrics.lock:
                        self.metrics.submit_latencies_ms.append(rtt_ms)
                        self.metrics.ts_submit_lat_ms[int(self.metrics.elapsed())].append(rtt_ms)
                    return resp["job_id"], reconnected
                time.sleep(0.08)
            except (http.client.HTTPException, EOFError, ConnectionResetError, BrokenPipeError, OSError):
                reconnected = True
                if not self.reconnect_keeping_key():
                    break
        with self.metrics.lock:
            self.metrics.submit_errors += 1
        return None, reconnected

    def poll_until_done(self, job_id, poll_interval_s=0.10, timeout_s=35.0, rng=None):
        """Poll GET /v1/jobs/{id} until terminal state; transparently handles keep-alive resets."""
        deadline = time.time() + timeout_s
        survived_disconnect = False
        while time.time() < deadline:
            try:
                status_code, resp, rtt_ms, cache_status = self._http("GET", f"/v1/jobs/{job_id}")
                self._record_cache_rtt(rtt_ms, cache_status, is_poll=True)
                with self.metrics.lock:
                    self.metrics.ts_poll_lat_ms[int(self.metrics.elapsed())].append(rtt_ms)
                    if self.is_high_freq:
                        self.metrics.high_freq_polls_total += 1
                    else:
                        self.metrics.genuine_polls_total += 1

                status = resp.get("status")
                if status_code == 200 and status in ("Done", "Failed", "TimedOut"):
                    return status, survived_disconnect
                if status_code in (403, 404):
                    with self.metrics.lock:
                        self.metrics.poll_errors += 1
                    return "Lost", survived_disconnect
                if status_code >= 400:
                    with self.metrics.lock:
                        self.metrics.poll_errors += 1
            except (http.client.HTTPException, EOFError, ConnectionResetError, BrokenPipeError, OSError):
                survived_disconnect = True
                if not self.reconnect_keeping_key():
                    return "Lost", survived_disconnect
                continue

            jitter = rng.uniform(0.85, 1.15) if rng is not None else 1.0
            time.sleep(poll_interval_s * jitter)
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
    genuine_poll_s=0.11,
    hf_poll_s=0.008,
    workload_choices=None,
    seed=42,
):
    """Run one load wave with a mix of genuine clients + high-frequency pollers."""
    print(
        f"\n--- WAVE {wave_idx}: {name} "
        f"(duration={duration_s}s | genuine={genuine_clients} | high_freq_pollers={high_freq_clients}) ---"
    )
    wave_start = time.time()
    wave_t_start = metrics.elapsed()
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

    pool_lock = threading.Lock()
    active_workloads = workload_choices if workload_choices else WORKLOAD_NAMES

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

        rng = random.Random(seed * 100_000 + wave_idx * 1000 + slot_idx)
        poll_interval = hf_poll_s if client.is_high_freq else genuine_poll_s

        while time.time() < wave_end:
            wname = rng.choice(active_workloads)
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
                job_id, poll_interval_s=poll_interval, timeout_s=35.0, rng=rng
            )
            e2e_ms = (time.perf_counter() - t_submit) * 1000.0

            with metrics.lock:
                if status == "Done":
                    t_bucket = int(metrics.elapsed())
                    metrics.jobs_done += 1
                    metrics.e2e_latencies_ms.append(e2e_ms)
                    metrics.ts_jobs_done[t_bucket] += 1
                    metrics.ts_e2e_lat_ms[t_bucket].append(e2e_ms)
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
    wave_t_end = metrics.elapsed()
    nodes, draining, q, run = poll_cluster_health()
    with metrics.lock:
        metrics.wave_spans.append((wave_idx, name, wave_t_start, wave_t_end))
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


def generate_plots(metrics: MetricsCollector, node_count_samples, out_png_path: str):
    """Render a 5-panel time-series dashboard: Throughput+Nodes, Overall Traffic, Job E2E p50/p99, Submit p50/p99, Poll p50/p99."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("[!] matplotlib not installed; skipping plot generation (pip install matplotlib)")
        return False

    max_t = max(
        [0]
        + list(metrics.ts_jobs_done.keys())
        + list(metrics.ts_e2e_lat_ms.keys())
        + list(metrics.ts_submit_lat_ms.keys())
        + list(metrics.ts_poll_lat_ms.keys())
        + [int(s[0]) for s in node_count_samples]
    )
    times = list(range(0, max_t + 1))

    throughput = [metrics.ts_jobs_done.get(t, 0) for t in times]
    submit_rate = [len(metrics.ts_submit_lat_ms.get(t, [])) for t in times]
    poll_rate = [len(metrics.ts_poll_lat_ms.get(t, [])) for t in times]
    total_traffic = [submit_rate[i] + poll_rate[i] for i in range(len(times))]

    e2e_t, e2e_p50, e2e_p99 = [], [], []
    for t in times:
        vals = metrics.ts_e2e_lat_ms.get(t)
        if vals:
            e2e_t.append(t)
            e2e_p50.append(percentile(vals, 50))
            e2e_p99.append(percentile(vals, 99))

    sub_t, sub_p50, sub_p99 = [], [], []
    for t in times:
        vals = metrics.ts_submit_lat_ms.get(t)
        if vals:
            sub_t.append(t)
            sub_p50.append(percentile(vals, 50))
            sub_p99.append(percentile(vals, 99))

    pol_t, pol_p50, pol_p99 = [], [], []
    for t in times:
        vals = metrics.ts_poll_lat_ms.get(t)
        if vals:
            pol_t.append(t)
            pol_p50.append(percentile(vals, 50))
            pol_p99.append(percentile(vals, 99))

    node_t = [s[0] for s in node_count_samples]
    node_y = [s[1] for s in node_count_samples]

    fig, axes = plt.subplots(5, 1, figsize=(14, 16), sharex=True, dpi=150)
    fig.patch.set_facecolor("#ffffff")
    fig.suptitle(
        "Sandboxed Job Execution Broker (v2) — Progressive Wave Autoscaling, Traffic & Latency Response",
        fontsize=14,
        fontweight="bold",
        y=0.99,
    )

    def decorate_waves_and_scaling(ax, annotate_labels=False):
        ax.grid(True, linestyle=":", alpha=0.45)
        for idx, (w_idx, w_name, ts, te) in enumerate(metrics.wave_spans):
            if idx % 2 == 1:
                ax.axvspan(ts, te, color="#f1f5f9", alpha=0.7, zorder=0)
            if annotate_labels:
                short_w = f"W{w_idx}"
                ax.text(
                    (ts + te) / 2.0,
                    0.96,
                    short_w,
                    transform=ax.get_xaxis_transform(),
                    ha="center",
                    va="top",
                    fontsize=8.5,
                    fontweight="bold",
                    color="#475569",
                )
        for idx, (t_ev, kind, lbl) in enumerate(metrics.scale_markers):
            color = "#16a34a" if kind == "up" else ("#dc2626" if kind == "down" else "#d97706")
            ax.axvline(t_ev, color=color, linestyle="--", linewidth=1.4, alpha=0.85, zorder=4)
            if annotate_labels:
                y_pos = 0.84 - (idx % 2) * 0.12
                ax.text(
                    t_ev + 0.35,
                    y_pos,
                    lbl,
                    transform=ax.get_xaxis_transform(),
                    fontsize=8,
                    fontweight="bold",
                    color=color,
                    bbox=dict(boxstyle="round,pad=0.2", fc="white", ec=color, alpha=0.9),
                    zorder=5,
                )

    # Panel 1: Throughput (Completed jobs/s) + Submit Demand (submits/s) + Active Brokers (1..5)
    ax1 = axes[0]
    decorate_waves_and_scaling(ax1, annotate_labels=True)
    l1 = ax1.plot(times, throughput, color="#2563eb", linewidth=2.1, label="Completed Throughput (jobs/s)", zorder=3)
    ax1.fill_between(times, throughput, color="#2563eb", alpha=0.14, zorder=2)
    l1_sub = ax1.plot(times, submit_rate, color="#0d9488", linewidth=1.4, linestyle=":", label="Incoming Submits (submits/s)", zorder=3)
    ax1.set_ylabel("Jobs / sec", color="#1d4ed8", fontweight="bold")
    ax1.set_ylim(bottom=0)

    ax1_r = ax1.twinx()
    l2 = ax1_r.step(node_t, node_y, where="post", color="#0f172a", linewidth=2.2, linestyle="-", label="Active Brokers (1..5)", zorder=3)
    ax1_r.set_ylabel("Active Brokers", color="#0f172a", fontweight="bold")
    ax1_r.set_ylim(0, 6)
    ax1_r.set_yticks([1, 2, 3, 4, 5])
    lines = l1 + l1_sub + l2
    ax1.legend(lines, [l.get_label() for l in lines], loc="upper left", fontsize=8.5, framealpha=0.92)
    ax1.set_title("1. Cluster Throughput, Submit Rate & Horizontal Scaling Response vs. Time", loc="left", fontsize=11, fontweight="bold")

    # Panel 2: Overall Traffic Levels (Submits/s + Polls/s = Total Req/s)
    ax2 = axes[1]
    decorate_waves_and_scaling(ax2, annotate_labels=False)
    ax2.stackplot(
        times,
        submit_rate,
        poll_rate,
        labels=["Submits / sec (POST /v1/jobs)", "Polls / sec (GET /v1/jobs/{id})"],
        colors=["#14b8a6", "#6366f1"],
        alpha=0.35,
        zorder=2,
    )
    ax2.plot(times, total_traffic, color="#1e293b", linewidth=1.8, label="Total Traffic (submits + polls / sec)", zorder=3)
    ax2.set_ylabel("Requests / sec", fontweight="bold")
    ax2.set_ylim(bottom=0)
    ax2.legend(loc="upper left", fontsize=8.5, framealpha=0.92)
    ax2.set_title("2. Overall Cluster Traffic Levels (Submits/s + Polls/s) vs. Time", loc="left", fontsize=11, fontweight="bold")

    # Panel 3: Job Execution E2E Latency (Submit -> Done) — p50 & p99 + Cluster Queue Depth (q)
    ax3 = axes[2]
    decorate_waves_and_scaling(ax3, annotate_labels=False)
    e1 = ax3.plot(e2e_t, e2e_p50, color="#0284c7", linewidth=2.0, label="Job E2E p50 (ms)", zorder=3)
    e2 = ax3.plot(e2e_t, e2e_p99, color="#dc2626", linewidth=1.8, linestyle="--", label="Job E2E p99 (ms)", zorder=3)
    ax3.fill_between(e2e_t, e2e_p50, e2e_p99, color="#f87171", alpha=0.14, zorder=2)
    ax3.set_ylabel("E2E Latency (ms)", color="#0369a1", fontweight="bold")
    ax3.set_ylim(bottom=0)

    q_y = [s[3] for s in node_count_samples]
    ax3_r = ax3.twinx()
    e3 = ax3_r.step(node_t, q_y, where="post", color="#f59e0b", linewidth=1.6, alpha=0.85, label="Cluster Queue Depth (q)", zorder=2)
    ax3_r.fill_between(node_t, q_y, step="post", color="#f59e0b", alpha=0.10, zorder=1)
    ax3_r.set_ylabel("Queued Jobs (q)", color="#b45309", fontweight="bold")
    ax3_r.set_ylim(bottom=0)

    e_lines = e1 + e2 + e3
    ax3.legend(e_lines, [l.get_label() for l in e_lines], loc="upper left", fontsize=8.5, framealpha=0.92)
    ax3.set_title("3. Job Execution End-to-End Latency (Submit -> Done) & Cluster Queue Depth (q) vs. Time", loc="left", fontsize=11, fontweight="bold")

    # Panel 4: Job Submission Latency (POST /v1/jobs) — p50 & p99
    ax4 = axes[3]
    decorate_waves_and_scaling(ax4, annotate_labels=False)
    ax4.plot(sub_t, sub_p50, color="#0d9488", linewidth=2.0, label="Submit p50 (ms)", zorder=3)
    ax4.plot(sub_t, sub_p99, color="#ea580c", linewidth=1.8, linestyle="--", label="Submit p99 (ms)", zorder=3)
    ax4.fill_between(sub_t, sub_p50, sub_p99, color="#fb923c", alpha=0.14, zorder=2)
    ax4.set_ylabel("Submit Latency (ms)", fontweight="bold")
    ax4.set_ylim(bottom=0)
    ax4.legend(loc="upper left", fontsize=8.5, framealpha=0.92)
    ax4.set_title("4. Job Submission RPC Latency (POST /v1/jobs) — p50 & p99 vs. Time", loc="left", fontsize=11, fontweight="bold")

    # Panel 5: Job Polling Latency (GET /v1/jobs/{id}) — p50 & p99
    ax5 = axes[4]
    decorate_waves_and_scaling(ax5, annotate_labels=False)
    ax5.plot(pol_t, pol_p50, color="#7c3aed", linewidth=2.0, label="Poll p50 (ms)", zorder=3)
    ax5.plot(pol_t, pol_p99, color="#db2777", linewidth=1.8, linestyle="--", label="Poll p99 (ms)", zorder=3)
    ax5.fill_between(pol_t, pol_p50, pol_p99, color="#f472b6", alpha=0.14, zorder=2)
    ax5.set_ylabel("Poll Latency (ms)", color="#6d28d9", fontweight="bold")
    ax5.set_xlabel("Elapsed Time (seconds)", fontweight="bold")
    ax5.set_ylim(bottom=0)
    ax5.legend(loc="upper left", fontsize=8.5, framealpha=0.92)
    ax5.set_title("5. Job Polling RPC Latency (GET /v1/jobs/{id}) — p50 & p99 vs. Time", loc="left", fontsize=11, fontweight="bold")

    plt.tight_layout(rect=[0, 0, 1, 0.975])
    plt.savefig(out_png_path, dpi=150)
    plt.close(fig)
    return True


def main():
    parser = argparse.ArgumentParser(
        description="Multi-Wave Autoscaler, Orphan Handoff & L1/L2 Cache-Miss Benchmark"
    )
    parser.add_argument("--cluster-port", type=int, default=7100, help="HAProxy frontend port (default: 7100)")
    parser.add_argument("--peak-clients", type=int, default=24, help="Peak genuine clients in spike waves (default: 24)")
    parser.add_argument("--hf-pollers", type=int, default=6, help="High-frequency poller clients in spike waves (default: 6)")
    parser.add_argument("--genuine-poll-ms", type=float, default=110.0, help="Genuine client poll interval in ms (default: 110)")
    parser.add_argument("--hf-poll-ms", type=float, default=25.0, help="High-frequency poller interval in ms (default: 25)")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed for workload mix (default: 42)")
    parser.add_argument("--exclude-sleep", action="store_true", help="Exclude 350ms io_sleep_work for pure-CPU runs")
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
                    elapsed = metrics.elapsed()
                    if any(tag in line for tag in ("[BOOT]", "[READY]", "[DRAIN]", "[RESCUE]", "[STOPPED]", "SCALE UP", "SCALE DOWN", "SPIKE RESCUE")):
                        metrics.record_scaling_event(elapsed, line)
                        print(f"  [scaler +{elapsed:5.1f}s] {line}")
                    if "Cluster ready with" in line:
                        ready.set()

            threading.Thread(target=read_autoscaler, daemon=True).start()
            print("[*] Booting minimal cluster via Rust autoscaler...")
            if not ready.wait(timeout=45.0):
                raise RuntimeError("Rust autoscaler failed to boot cluster within 45s")

        # Start traffic clock at t=0.0s right after cluster boot finishes
        metrics.reset_t0()

        # Background monitor tracking active/draining brokers every 0.5s
        def cluster_monitor():
            while not stop_monitor.is_set():
                nodes, draining, q, run = poll_cluster_health()
                cluster_draining_flag[0] = len(draining) > 0
                node_count_samples.append((round(metrics.elapsed(), 1), nodes, len(draining), q, run))
                time.sleep(0.5)

        threading.Thread(target=cluster_monitor, daemon=True).start()

        # Progressive increasing load waves + scale-down trough + peak surge + cooldown:
        #   W1: Warm-Up (Low: 3 genuine + 1 HF)
        #   W2: Ramp 1 (Medium: 8 genuine + 2 HF)
        #   W3: Ramp 2 (Heavy: 16 genuine + 4 HF)
        #   W4: Trough / Drain (Low: 2 genuine + 1 HF -> triggers scale-down)
        #   W5: Peak Surge (Max: peak_clients + hf_pollers -> triggers full parallel jump)
        #   W6: Idle Cooldown (0 clients -> drains cleanly back to 1)
        s = args.wave_scale
        w2_g = max(4, args.peak_clients // 3)
        w3_g = max(8, (args.peak_clients * 2) // 3)
        waves = [
            ("Warm-up (Low Load)", int(8 * s), 3, 1, False, False),
            ("Ramp 1 (Medium Load)", int(12 * s), w2_g, max(1, args.hf_pollers // 3), True, False),
            ("Ramp 2 (Heavy Load)", int(14 * s), w3_g, max(2, (args.hf_pollers * 2) // 3), True, False),
            ("Trough / Scale-Down Drain", int(14 * s), 2, 1, False, True),
            ("Peak Surge (Max Load)", int(16 * s), args.peak_clients, args.hf_pollers, True, False),
            ("Idle Cooldown (Scale-Down to 1)", int(14 * s), 0, 0, False, False),
        ]

        workload_choices = [w for w in WORKLOAD_NAMES if not (args.exclude_sleep and w == "io_sleep_work")]
        client_pool = []
        for i, (wname, dur, g_cnt, hf_cnt, stagger, prefer_newest) in enumerate(waves, start=1):
            run_wave(
                i, wname, max(2, dur), g_cnt, hf_cnt,
                args.cluster_port, metrics, client_pool, cluster_draining_flag,
                stagger_new_clients=stagger,
                prefer_newest_clients=prefer_newest,
                genuine_poll_s=args.genuine_poll_ms / 1000.0,
                hf_poll_s=args.hf_poll_ms / 1000.0,
                workload_choices=workload_choices,
                seed=args.seed,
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

        l1_sub_avg = statistics.mean(metrics.l1_hit_submit_ms) if metrics.l1_hit_submit_ms else 0.0
        l1_sub_p50 = percentile(metrics.l1_hit_submit_ms, 50)
        l1_sub_p95 = percentile(metrics.l1_hit_submit_ms, 95)

        l2_miss_avg = statistics.mean(metrics.l2_miss_rpc_ms) if metrics.l2_miss_rpc_ms else 0.0
        l2_miss_p50 = percentile(metrics.l2_miss_rpc_ms, 50)
        l2_miss_p95 = percentile(metrics.l2_miss_rpc_ms, 95)

        hf_avg = statistics.mean(metrics.high_freq_poll_ms) if metrics.high_freq_poll_ms else 0.0
        hf_p50 = percentile(metrics.high_freq_poll_ms, 50)
        hf_p95 = percentile(metrics.high_freq_poll_ms, 95)

        miss_penalty_avg = max(0.0, l2_miss_avg - l1_hit_avg) if metrics.l2_miss_rpc_ms else 0.0
        miss_penalty_p50 = max(0.0, l2_miss_p50 - l1_hit_p50) if metrics.l2_miss_rpc_ms else 0.0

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
        print("  L1 / L2 AUTH CACHE LATENCY BREAKDOWN (Ground-Truth X-Cache-Status Header)")
        print("-" * 88)
        print(f"  {'Metric':<38} {'Count':>7} {'Avg':>9} {'p50':>9} {'p95':>9}")
        print(f"  {'-'*76}")
        print(f"  {'Genuine POLL (X-Cache-Status: L1-HIT)':<38} {len(metrics.l1_hit_poll_ms):>7} {l1_hit_avg:>8.2f}ms {l1_hit_p50:>8.2f}ms {l1_hit_p95:>8.2f}ms")
        print(f"  {'SUBMIT (X-Cache-Status: L1-HIT)':<38} {len(metrics.l1_hit_submit_ms):>7} {l1_sub_avg:>8.2f}ms {l1_sub_p50:>8.2f}ms {l1_sub_p95:>8.2f}ms")
        print(f"  {'Cross-Node L1 Miss (L2-MISS -> Redis)':<38} {len(metrics.l2_miss_rpc_ms):>7} {l2_miss_avg:>8.2f}ms {l2_miss_p50:>8.2f}ms {l2_miss_p95:>8.2f}ms")
        print(f"  {'High-Freq Poller (L1-HIT)':<38} {len(metrics.high_freq_poll_ms):>7} {hf_avg:>8.2f}ms {hf_p50:>8.2f}ms {hf_p95:>8.2f}ms")
        print(f"  {'-'*76}")
        print(f"  Measured L1 -> L2 Cache-Miss Penalty:  avg=+{miss_penalty_avg:.2f}ms | p50=+{miss_penalty_p50:.2f}ms")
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
                "l1_hit_poll_count": len(metrics.l1_hit_poll_ms),
                "l1_hit_avg": round(l1_hit_avg, 3),
                "l1_hit_p50": round(l1_hit_p50, 3),
                "l1_hit_p95": round(l1_hit_p95, 3),
                "l1_hit_submit_avg": round(l1_sub_avg, 3),
                "l2_miss_count": len(metrics.l2_miss_rpc_ms),
                "l2_miss_avg": round(l2_miss_avg, 3),
                "l2_miss_p50": round(l2_miss_p50, 3),
                "l2_miss_p95": round(l2_miss_p95, 3),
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

        plot_path = os.path.join(ROOT, "benchmarks", f"benchmark_waves_plot_{ts}.png")
        if generate_plots(metrics, node_count_samples, plot_path):
            print(f"[✓] Saved 5-panel time-series plot to: {plot_path}")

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
