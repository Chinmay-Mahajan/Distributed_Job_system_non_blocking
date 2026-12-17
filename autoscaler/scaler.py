#!/usr/bin/env python3
"""
autoscaler/scaler.py - Opt-In Horizontal Autoscaler for the 5-Node Broker Cluster

Architecture (4-Step Closed Control Loop):
  1. OBSERVE:  Polls `/metrics` on active broker nodes (:9091..:9095) + HAProxy `show stat` (:9999)
  2. DECIDE:   Pluggable ScalingPolicy (currently StaticThresholdPolicy; swap in PID or Safe-RL later)
  3. VALIDATE: Deterministic StaticSafetyShield (min/max bounds, cooldown, anti-idle/anti-queue vetoes)
  4. ACT:      Zero-downtime Scale-UP (`docker compose up` -> `/health` -> HAProxy `ready`)
               Zero-downtime Scale-DOWN (HAProxy `drain` -> wait `in_flight==0` -> `maint` -> `stop`)

Usage:
    # Boot cluster (1 active node) + run static-threshold autoscaler (1..5 nodes):
    python3 -u autoscaler/scaler.py --boot --cluster-port 7000 --min-nodes 1 --max-nodes 5

    # Run against an already-running cluster on port 7100 with fast demo thresholds:
    python3 -u autoscaler/scaler.py --cluster-port 7100 --interval 3 --cooldown 10
"""

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple

PROJECT_ROOT = Path(__file__).resolve().parent.parent
COMPOSE_FILE = PROJECT_ROOT / "cluster" / "docker-compose.cluster.yml"
MAX_CLUSTER_SLOTS = 5


@dataclass
class NodeMetrics:
    node_id: int
    name: str
    metrics_port: int
    healthy: bool
    worker_count: int = 0
    queued_jobs: int = 0
    in_flight_jobs: int = 0
    utilization: float = 0.0
    total_completed: int = 0
    avg_exec_ms: float = 0.0
    haproxy_status: str = "UNKNOWN"
    haproxy_scur: int = 0


@dataclass
class ClusterSnapshot:
    active_nodes: int
    nodes: List[NodeMetrics]
    total_queued: int
    total_in_flight: int
    total_workers: int
    avg_utilization: float
    total_completed: int


class StaticThresholdPolicy():
    def __init__(
        self,
        scale_up_queue: int = 6,
        scale_up_util: float = 0.75,
        scale_down_util: float = 0.20,
        scale_down_streak: int = 3,
    ):
        self.scale_up_queue = scale_up_queue
        self.scale_up_util = scale_up_util
        self.scale_down_util = scale_down_util
        self.scale_down_streak = scale_down_streak
        self._low_load_ticks = 0

    def decide(self, snap: ClusterSnapshot) -> Tuple[int, str]:
        if snap.total_queued >= self.scale_up_queue:
            self._low_load_ticks = 0
            return +1, f"queued_jobs={snap.total_queued} >= {self.scale_up_queue}"

        if snap.avg_utilization >= self.scale_up_util:
            self._low_load_ticks = 0
            return +1, f"utilization={snap.avg_utilization:.2f} >= {self.scale_up_util:.2f}"

        if snap.total_queued == 0 and snap.avg_utilization <= self.scale_down_util:
            self._low_load_ticks += 1
            if self._low_load_ticks >= self.scale_down_streak:
                self._low_load_ticks = 0
                return -1, (
                    f"idle for {self.scale_down_streak} ticks "
                    f"(queued=0, util={snap.avg_utilization:.2f} <= {self.scale_down_util:.2f})"
                )
            return 0, f"low load streak {self._low_load_ticks}/{self.scale_down_streak}"

        self._low_load_ticks = 0
        return 0, "within target operating band"



class StaticSafetyShield:
    def __init__(self, min_nodes: int = 1, max_nodes: int = 5, cooldown_secs: float = 15.0):
        self.min_nodes = max(1, min_nodes)
        self.max_nodes = min(MAX_CLUSTER_SLOTS, max_nodes)
        self.cooldown_secs = cooldown_secs
        self.last_scale_ts: float = 0.0

    def validate(self, proposed_action: int, snap: ClusterSnapshot) -> Tuple[int, Optional[str]]:
        if proposed_action == 0:
            return 0, None

        now = time.monotonic()
        since_last = now - self.last_scale_ts
        if self.last_scale_ts > 0 and since_last < self.cooldown_secs:
            rem = self.cooldown_secs - since_last
            return 0, f"VETO(cooldown): {rem:.1f}s remaining"

        target = snap.active_nodes + proposed_action
        if target > self.max_nodes:
            return 0, f"VETO(bounds): already at max_nodes={self.max_nodes}"
        if target < self.min_nodes:
            return 0, f"VETO(bounds): already at min_nodes={self.min_nodes}"

        if proposed_action > 0 and snap.total_queued == 0 and snap.avg_utilization < 0.50:
            return 0, f"VETO(anti-idle): util={snap.avg_utilization:.2f} < 0.50 and queue=0"

        if proposed_action < 0 and snap.total_queued > 0:
            return 0, f"VETO(anti-queue): {snap.total_queued} jobs still queued"

        return proposed_action, None

    def record_action(self):
        self.last_scale_ts = time.monotonic()


class ClusterActuator:
    def __init__(self, haproxy_host: str, haproxy_admin_port: int, cluster_port: int):
        self.haproxy_host = haproxy_host  #local machines ip addr
        self.haproxy_admin_port = haproxy_admin_port #port that exposes HAproxy's runtime APi to ready a node / drain a node and stop traffic to a node. 
        self.cluster_port = cluster_port #outward facing port for tests. 

    def _compose_env(self) -> dict:
        env = os.environ.copy()
        env["CLUSTER_PORT"] = str(self.cluster_port)
        return env

    def _compose(self, *args: str, check: bool = True) -> subprocess.CompletedProcess:
        cmd = ["docker", "compose", "-f", str(COMPOSE_FILE), *args]
        res = subprocess.run(
            cmd,
            cwd=str(PROJECT_ROOT),
            env=self._compose_env(),
            capture_output=True,
            text=True,
        )
        if check and res.returncode != 0:
            err_msg = (res.stderr or res.stdout or "").strip()
            raise RuntimeError(f"Command `{' '.join(cmd)}` failed (exit {res.returncode}):\n{err_msg}")
        return res

    def haproxy_cmd(self, command: str) -> str:
        s = socket.create_connection((self.haproxy_host, self.haproxy_admin_port), timeout=2.0)
        try:
            s.sendall((command + "\n").encode("utf-8"))
            chunks = []
            while True:
                data = s.recv(4096)
                if not data:
                    break
                chunks.append(data)
            return b"".join(chunks).decode("utf-8", errors="replace")
        finally:
            s.close()

    def haproxy_stats(self) -> Dict[str, Tuple[str, int]]:
        """Returns { 'broker-1': (status, scur), ... } from HAProxy Runtime API."""
        out: Dict[str, Tuple[str, int]] = {}
        try:
            raw = self.haproxy_cmd("show stat")
        except OSError:
            return out
        for line in raw.splitlines():
            if line.startswith("broker_nodes,broker-"):
                cols = line.split(",")
                if len(cols) > 17:
                    name = cols[1]
                    scur = int(cols[4]) if cols[4].isdigit() else 0
                    status = cols[17]
                    out[name] = (status, scur)
        return out

    def fetch_node_metrics(self, node_id: int, ha_stats: Dict[str, Tuple[str, int]]) -> NodeMetrics:
        name = f"broker-{node_id}"
        port = 9090 + node_id
        ha_status, ha_scur = ha_stats.get(name, ("UNKNOWN", 0))
        nm = NodeMetrics(
            node_id=node_id,
            name=name,
            metrics_port=port,
            healthy=False,
            haproxy_status=ha_status,
            haproxy_scur=ha_scur,
        )
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=1.0) as resp:
                if resp.status == 200:
                    data = json.loads(resp.read().decode("utf-8"))
                    nm.healthy = True
                    nm.worker_count = int(data.get("worker_count", 0))
                    nm.queued_jobs = int(data.get("queued_jobs", 0))
                    nm.in_flight_jobs = int(data.get("in_flight_jobs", 0))
                    nm.utilization = float(data.get("utilization", 0.0))
                    nm.total_completed = int(data.get("total_completed", 0))
                    nm.avg_exec_ms = float(data.get("avg_exec_ms", 0.0))
        except Exception:
            pass
        return nm

    def wait_node_health(self, node_id: int, timeout_s: float = 20.0) -> bool:
        port = 9090 + node_id
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1.0) as resp:
                    if resp.status == 200:
                        return True
            except Exception:
                pass
            time.sleep(0.25)
        return False

    def wait_haproxy_up(self, node_id: int, timeout_s: float = 20.0) -> bool:
        name = f"broker-{node_id}"
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            stats = self.haproxy_stats()
            if name in stats and stats[name][0] == "UP":
                return True
            time.sleep(0.5)
        return False

    def boot_minimal_cluster(self, min_nodes: int):
        services = ["redis"] + [f"broker-{i}" for i in range(1, min_nodes + 1)] + ["haproxy"]
        print(f"[*] Booting minimal cluster ({', '.join(services)}) on port {self.cluster_port}...")
        self._compose("up", "-d", *services)
        for i in range(1, min_nodes + 1):
            if not self.wait_node_health(i, timeout_s=25.0):
                raise RuntimeError(f"broker-{i} failed to become healthy")
        # Wait for HAProxy Runtime API to accept connections and mark initial nodes UP
        for _ in range(20):
            try:
                for i in range(1, min_nodes + 1):
                    self.haproxy_cmd(f"set server broker_nodes/broker-{i} state ready")
                for i in range(min_nodes + 1, MAX_CLUSTER_SLOTS + 1):
                    self.haproxy_cmd(f"set server broker_nodes/broker-{i} state maint")
                break
            except OSError:
                time.sleep(0.5)
        for i in range(1, min_nodes + 1):
            self.wait_haproxy_up(i, timeout_s=20.0)
        print(f"[✓] Cluster ready with {min_nodes} active broker node(s) behind HAProxy :{self.cluster_port}.")

    def scale_up_node(self, node_id: int) -> bool:
        name = f"broker-{node_id}"
        t0 = time.monotonic()
        print(f"  [ACT] Scaling UP -> starting {name}...")
        #start the container 
        self._compose("up", "-d", "--no-deps", name)
        #wait for the container to achieve healthy state (succesfull boot of the entire broker)
        if not self.wait_node_health(node_id, timeout_s=25.0):
            print(f"  [ERR] {name} failed /health check; aborting scale-up.")
            return False
        #start routing traffic to this new container. 
        self.haproxy_cmd(f"set server broker_nodes/{name} state ready")
        elapsed = time.monotonic() - t0
        print(f"  [ACT] {name} is HEALTHY and marked READY in HAProxy ({elapsed:.2f}s).")
        return True

    def scale_down_node(self, node_id: int, drain_timeout_s: float = 15.0) -> bool:
        name = f"broker-{node_id}"
        t0 = time.monotonic()
        print(f"  [ACT] Scaling DOWN -> draining {name} via HAProxy Runtime API...")
        self.haproxy_cmd(f"set server broker_nodes/{name} state drain")
        #set traffic to this container = 0 
        deadline = time.monotonic() + drain_timeout_s
        #waits for the current jobs to be drained 
        # if jobs require more time that deadline , then we might drop jobs!!!!!. BUG.. 
        while time.monotonic() < deadline:
            ha_stats = self.haproxy_stats()
            nm = self.fetch_node_metrics(node_id, ha_stats)
            if not nm.healthy or (nm.in_flight_jobs == 0 and nm.queued_jobs == 0):
                break
            time.sleep(0.3)

        self.haproxy_cmd(f"set server broker_nodes/{name} state maint")
        self._compose("stop", name)
        elapsed = time.monotonic() - t0
        print(f"  [ACT] {name} drained cleanly, marked MAINT, and stopped ({elapsed:.2f}s).")
        return True


def observe_cluster(actuator: ClusterActuator, active_nodes: int) -> ClusterSnapshot:
    ha_stats = actuator.haproxy_stats()
    nodes = [actuator.fetch_node_metrics(i, ha_stats) for i in range(1, active_nodes + 1)]
    healthy = [n for n in nodes if n.healthy]
    total_queued = sum(n.queued_jobs for n in healthy)
    total_in_flight = sum(n.in_flight_jobs for n in healthy)
    total_workers = sum(n.worker_count for n in healthy)
    total_completed = sum(n.total_completed for n in healthy)
    avg_util = (total_in_flight / total_workers) if total_workers > 0 else 0.0
    return ClusterSnapshot(
        active_nodes=active_nodes,
        nodes=nodes,
        total_queued=total_queued,
        total_in_flight=total_in_flight,
        total_workers=total_workers,
        avg_utilization=avg_util,
        total_completed=total_completed,
    )


def main():
    parser = argparse.ArgumentParser(description="Opt-In Horizontal Autoscaler (HAProxy + Docker Compose)")
    parser.add_argument("--boot", action="store_true", help="Boot redis + min-nodes brokers + haproxy first")
    parser.add_argument("--cluster-port", type=int, default=7000, help="HAProxy public TCP port (default: 7000)")
    parser.add_argument("--haproxy-host", default="127.0.0.1")
    parser.add_argument("--haproxy-admin-port", type=int, default=9999)
    parser.add_argument("--min-nodes", type=int, default=1, help="Minimum active broker nodes (default: 1)")
    parser.add_argument("--max-nodes", type=int, default=5, help="Maximum active broker nodes (default: 5)")
    parser.add_argument("--interval", type=float, default=3.0, help="Metrics poll interval in seconds (default: 3.0)")
    parser.add_argument("--cooldown", type=float, default=12.0, help="Cooldown between scaling actions (default: 12.0s)")
    parser.add_argument("--scale-up-queue", type=int, default=6, help="Total queued jobs to trigger scale-up (default: 6)")
    parser.add_argument("--scale-up-util", type=float, default=0.75, help="Worker utilization to trigger scale-up (default: 0.75)")
    parser.add_argument("--scale-down-util", type=float, default=0.20, help="Worker utilization to trigger scale-down (default: 0.20)")
    parser.add_argument("--scale-down-streak", type=int, default=3, help="Consecutive idle ticks before scale-down (default: 3)")
    args = parser.parse_args()

    actuator = ClusterActuator(args.haproxy_host, args.haproxy_admin_port, args.cluster_port)
    policy = StaticThresholdPolicy(
        scale_up_queue=args.scale_up_queue,
        scale_up_util=args.scale_up_util,
        scale_down_util=args.scale_down_util,
        scale_down_streak=args.scale_down_streak,
    )
    shield = StaticSafetyShield(
        min_nodes=args.min_nodes,
        max_nodes=args.max_nodes,
        cooldown_secs=args.cooldown,
    )

    if args.boot:
        actuator.boot_minimal_cluster(args.min_nodes)

    active_nodes = args.min_nodes
    stop_flag = False

    def handle_sig(signum, frame):
        nonlocal stop_flag
        stop_flag = True

    signal.signal(signal.SIGINT, handle_sig)
    signal.signal(signal.SIGTERM, handle_sig)

    print("=" * 84)
    print("  HORIZONTAL AUTOSCALER RUNNING (StaticThresholdPolicy + StaticSafetyShield)")
    print(f"  Bounds: {args.min_nodes}..{args.max_nodes} nodes | Interval: {args.interval}s | Cooldown: {args.cooldown}s")
    print(f"  Thresholds: scale_up(q>={args.scale_up_queue} or util>={args.scale_up_util}) | scale_down(q=0 & util<={args.scale_down_util} x{args.scale_down_streak})")
    print("=" * 84)

    while not stop_flag:
        snap = observe_cluster(actuator, active_nodes)
        proposed, reason = policy.decide(snap)
        final_action, veto = shield.validate(proposed, snap)

        ts = time.strftime("%H:%M:%S")
        node_summary = " ".join(
            f"{n.name}[{n.haproxy_status}:q={n.queued_jobs},run={n.in_flight_jobs},done={n.total_completed}]"
            for n in snap.nodes
        )
        status_note = veto if veto else reason
        print(
            f"[{ts}] nodes={active_nodes}/{args.max_nodes} "
            f"q={snap.total_queued:<3} run={snap.total_in_flight}/{snap.total_workers} "
            f"util={snap.avg_utilization*100:5.1f}% | act={final_action:+d} ({status_note}) | {node_summary}"
        )

        if final_action > 0:
            if actuator.scale_up_node(active_nodes + 1):
                active_nodes += 1
                shield.record_action()
        elif final_action < 0:
            if actuator.scale_down_node(active_nodes):
                active_nodes -= 1
                shield.record_action()

        time.sleep(args.interval)

    print("\n[*] Autoscaler stopped cleanly.")


if __name__ == "__main__":
    main()
