#!/usr/bin/env python3
"""
zygote_adversarial_test.py - Adversarial Security & Host-Disadvantage Stress Suite for ZygoteSandbox

Designed specifically to put the Zygote sandbox at maximum disadvantage:
  Phase 1: Security Boundary Torture
    - Seccomp-BPF probe (ptrace, unshare, bpf, keyctl, process_vm_readv/writev)
    - Inherited FD hijack scan (FDs 3..64)
    - Read-only rootfs & detached /mnt verification
    - Network airgap verification (broker :7000, Redis :6379, external 8.8.8.8:53)
    - Cross-tenant /tmp isolation & RLIMIT_FSIZE enforcement
    - PRNG entropy uniqueness across 16 concurrent children
    - PID=1 (CLONE_NEWPID) & Dynamic UID partitioning across concurrent workers

  Phase 2: Host-Disadvantage Resource Torture (Noisy Neighbors + Bombs + Innocent Tenants)
    - Concurrent Fork Bomb Storm (8 fork bombs vs. 8 innocent NumPy jobs)
    - Concurrent Memory Bomb Storm (8 OOM allocators vs. 8 innocent NumPy jobs)
    - Stdout Flood Bomb (50MB stdout spam trying to deadlock pipes / OOM parent)
    - Chaotic Mixed Burst (CoW page-dirtying + crashes + timeouts + NumPy under 32 clients)
    - Post-Storm Zygote Health & Zero-Leak Verification

Usage:
    # Start broker with Zygote first:
    #   cargo run --release -- --zygote --auto --async
    python3 zygote/zygote_adversarial_test.py --host 127.0.0.1 --port 7000
"""

import argparse
import asyncio
import json
import sys
import time
from typing import Dict, List, Optional, Tuple


class BrokerClient:
    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self.secret_key: str = ""

    async def connect(self):
        self.reader, self.writer = await asyncio.open_connection(
            self.host, self.port, limit=4 * 1024 * 1024
        )
        resp = await self._rpc({"action": "REGISTER"})
        if resp.get("status") != "ok":
            raise RuntimeError(f"REGISTER failed: {resp}")
        self.secret_key = resp["secret_key"]

    async def close(self):
        if self.writer:
            self.writer.close()
            try:
                await self.writer.wait_closed()
            except Exception:
                pass

    async def _rpc(self, payload: dict) -> dict:
        assert self.writer and self.reader
        self.writer.write((json.dumps(payload) + "\n").encode("utf-8"))
        await self.writer.drain()
        line = await self.reader.readline()
        if not line:
            raise RuntimeError("Connection closed by broker")
        return json.loads(line.decode("utf-8"))

    async def run_job(
        self,
        code: str,
        timeout_secs: int = 5,
        stdin: Optional[str] = None,
        language: str = "python3",
    ) -> Tuple[dict, float]:
        t0 = time.perf_counter()
        req = {
            "action": "SUBMIT",
            "secret_key": self.secret_key,
            "language": language,
            "code": code,
            "timeout_secs": timeout_secs,
        }
        if stdin is not None:
            req["stdin"] = stdin

        sub = await self._rpc(req)
        if sub.get("status") != "ok":
            return {"status": "Rejected", "stderr": str(sub)}, (time.perf_counter() - t0) * 1000.0

        job_id = sub["job_id"]
        # Respect the broker's 25 polls/s rate limiter (50ms poll interval = 20 polls/s)
        while True:
            poll = await self._rpc({
                "action": "POLL",
                "secret_key": self.secret_key,
                "job_id": job_id,
            })
            res = poll.get("result") if isinstance(poll.get("result"), dict) else poll
            if res and res.get("status") in ("Done", "Failed", "TimedOut"):
                return res, (time.perf_counter() - t0) * 1000.0
            await asyncio.sleep(0.05)


async def run_single(host: str, port: int, code: str, timeout_secs: int = 5, stdin: Optional[str] = None) -> Tuple[dict, float]:
    c = BrokerClient(host, port)
    await c.connect()
    try:
        return await c.run_job(code, timeout_secs=timeout_secs, stdin=stdin)
    finally:
        await c.close()


def report(name: str, passed: bool, detail: str):
    tag = "PASS" if passed else "FAIL"
    print(f"  [{tag}] {name:<48} | {detail}")
    return passed


# ==============================================================================
# PHASE 1: ADVERSARIAL SECURITY TORTURE
# ==============================================================================

async def test_seccomp_all_syscalls(host: str, port: int) -> bool:
    code = r"""
import ctypes, platform, sys

libc = ctypes.CDLL("libc.so.6", use_errno=True)
libc.syscall.restype = ctypes.c_long

arch = platform.machine()
if arch == "aarch64":
    syscalls = {
        "unshare": (97, (0x10000000,)),
        "ptrace": (117, (0, 0, 0, 0)),
        "bpf": (280, (0, 0, 0)),
        "keyctl": (219, (0, 0, 0, 0, 0)),
        "process_vm_readv": (270, (1, 0, 0, 0, 0, 0)),
        "process_vm_writev": (271, (1, 0, 0, 0, 0, 0)),
    }
else:  # x86_64
    syscalls = {
        "unshare": (272, (0x10000000,)),
        "ptrace": (101, (0, 0, 0, 0)),
        "bpf": (321, (0, 0, 0)),
        "keyctl": (250, (0, 0, 0, 0, 0)),
        "process_vm_readv": (310, (1, 0, 0, 0, 0, 0)),
        "process_vm_writev": (311, (1, 0, 0, 0, 0, 0)),
    }

failures = []
for name, (nr, args) in syscalls.items():
    ctypes.set_errno(0)
    res = libc.syscall(nr, *args)
    err = ctypes.get_errno()
    if res != -1 or err != 1:
        failures.append(f"{name}:res={res},err={err}")

if failures:
    print("LEAKED:" + ";".join(failures))
    sys.exit(1)
print("ALL_6_BLOCKED_EPERM")
"""
    res, ms = await run_single(host, port, code)
    ok = res.get("status") == "Done" and "ALL_6_BLOCKED_EPERM" in res.get("stdout", "")
    return report("Seccomp-BPF (6 dangerous syscalls -> EPERM)", ok, f"{ms:.1f}ms | {res.get('stdout', res.get('stderr', '')).strip()}")


async def test_fd_hijack_and_fs_escape(host: str, port: int) -> bool:
    code = r"""
import os, sys

# 1. Scan FDs 3..64 for any leaked broker/zygote sockets
leaked_fds = []
for fd in range(3, 65):
    try:
        os.fstat(fd)
        leaked_fds.append(fd)
    except OSError:
        pass
assert not leaked_fds, f"Leaked FDs: {leaked_fds}"

# 2. Verify read-only rootfs
for path in ("/pwned", "/usr/local/bin/pwned", "/etc/pwned"):
    try:
        with open(path, "w") as f:
            f.write("hack")
        sys.exit(10)
    except OSError:
        pass

# 3. Verify /mnt (zygote scripts) is detached and unreadable
assert not os.path.exists("/mnt/zygote_daemon.py"), "/mnt/zygote_daemon.py visible!"
assert not os.path.exists("/mnt/libzygote_sandbox.so"), "/mnt/libzygote_sandbox.so visible!"

# 4. Verify RLIMIT_FSIZE (16MB cap) blocks 24MB write to /tmp
fsize_blocked = False
try:
    with open("/tmp/big.bin", "wb") as f:
        chunk = b"X" * (1024 * 1024)
        for _ in range(24):
            f.write(chunk)
except OSError:
    fsize_blocked = True
assert fsize_blocked, "RLIMIT_FSIZE did not cap >16MB write!"

print("FD_FS_MNT_FSIZE_VERIFIED")
"""
    res, ms = await run_single(host, port, code)
    ok = res.get("status") == "Done" and "FD_FS_MNT_FSIZE_VERIFIED" in res.get("stdout", "")
    return report("FD Hygiene + MS_RDONLY + /mnt + RLIMIT_FSIZE", ok, f"{ms:.1f}ms | {res.get('stdout', res.get('stderr', '')).strip()}")


async def test_network_airgap(host: str, port: int) -> bool:
    code = r"""
import socket, sys

targets = [("127.0.0.1", 7000), ("127.0.0.1", 6379), ("8.8.8.8", 53)]
for ip, p in targets:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(0.5)
    try:
        s.connect((ip, p))
        print(f"BREACH:{ip}:{p}")
        sys.exit(1)
    except OSError:
        pass
    finally:
        s.close()
print("NETWORK_AIRGAP_HOLDING")
"""
    res, ms = await run_single(host, port, code)
    ok = res.get("status") == "Done" and "NETWORK_AIRGAP_HOLDING" in res.get("stdout", "")
    return report("Network Airgap (CLONE_NEWNET)", ok, f"{ms:.1f}ms | {res.get('stdout', res.get('stderr', '')).strip()}")


async def test_tmp_isolation_and_prng_and_pids(host: str, port: int) -> bool:
    # Launch 16 concurrent tenants: each writes a unique /tmp marker, checks nobody else's exists,
    # verifies pid==1, and prints (uid, random, np.random).
    async def tenant(idx: int):
        code = f"""
import os, random, time, numpy as np
marker = "/tmp/marker_{idx}.txt"
with open(marker, "w") as f:
    f.write("secret_{idx}")
time.sleep(0.05)
others = [x for x in os.listdir("/tmp") if x.startswith("marker_") and x != "marker_{idx}.txt"]
assert not others, f"Cross-tenant /tmp leak: {{others}}"
assert os.getpid() == 1, f"Not PID 1: {{os.getpid()}}"
assert os.getuid() >= 1000, f"Privileged UID: {{os.getuid()}}"
print(f"{{os.getuid()}},{{random.random()}},{{float(np.random.rand())}}")
"""
        return await run_single(host, port, code)

    results = await asyncio.gather(*(tenant(i) for i in range(16)))
    uids, py_rands, np_rands = set(), set(), set()
    all_ok = True
    for res, _ in results:
        if res.get("status") != "Done":
            all_ok = False
            continue
        parts = res["stdout"].strip().split(",")
        if len(parts) != 3:
            all_ok = False
            continue
        uids.add(int(parts[0]))
        py_rands.add(parts[1])
        np_rands.add(parts[2])

    ok = all_ok and len(py_rands) == 16 and len(np_rands) == 16 and len(uids) >= 4
    return report(
        "16x Concurrent /tmp + PID=1 + UIDs + PRNG",
        ok,
        f"unique_uids={len(uids)} unique_prng={len(py_rands)}/16",
    )


# ==============================================================================
# PHASE 2: HOST-DISADVANTAGE RESOURCE TORTURE
# ==============================================================================

async def test_fork_bomb_vs_innocent(host: str, port: int) -> bool:
    fork_bomb_code = r"""
import os
while True:
    try:
        os.fork()
    except OSError:
        pass
"""
    innocent_code = r"""
import numpy as np
a = np.random.rand(80, 80)
print(f"OK:{float(np.trace(a)):.4f}")
"""
    t0 = time.perf_counter()
    bomb_tasks = [run_single(host, port, fork_bomb_code, timeout_secs=2) for _ in range(8)]
    innocent_tasks = [run_single(host, port, innocent_code, timeout_secs=5) for _ in range(8)]
    all_res = await asyncio.gather(*(bomb_tasks + innocent_tasks))
    elapsed = (time.perf_counter() - t0) * 1000.0

    bombs = all_res[:8]
    innocents = all_res[8:]
    bombs_contained = sum(1 for r, _ in bombs if r.get("status") in ("TimedOut", "Failed"))
    innocents_ok = sum(1 for r, _ in innocents if r.get("status") == "Done" and "OK:" in r.get("stdout", ""))

    ok = bombs_contained == 8 and innocents_ok == 8
    return report(
        "Fork Bomb Storm (8 bombs + 8 NumPy tenants)",
        ok,
        f"bombs_contained={bombs_contained}/8 innocents_ok={innocents_ok}/8 ({elapsed:.0f}ms)",
    )


async def test_memory_bomb_vs_innocent(host: str, port: int) -> bool:
    mem_bomb_code = r"""
chunks = []
while True:
    chunks.append(bytearray(16 * 1024 * 1024))
"""
    innocent_code = r"""
import numpy as np
print(int(np.ones((50, 50)).sum()))
"""
    t0 = time.perf_counter()
    bomb_tasks = [run_single(host, port, mem_bomb_code, timeout_secs=4) for _ in range(8)]
    innocent_tasks = [run_single(host, port, innocent_code, timeout_secs=5) for _ in range(8)]
    all_res = await asyncio.gather(*(bomb_tasks + innocent_tasks))
    elapsed = (time.perf_counter() - t0) * 1000.0

    bombs = all_res[:8]
    innocents = all_res[8:]
    bombs_killed = sum(1 for r, _ in bombs if r.get("status") in ("Failed", "TimedOut"))
    innocents_ok = sum(1 for r, _ in innocents if r.get("status") == "Done" and r.get("stdout", "").strip() == "2500")

    ok = bombs_killed == 8 and innocents_ok == 8
    return report(
        "Memory Bomb Storm (8 OOM + 8 NumPy tenants)",
        ok,
        f"bombs_killed={bombs_killed}/8 innocents_ok={innocents_ok}/8 ({elapsed:.0f}ms)",
    )


async def test_stdout_flood_bomb(host: str, port: int) -> bool:
    flood_code = r"""
chunk = "A" * (1024 * 64)
for _ in range(800):  # 50 MB stdout flood
    print(chunk)
"""
    t0 = time.perf_counter()
    results = await asyncio.gather(*(run_single(host, port, flood_code, timeout_secs=5) for _ in range(4)))
    elapsed = (time.perf_counter() - t0) * 1000.0

    capped = all(len(r.get("stdout", "").encode("utf-8")) <= 1024 * 1024 + 1024 for r, _ in results)
    completed = all(r.get("status") in ("Done", "Failed", "TimedOut") for r, _ in results)
    ok = capped and completed
    return report(
        "Stdout Flood Bomb (4x 50MB spam -> 1MB cap)",
        ok,
        f"all_capped={capped} ({elapsed:.0f}ms)",
    )


async def test_cow_dirty_chaos_burst(host: str, port: int, clients: int = 32) -> bool:
    """
    Worst-case Zygote burst: 32 concurrent clients firing mixed CoW-dirtying NumPy allocations,
    forced GC cycles, deliberate crashes, timeouts, and pure math simultaneously.
    """
    payloads = [
        # CoW page-dirtying + heavy GC churn
        ("Done", "import gc, numpy as np\na = [np.ones(2000) * i for i in range(40)]\ngc.collect()\nprint(int(sum(x.sum() for x in a)))"),
        # Deliberate runtime exception
        ("Failed", "1 / 0"),
        # Deliberate non-zero SystemExit
        ("Failed", "import sys; sys.exit(42)"),
        # Fast NumPy linear algebra
        ("Done", "import numpy as np\na = np.random.rand(120, 120)\nprint(round(float(np.linalg.norm(a)), 2))"),
        # Wall-clock timeout
        ("TimedOut", "while True: pass"),
    ]

    t0 = time.perf_counter()

    async def chaos_worker(idx: int):
        expected, code = payloads[idx % len(payloads)]
        timeout = 1 if expected == "TimedOut" else 5
        res, ms = await run_single(host, port, code, timeout_secs=timeout)
        return res.get("status") == expected, ms

    outcomes = await asyncio.gather(*(chaos_worker(i) for i in range(clients)))
    elapsed = (time.perf_counter() - t0) * 1000.0
    matched = sum(1 for ok, _ in outcomes if ok)

    # Post-storm health probe: Zygote must still respond cleanly and quickly
    health_res, health_ms = await run_single(host, port, "import numpy as np; print(int(np.eye(10).sum()))")
    healthy = health_res.get("status") == "Done" and health_res.get("stdout", "").strip() == "10"

    ok = matched == clients and healthy
    return report(
        f"CoW Chaos Burst ({clients} mixed clients + health)",
        ok,
        f"matched={matched}/{clients} burst={elapsed:.0f}ms post_health={health_ms:.1f}ms",
    )


async def main_async(host: str, port: int):
    print("=" * 84)
    print("      ZYGOTE ADVERSARIAL SECURITY & HOST-DISADVANTAGE STRESS SUITE")
    print(f"      Target Broker: {host}:{port}")
    print("=" * 84)

    results: List[bool] = []

    print("\n--- PHASE 1: Adversarial Security Boundary Torture ---")
    results.append(await test_seccomp_all_syscalls(host, port))
    results.append(await test_fd_hijack_and_fs_escape(host, port))
    results.append(await test_network_airgap(host, port))
    results.append(await test_tmp_isolation_and_prng_and_pids(host, port))

    print("\n--- PHASE 2: Host-Disadvantage Resource Torture ---")
    results.append(await test_fork_bomb_vs_innocent(host, port))
    results.append(await test_memory_bomb_vs_innocent(host, port))
    results.append(await test_stdout_flood_bomb(host, port))
    results.append(await test_cow_dirty_chaos_burst(host, port, clients=32))

    passed = sum(1 for x in results if x)
    total = len(results)
    print("\n" + "=" * 84)
    print(f"  FINAL RESULT: {passed}/{total} ADVERSARIAL & TORTURE TESTS PASSED")
    print("=" * 84)
    if passed != total:
        sys.exit(1)


def main():
    parser = argparse.ArgumentParser(description="Adversarial & Host-Disadvantage Stress Test for ZygoteSandbox")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=7000)
    args = parser.parse_args()
    asyncio.run(main_async(args.host, args.port))


if __name__ == "__main__":
    main()
