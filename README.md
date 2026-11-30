# Sandboxed Job Execution Broker (v2)

[![Rust](https://img.shields.io/badge/rust-1.75%2B-orange.svg)](https://www.rust-lang.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Tokio](https://img.shields.io/badge/async-tokio-blueviolet.svg)](https://tokio.rs)
[![Security: Hardened](https://img.shields.io/badge/security-namespaces%20%2B%20rlimits-brightgreen.svg)]()

A high-performance, asynchronous, multi-tenant sandboxed code execution broker built from scratch in Rust.

Clients connect over TCP to submit untrusted scripts (such as Python or Shell). The broker decouples sub-millisecond network ingestion from execution workers using a custom $O(1)$ fair scheduler, authenticates tenants through an L1/L2 Redis caching hierarchy, and dispatches jobs into hardened execution sandboxes delivering **sub-2ms execution latencies** via native Linux kernel namespaces or **sub-20ms container dispatches** via pre-warmed Docker standby pools.

---

### Key Capabilities at a Glance

* **Sub-2ms Native Linux Sandboxing:** Communicates directly with native Linux kernel namespaces (`PID`, `Mount`, `Network`, `UTS`, `IPC`) and `chroot` isolation via Nsjail, bypassing container runtime daemon overhead. Tested up to **1,024 concurrent tenants** achieving **92.3 jobs/sec peak goodput** with zero drops.
* **Pre-Warmed "Bake and Burn" Docker Pool:** Pre-launches idle standby containers with Ahead-Of-Time (AOT) compiled bytecode (`numpy`, `pandas`, `scipy`), reducing Docker cold-start overhead from ~500ms down to **sub-20ms**.
* **Two-Queue $O(1)$ Fair Scheduler:** Eliminates $O(N)$ worker scanning loops by partitioning tenants into `dispatchable` and `waiting` queues. Saturated tenants are parked in $O(1)$ with zero worker CPU cost, guaranteeing **100% completion rates** for legitimate tenants under heavy burst contention.
* **Two-Tier Authentication & Poll Quota Defense:** Server-issued SHA-256 tokens authenticated via an in-process 32-shard L1 heap cache (< 1µs lookups) backed by an L2 Redis cache (`DB 1`) with sliding-window rate limiting (25/s) and 60-second penalty probation boxing.
* **Hardened Multi-Tenant Filesystem Isolation:** Enforces an immutable read-only root (`MS_RDONLY`) paired with an ephemeral, in-memory `tmpfs` RAM scratchpad mounted inside private per-job Mount Namespaces (`CLONE_NEWNS`) that evaporates on process exit.
* **Kernel-Native POSIX Rlimits Engine:** Universal resource limiting fallback when nested cgroup v2 controllers are unavailable (`RLIMIT_AS`, `RLIMIT_NPROC`, `RLIMIT_FSIZE`, `RLIMIT_CORE`), neutralizing memory bombs and fork bombs.
* **Dynamic UID Partitioning:** Derives UID pool sizes dynamically from server concurrency ($\max(\text{worker\_count} \times 4, 16)$) and rotates execution UIDs in round-robin fashion, strictly isolating `RLIMIT_NPROC` per worker slot and preventing false fork-bomb alarms.
* **Linear Algebra Thread Clamping:** Automatically clamps OpenBLAS, OpenMP, and MKL thread pools (`NUM_THREADS=1`), eliminating virtual address space allocation failures on multi-core host CPUs.
* **Asynchronous Tokio Reactor & C10K Ingress:** Non-blocking socket multiplexing powered by Tokio (`epoll`/`kqueue`) paired with bounded 64KB framing and buffer reuse, preventing socket starvation and heap amplification.
* **Dynamic Hardware Auto-Sizing:** Discovers host CPU cores, memory limits, and container VM quotas at startup (`--auto`), dynamically tuning worker pools, standby buffers, fairness caps, and lock shards.

---

## 1. High-Level Architecture

The system decouples network ingestion, two-tier authentication, multi-tenant scheduling, container sandboxing, and result retention into independent, lock-minimized subsystems:

```mermaid
flowchart TD
    subgraph Clients["Multi-Tenant Ingress (TCP Port 7000)"]
        C1["Tenant A (High-Frequency Spammer)"]
        C2["Tenant B (Legitimate Low-Frequency)"]
        C3["Tenant C (Interactive Client / REPL)"]
    end

    subgraph Ingress["Ingress & Admission Layer"]
        TCP["TCP Listener (Port 7000)<br/>Sync Thread Pool OR Async Tokio Reactor"]
        Auth{"Two-Tier Auth & Poll Limiter<br/>SHA-256(secret_key)"}
        L1["L1 Heap Cache (32-Shard RwLock)<br/>Cap: 10,000 | TTL: 120s | Max: 25 polls/s"]
        L2["L2 Redis Cache (Logical DB 1)<br/>auth:&lt;hash&gt; | penalty:&lt;hash&gt;"]
        Gate{"Dynamic Admission Control<br/>queued &lt; (in_flight_cap * multiplier)"}
        Reject["Fast-Fail: -ERR Rate limit / Unauthorized"]
    end

    subgraph Scheduler["Two-Queue O(1) Fair Scheduler"]
        DQ["dispatchable_queue (VecDeque)<br/>in_flight &lt; cap (Eligible for Worker Pop)"]
        WQ["waiting_queue (HashSet)<br/>in_flight &gt;= cap (Parked with 0% Scan Overhead)"]
        PerClient["Per-Client FIFO Queues<br/>client_queues: HashMap[key_hash, VecDeque[Job]]"]
    end

    subgraph Workers["Worker Execution Pool"]
        W1["Worker Thread 1"]
        W2["Worker Thread 2"]
        WN["Worker Thread N"]
    end

    subgraph Engines["Pluggable Sandbox Engines (Sandbox Trait)"]
        subgraph DockerEngine["Engine A: Docker Standby Pool"]
            D1["--network none (Air-gapped)"]
            D2["--read-only rootfs + 64M tmpfs"]
            D3["cgroups: 128M / 0.5 CPU / 64 PIDs"]
            D4["Pre-warmed Bake-and-Burn pool (sub-20ms)"]
            D5["gVisor (runsc) Virtualization"]
        end
        subgraph NsjailEngine["Engine B: Native Linux Namespaces"]
            N1["Namespaces: PID, Mount, Net, IPC, UTS"]
            N2["MS_RDONLY Rootfs (--disable_clone_newuser)"]
            N3["Ephemeral tmpfs /tmp in CLONE_NEWNS"]
            N4["Dynamic UID Partitioning: (worker_count * 4).max(16)"]
            N5["POSIX rlimits Fallback (RLIMIT_AS / NPROC / FSIZE)"]
            N6["Thread Clamping: OPENBLAS/OMP/MKL_NUM_THREADS=1"]
        end
    end

    subgraph Storage["ResultStore & Retention"]
        RS["32-Shard Lock-Striped Store<br/>Keyed by job_id"]
        AuthZ{"Strict Ownership Check<br/>result.client_id == key_hash"}
        Pop["Pop-on-Poll Result Reclamation"]
        Reaper["Background TTL Janitor Thread"]
    end

    C1 & C2 & C3 --> TCP
    TCP --> Auth
    Auth <-->|"Sub-µs Lookup"| L1
    L1 <-->|"Miss / Demotion: Single-RTT MGET"| L2
    Auth -->|"Unauthorized / Quota Exceeded"| Reject
    Auth -->|"Admitted Submit"| Gate
    Gate -->|"Capacity Saturated"| Reject
    Gate -->|"Queued"| PerClient
    PerClient -->|"Active"| DQ
    PerClient -->|"Saturated"| WQ
    DQ -->|"O(1) Pop"| W1 & W2 & WN
    W1 & W2 & WN --> Engines
    Engines --> RS
    W1 & W2 & WN -.->|"on_job_completed: O(1) Promotion"| WQ
    WQ -.->|"Promoted to"| DQ
    C1 & C2 & C3 -->|"POLL / STATUS"| AuthZ
    AuthZ --> Pop
    Pop --> RS
```

---

## 2. Core Architectural Pillars

### 2.1 Two-Tier Authentication & Poll Rate-Limiting ([`src/auth.rs`](src/auth.rs))
* **Anti-Spoofing Cryptographic Identity:** Clients cannot self-declare identities. Calling `REGISTER` mints an opaque token `sk_<uuid>`. The server hashes it via SHA-256 (`key_hash = SHA256(secret_key)`). Raw secret keys are never stored in memory or Redis; only `key_hash` is used across queues and stores.
* **L1 (Heap) + L2 (Redis DB 1) Hierarchy:**
  * **L1 In-Process Heap:** A 32-shard `RwLock<HashMap<String, L1Session>>` providing sub-microsecond lookups for active users (capacity: 10,000, TTL: 120s).
  * **L2 Redis Persistent Database:** Keys reside in isolated logical `DB 1` (`auth:<key_hash>`, TTL: 3600s). On L1 misses, an atomic `MGET auth:<key_hash> penalty:<key_hash>` verifies identity and penalty status in a single round-trip.
* **Poll Quota Enforcement & Penalty Demotion:** Active sessions track polling frequency within a 1-second rolling epoch (`max_polls_per_sec = 25`). Exceeding this limit triggers violation strikes. Upon 3 strikes, the client is **evicted from L1 heap** and penalized in Redis (`penalty:<key_hash> = 1 EX 60`). During probation, requests are bounded by Redis latency and cannot re-enter L1.
* **Strict Ownership Check (AuthZ):** Every `POLL` and `STATUS` verifies `result.client_id == key_hash`. Any cross-tenant data query is rejected immediately.
* **Single-Socket Registration Guard:** A TCP connection can only invoke `REGISTER` once (`peer_auth_map`), preventing virtual identity multiplication over a single connection.

---

### 2.2 Two-Queue $O(1)$ Fair Scheduler with Backpressure ([`src/scheduler.rs`](src/scheduler.rs))
* **Instantaneous $O(1)$ Dispatch:** Workers never scan through an $O(N)$ list of clients skipping saturated tenants. Workers pop eligible tenants directly from `dispatchable_queue` in $O(1)$ time.
* **Zero-Cost Saturation Parking:** When a tenant reaches their concurrency cap (`max_in_flight_per_client`, default: 2), they are parked in `waiting_queue`. Saturated clients consume **0% worker CPU**.
* **Automatic Capacity Promotion:** The moment a worker finishes a job, `on_job_completed()` promotes the tenant from `waiting_queue` back into `dispatchable_queue` in $O(1)$ time.
* **Dynamic Admission Backpressure:** Queue capacity is capped at `max_in_flight_per_client * queue_limit_multiplier`. Excess submissions are fast-failed at the socket layer before reaching the scheduler, preventing bufferbloat and memory leaks.

---

### 2.3 Dual Networking Engines: Sync Threads vs. Async Tokio Reactor
* **Asynchronous Tokio Reactor (`--async` / `DISTJOB_ASYNC=1`):** Non-blocking socket multiplexing via Tokio (`epoll`/`kqueue`) in [`src/server_async.rs`](src/server_async.rs) paired with a multiplexed Redis connection. Sockets run as cooperative green tasks (~300 bytes), fully resolving the C10K concurrency bottleneck.
* **Synchronous Thread-per-Connection (`--sync`, default):** Standalone model in [`src/server.rs`](src/server.rs) where each TCP connection is handled by a dedicated OS thread.
* **Bounded Framing & Smart Buffers:** Socket reads are strictly bounded by `MAX_LINE_BYTES = 64 KB`. Payloads exceeding 64KB without `\n` are dropped immediately. Connections pre-allocate a `1 KB` buffer for zero-reallocation handling of normal commands.

---

### 2.4 Pluggable Sandbox Engines: Docker Standby Pool vs. Native Linux Nsjail

The broker provides two distinct execution engines implementing the unified [`Sandbox`](src/sandbox.rs) trait:

#### Engine 1: Ephemeral Docker Engine (`SandboxType::Docker`)
* **"Bake and Burn" Standby Pool:** An asynchronous supervisor maintains pre-warmed idle containers. Workers claim a container in $O(1)$ time, execute the script via `docker exec`, and burn the container asynchronously in a detached thread, dropping Docker startup overhead from ~500ms down to **sub-20ms**.
* **Pre-Baked Scientific Runtime (`distjob-python:latest`):** Pre-bundles `numpy`, `pandas`, `scipy`, `sympy`, and `requests` with Ahead-of-Time (AOT) `.pyc` compilation, cutting import times by 3x–5x.
* **Air-Gapped Isolation:** Every container runs with `--network none`, `--memory 128m`, `--cpus 0.5`, `--pids-limit 64`, `--read-only`, and an in-memory `--tmpfs /tmp:rw,noexec,nosuid,size=64m`.
* **Syscall Interception:** Optional gVisor virtualization via `--runtime runsc`.

#### Engine 2: Native Linux Namespaces Engine (`SandboxType::Nsjail`)
* **Zero-Daemon Linux Kernel Namespaces:** Directly leverages Linux kernel namespaces (`PID`, `Mount`, `Network`, `UTS`, `IPC`) and `chroot`. Eliminates container daemons entirely, dropping invocation overhead to **~1ms–2ms**.
* **Cross-Platform macOS Bridge:** Runs natively on Linux, and seamlessly on macOS via an automated container shim (`scripts/nsjail_docker_shim.sh`) executing within an Ubuntu container without modifying broker code.
* **Kernel Hard Timeouts:** Enforces kernel-level execution deadlines via `nsjail -t <secs>`.

---

### 2.5 Security Hardening & Kernel Mechanics Deep-Dive

#### 1. The Shared Bind-Mount Leak & Remount Trap
* **The Vulnerability:** Previously, passing `--rw` caused any filesystem modification (e.g. `mkdir /secret_dir`, `touch /secret.txt`) to write directly to the host's `./rootfs` through the underlying bind mount, persisting files across jobs.
* **The Permission Trap:** Nsjail defaults to remounting the rootfs as Read-Only (`MS_RDONLY`). However, Nsjail also defaulted to spawning an unprivileged nested user namespace (`CLONE_NEWUSER`). The Linux kernel strictly forbids unprivileged processes inside a new user namespace from altering mount flags on mounts inherited from a parent namespace that it does not own (`Operation not permitted (exit 255)`). `--rw` had been added as a workaround, leaving the shared rootfs mutable.
* **The Architectural Fix (`--disable_clone_newuser` & Ephemeral `tmpfs`):**
  1. **Removed `--rw`:** Restored root immutability (`touch /hack` fails with `Read-only file system`).
  2. **Added `--disable_clone_newuser`:** Allows Nsjail to use its genuine container authority (`euid == 0`) to lock the rootfs as Read-Only (`MS_RDONLY`), before safely dropping privileges to an unprivileged user.
  3. **In-Memory Scratchpad (`tmpfs`):** Writable scratch space is strictly isolated to `/tmp` mounted via `tmpfs` inside each job's private Mount Namespace (`CLONE_NEWNS`). It lives purely in RAM and evaporates upon process termination.

#### 2. Resource Limiting Without Cgroups (POSIX Rlimits Fallback Engine)
* **The Nested Cgroup Challenge:** In containerized environments without nested cgroup v2 delegation, writing to `/sys/fs/cgroup/cgroup.subtree_control` fails with `EBUSY: Device or resource busy`.
* **The Rlimits Fallback:** When `enable_cgroups` is false, [`src/sandbox.rs`](src/sandbox.rs) enforces POSIX kernel limits via `setrlimit(2)`:
  * `--rlimit_as <mem_mb>`: Caps virtual memory address space (in MB) matching `--memory` (e.g. 128 MB). Memory allocation attacks (`bytearray(300MB)`) immediately fail with Python `MemoryError` without crashing the container via host OOM.
  * `--rlimit_nproc <pids_limit>`: Restricts maximum simultaneous processes/threads.
  * `--rlimit_fsize 16`: Caps single-file disk writes to 16 MB.
  * `--rlimit_core 0`: Disables core dump generation.
* **Anatomy of Fork Bomb Defense:**
  * Pipe-based shell fork bombs (`:(){ :|:& };:`) are neutralized immediately by Nsjail's default `RLIMIT_NOFILE = 32` (pipe file descriptor exhaustion).
  * Direct process fork bombs (`os.fork()`) are blocked by `--rlimit_nproc`.
  * `CLONE_NEWPID` lifecycle guarantees that all child processes are reaped on exit (`PIDs left: 0`).

#### 3. Linear Algebra Thread Clamping (OpenBLAS / NumPy Memory Defense)
* When NumPy initializes, OpenBLAS probes host CPU cores (e.g. 10 cores) and reserves ~32MB of virtual address space per core via `mmap()`, allocating 320MB+ of virtual memory during import alone. Under `--rlimit_as 128`, this triggered fatal `OpenBLAS error: Memory allocation still failed after 10 retries`.
* **Fix:** Injected thread-clamping environment variables directly into Nsjail:
  ```rust
  cmd.arg("-E").arg("OPENBLAS_NUM_THREADS=1")
     .arg("-E").arg("OMP_NUM_THREADS=1")
     .arg("-E").arg("MKL_NUM_THREADS=1")
     .arg("-E").arg("NUMEXPR_NUM_THREADS=1")
     .arg("-E").arg("VECLIB_MAXIMUM_THREADS=1");
  ```
  This guarantees single-threaded determinism, prevents CPU core thrashing, and eliminates virtual memory reservation spikes.

#### 4. Dynamic UID Partitioning (`RLIMIT_NPROC` Cross-Tenant Isolation)
* **The Problem:** The Linux kernel tracks `RLIMIT_NPROC` per real UID across the entire system (`current_user()->processes`). Because all jobs ran under UID 1000, concurrent executions shared the same 64-process counter, causing legitimate concurrent jobs to fail with `EAGAIN` (`Cannot fork`).
* **The Fix:** The sandbox dynamically derives a UID pool size from server concurrency settings:
  $$\text{uid\_pool\_size} = \max(\text{config.worker\_count} \times 4, 16)$$
* **Rotation Mechanics:** Each execution is assigned a distinct UID in round-robin fashion via `next_slot_id.fetch_add(1) % uid_pool_size` (`1000 .. 1000 + uid_pool_size`).
* **Safety Invariant:** A pre-flight check asserts `uid_pool_size >= worker_count` at startup, mathematically guaranteeing that concurrent worker threads never collide on the same Linux UID.

---

### 2.6 Result Storage, Pop-on-Poll & Dynamic Hardware Auto-Scaling
* **32-Shard Lock Striping ([`src/store.rs`](src/store.rs)):** Partitioned into 32 independent `RwLock<HashMap<String, JobResult>>` shards, eliminating lock contention between worker writes and poller reads.
* **DTO Projection & Pop-on-Poll:** Stores only execution output—never retaining duplicate copies of submitted `code` or `stdin` payloads. Completed results are popped (deleted from RAM) immediately upon delivery.
* **Dynamic Hardware Auto-Scaling ([`src/machine_config.rs`](src/machine_config.rs)):** Discovers host cores and container memory quotas at startup (`--auto`), automatically sizing worker pools, standby buffers, per-client concurrency caps, and lock shards.

---

## 3. Empirical Performance Benchmarks

### 3.1 Multi-Tenant Fairness Under Contention (128 Burst Requests)
Benchmarked against an asymmetric multi-tenant workload (6 clients, 128 burst requests: 85 High-Freq spammers, 33 Med-Freq, 10 Low-Freq legitimate users):

| Metric | Baseline (Single-Queue) | Current (Two-Queue + Admission Control) | Improvement |
| :--- | :---: | :---: | :---: |
| **Total Test Duration** | `31.20s` | **`13.14s`** | **58% faster** (2.37x speedup) |
| **System-Wide Average Wait** | `15,371.3 ms` | **`3,052.4 ms`** | **5.0x lower latency** |
| **Broker Throughput** | `4.10 req/s` | **`4.79 req/s`** | **+16.8% higher throughput** |
| **Spammer P95 Tail Latency** | `27,861 ms` | **`11,195 ms`** | **59.8% reduction** |
| **Legitimate Tenant Queue Wait** | `2,148.8 ms` | **`1,764.7 ms`** | **Zero starvation** |
| **Legitimate Tenant Success Rate**| `100% (10/10)` | **`100% (10/10)`** | **Protected from noisy neighbors** |

---

### 3.2 Pre-Warmed Pool Acceleration vs. On-Demand Cold Starts
| Metric | On-Demand Cold Starts (`docker run`) | Pre-Warmed Pool ("Bake and Burn") | Empirical Improvement |
| :--- | :---: | :---: | :---: |
| **Overall System Throughput** | `4.79 req/s` | **`10.79 req/s`** | **+125.3% Higher Throughput (2.25x)** |
| **Low-Frequency Client Turnaround** | `2,800.0 ms` | **`321.0 ms`** | **88.5% Latency Drop (8.7x faster)** |
| **Total Execution Duration** | `13.14s` | **`2.69s`** | **4.88x Faster Completion** |
| **Completion Rate** | `100%` | **`100% (29/29)`** | **Zero Failures / Zero Drops** |

---

### 3.3 Nsjail Linux Namespaces vs. Docker Benchmark (Up to 1,024 Concurrent Tenants)
Benchmarked under the [`max_stress.py`](max_stress.py) load harness across 8 to 1,024 concurrent tenants:

| Metric | Docker Sandbox Baseline | Nsjail Namespaces Sandbox | Empirical Improvement |
| :--- | :---: | :---: | :---: |
| **Peak Goodput (Micro Workload)** | `21.0 jobs/s` | **`92.3 jobs/s`** | **+339% (4.4x higher throughput)** |
| **Peak Goodput (Heavy Workload)** | `~17.2 jobs/s` | **`39.0 jobs/s`** | **+127% (2.26x higher throughput)** |
| **Per-Job Sandbox Dispatch Overhead** | `~15ms – 20ms` | **`~1ms – 2ms`** | **~10x faster process launch** |
| **Daemon Architecture** | `dockerd` + `containerd` + shims | **Zero-daemon (direct `execve`)** | **Eliminates socket IPC mutex contention** |
| **Max Concurrent Saturated Tenants** | `64 in-flight slots` | **`2,048 in-flight (1,024 tenants)`** | **Tested to 2,048 concurrent slots** |
| **Error / Drop Rate** | `0 errors` | **`0 errors / 0 drops`** | **100% completion across all runs** |

---

## 4. Future Engineering Roadmap

```
                                  [ Current Core Engine ]
                      (Asynchronous Broker • O(1) Scheduler • Nsjail Sandbox)
                                             │
         ┌───────────────────────────────────┼───────────────────────────────────┐
         ▼                                   ▼                                   ▼
[ Track 1: Multi-Node Clustering ]  [ Track 2: Commercial Agent Sandbox ]   [ Track 3: Autonomous Agent Harness ]
• Raft Consensus Control Plane      • Stateful Long-Lived Sessions          • SWE-bench Evaluation Harness
• gRPC Worker Fleet Orchestration   • Bi-directional WebSocket Streaming    • Automated Git Branch Checkpointing
• Consistent Hashing Routing        • Secure File I/O Endpoints             • Multi-Turn Tool Call Sandboxing
• Distributed Health Checks         • Python / TypeScript SDK Clients       • Deterministic Replay Engine
```

* **Track 1: Distributed Multi-Node Clustering:** Splitting into a stateless Ingress/Scheduling Coordinator and a fleet of bare-metal Linux worker nodes executing jobs via gRPC (`ExecuteJobStream`), backed by Raft consensus for high-availability.
* **Track 2: Commercial Agent Sandbox Infrastructure (E2B / Modal Alternative):** Long-lived stateful sessions (`SandboxSession`) with configurable TTL (e.g. 30 minutes), bi-directional WebSocket streaming with virtual PTY allocation (`openpty`), secure file upload/download REST endpoints, and ergonomic Python/TypeScript client SDKs.
* **Track 3: Autonomous Agentic Evaluation & Benchmarking Harness:** Micro-snapshots using OverlayFS/Btrfs for instantaneous sub-10ms rollbacks when evaluating coding models on SWE-bench, paired with tool execution telemetry and network replay mocking.

---

## 5. Wire Protocol Specification

The broker supports two interchangeable protocols on TCP port `7000`:

### 5.1 JSON Lines Protocol (`NDJSON`)
Ideal for programmatic SDKs and automated pipelines:
```json
// 1. Register to obtain an opaque secret_key
{"action": "REGISTER"}
{"status": "ok", "secret_key": "sk_9c8b1a2e4f3d4b5c8a7e6f5d4c3b2a10"}

// 2. Submit a Job
{"action": "SUBMIT", "secret_key": "sk_9c8b1a2e4f3d4b5c8a7e6f5d4c3b2a10", "language": "python", "code": "print(2**10)", "timeout_secs": 5}
{"status": "ok", "job_id": "a9844f25-82b5-4b36-a1a2-cb31a61c33f2"}

// 3. Poll for Result
{"action": "POLL", "secret_key": "sk_9c8b1a2e4f3d4b5c8a7e6f5d4c3b2a10", "job_id": "a9844f25-82b5-4b36-a1a2-cb31a61c33f2"}
{"status": "ok", "job_id": "a9844f25-82b5-4b36-a1a2-cb31a61c33f2", "result": {"status": "Done", "stdout": "1024\n", "stderr": "", "exit_code": 0}}
```

### 5.2 Redis-Style Text Protocol (for `nc` / `telnet`)
```text
REGISTER
+sk_9c8b1a2e4f3d4b5c8a7e6f5d4c3b2a10

SUBMIT sk_9c8b1a2e4f3d4b5c8a7e6f5d4c3b2a10 python print(2**10)
:a9844f25-82b5-4b36-a1a2-cb31a61c33f2

STATUS sk_9c8b1a2e4f3d4b5c8a7e6f5d4c3b2a10 a9844f25-82b5-4b36-a1a2-cb31a61c33f2
+Done

POLL sk_9c8b1a2e4f3d4b5c8a7e6f5d4c3b2a10 a9844f25-82b5-4b36-a1a2-cb31a61c33f2
+Done {"status":"Done","stdout":"1024\n","exit_code":0}
```

---

## 6. Build, Test & Run

### 6.1 Build Pre-Baked Sandbox Image
```bash
# Build custom image with NumPy, Pandas, SciPy, and precompiled .pyc bytecode
docker build -t distjob-python:latest .
```

### 6.2 Run Automated Test Suite
```bash
cargo test
# All 32 unit and integration tests run and pass cleanly
```

### 6.3 Security Hardening & Syscall Filtering
See [SECURITY.md](SECURITY.md) for a comprehensive breakdown of our multi-layered defense architecture, including immutable filesystems, in-memory `tmpfs` RAM scratchpads, dynamic UID partitioning, and Seccomp-BPF syscall filters.

### 6.3 Setting Up & Running with Nsjail Sandbox
```bash
# Setup nsjail-dev container on macOS / Linux
./scripts/setup_nsjail.sh

# Run broker with Nsjail and auto-scaling
cargo run --release -- --nsjail --auto --async
```

### 6.4 Launching Broker with Docker Sandbox
```bash
# Run broker with Docker pre-warmed pool and auto-scaling
cargo run --release -- --docker --auto --async
```

---

## 7. Sandbox Security Red Team Verification Suite

To verify that the Nsjail sandbox strictly isolates tenants against state leakage, privilege escalation, and resource exhaustion, execute the live verification suite inside the container:

```bash
docker exec nsjail-dev /bin/bash -c "
cd /workspace

echo '=== 1. Rootfs Read-Only Enforcement (Fails with Read-only filesystem) ==='
nsjail -Q --mode o --chroot /workspace/rootfs --disable_clone_newuser --user 1000 --group 1000 \
  --mount none:/tmp:tmpfs:size=67108864 -- /bin/touch /test_root.txt 2>&1

echo '=== 2. Cross-Tenant Scratchpad Isolation (Job A writes to /tmp, Job B cannot read) ==='
nsjail -Q --mode o --chroot /workspace/rootfs --disable_clone_newuser --user 1000 --group 1000 \
  --mount none:/tmp:tmpfs:size=67108864 -- /bin/sh -c 'echo secret_token > /tmp/secret.txt; cat /tmp/secret.txt'
nsjail -Q --mode o --chroot /workspace/rootfs --disable_clone_newuser --user 1000 --group 1000 \
  --mount none:/tmp:tmpfs:size=67108864 -- /bin/sh -c 'cat /tmp/secret.txt' 2>&1

echo '=== 3. Memory Ceiling Enforcement (rlimit_as catches allocation bombs) ==='
nsjail -Q --mode o --chroot /workspace/rootfs --disable_clone_newuser --user 1000 --group 1000 \
  --rlimit_as 128 --mount none:/tmp:tmpfs:size=67108864 \
  -- /usr/local/bin/python3 -c 'x = bytearray(300 * 1024 * 1024)' 2>&1

echo '=== 4. Fork Bomb Containment (rlimit_nproc blocks process exhaustion) ==='
nsjail -Q --mode o --chroot /workspace/rootfs --disable_clone_newuser --user 1000 --group 1000 \
  --rlimit_nproc 16 --mount none:/tmp:tmpfs:size=67108864 \
  -- /bin/sh -c 'for i in \$(seq 1 30); do /bin/sleep 5 & done; wait' 2>&1

echo '=== 5. Non-Root Execution Check (Drops to UID/GID 1000) ==='
nsjail -Q --mode o --chroot /workspace/rootfs --disable_clone_newuser --user 1000 --group 1000 \
  -- /bin/sh -c 'id'
"
```

---

## 8. High-Throughput Saturation Stress Testing (`max_stress.py`)

[`max_stress.py`](max_stress.py) is a specialized benchmark harness engineered to push the broker to maximum saturation with negligible generator CPU overhead (< 4% of a single CPU core).

```bash
# Benchmark Nsjail Sandbox with 16 tenants (32 concurrent slots) for 15 seconds
python3 max_stress.py --clients 16 --duration 15 --workload micro

# Benchmark Docker Sandbox
cargo run --release -- --auto --async
python3 max_stress.py --clients 16 --duration 15 --workload micro
```

Sample Section-Wise Latency Output:
```text
================================================================================
                    MAX STRESS BENCHMARK RESULTS
================================================================================
  Test Duration:       5.32 s
  Concurrent Clients:  16 tenants (x 2 in-flight slots = 32 concurrent)
  Workload Profile:    MICRO
--------------------------------------------------------------------------------
  Total Submitted:     469
  Total Completed:     469 (88.2 jobs/s goodput)
  Admission Rejections:0
  Execution Errors:    0
--------------------------------------------------------------------------------
  SECTION-WISE LATENCY BREAKDOWN:
  Metric                          Avg      p50      p90      p95      p99      Max
  ----------------------------------------------------------------------------
  Queue Latency (Wait)         220.5ms   226.0ms   284.0ms   308.0ms   331.0ms   398.0ms
  Execution Latency (Run)      111.6ms   118.0ms   143.0ms   147.0ms   170.0ms   190.0ms
  Server Total (Q + Exec)      332.1ms   332.0ms   401.0ms   421.0ms   471.0ms   494.0ms
  Client Turnaround (E2E)      353.2ms   366.2ms   410.5ms   447.7ms   490.0ms   528.4ms
================================================================================
```

---

## 9. Local Testing Workbench GUI (`testing_gui/`)
```bash
# Launch the zero-dependency HTTP-to-TCP testing workbench on http://127.0.0.1:8080
python3 testing_gui/app.py --port 8080 --broker-host 127.0.0.1 --broker-port 7000
```
Open **[http://127.0.0.1:8080](http://127.0.0.1:8080)** to interactively manage persistent TCP sockets, test registration guards, submit jobs with custom padding, and inspect live `STATS` and wire transcripts.
