# Sandboxed Job Execution Broker (v2)

[![Rust](https://img.shields.io/badge/rust-1.75%2B-orange.svg)](https://www.rust-lang.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Tokio](https://img.shields.io/badge/async-tokio-blueviolet.svg)](https://tokio.rs)
[![Security: Hardened](https://img.shields.io/badge/security-namespaces%20%2B%20seccomp--bpf%20%2B%20rlimits-brightgreen.svg)]()

A high-performance, asynchronous, multi-tenant sandboxed code execution broker built from scratch in Rust.

Clients connect over TCP to submit untrusted scripts (such as Python or Shell). The broker decouples sub-millisecond network ingestion from execution workers using a custom $O(1)$ fair scheduler, authenticates tenants through an L1/L2 Redis caching hierarchy, and dispatches jobs into three pluggable hardened sandboxes: a **pre-warmed Copy-on-Write Python Zygote (`186 jobs/s` on NumPy workloads)**, **native Linux kernel namespaces via Nsjail**, or **pre-warmed Docker standby pools**.

---

### Key Capabilities at a Glance

* **Hardened Python Zygote Sandbox (`--zygote`):** Pre-warms Python + NumPy with `gc.freeze()` inside an airgapped `CLONE_NEWNET` + `MS_RDONLY` chroot and forks per-job children via raw `SYS_clone` (`CLONE_NEWPID/NS/IPC/UTS`), fresh `tmpfs`, dynamic UID drop, PRNG re-seeding, and Seccomp-BPF—achieving **156.4 jobs/s sustained over 120s** (**13.15× faster than Docker**, **8.10× faster than Nsjail**).
* **Opt-In Horizontal Autoscaling Cluster (`cluster/` + `src/bin/autoscaler.rs`):** Scales **1 to 5 native-Linux Zygote broker nodes** (`2 CPU` each) running in **L7 HTTP/1.1 mode (`--http`)** behind **HAProxy (`mode http`, `balance leastconn`, `option http-server-close`)** for **0% TCP connection pinning**, backed by **shared Redis (`DB 1` L2 Auth + `IP:port` guard, `DB 2` `ResultStore` + `orphan_jobs`)** and a **parallel, lock-free CAS-guarded Rust autoscaler** (`[AtomicU8; 5]`, `1 → 5` scale-up in **~0.5–0.75s**, cooldown-exempt ~1ms mid-drain spike rescue, and **0 dropped jobs**).
* **Sub-2ms Native Linux Sandboxing (`--nsjail`):** Communicates directly with native Linux kernel namespaces (`PID`, `Mount`, `Network`, `UTS`, `IPC`), `chroot` isolation, and Kafel Seccomp-BPF policies (`policies/sandbox.policy`) via Nsjail, bypassing container runtime daemon overhead.
* **Seccomp-BPF Syscall Filtering:** Blocks high-risk kernel attack surfaces (`unshare`, `ptrace`, `bpf`, `keyctl`, `process_vm_readv`, `process_vm_writev`) with `EPERM (errno 1)` across both Nsjail (Kafel) and Zygote (native C BPF), defeating nested user-namespace LPEs and self-tracing exploits.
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

The system decouples network ingestion, two-tier authentication, multi-tenant scheduling, isolated sandbox execution, result retention, and multi-node horizontal autoscaling into independent subsystems.

### 1.1 Request Lifecycle: Ingress, Two-Tier Auth & O(1) Fair Scheduling

```mermaid
flowchart LR
    Clients["Multi-Tenant Clients\n(TCP :7000)"] --> Ingress["TCP Listener\n(Tokio Async / Sync)"]
    Ingress --> Auth{"Two-Tier Auth\nSHA-256(secret_key)"}

    Auth <-->|"Sub-us Hit"| L1["L1 Heap Cache\n(32-Shard RwLock, 25 polls/s)"]
    L1 <-->|"Miss / Probation"| L2["L2 Redis (DB 1)\nauth:hash & penalty:hash"]

    Auth -->|"Unauthorized / Quota"| Reject["Fast-Fail Error"]
    Auth -->|"SUBMIT"| Gate{"Admission Control\nqueued < cap * mult"}
    Gate -->|"Saturated"| Reject
    Gate -->|"Admitted"| Sched["Two-Queue O(1) Scheduler\ndispatchable_queue + waiting_queue"]

    Sched -->|"O(1) Pop"| Workers["Worker Pool (1..N)"]
    Workers -->|"Execute"| Sandbox["Sandbox Engine\n(Zygote / Nsjail / Docker)"]
    Sandbox -->|"Write Outcome"| Store["ResultStore\n(32-Shard RAM or Redis DB 2)"]
    Workers -.->|"on_job_completed\nO(1) Promote"| Sched

    Auth -->|"POLL / STATUS"| AuthZ{"Ownership Check\nclient_id == key_hash"}
    AuthZ -->|"Pop-on-Poll"| Store
```

### 1.2 Pluggable Sandbox Execution Engines (`Sandbox` Trait)

Workers invoke any of three interchangeable isolation backends through a single `Sandbox` trait:

```mermaid
flowchart TD
    Worker["Worker Thread"] --> Trait{"Sandbox Trait"}

    Trait -->|--docker| Docker["Engine A: Docker Standby Pool"]
    Docker --> D1["Bake-and-Burn Pre-Warmed Containers (<20ms)"]
    D1 --> D2["Airgapped (--network none) + Read-Only Rootfs + 64MB tmpfs"]
    D2 --> D3["cgroups (128MB / 0.5 CPU / 64 PIDs) + Optional gVisor"]

    Trait -->|--nsjail| Nsjail["Engine B: Native Linux Namespaces (Nsjail)"]
    Nsjail --> N1["PID, Mount, Net, IPC, UTS Namespaces + MS_RDONLY chroot"]
    N1 --> N2["Ephemeral RAM tmpfs + Dynamic UID Pool + POSIX rlimits"]
    N2 --> N3["Kafel Seccomp-BPF (policies/sandbox.policy) + BLAS Thread Clamp"]

    Trait -->|--zygote| Zygote["Engine C: Hardened Python Zygote (CoW Forking)"]
    Zygote --> Z1["Static Airgap (CLONE_NEWNET + MS_RDONLY) + Pre-Warmed NumPy + gc.freeze()"]
    Z1 --> Z2["Per-Job SYS_clone (PID=1, NS, IPC, UTS) + FD Hygiene + Fresh 64MB tmpfs"]
    Z2 --> Z3["Dynamic UID Drop + PRNG Re-Seed + Native C Seccomp-BPF (EPERM)"]
```

### 1.3 Multi-Node Horizontal Autoscaling & Zero-Drop Orphan Handoff

When deployed in opt-in cluster mode (`cluster/` + `src/bin/autoscaler.rs`), 1–5 resource-capped (`2 CPU`) broker containers run behind HAProxy with shared Redis state and lock-free parallel scaling:

```mermaid
flowchart LR
    Clients["HTTP/1.1 Keep-Alive Clients"] --> HAProxy["HAProxy L7 HTTP (:7000)\nbalance leastconn + forwardfor"]

    subgraph Fleet["Docker Cluster (1..5 Brokers, --http, 2 CPU each)"]
        B1["broker-1 (READY)\nZygote + :9091"]
        B2["broker-2..5 (READY / DRAINING)\nZygote + :9092..9095"]
    end

    HAProxy -->|"Per-Request L7\n(0% Pinning)"| B1
    HAProxy -->|"Per-Request L7\n(0% Pinning)"| B2

    subgraph SharedRedis["Shared Redis"]
        R1["DB 1: L2 Auth + IP:port Guard"]
        R2["DB 2: Shared ResultStore"]
        R3["DB 2: orphan_jobs Queue"]
    end

    B1 <--> R1 & R2
    B2 <--> R1 & R2
    B2 -->|"POST /drain:\nForward late SUBMITs"| R3
    R3 -->|"LPOP Adopt &\nExecute"| B1

    subgraph Scaler["Rust Autoscaler (src/bin/autoscaler.rs)"]
        Obs["Observer Thread (2s tick)\n/metrics + HAProxy show stat"]
        Shield["SafetyShield + Proportional Jump\ndesired = ceil(demand / cap)"]
        CAS["Lock-Free [AtomicU8; 5] CAS\nSTOPPED / STARTING / READY / DRAINING"]
        Act["Parallel Boot & Drain Threads\n+ Cooldown-Exempt ~1ms Rescue"]
    end

    Obs --> Shield --> CAS --> Act
    Act -->|"ready / drain / maint (:9999)"| HAProxy
    Act -->|"docker compose up / stop\n+ POST /drain / /undrain"| Fleet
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

> **Scope Note:** All benchmarks in Sections 3 and 8 were executed in **single-node mode with unrestricted access to all host / Docker VM CPU cores** (`--auto`), unlike the opt-in multi-node autoscaling cluster in Section 6.7 where each broker container is explicitly capped at `2.0` CPU cores for elastic resource containment.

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
# All 35 unit and integration tests run and pass cleanly
```

### 6.3 Security Hardening & Syscall Filtering
See [SECURITY.md](SECURITY.md) for a comprehensive breakdown of our multi-layered defense architecture, including immutable filesystems, in-memory `tmpfs` RAM scratchpads, dynamic UID partitioning, Seccomp-BPF syscall filters, and the hardened Zygote adversarial test results.

### 6.4 Setting Up & Running with Nsjail Sandbox
```bash
# Setup nsjail-dev container on macOS / Linux
./scripts/setup_nsjail.sh

# Run broker with Nsjail and auto-scaling
cargo run --release -- --nsjail --auto --async
```

### 6.5 Launching Broker with Hardened Zygote Sandbox (`--zygote`)
```bash
# 1. Compile the Zygote C lockdown library & launcher (once)
./zygote/build.sh

# 2. Run broker with pre-warmed Copy-on-Write Python Zygote + auto-scaling
cargo run --release -- --zygote --auto --async
```

### 6.6 Launching Broker with Docker Sandbox
```bash
# Run broker with Docker pre-warmed pool and auto-scaling
cargo run --release -- --docker --auto --async
```

### 6.7 Running the Opt-In 5-Node Horizontal Autoscaling Cluster (`cluster/` + `src/bin/autoscaler.rs`)

For multi-node horizontal scaling, the broker supports opt-in **L7 HTTP/1.1 REST ingress** (`--http`, while single-node runs default to raw TCP for benchmarking), **shared Redis `ResultStore`** (`--redis-store` / `--redis-store-url redis://redis:6379/2`), and an HTTP **control & observability endpoint** (`--metrics-port 9090` serving `GET /health`, `GET /metrics`, `POST /drain`, and `POST /undrain`), orchestrated behind **HAProxy L7** (`mode http`, `balance leastconn`, `option http-server-close`, `option forwardfor`, `X-Client-Port`, Runtime Admin API on `127.0.0.1:9999`):

```bash
# 1. Compile native Linux broker + Zygote C binaries & build distjob-broker:latest
./cluster/build_broker.sh

# 2. Build the parallel CAS-guarded Rust autoscaler
cargo build --release --bin autoscaler

# 3. Boot minimal cluster (redis + broker-1 + haproxy) & start the Rust autoscaler (1..5 nodes)
./target/release/autoscaler --boot --cluster-port 7000 --min-nodes 1 --max-nodes 5

# 4. Run the progressive 6-wave autoscaler, traffic & latency benchmark (generates 5-panel PNG plot)
python3 -u benchmarks/benchmark_autoscaler_waves.py --wave-scale 0.8 --peak-clients 24 --hf-pollers 6 --hf-poll-ms 25

# 5. Shut down the entire cluster cleanly when finished
docker compose -f cluster/docker-compose.cluster.yml down
```

* **L7 HTTP/1.1 Ingress (`src/http_ingress.rs`, `--http`):** Exposes `POST /v1/register`, `POST /v1/jobs`, `GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/status`, and `GET /health` with HTTP/1.1 keep-alive, `X-Cache-Status: L1-HIT | L2-MISS` telemetry headers, and a cluster-wide Redis `IP:port` registration guard (`X-Forwarded-For` + `X-Client-Port`) that prevents single-connection key minting without blocking shared institutional NAT IPs. Switching HAProxy from L4 `mode tcp` to L7 `mode http` eliminated connection pinning completely, boosting Wave 4/5 peak throughput by **2.5×** with even 5-way load balance across `broker-1..5`.
* **Non-Blocking Observer + Parallel CAS Actuators (`src/bin/autoscaler.rs`):** Decouples the 2-second Observer loop from slow Docker boots and up-to-65s graceful drains by spawning dedicated background threads coordinated through a lock-free `[AtomicU8; 5]` state machine (`STOPPED / STARTING / READY / DRAINING`) with `compare_exchange` (CAS) guards.
* **Proportional Jump Scaling, `SafetyShield` & Cooldown-Exempt Spike Rescue:** Computes `desired = ceil((in_flight + queued) / per_node_capacity)` against `effective = count(STARTING | READY)` so parallel `1 → 5` jumps never overshoot, filtered through deterministic bounds, cooldowns, anti-idle/anti-queue vetoes, and low-load hysteresis. Sudden bursts during scale-down bypass cooldown to rescue warm `DRAINING` nodes back to `READY` in ~1ms via `CAS(DRAINING → READY)` + `POST /undrain`.
* **Zero-Drop Orphan Handoff:** During scale-down, `POST /drain` causes draining brokers to accept late `POST /v1/jobs` submissions and forward them to Redis `orphan_jobs`, where healthy peer brokers adopt and execute them transparently (results written to shared Redis `DB 2`).
* **Verified Live 6-Wave Performance (`benchmarks/benchmark_autoscaler_waves.py`):** **3,256 / 3,256 jobs succeeded (100.00%, 0 dropped)** across 6 progressive load waves + 12,470 genuine & high-frequency polls; parallel `1 → 5` scale-up in **0.54–0.75s**, parallel `5 → 1` drain in **3.3–3.5s**, **57/57 drain-window jobs completed**, and ground-truth `X-Cache-Status` L1→L2 Redis lookup penalty of **`+0.04ms` avg** (`0.92ms` L1-HIT vs. `0.96ms` L2-MISS across 3,420 cross-node misses).

![Progressive Wave Autoscaling & Latency Response](benchmarks/autoscaler_wave_response.png)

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

## 8. Performance Benchmarks & Cross-Engine Comparison

### 8.1 Sustained 120s Head-to-Head Benchmark (`benchmarks/compare_sandboxes.py`)

All three sandbox engines (`--docker`, `--nsjail`, `--zygote`) were benchmarked back-to-back on an identical 6-category Python workload suite for **120 seconds per engine** (6 minutes total).

#### Exact Test Constraints & Environment
* **Topology & CPU Allocation:** **Single-node broker with unrestricted access to all host / Docker VM CPU cores** (not resource-capped per container like the 2-CPU-core-per-node autoscaling cluster in Section 6.7).
* **Command:** `python3 -u benchmarks/compare_sandboxes.py --modes docker,nsjail,zygote --clients 16 --in-flight 2 --duration 120`
* **Broker Configuration:** Release binary (`cargo build --release`), `--async` (Tokio event loop), `--auto` hardware auto-scaling.
* **Concurrency & Duration:** `16` concurrent authenticated tenants × `2` in-flight slots = **`32` concurrent jobs** sustained continuously for **`120 seconds`** per engine.
* **Host Environment:** Apple Silicon macOS (ARM64) running the Rust broker natively on host; `--docker` uses pre-warmed Docker Desktop containers (`distjob-python:latest`), while `--nsjail` and `--zygote` execute inside the Linux `nsjail-dev` Docker Desktop container. *(Native Linux hosts avoid the macOS VM boundary entirely.)*
* **Security & Resource Limits Enforced on Every Job:**
  * Airgapped network (`--network none` / `CLONE_NEWNET`), strictly read-only rootfs (`MS_RDONLY`), private ephemeral 64MB `/tmp` `tmpfs`, `pids_limit = 64` (`RLIMIT_NPROC`), dynamic per-slot UID isolation, `RLIMIT_FSIZE = 16MB`, `RLIMIT_CORE = 0`, `OPENBLAS/OMP/MKL_NUM_THREADS=1`, and Seccomp-BPF blocking `unshare`, `ptrace`, `bpf`, `keyctl`, `process_vm_readv`, `process_vm_writev` (128MB `RLIMIT_AS` on Docker/Nsjail; 256MB `RLIMIT_AS` on Zygote to accommodate shared CoW NumPy mappings).
* **Workloads (Equal Round-Robin Mix of 6 Realistic Categories):**
  1. `cpu_burner`: Prime sieve up to 40,000 + modular exponentiation loop (`pow(p, 3, 10^9+7)`).
  2. `meaningful_work`: 1,200-record JSON serialization/deserialization + regex parsing + aggregation.
  3. `huge_matmul`: Dense `250 × 250` NumPy `int64` matrix multiplication (`A @ B`, 15.6M MACs) + trace & sum.
  4. `heavy_imports`: Multi-module import stress (`numpy`, `math`, `json`, `re`, `collections`, `itertools`, `functools`, `statistics`, `hashlib`, `heapq`) + stats & SHA-256 pipeline.
  5. `leetcode_dijkstra`: High-constraint Dijkstra shortest path (`N = 2,000` nodes, `E = 10,000` edges).
  6. `leetcode_lis_dp`: High-constraint $O(N \log N)$ Longest Increasing Subsequence DP (`N = 50,000`).

#### Head-to-Head Results (120s Sustained per Engine — 22,591 Total Jobs, 0 Errors)

| Engine | Completed (120s) | Goodput | Speedup | Success % | Avg Queue Wait | Avg Exec | p50 Exec | p95 Exec | p99 Exec |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Docker (`--docker`)** | 1,463 | 11.90 jobs/s | 1.00× | 100.00% | 1,722.9 ms | 837.7 ms | 605.0 ms | 1,766.0 ms | 2,041.0 ms |
| **Nsjail (`--nsjail`)** | 2,337 | 19.31 jobs/s | 1.62× | 100.00% | 1,034.4 ms | 516.1 ms | 540.0 ms | 1,111.0 ms | 1,207.0 ms |
| **Zygote (`--zygote`)** | **18,791** | **156.42 jobs/s** | **13.15×** | **100.00%** | **69.1 ms** | **63.3 ms** | **62.0 ms** | **82.0 ms** | **97.0 ms** |

#### Per-Workload Average Execution Latency Breakdown

| Workload Category | Docker Avg Exec | Nsjail Avg Exec | Zygote Avg Exec | Zygote Speedup vs Docker |
| :--- | :---: | :---: | :---: | :---: |
| **`cpu_burner`** | 740.1 ms | 362.2 ms | **57.7 ms** | **12.8×** |
| **`meaningful_work`** | 727.4 ms | 408.6 ms | **58.6 ms** | **12.4×** |
| **`huge_matmul` (250×250)** | 999.0 ms | 786.1 ms | **64.4 ms** | **15.5×** |
| **`heavy_imports`** | 964.8 ms | 763.6 ms | **60.3 ms** | **16.0×** |
| **`leetcode_dijkstra` (2k/10k)** | 810.2 ms | 381.3 ms | **64.6 ms** | **12.5×** |
| **`leetcode_lis_dp` (50k)** | 784.0 ms | 391.6 ms | **74.3 ms** | **10.6×** |

---

### 8.2 Saturation Stress Testing (`max_stress.py`)

[`max_stress.py`](max_stress.py) is a specialized benchmark harness engineered to push a running broker to maximum saturation with negligible generator CPU overhead (< 10% of a single CPU core).

| Sandbox Mode | Workload Profile | Exact `max_stress.py` Command | Goodput | Avg Exec Latency | p50 Exec | p99 Exec | Errors / Rejections |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **Hardened Zygote (`--zygote`)** | **`heavy`** *(100% Python: 100×100 NumPy trace, prime sieve to 8,000, 300k sum loop)* | `python3 max_stress.py --clients 16 --in-flight 2 --duration 5 --workload heavy --no-log` | **186.0 jobs/s** | **52.7 ms** | 51.0 ms | 87.0 ms | 0 / 0 |
| **Hardened Zygote (`--zygote`)** | **`heavy`** *(100% Python + NumPy, 32 tenants / 64 concurrent slots, logging enabled)* | `python3 max_stress.py --duration 5 --workload heavy` | **183.5 jobs/s** | **53.4 ms** | 52.0 ms | 85.0 ms | 0 / 0 |
| **Hardened Zygote (`--zygote`)** | **`micro`** *(75% Python, 25% `sh` fallback to Nsjail)* | `python3 max_stress.py --clients 16 --in-flight 2 --duration 5 --workload micro --no-log` | **157.5 jobs/s** | **62.4 ms** | 61.0 ms | 97.0 ms | 0 / 0 |
| **Nsjail (`--nsjail`)** | **`micro`** *(75% Python, 25% `sh`)* | `python3 max_stress.py --clients 16 --in-flight 2 --duration 5 --workload micro` | **88.2 jobs/s** | **111.6 ms** | 118.0 ms | 170.0 ms | 0 / 0 |

> **Why `heavy` (186.0 jobs/s) outperforms `micro` (157.5 jobs/s) on `--zygote`:** `micro` includes 25% `sh` shell scripts that fall back to `NsjailSandbox` (`docker exec nsjail`), whereas `heavy` is 100% Python + NumPy and executes exclusively through the pre-warmed Copy-on-Write Zygote (~2.1× faster than `--nsjail`).

### 8.3 Running the Benchmarks

```bash
# Benchmark Hardened Zygote (pure Python + NumPy heavy workload)
cargo run --release -- --zygote --auto --async
python3 max_stress.py --clients 16 --in-flight 2 --duration 5 --workload heavy --no-log

# Benchmark Nsjail Sandbox with 16 tenants (32 concurrent slots) for 15 seconds
cargo run --release -- --nsjail --auto --async
python3 max_stress.py --clients 16 --duration 15 --workload micro

# Benchmark Docker Sandbox
cargo run --release -- --docker --auto --async
python3 max_stress.py --clients 16 --duration 15 --workload micro
```

Sample Section-Wise Latency Output (`--zygote --auto --async`, `heavy` workload):
```text
================================================================================
                    MAX STRESS BENCHMARK RESULTS
================================================================================
  Test Duration:       5.16 s
  Concurrent Clients:  16 tenants (x 2 in-flight slots = 32 concurrent)
  Workload Profile:    HEAVY
--------------------------------------------------------------------------------
  Total Submitted:     960
  Total Completed:     960 (186.0 jobs/s goodput)
  Admission Rejections:0
  Execution Errors:    0
--------------------------------------------------------------------------------
  SECTION-WISE LATENCY BREAKDOWN:
  Metric                          Avg      p50      p90      p95      p99      Max
  ----------------------------------------------------------------------------
  Queue Latency (Wait)          95.4ms    96.0ms   122.0ms   131.0ms   147.0ms   190.0ms
  Execution Latency (Run)       52.7ms    51.0ms    65.0ms    72.0ms    87.0ms   111.0ms
  Server Total (Q + Exec)      148.1ms   146.0ms   180.0ms   190.0ms   213.0ms   244.0ms
  Client Turnaround (E2E)      169.5ms   165.6ms   206.8ms   208.1ms   247.1ms   251.4ms
================================================================================
```

---

## 9. Local Testing Workbench GUI (`testing_gui/`)
```bash
# Launch the zero-dependency HTTP-to-TCP testing workbench on http://127.0.0.1:8080
python3 testing_gui/app.py --port 8080 --broker-host 127.0.0.1 --broker-port 7000
```
Open **[http://127.0.0.1:8080](http://127.0.0.1:8080)** to interactively manage persistent TCP sockets, test registration guards, submit jobs with custom padding, and inspect live `STATS` and wire transcripts.
