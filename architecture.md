# Sandboxed Job Execution Broker (v2) — Architectural Blueprint & Technical Specification

---

## 1. Executive Summary & Problem Formulation

### 1.1 The Remote Code Execution (RCE) Challenge
Executing untrusted, user-submitted code in a multi-tenant cloud environment is one of the most demanding problems in computer systems. Systems such as **Judge0, LeetCode, HackerRank, AWS Lambda, Google Cloud Run, Modal, and E2B** must accept arbitrary source code from untrusted clients and execute it safely, deterministically, quickly, and fairly.

Building a production-grade execution broker requires resolving five competing engineering tensions:
1. **Host Security & Blast-Radius Containment:** Malicious code will attempt fork bombs, memory exhaustion, network exfiltration, kernel privilege escalation, filesystem tampering, and container breakout. The host must remain strictly isolated.
2. **Deterministic Multi-Tenant Fairness (Noisy Neighbor Defense):** A high-frequency or misbehaving client submitting thousands of long-running jobs must never starve legitimate, low-volume users sharing the same compute infrastructure.
3. **Low-Latency Dispatch vs. Cold-Start Overhead:** Standard container creation (`docker run`) introduces 300ms–600ms of startup overhead per execution due to container engine daemon communication, shim setup, and virtual network configuration. Sandboxing mechanisms must minimize invocation overhead without sacrificing isolation depth.
4. **Asynchronous Ingress Decoupling:** Job execution duration is inherently non-deterministic, varying from milliseconds to several minutes. Ingress network connections must never block synchronously on worker execution, and client network polling must not degrade compute throughput.
5. **Zero Cross-Tenant State Persistence:** No execution environment may retain mutable state, environment variables, disk artifacts, or memory pages that could be read or manipulated by subsequent or concurrent jobs executed on the same node.

---

### 1.2 The Evolution from v1 (`DispatchLite`) to v2.2

The system evolved through distinct architectural iterations to overcome real-world bottlenecks:

```
[ v1: DispatchLite ] 
  • Global Mutex on Single Queue (Thread Starvation)
  • Host subprocess.run(shell=True) (Zero Security)
  • Unauthenticated Ingress (Spoofing & Snooping)
  • No Concurrency Caps (Spammer Starvation)
  • Memory Leaks (Lingering "Running" states)
           │
           ▼
[ v2.0: Docker "Bake and Burn" Standby Pool ]
  • Two-Queue O(1) Fair Scheduler (dispatchable vs. waiting)
  • Dynamic Admission Gate (Queue Multiplier Backpressure)
  • Pre-Warmed Docker Container Pool (Startup dropped from 500ms to < 20ms)
  • Ahead-of-Time (AOT) Bytecode Compilation (3x faster scientific imports)
  • Two-Tier Auth: L1 Heap Cache (<1µs) + L2 Redis Database 1 (TTL Demotion)
  • 32-Shard Lock-Striped ResultStore + Pop-on-Poll Memory Reclamation
  • Dual Networking: Sync Thread-per-Connection + Async Tokio Reactor (C10K)
           │
           ▼
[ v2.1: Native Linux Namespaces Engine (Nsjail) ]
  • Daemon-less Kernel Namespace Sandboxing (PID, Mount, Net, IPC, UTS)
  • Sub-2ms Invocation Latency (Bypasses dockerd/containerd entirely)
  • Scaled to 1,024 Concurrent Tenants / 2,048 In-Flight Slots (92.3 jobs/sec peak)
           │
           ▼
[ v2.2: Hardened Kernel Isolation & POSIX Rlimits Engine (Current) ]
  • Diagnosed and eliminated Shared Bind-Mount Mutable Leak (--rw)
  • Applied --disable_clone_newuser to enable clean MS_RDONLY remounts
  • Built In-Memory Ephemeral tmpfs (CLONE_NEWNS) Evaporating on Process Exit
  • Engineered POSIX rlimits Fallback Engine (--rlimit_as, --rlimit_nproc, --rlimit_fsize)
  • Linear Algebra Thread Clamping (OPENBLAS/OMP/MKL RLIMIT_AS defense)
  • Dynamic UID Partitioning ((worker_count * 4).max(16)) isolating RLIMIT_NPROC
  • Pre-Flight Invariant Validation & Automated Red-Team Verification Suite
  • Seccomp-BPF Syscall Filtering via Kafel (policies/sandbox.policy)
  • Hardened Python Zygote Sandbox (zygote/) with Copy-on-Write Forking,
    Static CLONE_NEWNET, Per-Child SYS_clone Namespaces, FD Hygiene,
    PRNG Re-Seeding, Native Seccomp-BPF & 8/8 Adversarial Torture Suite (186 jobs/s)
```

---

## 2. High-Level Architecture & End-to-End Flow

The architecture strictly decouples network ingestion, two-tier tenant authentication, multi-tenant scheduling, execution sandboxing, and result retention into independent, lock-minimized subsystems:

```mermaid
flowchart TD
    subgraph Clients["Multi-Tenant Traffic (TCP Port 7000)"]
        CA["Tenant A (High-Frequency Spammer)"]
        CB["Tenant B (Legitimate Low-Frequency)"]
        CC["Tenant C (Interactive Client / REPL)"]
    end

    subgraph Server["Broker Server Layer (Dual Connection Models)"]
        TCP["TCP Listener (Port 7000)"]
        ConnLayer["Sync OS Threads (src/server.rs)<br/>OR Async Tokio Green Tasks (src/server_async.rs)"]
        Proto["Protocol Parser (JSON Lines / Text Mode)"]
    end

    subgraph AuthLayer["Two-Tier Auth, Ownership & Poll Rate Limiter (src/auth.rs)"]
        AuthGate{"Verify SHA-256(secret_key)<br/>&amp; Enforce Poll Quota (25/s)"}
        L1["L1 Cache (In-Process Heap)<br/>• 32-Shard RwLock HashMap<br/>• Max Cap: 10,000 | TTL: 120s<br/>• Tracks polls_in_window &amp; strikes"]
        L2["L2 Cache (Redis Logical DB 1)<br/>• auth:&lt;key_hash&gt; (TTL 3600s)<br/>• penalty:&lt;key_hash&gt; (TTL 60s)<br/>• Single-RTT MGET on L1 miss"]
        AuthReject["Fast-Fail: -ERR Unauthorized /<br/>Poll rate limit exceeded (L1 Eviction)"]
    end

    subgraph Admission["Dynamic Admission Gate"]
        Gate{"Per-Client Queue Limit Check<br/>queued &lt; (in_flight_cap * multiplier)"}
        Reject["Fast-Fail: -ERR Rate limit exceeded<br/>(Returns immediately; 0 worker cost)"]
    end

    subgraph Scheduling["Two-Queue O(1) Fair Scheduler"]
        DQ["dispatchable_queue (VecDeque)<br/>in_flight &lt; cap<br/>• O(1) Instant Worker Pop<br/>• Round-Robin Inter-Tenant Fairness"]
        WQ["waiting_queue (HashSet)<br/>in_flight &gt;= cap (Saturated)<br/>• 0% Worker Scan Overhead<br/>• Promoted on completion in O(1)"]
        PerClientQ["Per-Client Isolated FIFO Queues<br/>client_queues: HashMap[key_hash, VecDeque[Job]]"]
    end

    subgraph Workers["Worker Pool (Fixed-Size)"]
        W1["Worker Thread 1"]
        W2["Worker Thread 2"]
        WN["Worker Thread N"]
    end

    subgraph SandboxEnv["Tri-Engine Sandboxed Execution Layer (Pluggable via Sandbox Trait)"]
        subgraph DockerGVisor["Engine 1: Docker + Standby Pool + gVisor"]
            S1["--network none (Air-gapped isolation)"]
            S2["--memory 128m --cpus 0.5 (cgroups caps)"]
            S3["--pids-limit 64 (Fork-bomb defense)"]
            S4["--read-only rootfs + 64m tmpfs quota"]
            S5["Pre-warmed Bake-and-Burn pool (sub-20ms)"]
            S6["--runtime runsc (gVisor syscall virtualization)"]
        end
        subgraph NsjailEngine["Engine 2: Native Linux Namespaces (Nsjail)"]
            N1["Namespaces: PID, Mount, Net, UTS, IPC"]
            N2["MS_RDONLY Rootfs (--disable_clone_newuser)"]
            N3["Ephemeral tmpfs /tmp in CLONE_NEWNS"]
            N4["Dynamic UID Partitioning: (worker_count * 4).max(16)"]
            N5["POSIX rlimits Fallback (RLIMIT_AS/NPROC/FSIZE/CORE)"]
            N6["Kafel Seccomp-BPF Policy (policies/sandbox.policy)"]
            N7["Thread Clamping: OPENBLAS/OMP/MKL_NUM_THREADS=1"]
        end
        subgraph ZygoteEngine["Engine 3: Hardened Python Zygote (CoW Forking)"]
            Z1["Static Airgap: CLONE_NEWNET + MS_RDONLY chroot"]
            Z2["Pre-Warmed Python + NumPy + gc.freeze()"]
            Z3["Single-Threaded Selector Loop + SIGCHLD Self-Pipe"]
            Z4["Per-Job SYS_clone: PID=1 + NS + IPC + UTS"]
            Z5["FD Hygiene + MS_PRIVATE + Detach /mnt + tmpfs"]
            Z6["rlimits + Dynamic UID Drop + PRNG Re-Seed + Seccomp-BPF"]
        end
    end

    subgraph Storage["Result Store & Lifecycle"]
        RS["32-Shard Lock-Striped Result Store (job_id -&gt; JobResult)"]
        OwnerCheck{"Ownership Verification<br/>result.client_id == key_hash"}
        StateMach["State Machine: Pending -&gt; Running -&gt; Done|Failed|TimedOut"]
        Reaper["Background TTL Janitor (Shard-by-shard sweep)"]
    end

    CA & CB & CC -->|"REGISTER / SUBMIT / POLL / STATUS"| TCP
    TCP --> ConnLayer
    ConnLayer --> Proto
    Proto --> AuthGate

    AuthGate <-->|"Sub-µs Lookup"| L1
    L1 <-->|"L1 Miss: MGET / Strike Demotion"| L2
    AuthGate -->|"Invalid key or Poll Quota Exceeded"| AuthReject
    AuthGate -->|"Verified SUBMIT (key_hash)"| Gate
    AuthGate -->|"Verified POLL / STATUS (key_hash)"| OwnerCheck

    Gate -->|"Over quota"| Reject
    Gate -->|"Admitted"| PerClientQ

    PerClientQ -->|"in_flight &lt; cap"| DQ
    PerClientQ -->|"in_flight &gt;= cap"| WQ
    Proto -.->|"Immediate job_id (Non-blocking)"| ConnLayer

    DQ -->|"O(1) Pop Next Eligible Job"| Workers
    Workers -->|"Update Status: Running"| RS
    Workers -->|"Execute Script in Container"| SandboxEnv
    SandboxEnv -->|"Capture stdout/stderr (1MB cap)"| Workers
    Workers -->|"Record Result: Done/Failed/TimedOut"| RS

    Workers -.->|"on_job_completed: Slot opened"| WQ
    WQ -.->|"Promoted to"| DQ
    OwnerCheck -->|"Authorized"| RS
    OwnerCheck -->|"Cross-tenant mismatch"| AuthReject
    Reaper -->|"Purge Expired Records (TTL)"| RS
```

---

## 3. Detailed Component Methodology

### 3.1 Networking Layer: Dual Connection Models

The broker implements two complete, interchangeable server implementations selectable at startup via `--sync` (default) or `--async` (`DISTJOB_ASYNC=1`):

#### 1. Synchronous Thread-per-Connection ([`src/server.rs`](src/server.rs))
* **Architecture:** `std::net::TcpListener` binds to `127.0.0.1:7000` and spawns a dedicated operating system thread per incoming socket connection.
* **Socket Configuration:** Enforces read timeouts via `socket.set_read_timeout(Some(Duration::from_secs(client_idle_timeout)))` to guarantee that idle or dangling connections do not leak OS file descriptors indefinitely.

#### 2. Asynchronous Tokio Reactor ([`src/server_async.rs`](src/server_async.rs))
* **Architecture:** `tokio::net::TcpListener` multiplexes thousands of concurrent TCP connections across a fixed pool of worker threads matching physical CPU cores using kernel `epoll` (Linux) / `kqueue` (macOS).
* **Resource Footprint:** Each connection is spawned as a lightweight cooperative green task (`tokio::spawn`, ~300 bytes of heap memory) that yields back to the Tokio scheduler whenever waiting on socket I/O or Redis lookups.

#### 3. Zero-Reallocation Ingress Framing (`MAX_LINE_BYTES = 64 KB`)
* Both connection loops wrap socket line reads with `.take((MAX_LINE_BYTES + 1) as u64)`. If a client streams more than `64 KB` without a `\n` delimiter, the broker immediately rejects the frame (`Payload too big`) and terminates the socket before JSON deserialization or heap amplification can occur.
* Each connection pre-allocates a `1 KB` (`String::with_capacity(1024)`) buffer, handling 99% of commands with zero heap reallocations while keeping memory minimal under C10K concurrency.

#### 4. Proactive Idle & Key-Expiry Connection Eviction
* Both socket loops enforce a dual deadline of `min(client_idle_timeout, remaining_key_ttl)`.
* If a client sits idle beyond `client_idle_timeout` (`300s`) or its issued `secret_key` reaches `l2_redis_ttl_secs` (`3600s`), the server sends a disconnect notice, purges all uncollected results belonging to that client's `key_hash` from `ResultStore`, closes the TCP socket, and cleans up `peer_auth_map` via an RAII drop guard (`ConnectionCleanupGuard` / `AsyncConnectionCleanupGuard`).

---

### 3.2 Two-Tier Authentication (L1 Heap + L2 Redis) & Rate Limiting ([`src/auth.rs`](src/auth.rs))

```
[ Client ] ---> REGISTER ---> Generates UUIDv4 "secret_key"
                                        │
                    SHA-256 Hash Algorithm: key_hash = SHA256(secret_key)
                                        │
           ┌────────────────────────────┴────────────────────────────┐
           ▼                                                         ▼
    [ L1 Heap Cache ]                                         [ L2 Redis Cache ]
    • 32-Shard RwLock HashMap                                 • Logical Database 1
    • Inactivity TTL: 120s                                    • auth:<key_hash> (TTL: 3600s)
    • Capacity Ceiling: 10,000 entries                        • penalty:<key_hash> (TTL: 60s)
    • Sliding-Window Poll Rate Limit: 25/s                    • Persistence across server reboots
```

1. **Anti-Spoofing Identity Tokens:** Clients do not self-assign identifiers. The client executes `REGISTER` over TCP to receive a cryptographically random token (`sk_<uuid>`). The broker hashes this token immediately using SHA-256 (`key_hash`). The plain-text key is never persisted in heap state or Redis; only `key_hash` is utilized as the internal tenant identifier.
2. **L1 In-Process Heap Cache:** A 32-shard `RwLock<HashMap<String, L1Session>>` guarantees sub-microsecond authentication lookups with zero network serialization. Each session tracks `polls_in_window` within a 1-second rolling epoch (`max_polls_per_sec = 25`).
3. **Poll Quota Demotion & Penalty Boxing:** If a client violates the 25 poll/sec limit, its poll is rejected (`-ERR Poll rate limit exceeded`) and `violation_strikes` is incremented. When strikes reach `max_poll_strikes = 3`, the tenant is **evicted from the L1 heap cache**, and a penalty flag is written to Redis (`SET penalty:<key_hash> 1 EX 60`). During the 60-second penalty window, subsequent L2 hits refuse promotion back to L1, protecting L1 capacity for well-behaved tenants.
4. **Single-Socket Registration Guard (`peer_auth_map`):** Each TCP connection tracks its authentication state. Invoking `REGISTER` or `AUTH` more than once on the same open socket is rejected (`-ERR Already registered on this connection`), preventing clients from creating thousands of virtual identities over a single TCP stream.

---

### 3.3 Two-Queue $O(1)$ Fair Scheduler with Backpressure ([`src/scheduler.rs`](src/scheduler.rs))

The scheduling engine eliminates the classic multi-tenant failure mode where one high-volume client starves the worker pool:

```rust
struct InnerScheduler {
    client_queues: HashMap<String, VecDeque<Job>>,
    client_in_flight: HashMap<String, usize>,
    max_in_flight_per_client: usize,

    // ACTIVE POOL: Clients with pending jobs AND in_flight < max
    dispatchable_queue: VecDeque<String>,
    in_dispatchable: HashSet<String>,

    // WAITING POOL: Saturated clients with pending jobs BUT in_flight >= max
    waiting_queue: HashSet<String>,
}
```

* **Instantaneous $O(1)$ Worker Dispatch:** Workers pop directly from `dispatchable_queue.pop_front()` in $O(1)$ time. Every client in this queue is guaranteed to have a job ready and capacity available. No scanning, no skipping, and zero lock-held loops.
* **Fair Inter-Tenant Round-Robin:** After a job is popped, if the client still has pending jobs and remaining capacity, they are pushed to the back of `dispatchable_queue`.
* **Zero-Cost Saturation Parking:** If popping the job saturates the client (`in_flight == max`), the client is parked in `waiting_queue`. Saturated tenants consume zero worker CPU cycles.
* **Instant $O(1)$ Promotion:** When any worker completes a job, `on_job_completed()` decrements that tenant's active counter. If the tenant resides in `waiting_queue`, they are promoted back to `dispatchable_queue` in $O(1)$ time.
* **Dynamic Backpressure (Admission Gate):** To prevent memory exhaustion from infinite buffering, the broker enforces:
  $$\text{Max Queue Depth} = \text{max\_in\_flight\_per\_client} \times \text{queue\_limit\_multiplier}$$
  Any job submitted beyond this threshold is fast-failed immediately at socket ingress, consuming zero worker or result store resources.

---

### 3.4 Execution Engine A: Docker Standby Pool ("Bake and Burn")

* **"Bake and Burn" Standby Pool:** Traditional container instantiation takes ~500ms. The broker maintains an idle pool of pre-warmed standby containers ([`PrewarmedContainerPool`](src/sandbox.rs)). Workers claim an idle container in $O(1)$ time, execute the payload via `docker exec`, and dispatch the container to an asynchronous destruction thread (`docker rm -f`). This reduces container launch latency to **sub-20ms**.
* **Ahead-of-Time (AOT) Compiled Scientific Base Image (`distjob-python`):** Bundles common libraries (`numpy`, `pandas`, `scipy`, `sympy`, `requests`) with pre-compiled `.pyc` bytecode using `python3 -m compileall`, eliminating dynamic import compilation during job execution.
* **Air-Gapped Isolation:** Every container executes with `--network none`, `--memory 128m`, `--cpus 0.5`, `--pids-limit 64`, `--read-only`, and an in-memory `--tmpfs /tmp:rw,noexec,nosuid,size=64m`.
* **Adaptive Polling Sleep Backoff:** Execution loops employ exponential sleep backoff starting at 1ms (`sleep_ms = (sleep_ms * 2).min(20)`). Short jobs (~5ms–20ms) finish and return in ~1ms–3ms rather than waiting out a coarse fixed sleep timer, reducing queue wait latency by ~70% and increasing worker active execution duty cycle from ~66% to ~90%.
* **Syscall Interception:** Optional integration with Google's gVisor runtime (`--runtime runsc`).

---

### 3.5 Execution Engine B: Native Linux Namespaces Engine (Nsjail)

To achieve true sub-millisecond execution dispatch, the broker introduces an engine communicating directly with native Linux kernel primitives:

* **PID Namespace (`CLONE_NEWPID`):** The sandboxed payload executes as PID 1 inside an isolated process tree. It has zero visibility into host processes and cannot send signals to any outside PID. When execution completes, Nsjail sends `SIGKILL` and reaps all child processes (`PIDs left: 0`).
* **Mount Namespace (`CLONE_NEWNS`):** Creates an independent mount table isolated from the host.
* **Network Namespace (`CLONE_NEWNET`):** Isolates the network stack; loopback is kept down, completely disallowing network traffic.
* **IPC Namespace (`CLONE_NEWIPC`):** Isolates System V IPC and POSIX message queues, preventing shared memory sniffing across jobs.
* **UTS Namespace (`CLONE_NEWUTS`):** Isolates hostname and domain identity (`NSJAIL`).
* **Cross-Platform macOS Bridge (`scripts/nsjail_docker_shim.sh`):** Runs natively on Linux, and seamlessly on macOS via an automated container shim executing within an Ubuntu container without modifying broker code.

---

### 3.6 Security Hardening Deep-Dive: Kernel Namespaces, POSIX Rlimits & Dynamic UIDs

During red-team testing, several critical kernel-level isolation interactions were identified and resolved:

#### 1. The Shared Bind-Mount Vulnerability & Remount Restriction
* **The Root Cause:** Passing `--rw` to Nsjail caused any directory or file creation (e.g. `mkdir /secret_dir`, `touch /secret.txt`) to write directly to the host's `./rootfs` through the underlying bind mount.
* **Why `--rw` Existed:** Nsjail defaults to remounting the rootfs as Read-Only (`MS_RDONLY`). However, Nsjail also defaulted to spawning a nested User Namespace (`CLONE_NEWUSER`). Under Linux kernel security constraints, an unprivileged process inside a newly formed user namespace is strictly forbidden from altering mount flags on mounts inherited from a parent namespace that it does not own. This caused Nsjail to crash with:
  ```text
  mount('/run/user/nsjail.0.root', MS_REMOUNT|MS_BIND|MS_RDONLY): Operation not permitted (exit 255)
  ```
* **The Architectural Fix (`--disable_clone_newuser` & Ephemeral `tmpfs`):**
  1. **Removed `--rw`:** Enforced root immutability.
  2. **Passed `--disable_clone_newuser`:** As defined in Nsjail source:
     ```cpp
     { "disable_clone_newuser", no_argument, nullptr, 0x0402 }, "Don't use CLONE_NEWUSER. Requires euid==0"
     ```
     Because the container environment already runs as root (`euid == 0`), disabling `CLONE_NEWUSER` allows Nsjail to use its genuine container authority to lock the rootfs as Read-Only (`MS_RDONLY`), before dropping privileges to an unprivileged user.
  3. **In-Memory Scratchpad (`tmpfs`):** Confines writes to `/tmp` via an in-memory `tmpfs` (`--mount none:/tmp:tmpfs:size=67108864`). Because each job executes in its own Mount Namespace (`CLONE_NEWNS`), `/tmp` exists purely in RAM and evaporates upon process termination.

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
* When NumPy initializes, OpenBLAS probes host CPU cores (e.g. 10 cores) and reserves ~32MB of virtual address space per core via `mmap()`, allocating 320MB+ of virtual memory during import alone.
* Under `--rlimit_as 128`, this triggered fatal `OpenBLAS error: Memory allocation still failed after 10 retries`.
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

#### 5. Seccomp-BPF Syscall Filtering ([`policies/sandbox.policy`](policies/sandbox.policy))
* Even with zero capabilities (`uid >= 1000`), unprivileged processes can call `unshare(CLONE_NEWUSER)` to create nested user namespaces and acquire `CAP_SYS_ADMIN`/`CAP_NET_ADMIN` inside them, exposing Netfilter/OverlayFS kernel attack surfaces (responsible for >50% of Linux LPE CVEs), or use `ptrace` for self-tracing kernel exploits (Dirty COW / register tampering).
* Both Nsjail (via Kafel `--seccomp_policy`) and the Zygote engine (via native `sock_filter` BPF) intercept `unshare`, `ptrace`, `bpf`, `keyctl`, `process_vm_readv`, and `process_vm_writev`, returning `EPERM (errno 1)` while allowing standard workloads by default.

---

### 3.7 Execution Engine C: Hardened Python Zygote Sandbox (`zygote/`)

To eliminate the ~25ms–300ms CPython + NumPy cold-start penalty on every job while preserving every security boundary in [`SECURITY.md`](SECURITY.md), `ZygoteSandbox` (`--zygote`) uses **Copy-on-Write (CoW) forking** split into two phases:

```mermaid
flowchart LR
    Broker["Rust Broker<br/>(ZygoteSandbox)"] -->|"Multiplexed JSON Lines<br/>(1 persistent pipe)"| Zygote["Warm Python Zygote<br/>• CLONE_NEWNET (static)<br/>• MS_RDONLY chroot<br/>• NumPy + gc.freeze()"]
    Zygote -->|"SYS_clone<br/>PID|NS|IPC|UTS"| Child["Trusted Child Bootstrap<br/>1. Close FDs >= 3<br/>2. MS_PRIVATE + umount /mnt<br/>3. Mount 64MB /tmp tmpfs<br/>4. setrlimit (AS/NPROC/FSIZE)<br/>5. setuid(1000 + slot)<br/>6. Re-seed PRNGs<br/>7. PR_SET_NO_NEW_PRIVS + Seccomp"]
    Child -->|"Point of No Return"| UserCode["Untrusted User Code<br/>(PID 1, 0 caps, airgapped)"]
    UserCode -->|"Exit / SIGKILL PID 1"| Destroy["Kernel Reclaims<br/>Namespaces & tmpfs"]
```

* **Zero `fork()`-with-Threads Deadlocks:** [`zygote/zygote_daemon.py`](zygote/zygote_daemon.py) runs a **single-threaded** `selectors.DefaultSelector` event loop with a `SIGCHLD` self-pipe wakeup—allowing unlimited forked children to execute in parallel across all CPU cores while guaranteeing zero inherited mutex deadlocks and instant `waitpid(-1, WNOHANG)` zombie reaping.
* **Static vs. Per-Job Namespaces:** `CLONE_NEWNET` (the slowest Linux namespace to create/destroy) and `chroot` + `MS_RDONLY` are established **once** by [`zygote/zygote_launcher.c`](zygote/zygote_launcher.c). Per-job stateful namespaces (`CLONE_NEWPID`, `CLONE_NEWNS`, `CLONE_NEWIPC`, `CLONE_NEWUTS`) and strict 6-step lockdown are executed in [`zygote/sandbox_helper.c`](zygote/sandbox_helper.c) before touching user code.
* **Measured Impact:** Delivers **186.0 jobs/s** on heavy 100% Python + NumPy workloads (`Avg Exec: 52.7ms`)—**~2.1× faster** than `--nsjail`—while passing all 8/8 adversarial security and torture tests in [`zygote/zygote_adversarial_test.py`](zygote/zygote_adversarial_test.py). Non-Python workloads (`sh`/`bash`) transparently fall back to `NsjailSandbox`.

---

### 3.7 Result Storage, Pop-on-Poll & Automatic Hardware Profiling

* **32-Shard Lock Striping ([`src/store.rs`](src/store.rs)):** Completed job outputs reside in an in-memory, lock-striped `ResultStore` partitioned into 32 independent shards, eliminating lock contention between concurrent worker writes and poller reads.
* **DTO Projection (Zero Input Retention):** [`JobResult`](src/model.rs) stores only execution state and output (`job_id`, `client_id`, `status`, `stdout`, `stderr`, `exit_code`, `error_message`, timestamps)—never retaining duplicate copies of submitted `code` or `stdin` payloads in `ResultStore`.
* **Owner-Verified Pop-on-Poll (`poll_for_client`):** Once a job reaches a terminal state (`Done`, `Failed`, or `TimedOut`) and the rightful owner (`result.client_id == key_hash`) calls `POLL`, the result is immediately popped (removed) from `ResultStore` upon delivery.
* **Bounded Shard Capacity & Disconnect Purge:** Each shard is capped at `DEFAULT_MAX_SHARD_RESULTS` (`256` entries/shard), evicting expired entries first and falling back to FIFO eviction of the oldest completed result if a client submits jobs without polling.
* **Empirical Auto-Scaling Engine ([`src/machine_config.rs`](src/machine_config.rs)):** Automatically discovers physical host CPU cores and memory limits across macOS Darwin and Linux. In containerized environments, queries Docker daemon limits to determine effective CPUs and memory ceiling allocated to containers:
  * **Worker Threads (`W`):** $\text{clamp}(\min(\text{cpu\_workers}, \text{mem\_workers}), 2, 16)$
  * **Pre-Warmed Pool (`P`):** Sized 1:1 with workers ($P = W$).
  * **Per-Client In-Flight Cap (`C`):** $\max(2, \lfloor W / 3 \rfloor)$.
  * **ResultStore Shards (`S`):** $\max(16, \text{next\_power\_of\_two}(W \times 4))$.

---

## 4. Empirical Performance Benchmarks & Validation

### 4.1 Multi-Tenant Fairness Under Contention (128 Burst Requests)
Stress testing against asymmetric multi-tenant workloads (6 clients, 128 burst requests: 85 High-Freq spammers, 33 Med-Freq, 10 Low-Freq legitimate users):

| Metric | Baseline (Single-Queue) | Current (Two-Queue + Admission Control) | Improvement |
| :--- | :---: | :---: | :---: |
| **Total Test Duration** | `31.20s` | **`13.14s`** | **58% faster** (2.37x speedup) |
| **System-Wide Average Wait** | `15,371.3 ms` | **`3,052.4 ms`** | **5.0x lower latency** |
| **Broker Throughput** | `4.10 req/s` | **`4.79 req/s`** | **+16.8% higher throughput** |
| **Spammer P95 Tail Latency** | `27,861 ms` | **`11,195 ms`** | **59.8% reduction** |
| **Legitimate Tenant Queue Wait** | `2,148.8 ms` | **`1,764.7 ms`** | **Zero starvation** |
| **Legitimate Tenant Success Rate**| `100% (10/10)` | **`100% (10/10)`** | **Protected from noisy neighbors** |

---

### 4.2 Nsjail Linux Namespaces vs. Docker Benchmark (Up to 1,024 Concurrent Tenants)

| Metric | Docker Sandbox Baseline (Peak Saturation) | Nsjail Namespaces Sandbox | Empirical Improvement |
| :--- | :---: | :---: | :---: |
| **Peak Goodput (Micro Workload)** | `21.0 jobs/s` | **`92.3 jobs/s`** | **+339% (4.4x higher throughput)** |
| **Peak Goodput (Heavy Workload)** | `~17.2 jobs/s` | **`39.0 jobs/s`** | **+127% (2.26x higher throughput)** |
| **Per-Job Sandbox Dispatch Overhead** | `~15ms – 20ms` | **`~1ms – 2ms`** | **~10x faster process launch** |
| **Daemon Architecture** | `dockerd` + `containerd` + shims | **Zero-daemon (direct `execve`)** | **Eliminates socket IPC mutex contention** |
| **Max Concurrent Saturated Tenants** | `64 in-flight slots` | **`2,048 in-flight (1,024 tenants)`** | **Tested to 2,048 concurrent slots** |
| **Error / Drop Rate** | `0 errors` | **`0 errors / 0 drops`** | **100% completion across all runs** |

---

## 5. Architectural Trade-offs & Engineering Decisions

1. **Dropping User Namespaces (`--disable_clone_newuser`):**
   * *Trade-off:* Disabling nested user namespaces gives Nsjail the container authority to remount `/` as `MS_RDONLY` without hitting kernel EPERM (exit 255). 
   * *Risk:* If a process executes a kernel zero-day privilege escalation, it escalates to container root rather than fake root inside a user namespace.
   * *Mitigation:* `PR_SET_NO_NEW_PRIVS` prevents SUID elevation, all 38+ Linux capabilities are dropped, the process executes under non-root UIDs, and the outer Docker container hypervisor acts as the outer boundary.
2. **`RLIMIT_AS` Virtual Memory vs. Resident Memory (RSS):**
   * *Trade-off:* `rlimits` checks virtual address space (`VIRT`), not physical RAM.
   * *Mitigation:* OpenBLAS/OMP thread clamping prevents thread buffer pre-allocations from exhausting `RLIMIT_AS`.
3. **Round-Robin UID Allocation vs. Random Selection:**
   * *Trade-off:* Deterministic rotation across $(worker\_count \times 4)$ UIDs.
   * *Benefit:* Eliminates Birthday Paradox collisions (87% collision risk with random selection), maximizes time delay before a UID is recycled, and consumes ~1ns via `AtomicU32::fetch_add`.

---

## 6. Future Engineering Roadmap & Expansion Horizons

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

### Track 1: Distributed Multi-Node Clustering & Real-World Deployment
1. **Decoupled Control Plane vs. Execution Plane:** Split into a stateless Ingress/Scheduling Coordinator and a fleet of bare-metal Linux worker nodes executing jobs via gRPC (`ExecuteJobStream`).
2. **Consensus & State Management:** Integrate `raft-rs` or `openraft` for coordinator high-availability and consistent hash ring result routing.
3. **Worker Auto-Discovery & Health Checks:** 500ms heartbeat signal; lost heartbeats trigger automatic job rescheduling within 1.5 seconds.

### Track 2: Commercial Agent Sandbox Infrastructure (E2B / Modal Alternative)
1. **Long-Lived Stateful Sessions:** Introduce `SandboxSession` primitives with configurable TTL (e.g. 30 minutes), private persistent mount namespaces, and inactivity watchdogs.
2. **Bi-directional WebSocket Streaming & PTY:** Interactive pseudo-terminals (`openpty`) allowing AI agents to interact with REPLs, compilers, and ANSI streams.
3. **Secure File I/O Endpoints:** Chunked HTTP endpoints for uploading files into the sandbox and downloading generated artifacts.
4. **Ergonomic Client SDKs:** Type-safe Python and TypeScript libraries (`pip install aegis-sandbox`).

### Track 3: Autonomous Agentic Evaluation & Benchmarking Harness
1. **Repository Micro-Snapshots with OverlayFS:** Instantaneous sub-10ms snapshotting for evaluating coding models on SWE-bench, restoring pristine git state after every failed test run without redownloading dependencies.
2. **Automated Tool Telemetry:** Record microsecond CPU, memory, and wall-clock metrics per agent tool invocation.
3. **Deterministic Network Mocking:** In-namespace packet capture and mock replay for safe security benchmarks and CTF evaluation.
