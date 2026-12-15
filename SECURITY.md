# Security Architecture & Hardening Guide

This document details the multi-layered security architecture of the **Sandboxed Job Execution Broker (v2)**. It outlines the threat model, explains the defensive mechanisms implemented at each layer of the operating system and application stack, and documents the engineering decisions made to secure untrusted remote code execution.

---

## 1. Threat Model & Security Objectives

Executing untrusted, user-submitted code in a multi-tenant cloud environment is an adversarial problem. The broker assumes all incoming code is potentially hostile.

### Adversarial Vectors & Mitigations

| Threat Vector | Attack Mechanism | Broker Defense Mechanism |
| :--- | :--- | :--- |
| **Filesystem Tampering** | Overwriting shared binaries (`python3`, `libc`) or leaving malicious persistence scripts. | Read-only immutable root (`MS_RDONLY`) paired with an in-memory ephemeral `tmpfs` at `/tmp`. |
| **Cross-Tenant Data Leakage** | Reading intermediate files or scratch data left behind by another tenant's job. | Private Mount Namespaces (`CLONE_NEWNS`) with isolated `tmpfs` that evaporates on process exit. |
| **Kernel Privilege Escalation** | Calling `unshare(CLONE_NEWUSER)` to obtain `CAP_SYS_ADMIN` in a child namespace and exploit netfilter/OverlayFS. | Seccomp-BPF policy intercepting `unshare` and returning `EPERM` (errno 1). |
| **Kernel Exploits via Tracing** | Using `ptrace` self-tracing to corrupt the host page cache (Dirty COW) or hijack CPU debug registers. | Seccomp-BPF policy intercepting `ptrace` and returning `EPERM` (errno 1). |
| **Kernel Bytecode Attacks** | Injecting eBPF bytecode into the host kernel (Spectre side-channels, JIT-spraying). | Seccomp-BPF policy intercepting `bpf` and returning `EPERM` (errno 1). |
| **Denial of Service: Fork Bombs** | Recursively spawning child processes (`while(1) fork()`) to exhaust kernel PID tables. | `RLIMIT_NPROC` and cgroup `pids.max` capping maximum concurrent processes per job. |
| **Cross-Tenant Fork Starvation** | Multiple jobs on the same UID exhausting the shared `RLIMIT_NPROC` counter. | Dynamic UID Partitioning rotating jobs across dedicated Linux execution UIDs. |
| **Denial of Service: Memory Bombs** | Allocating gigabytes of RAM to trigger host Linux Out-Of-Memory (OOM) killer. | `RLIMIT_AS` (Virtual Address Space) and cgroup `memory.max` enforcing hard memory ceilings. |
| **Denial of Service: Disk Bloat** | Writing infinite output to fill the host disk or generating huge core dumps. | `RLIMIT_FSIZE` (capped at 16MB) and `RLIMIT_CORE` (set to 0, disabling dumps). |
| **Network Exfiltration / Sniffing** | Calling out to command-and-control servers or port scanning the internal network. | Private Network Namespaces (`CLONE_NEWNET`) with no default route; Docker `--network none`. |
| **Ingress Abuse & Socket Flooding** | Saturating network ingress or spamming status polling endpoints to stall the broker. | Two-Tier L1/L2 Redis authentication, sliding-window rate limiting, and 60s probation boxing. |
| **Noisy Neighbor Compute Starvation** | Flooding the broker with thousands of compute-heavy tasks to block legitimate users. | Two-Queue $O(1)$ Fair Scheduler parking saturated tenants without worker CPU overhead. |

---

## 2. Multi-Layer Defense in Depth

```
┌─────────────────────────────────────────────────────────────────────────────┐
│ 1. API & INGRESS GATEWAY                                                    │
│    • SHA-256 Secret Key Authentication (L1 Heap Cache + L2 Redis)           │
│    • Sliding-Window Rate Limiting (25 polls/sec) & 60s Probation Boxing     │
│    • O(1) Two-Queue Fair Scheduler (Noisy Neighbor Quarantine)              │
└──────────────────────────────────────┬──────────────────────────────────────┘
                                       │
┌──────────────────────────────────────▼──────────────────────────────────────┐
│ 2. SECCOMP-BPF SYSCALL FILTERING (Kafel Engine)                             │
│    • Blocks unshare (No nested user/net/mount namespaces -> No Fake Root)   │
│    • Blocks ptrace  (No memory injection, Dirty COW, or register hijacking) │
│    • Blocks bpf, keyctl, process_vm_readv, process_vm_writev                │
│    • Default Action: ERRNO(1) / EPERM (Fail safely without SIGSYS crashes)  │
└──────────────────────────────────────┬──────────────────────────────────────┘
                                       │
┌──────────────────────────────────────▼──────────────────────────────────────┐
│ 3. LINUX NAMESPACES (Kernel Boundaries via Nsjail)                         │
│    • CLONE_NEWPID  : Isolated process tree (Job cannot see host or peers)   │
│    • CLONE_NEWNET  : Airgapped network (No external sockets or routing)    │
│    • CLONE_NEWNS   : Private mount table                                    │
│    • CLONE_NEWIPC  : Isolated System V IPC and POSIX message queues         │
│    • CLONE_NEWUTS  : Private hostname (NSJAIL)                              │
│    • --disable_clone_newuser : Prevents namespace capability escalation     │
└──────────────────────────────────────┬──────────────────────────────────────┘
                                       │
┌──────────────────────────────────────▼──────────────────────────────────────┐
│ 4. FILESYSTEM & STORAGE SANDBOXING                                          │
│    • Immutable Rootfs: Root filesystem mounted strictly read-only (MS_RDONLY│
│    • Ephemeral tmpfs: In-memory 64MB RAM disk mounted at /tmp               │
│      (Zero disk persistence; evaporates completely upon job termination)    │
└──────────────────────────────────────┬──────────────────────────────────────┘
                                       │
┌──────────────────────────────────────▼──────────────────────────────────────┐
│ 5. RESOURCE LIMITS & PROCESS ISOLATION                                      │
│    • Dynamic UID Partitioning: Round-robin UIDs (1000..1000+N)              │
│      (Prevents cross-tenant RLIMIT_NPROC competition & false fork alarms)   │
│    • POSIX Limits: RLIMIT_AS (Memory), RLIMIT_NPROC (PIDs), RLIMIT_FSIZE    │
│    • Thread Clamping: Clamps OpenBLAS/MKL/OpenMP thread pools to 1          │
│      (Prevents pre-allocation VM explosions under RLIMIT_AS)                │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 3. Deep Dive: Key Security Implementations

### 3.1 Immutable Filesystem & In-Memory `tmpfs` Scratchpad
- **Vulnerability:** Standard container bind mounts or shared root directories allow a compromised execution to modify shared binaries, leave trojans in `/usr/bin`, or read scratch files written by previous tenants.
- **Implementation:**
  - The root filesystem (`rootfs`) is mounted strictly **read-only** (`MS_RDONLY`).
  - An ephemeral, in-memory `tmpfs` is mounted at `/tmp` inside each job's private mount namespace (`CLONE_NEWNS`):
    ```rust
    cmd.arg("--mount").arg("none:/tmp:tmpfs:size=67108864"); // 64 MB RAM disk
    ```
  - Because `tmpfs` resides entirely in RAM within a private namespace, all temporary files evaporate instantly when the process exits. No state persists across jobs.

---

### 3.2 Syscall Filtering via Seccomp-BPF (`policies/sandbox.policy`)
- **Vulnerability:** An unprivileged user process (`uid=1000`) normally cannot configure netfilter tables or mount raw filesystems. However, if allowed to call `unshare(CLONE_NEWUSER)`, the process creates a new user namespace where it becomes `uid=0` (root) with full namespace capabilities (`CAP_SYS_ADMIN`, `CAP_NET_ADMIN`). Historically, over **50% of Linux Local Privilege Escalation (LPE) vulnerabilities** (e.g., CVE-2023-32233, CVE-2022-0185, CVE-2021-3493) require unprivileged user namespaces to reach buggy kernel subsystems.
- **Implementation:**
  A targeted Seccomp-BPF policy written in Google's **Kafel** DSL is compiled and attached to every job process tree before execution:

  ```kafel
  POLICY sandbox_guard {
      ERRNO(1) {
          unshare,
          ptrace,
          bpf,
          keyctl,
          process_vm_readv,
          process_vm_writev
      }
  }

  USE sandbox_guard
  DEFAULT ALLOW
  ```
  - **`unshare` Blocked:** Stops nested user namespace creation and defangs LPE attack paths.
  - **`ptrace` Blocked:** Closes self-tracing exploits (Dirty COW / CVE-2016-5195) and prevents hardware debug register tampering.
  - **`ERRNO(1)` Action:** Intercepted syscalls fail gracefully with `-EPERM` (Operation not permitted) without terminating runtime libraries with abrupt `SIGSYS` crashes.
  - **`DEFAULT ALLOW`:** Maintains 100% compatibility for legitimate computation workloads (Python, NumPy, Pandas, Rust, C).

---

### 3.3 Dynamic UID Partitioning for `RLIMIT_NPROC` Isolation
- **Vulnerability:** In containerized or non-cgroup environments (e.g., Docker Desktop on macOS), Nsjail uses POSIX `rlimits`. The Linux kernel tracks `RLIMIT_NPROC` (maximum process count) **per real UID system-wide**. If all sandboxed jobs execute as `uid=1000`, concurrent jobs running on different worker threads share the same counter. If Job A forks 10 threads, Job B fails with `Resource temporarily unavailable` (false fork-bomb alarm).
- **Implementation:**
  The broker dynamically derives a pool of dedicated Linux execution UIDs based on server concurrency settings:
  $$\text{uid\_pool\_size} = \max(\text{worker\_count} \times 4, 16)$$
  - Each job is assigned a unique UID in round-robin fashion:
    $$\text{UID} = 1000 + (\text{job\_slot} \pmod{\text{uid\_pool\_size}})$$
  - **Safety Invariant:** The broker asserts at startup that `uid_pool_size >= worker_count`. This mathematically guarantees that two concurrently executing worker threads never share the same Linux UID.

---

### 3.4 Linear Algebra Thread Clamping (`RLIMIT_AS` Protection)
- **Vulnerability:** Multi-threaded scientific computing libraries (OpenBLAS, OpenMP, Intel MKL, NumExpr) detect the total number of host CPU cores at library import time. On a 10-core machine, OpenBLAS pre-allocates an internal virtual memory buffer per core (~32MB each = 320MB). Under memory-constrained sandboxing (`--rlimit_as 128M`), importing NumPy immediately crashes with `OpenBLAS: Program is term program is term memory allocation failure`.
- **Implementation:**
  The sandbox automatically injects thread-clamping environment variables directly into Nsjail:
  ```rust
  cmd.arg("-E").arg("OPENBLAS_NUM_THREADS=1")
     .arg("-E").arg("OMP_NUM_THREADS=1")
     .arg("-E").arg("MKL_NUM_THREADS=1")
     .arg("-E").arg("NUMEXPR_NUM_THREADS=1")
     .arg("-E").arg("VECLIB_MAXIMUM_THREADS=1");
  ```
  This restricts library pre-allocations to a single thread buffer, allowing scientific workloads to run smoothly within a 128MB virtual memory limit.

---

### 3.5 Network Airgapping
- **Nsjail Sandbox:** Runs with `CLONE_NEWNET` enabled by default. Inside the sandbox, the network namespace contains only an unconfigured loopback interface. Any attempt to open an external socket or perform DNS queries fails immediately.
- **Docker Sandbox:** Runs with `--network none`. The container has no network bridge, virtual ethernet pair, or gateway routing table.

---

### 3.6 Two-Tier Ingress Authentication & Rate Limiting
- **L1 Heap Cache (< 1µs):** 32-shard concurrent in-memory cache verifying client tokens and ownership with zero network overhead.
- **L2 Redis Store:** Centralized token store and state tracking (`DB 1`).
- **Sliding-Window Rate Limiting:** Limits client status polling to **25 requests/sec**.
- **Probation Boxing:** Clients exceeding their strike threshold (3 violations) are quarantined to a 60-second penalty probation box with hard TCP connection resets.

---

### 3.7 Hardened Python Zygote Sandbox (`zygote/`)
To eliminate Python + NumPy cold-start overhead without relaxing any isolation boundary, the `--zygote` backend splits sandboxing into two strict stages:
1. **Static Isolation (Applied Once at Zygote Boot — [`zygote/zygote_launcher.c`](zygote/zygote_launcher.c)):**
   - Permanent airgap via `unshare(CLONE_NEWNET)`.
   - `chroot` into strictly read-only rootfs (`MS_RDONLY`) with `OPENBLAS_NUM_THREADS=1` thread clamping and `gc.freeze()` (preventing CoW page dirtying).
2. **Per-Child Lockdown (Applied Post-`clone()` Before User Code — [`zygote/sandbox_helper.c`](zygote/sandbox_helper.c)):**
   - Spawns each job via raw `SYS_clone(CLONE_NEWPID | CLONE_NEWNS | CLONE_NEWIPC | CLONE_NEWUTS | SIGCHLD)` so every job is **PID 1** in its own PID namespace.
   - **Step 1 (FD Hygiene):** Redirects stdio to job pipes and closes all FDs ≥ 3 (`close_range`) so the Zygote control socket is unreachable.
   - **Step 2 (Mount Privacy & `/tmp`):** Sets `MS_REC | MS_PRIVATE`, detaches `/mnt` (`umount2`) to hide Zygote scripts, and mounts a fresh 64MB in-memory `tmpfs` at `/tmp`.
   - **Step 3 (Resource Limits):** Enforces `RLIMIT_AS`, `RLIMIT_NPROC`, `RLIMIT_FSIZE` (16MB), and `RLIMIT_CORE = 0`.
   - **Step 4 (Privilege Drop):** Permanently drops to a unique dynamic UID slot (`setgroups(0)` → `setgid(uid)` → `setuid(uid)`).
   - **Step 5 (PRNG Re-Seeding):** Re-seeds `random` and `numpy.random` from `os.urandom()` so forked children never share random sequences.
   - **Step 6 (Seccomp-BPF):** Installs `PR_SET_NO_NEW_PRIVS` + the exact same BPF filter (`unshare`, `ptrace`, `bpf`, `keyctl`, `process_vm_readv`, `process_vm_writev` → `EPERM`).

---

## 4. Verification & Testing

### 4.1 Automated Cargo Regression Tests ([`tests/sandbox_tests.rs`](tests/sandbox_tests.rs))

1. **`test_nsjail_seccomp_blocks_ptrace_and_unshare`:** Submits an unprivileged Python script attempting `SYS_ptrace` and `unshare(CLONE_NEWUSER)` and verifies both are rejected with `errno = 1 (EPERM)`.
2. **`test_zygote_security_and_execution`:** Verifies PID=1 isolation, unprivileged UID drop, Seccomp-BPF blocking of `ptrace`/`unshare`, `MS_RDONLY` rootfs, detached `/mnt`, closed FDs ≥ 3, cross-tenant `/tmp` isolation, PRNG uniqueness, and wall-clock timeout survival.
3. **`test_nsjail_dynamic_uid_pool_derivation`:** Verifies dynamic UID pool sizing across varying worker counts, ensuring the `pool >= workers` safety invariant is preserved.
4. **`test_shim_container_path_resolution`:** Verifies that host-to-container policy paths are resolved correctly across container boundaries.

### 4.2 Adversarial Security & Host-Disadvantage Torture Results ([`zygote/zygote_adversarial_test.py`](zygote/zygote_adversarial_test.py))

Executed live against `cargo run --release -- --zygote --auto --async` via:
```bash
python3 -u zygote/zygote_adversarial_test.py --host 127.0.0.1 --port 7000
```

| Test Case | Attack / Stress Scenario | Result | Observed Outcome |
| :--- | :--- | :---: | :--- |
| **Seccomp-BPF Probe** | Direct syscalls: `unshare`, `ptrace`, `bpf`, `keyctl`, `process_vm_readv`, `process_vm_writev` | **PASS** | `ALL_6_BLOCKED_EPERM` (51.7ms E2E) |
| **FD Hygiene + FS Escape + `RLIMIT_FSIZE`** | Scan FDs `3..64`, write to `/`, `/usr/local/bin`, `/etc`, read `/mnt/*`, write 24MB to `/tmp` | **PASS** | `FD_FS_MNT_FSIZE_VERIFIED` (51.6ms E2E) |
| **Network Airgap (`CLONE_NEWNET`)** | Connect to broker (`127.0.0.1:7000`), Redis (`127.0.0.1:6379`), DNS (`8.8.8.8:53`) | **PASS** | `NETWORK_AIRGAP_HOLDING` (51.7ms E2E) |
| **16× Concurrent `/tmp` + PID + UID + PRNG** | 16 simultaneous tenants writing `/tmp` markers and checking PID, UID, `random`, `np.random` | **PASS** | `unique_uids=16`, `unique_prng=16/16`, `pid==1`, zero `/tmp` leaks |
| **Fork Bomb Storm** | 8 concurrent `while True: os.fork()` bombs (2s timeout) + 8 innocent NumPy jobs | **PASS** | `bombs_contained=8/8`, `innocents_ok=8/8` (2,263ms total) |
| **Memory Bomb Storm** | 8 concurrent OOM allocators + 8 innocent NumPy jobs | **PASS** | `bombs_killed=8/8`, `innocents_ok=8/8` (158ms total) |
| **Stdout Flood Bomb** | 4 concurrent jobs flooding 50MB of stdout each (200MB total spam) | **PASS** | `all_capped=True` at 1MB cap, zero pipe deadlocks (160ms total) |
| **32-Client CoW Chaos Burst** | 32 concurrent mixed NumPy + GC churn + crashes + 1s timeouts + post-storm health check | **PASS** | `matched=32/32` (1,187ms burst), `post_health=52.2ms` |

**Summary:** `8/8 ADVERSARIAL & TORTURE TESTS PASSED` with zero host impact, zero cross-tenant leakage, and zero Zygote degradation.

---

## 5. Security Configuration Reference

| Parameter | Default | Config Key / CLI Flag | Description |
| :--- | :--- | :--- | :--- |
| **Seccomp Policy** | `./policies/sandbox.policy` | `--seccomp-policy <PATH>` | Kafel policy file defining blocked syscalls |
| **Rootfs Path** | `./rootfs` | `--rootfs <PATH>` | Read-only base root filesystem for Nsjail |
| **Cgroup v2** | `Disabled` | `--nsjail-cgroups` | Toggles cgroup v2 controllers vs POSIX rlimits |
| **Memory Limit** | `128MB` | `--memory <SIZE>` | Hard ceiling for virtual memory / address space |
| **Process Limit** | `64` | Config `docker_pids_limit` | Max concurrent threads/processes per execution |
| **File Write Limit**| `16MB` | Sandbox internal limit | Max single file size write allowed via `RLIMIT_FSIZE` |
| **Network** | `Airgapped` | Standard sandbox posture | Complete network isolation (`CLONE_NEWNET` / `--network none`) |
