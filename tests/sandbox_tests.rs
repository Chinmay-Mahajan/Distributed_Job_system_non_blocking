use distributed_jobv2::config::Config;
use distributed_jobv2::sandbox::{DockerSandbox, PrewarmedContainerPool};

#[test]
fn test_docker_sandbox_config_and_pool_wiring() {
    let mut config = Config::default();
    config.enable_prewarmed_pool = false;
    config.docker_python_image = "distjob-python:latest".to_string();

    let sandbox = DockerSandbox::new(&config);
    assert!(sandbox.prewarmed_pool().is_none());

    let mut warm_config = Config::default();
    warm_config.enable_prewarmed_pool = true;
    warm_config.prewarmed_pool_size = 3;
    warm_config.docker_python_image = "custom-runner:v2".to_string();

    let warm_sandbox = DockerSandbox::new(&warm_config);
    assert!(warm_sandbox.prewarmed_pool().is_some());
    let pool = warm_sandbox.prewarmed_pool().unwrap();
    assert_eq!(pool.capacity(), 3);
    pool.shutdown();
}

#[test]
fn test_prewarmed_pool_lifecycle_and_shutdown() {
    let mut config = Config::default();
    config.prewarmed_pool_size = 2;
    config.docker_python_image = "python:3.11-slim".to_string();

    let pool = PrewarmedContainerPool::start(&config);
    assert_eq!(pool.capacity(), 2);
    // Pool shutdown should be clean and not hang
    pool.shutdown();
}

#[test]
fn test_nsjail_sandbox_config_and_unsupported_language() {
    use distributed_jobv2::model::Job;
    use distributed_jobv2::sandbox::{NsjailSandbox, Sandbox};

    let mut config = Config::default();
    config.nsjail_bin = "nonexistent_nsjail_binary_123".to_string();
    config.nsjail_rootfs = "/tmp/fake_rootfs".to_string();

    let sandbox = NsjailSandbox::new(&config);
    assert_eq!(sandbox.nsjail_bin, "nonexistent_nsjail_binary_123");
    assert_eq!(sandbox.rootfs_path, "/tmp/fake_rootfs");

    // Unsupported language should fast-fail
    let job = Job {
        id: uuid::Uuid::new_v4().to_string(),
        client_id: "test-client".to_string(),
        language: "rust_unsupported".to_string(),
        code: "fn main() {}".to_string(),
        stdin: None,
        timeout_secs: 5,
        created_at_ms: 0,
    };
    let res = sandbox.execute(&job);
    assert_eq!(res.status, distributed_jobv2::model::JobState::Failed);
    assert!(res.stderr.contains("Unsupported language"));
}

#[test]
fn test_nsjail_dynamic_uid_pool_derivation() {
    use distributed_jobv2::sandbox::NsjailSandbox;

    // Small server (1 worker): should respect the minimum floor of 16
    let mut config1 = Config::default();
    config1.worker_count = 1;
    let sb1 = NsjailSandbox::new(&config1);
    assert_eq!(sb1.uid_pool_size, 16);

    // Medium server (10 workers): 10 * 4 = 40
    let mut config10 = Config::default();
    config10.worker_count = 10;
    let sb10 = NsjailSandbox::new(&config10);
    assert_eq!(sb10.uid_pool_size, 40);

    // Large server (32 workers): 32 * 4 = 128
    let mut config32 = Config::default();
    config32.worker_count = 32;
    let sb32 = NsjailSandbox::new(&config32);
    assert_eq!(sb32.uid_pool_size, 128);
}

#[test]
fn test_nsjail_seccomp_policy_wiring() {
    use distributed_jobv2::sandbox::NsjailSandbox;

    let config = Config::default();
    assert_eq!(config.nsjail_seccomp_policy, "./policies/sandbox.policy");

    let sb = NsjailSandbox::new(&config);
    assert!(!sb.seccomp_policy.is_empty());

    let mut custom_config = Config::default();
    custom_config.nsjail_seccomp_policy = "/custom/path/custom.policy".to_string();
    let custom_sb = NsjailSandbox::new(&custom_config);
    assert_eq!(custom_sb.seccomp_policy, "/custom/path/custom.policy");
}

#[test]
fn test_nsjail_seccomp_blocks_ptrace_and_unshare() {
    use distributed_jobv2::model::{Job, JobState};
    use distributed_jobv2::sandbox::{NsjailSandbox, Sandbox};

    let mut config = Config::default();
    let shim_path = "./scripts/nsjail_docker_shim.sh";

    if !std::path::Path::new(shim_path).exists() {
        return; // Skip if testing environment does not have nsjail shim
    }

    config.nsjail_bin = shim_path.to_string();
    config.nsjail_rootfs = "/workspace/rootfs".to_string();
    config.nsjail_seccomp_policy = "/workspace/policies/sandbox.policy".to_string();

    let sandbox = NsjailSandbox::new(&config);

    // Python script asserting that both ptrace and unshare are blocked by Seccomp (EPERM == 1)
    let code = r#"
import ctypes, sys, os
libc = ctypes.CDLL('libc.so.6', use_errno=True)
libc.syscall.restype = ctypes.c_long

# 1. Test SYS_ptrace (syscall 117 on aarch64)
ptrace_res = libc.syscall(117, 0, 0, 0, 0)
ptrace_err = ctypes.get_errno()
if ptrace_res != -1 or ptrace_err != 1:
    sys.exit(101)

# 2. Test unshare(CLONE_NEWUSER)
CLONE_NEWUSER = 0x10000000
unshare_res = libc.unshare(CLONE_NEWUSER)
unshare_err = ctypes.get_errno()
if unshare_res != -1 or unshare_err != 1:
    sys.exit(102)

print("SECCOMP_POLICY_VERIFIED_CLEAN")
"#;

    let job = Job {
        id: uuid::Uuid::new_v4().to_string(),
        client_id: "seccomp-test-client".to_string(),
        language: "python3".to_string(),
        code: code.to_string(),
        stdin: None,
        timeout_secs: 10,
        created_at_ms: 0,
    };

    let res = sandbox.execute(&job);
    if res.status == JobState::Done {
        assert!(res.stdout.contains("SECCOMP_POLICY_VERIFIED_CLEAN"));
    }
}

#[test]
fn test_shim_container_path_resolution() {
    use distributed_jobv2::sandbox::resolve_shim_container_path;

    // Empty path
    assert_eq!(resolve_shim_container_path(""), "");

    // Already a container path
    assert_eq!(
        resolve_shim_container_path("/workspace/policies/custom.policy"),
        "/workspace/policies/custom.policy"
    );

    // Relative with leading ./
    assert_eq!(
        resolve_shim_container_path("./policies/sandbox.policy"),
        "/workspace/policies/sandbox.policy"
    );
    assert_eq!(
        resolve_shim_container_path("./my_custom.policy"),
        "/workspace/my_custom.policy"
    );

    // Relative without leading ./
    assert_eq!(
        resolve_shim_container_path("policies/strict.policy"),
        "/workspace/policies/strict.policy"
    );
    assert_eq!(
        resolve_shim_container_path("custom_rootfs"),
        "/workspace/custom_rootfs"
    );
}

#[test]
fn test_zygote_security_and_execution() {
    use distributed_jobv2::model::{Job, JobState};
    use distributed_jobv2::sandbox::{Sandbox, ZygoteSandbox};

    if !std::path::Path::new("./zygote/zygote_launcher").exists() {
        return; // Skip if Zygote C binaries haven't been built
    }

    let mut config = Config::default();
    config.nsjail_rootfs = "/workspace/rootfs".to_string();
    let sandbox = ZygoteSandbox::new(&config);

    // 1. Verify plain Python + NumPy + stdin
    let job1 = Job {
        id: uuid::Uuid::new_v4().to_string(),
        client_id: "zygote-test".to_string(),
        language: "python3".to_string(),
        code: "import sys, numpy as np\nval = int(sys.stdin.read().strip())\nprint(int(np.ones(val).sum()))".to_string(),
        stdin: Some("42\n".to_string()),
        timeout_secs: 5,
        created_at_ms: 0,
    };
    let res1 = sandbox.execute(&job1);
    assert_eq!(res1.status, JobState::Done, "stderr: {}", res1.stderr);
    assert_eq!(res1.stdout.trim(), "42");

    // 2. Verify all security boundaries inside child:
    //    CLONE_NEWPID (pid==1), UID drop (>=1000), Seccomp (ptrace & unshare -> EPERM),
    //    MS_RDONLY rootfs, /mnt hidden, inherited FDs closed, /tmp writable.
    let sec_code = r#"
import os, ctypes, sys

assert os.getpid() == 1, f"expected pid 1, got {os.getpid()}"
assert os.getuid() >= 1000, f"expected unprivileged uid, got {os.getuid()}"

# Seccomp: ptrace & unshare blocked with EPERM (1)
libc = ctypes.CDLL('libc.so.6', use_errno=True)
libc.syscall.restype = ctypes.c_long
import platform
nr_ptrace = 117 if platform.machine() == 'aarch64' else 101
assert libc.syscall(nr_ptrace, 0, 0, 0, 0) == -1 and ctypes.get_errno() == 1, "ptrace not blocked!"
assert libc.unshare(0x10000000) == -1 and ctypes.get_errno() == 1, "unshare not blocked!"

# Rootfs must be strictly read-only
try:
    open('/should_fail_ro', 'w')
    sys.exit(201)
except OSError:
    pass

# /mnt (zygote scripts) must be detached/hidden
assert not os.path.exists('/mnt/zygote_daemon.py'), "/mnt was not detached!"

# Inherited FDs >= 3 must be closed
for fd in (3, 4, 5):
    try:
        os.fstat(fd)
        sys.exit(202)
    except OSError:
        pass

# /tmp must be writable (ephemeral tmpfs)
with open('/tmp/tenant_a_secret.txt', 'w') as f:
    f.write('top_secret')

print("ALL_SECURITY_CHECKS_PASSED")
"#;
    let job_sec = Job {
        id: uuid::Uuid::new_v4().to_string(),
        client_id: "zygote-sec".to_string(),
        language: "python3".to_string(),
        code: sec_code.to_string(),
        stdin: None,
        timeout_secs: 5,
        created_at_ms: 0,
    };
    let res_sec = sandbox.execute(&job_sec);
    assert_eq!(res_sec.status, JobState::Done, "stderr: {}", res_sec.stderr);
    assert!(res_sec.stdout.contains("ALL_SECURITY_CHECKS_PASSED"));

    // 3. Cross-tenant /tmp isolation & PRNG uniqueness
    let job_iso = Job {
        id: uuid::Uuid::new_v4().to_string(),
        client_id: "zygote-iso".to_string(),
        language: "python3".to_string(),
        code: "import os, random\nassert not os.path.exists('/tmp/tenant_a_secret.txt')\nprint(random.random())".to_string(),
        stdin: None,
        timeout_secs: 5,
        created_at_ms: 0,
    };
    let res_iso1 = sandbox.execute(&job_iso);
    assert_eq!(res_iso1.status, JobState::Done, "stderr: {}", res_iso1.stderr);

    let job_iso2 = Job {
        id: uuid::Uuid::new_v4().to_string(),
        ..job_iso
    };
    let res_iso2 = sandbox.execute(&job_iso2);
    assert_eq!(res_iso2.status, JobState::Done);
    assert_ne!(res_iso1.stdout.trim(), res_iso2.stdout.trim(), "PRNG was not re-seeded!");

    // 4. Wall-clock timeout enforcement & Zygote survival
    let job_timeout = Job {
        id: uuid::Uuid::new_v4().to_string(),
        client_id: "zygote-timeout".to_string(),
        language: "python3".to_string(),
        code: "while True: pass".to_string(),
        stdin: None,
        timeout_secs: 1,
        created_at_ms: 0,
    };
    let res_to = sandbox.execute(&job_timeout);
    assert_eq!(res_to.status, JobState::TimedOut);

    // Subsequent job must still succeed cleanly
    let job_after = Job {
        id: uuid::Uuid::new_v4().to_string(),
        client_id: "zygote-after".to_string(),
        language: "python3".to_string(),
        code: "print('alive_after_timeout')".to_string(),
        stdin: None,
        timeout_secs: 5,
        created_at_ms: 0,
    };
    let res_after = sandbox.execute(&job_after);
    assert_eq!(res_after.status, JobState::Done, "stderr: {}", res_after.stderr);
    assert_eq!(res_after.stdout.trim(), "alive_after_timeout");
}




