use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::Config;
use crate::model::{Job, JobState};

pub const MAX_OUTPUT_BYTES: u64 = 1024 * 1024; // 1 MB output limit

#[derive(Debug, Clone)]
pub struct SandboxExecutionResult {
    pub status: JobState,
    pub stdout: String,
    pub stderr: String,
    pub exit_code: Option<i32>,
    pub error_message: Option<String>,
    pub duration_ms: u64,
}

impl From<SandboxExecutionResult> for crate::store::ExecutionOutcome {
    fn from(res: SandboxExecutionResult) -> Self {
        Self {
            status: res.status,
            stdout: res.stdout,
            stderr: res.stderr,
            exit_code: res.exit_code,
            error_message: res.error_message,
            duration_ms: res.duration_ms,
        }
    }
}

pub trait Sandbox: Send + Sync {
    fn execute(&self, job: &Job) -> SandboxExecutionResult;
    fn shutdown(&self) {}
}

// ---------------------------------------------------------------------------
// Pre-Warmed Container Pool ("Bake and Burn")
// ---------------------------------------------------------------------------

fn check_docker_image_exists(image: &str) -> bool {
    Command::new("docker")
        .args(["image", "inspect", image])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn resolve_effective_image(configured: &str) -> String {
    if check_docker_image_exists(configured) {
        configured.to_string()
    } else if configured == "distjob-python:latest" {
        for fallback in &["python:3.11-slim", "python:3.11-alpine", "python:3"] {
            if check_docker_image_exists(fallback) {
                eprintln!(
                    "[WARN] Configured Docker image '{}' not found locally. Falling back to '{}'.",
                    configured, fallback
                );
                return fallback.to_string();
            }
        }
        configured.to_string()
    } else {
        configured.to_string()
    }
}

pub struct PrewarmedContainerPool {
    pool_size: usize,
    image: String,
    memory_limit: String,
    cpu_limit: String,
    pids_limit: u64,
    tmpfs_size: String,
    runtime: Option<String>,
    available: Mutex<VecDeque<String>>,
    condvar: Condvar,
    shutdown: Arc<AtomicBool>,
    replenish_threads:Mutex<Vec<thread::JoinHandle<()>>>,
    spawning_count : AtomicUsize,
}

impl PrewarmedContainerPool {
    pub fn start(config: &Config) -> Arc<Self> {
        // Clean up any orphan containers from previous unclean shutdowns
        if let Ok(output) = Command::new("docker")
            .args(["ps", "-aq", "--filter", "name=distjob-warm-"])
            .output()
        {
            let raw = String::from_utf8_lossy(&output.stdout);
            let ids: Vec<&str> = raw.split_whitespace().collect();
            if !ids.is_empty() {
                let _ = Command::new("docker").arg("rm").arg("-f").args(&ids).output();
            }
        }

        let shutdown = Arc::new(AtomicBool::new(false));
        let effective_image = resolve_effective_image(&config.docker_python_image);
        let pool = Arc::new(Self {
            pool_size: config.prewarmed_pool_size,
            image: effective_image,
            memory_limit: config.docker_memory.clone(),
            cpu_limit: config.docker_cpus.clone(),
            pids_limit: config.docker_pids_limit,
            tmpfs_size: config.docker_tmpfs_size.clone(),
            runtime: config.docker_runtime.clone(),
            available: Mutex::new(VecDeque::new()),
            condvar: Condvar::new(),
            shutdown: Arc::clone(&shutdown),
            spawning_count:AtomicUsize::new(0),
            replenish_threads: Mutex::new(Vec::new()),
        });

        // let pool_clone = Arc::clone(&pool);
        // let handle = thread::Builder::new()
        //     .name("distjob-warm-pool".to_string())
        //     .spawn(move || {
        //         pool_clone.replenish_loop();
        //     })
        //     .expect("Failed to spawn prewarmed pool thread");

        // *pool.replenish_thread.lock().unwrap() = Some(handle);
        // pool
        
        // we have mutliple threads acting as the replenishers
        let mut handles = Vec::with_capacity(config.prewarmed_pool_size); 
        for i in 0..config.prewarmed_pool_size{
            let pool_clone = Arc::clone(&pool); 
            let handle = thread::Builder::new().name(format!("distjob-warm-pool-{}" , i)).spawn(move || {
                pool_clone.replenish_loop();
            })
            .expect("failed to spawn prewarmed thread pool replenish threads");
            handles.push(handle); 
        }
        *pool.replenish_threads.lock().unwrap() = handles; 
        pool

    }

    /// Claim a standby container name from the pool in O(1).
    /// If successful, wakes the replenishment thread in the background.
    pub fn claim(&self) -> Option<String> {
        let mut available = self.available.lock().unwrap();
        let container = available.pop_front();
        if container.is_some() {
            self.condvar.notify_one();
        }
        container
    }

    /// Current count of warm standby containers ready for dispatch.
    pub fn available_count(&self) -> usize {
        self.available.lock().unwrap().len()
    }

    /// Target pool capacity.
    pub fn capacity(&self) -> usize {
        self.pool_size
    }

    fn replenish_loop(&self) {
        // this inner while loop does this , it keeps checking if the num of currently alive containers (ie currently executing + containers being ) is less than the pool size , so that we dont over spawn the containers. 
        while !self.shutdown.load(Ordering::Relaxed) {
            {
            let mut available = self.available.lock().unwrap();

            while available.len() + self.spawning_count.load(Ordering::SeqCst)>= self.pool_size && !self.shutdown.load(Ordering::Relaxed) {
                available = self.condvar.wait(available).unwrap();
                // if the num of containers are equal to the pool size (basically no container was killed so no need to replenish the containers) 
                // so the thread that is running this givess up ownership of available for other threads to use the lock . 
            }
            if self.shutdown.load(Ordering::Relaxed) {
                break;
            }

            // self.pool_size.saturating_sub(available.len()); 
            self.spawning_count.fetch_add(1, Ordering::SeqCst);  // add one to the spawning count (the num of containers currently being spawned) if the num of containers (alive) are less than the pool size 

          
        }


        let container_name = format!("distjob-warm-{}" , &Uuid::new_v4().to_string()[..8]); 
        if self.spawn_container(&container_name){
            let mut available = self.available.lock().unwrap(); 
            available.push_back(container_name); 
            self.spawning_count.fetch_sub(1, Ordering::SeqCst); 

        }
        else{
            self.spawning_count.fetch_sub(1, Ordering::SeqCst); 
            thread::sleep(Duration::from_secs(2));
        }
    }

        // Cleanup: remove all remaining standby containers
        // happens during shutdown. 
        let remaining: Vec<String> = self.available.lock().unwrap().drain(..).collect();
        for name in remaining {
            let _ = Command::new("docker").args(["rm", "-f", &name]).output();
        }
    }

    fn spawn_container(&self, container_name: &str) -> bool {
        let mut cmd = Command::new("docker");
        cmd.arg("run")
            .arg("-d")
            .arg("--name")
            .arg(container_name)
            .arg("--network")
            .arg("none")
            .arg("--memory")
            .arg(&self.memory_limit)
            .arg("--cpus")
            .arg(&self.cpu_limit)
            .arg("--pids-limit")
            .arg(self.pids_limit.to_string())
            .arg("--read-only")
            .arg("--tmpfs")
            .arg(format!("/tmp:rw,noexec,nosuid,size={}", self.tmpfs_size));

        if let Some(ref rt) = self.runtime {
            cmd.arg("--runtime").arg(rt);
        }

        cmd.arg(&self.image);
        cmd.arg("sleep").arg("infinity");
        cmd.stdout(Stdio::null()).stderr(Stdio::null());

        match cmd.output() {
            Ok(output) => output.status.success(),
            Err(e) => {
                eprintln!("[PrewarmedPool] Failed to spawn standby container '{}': {}", container_name, e);
                false
            }
        }
    }

    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Relaxed);
        self.condvar.notify_all();
        let handles : Vec<thread::JoinHandle<()>> = self.replenish_threads.lock().unwrap().drain(..).collect();  
        for handle in handles{
            let _ = handle.join();
        }

        
    }
}

impl Drop for PrewarmedContainerPool {
    fn drop(&mut self) {
        self.shutdown();
    }
}

// ---------------------------------------------------------------------------
// Docker + gVisor Sandbox
// ---------------------------------------------------------------------------

pub struct DockerSandbox {
    runtime: Option<String>,
    memory_limit: String,
    cpu_limit: String,
    pids_limit: u64,
    tmpfs_size: String,
    python_image: String,
    pool: Option<Arc<PrewarmedContainerPool>>,
}

impl DockerSandbox {
    pub fn new(config: &Config) -> Self {
        let effective_image = resolve_effective_image(&config.docker_python_image);
        let pool = if config.enable_prewarmed_pool {
            Some(PrewarmedContainerPool::start(config))
        } else {
            None
        };

        Self {
            runtime: config.docker_runtime.clone(),
            memory_limit: config.docker_memory.clone(),
            cpu_limit: config.docker_cpus.clone(),
            pids_limit: config.docker_pids_limit,
            tmpfs_size: config.docker_tmpfs_size.clone(),
            python_image: effective_image,
            pool,
        }
    }

    pub fn prewarmed_pool(&self) -> Option<&Arc<PrewarmedContainerPool>> {
        self.pool.as_ref()
    }

    fn resolve_language_spec(&self, lang: &str) -> Option<(&str, &'static str, Vec<String>)> {
        match lang.to_lowercase().as_str() {
            "python" | "python3" | "py" => Some((
                self.python_image.as_str(),
                "script.py",
                vec!["python3".to_string(), "/code/script.py".to_string()],
            )),
            "sh" | "bash" | "shell" => Some((
                "alpine:latest",
                "script.sh",
                vec!["sh".to_string(), "/code/script.sh".to_string()],
            )),
            "node" | "javascript" | "js" => Some((
                "node:alpine",
                "script.js",
                vec!["node".to_string(), "/code/script.js".to_string()],
            )),
            _ => None,
        }
    }

    /// Fast execution using a pre-warmed standby container.
    /// Code is injected into the container's tmpfs, executed with hard timeouts,
    /// and the container is burned in the background afterwards.
    fn execute_warm(
        &self,
        container_name: &str,
        job: &Job,
        start: Instant,
        timeout: Duration,
    ) -> SandboxExecutionResult {
        let (exec_binary, flag) = match job.language.to_lowercase().as_str() {
            "sh" | "bash" | "shell" => ("sh", "-c"),
            "node" | "javascript" | "js" => ("node", "-e"),
            _ => ("python3", "-c"),
        };

        // Single-Hop Direct Execution
        // Passes code directly via command-line argument (`-c`), eliminating the separate
        // staging round-trip (`cat > /tmp/...`) entirely.
        let mut exec_cmd = Command::new("docker");
        exec_cmd
            .args(["exec", "-i", container_name, exec_binary, flag, &job.code])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = match exec_cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                return SandboxExecutionResult {
                    status: JobState::Failed,
                    stdout: String::new(),
                    stderr: format!("Failed to exec in pre-warmed container: {}", e),
                    exit_code: Some(1),
                    error_message: Some(format!("Pre-warmed exec error: {}", e)),
                    duration_ms: start.elapsed().as_millis() as u64,
                };
            }
        };

        // Write stdin if provided and close pipe to send EOF
        if let Some(mut stdin) = child.stdin.take() {
            if let Some(ref input) = job.stdin {
                let _ = stdin.write_all(input.as_bytes());
            }
        }

        let mut stdout_handle = child.stdout.take().unwrap();
        let mut stderr_handle = child.stderr.take().unwrap();

        // asynch. read from the stderr and stdout buffer to prevent a buffer overflow (a deadlock)

        let stdout_thread = thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = (&mut stdout_handle).take(MAX_OUTPUT_BYTES).read_to_end(&mut buf); 
            let _ = std::io::copy(&mut stdout_handle , &mut std::io::sink()); 
            // we read from the stdout_pipe whatever bytes that remain (>MAX OUTPUT BYTES) into the std::io::sink() which is similar to /dev/null in Unix/linux 
            String::from_utf8_lossy(&buf).to_string()
        });

        let stderr_thread = thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = (&mut stderr_handle).take(MAX_OUTPUT_BYTES).read_to_end(&mut buf);
            let _ = std::io::copy(&mut stderr_handle , &mut std::io::sink()); 
            String::from_utf8_lossy(&buf).to_string()
        });

        let mut timed_out = false;
        let mut exit_status = None;
        let mut sleep_ms = 1; 
        while start.elapsed() < timeout {
            // checking up on the child process. whether it is done .. (we cant wait forver hence the time constraint )
            // try_wait() basically non blocking version of wait() 
            match child.try_wait() {
                Ok(Some(status)) => {
                    // done executing , 
                    exit_status = Some(status);
                    break;
                }
                Ok(None) => {
                    thread::sleep(Duration::from_millis(sleep_ms)); 
                    sleep_ms = ( sleep_ms*2).min(20);
                }
                Err(e) => {
                    eprintln!("Error waiting on warm child: {}", e);
                    break;
                }
            }
        }

        if exit_status.is_none() {
            timed_out = true;
            let _ = Command::new("docker").args(["kill", container_name]).output();
            let _ = child.kill();
            let _ = child.wait();
        }

        let stdout = stdout_thread.join().unwrap_or_default();
        let mut stderr = stderr_thread.join().unwrap_or_default();
        let duration_ms = start.elapsed().as_millis() as u64;

        if timed_out {
            stderr.push_str(&format!(
                "\n[Broker] Execution timed out after {} seconds and was forcibly killed.",
                job.timeout_secs
            ));
            SandboxExecutionResult {
                status: JobState::TimedOut,
                stdout,
                stderr,
                exit_code: None,
                error_message: Some(format!("Job timed out after {} seconds", job.timeout_secs)),
                duration_ms,
            }
        } else {
            let code = exit_status.and_then(|s| s.code());
            let status = match code {
                Some(0) => JobState::Done,
                _ => JobState::Failed,
            };
            SandboxExecutionResult {
                status,
                stdout,
                stderr,
                exit_code: code,
                error_message: if status == JobState::Failed {
                    Some(format!("Process exited with code {:?}", code))
                } else {
                    None
                },
                duration_ms,
            }
        }
    }

    /// On-demand fallback execution: spawns a single-use container via 'docker run --rm'.
    fn execute_on_demand(&self, job: &Job, start: Instant, timeout: Duration) -> SandboxExecutionResult {
        let (image, script_filename, run_args) = match self.resolve_language_spec(&job.language) {
            Some(spec) => spec,
            None => {
                return SandboxExecutionResult {
                    status: JobState::Failed,
                    stdout: String::new(),
                    stderr: format!("Unsupported language: '{}'", job.language),
                    exit_code: Some(1),
                    error_message: Some(format!("Unsupported language: '{}'", job.language)),
                    duration_ms: start.elapsed().as_millis() as u64,
                };
            }
        };

        // Create ephemeral host directory for mounting
        let container_name = format!("distjob-{}", job.id);
        let host_temp_dir: PathBuf = std::env::temp_dir().join(&container_name);

        if let Err(e) = fs::create_dir_all(&host_temp_dir) {
            return SandboxExecutionResult {
                status: JobState::Failed,
                stdout: String::new(),
                stderr: format!("Failed to create host temp dir: {}", e),
                exit_code: Some(1),
                error_message: Some(format!("Filesystem error: {}", e)),
                duration_ms: start.elapsed().as_millis() as u64,
            };
        }

        let script_path = host_temp_dir.join(script_filename);
        if let Err(e) = fs::write(&script_path, &job.code) {
            let _ = fs::remove_dir_all(&host_temp_dir);
            return SandboxExecutionResult {
                status: JobState::Failed,
                stdout: String::new(),
                stderr: format!("Failed to write code to file: {}", e),
                exit_code: Some(1),
                error_message: Some(format!("Filesystem error: {}", e)),
                duration_ms: start.elapsed().as_millis() as u64,
            };
        }

        let mut cmd = Command::new("docker");
        cmd.arg("run")
            .arg("-i")
            .arg("--rm")
            .arg("--name")
            .arg(&container_name)
            .arg("--network")
            .arg("none")
            .arg("--memory")
            .arg(&self.memory_limit)
            .arg("--cpus")
            .arg(&self.cpu_limit)
            .arg("--pids-limit")
            .arg(self.pids_limit.to_string())
            .arg("--read-only")
            .arg("--tmpfs")
            .arg(format!("/tmp:rw,noexec,nosuid,size={}", self.tmpfs_size))
            .arg("-v")
            .arg(format!("{}:/code:ro", host_temp_dir.display()));

        if let Some(ref rt) = self.runtime {
            cmd.arg("--runtime").arg(rt);
        }

        cmd.arg(image);
        for arg in run_args {
            cmd.arg(arg);
        }

        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                let _ = fs::remove_dir_all(&host_temp_dir);
                return SandboxExecutionResult {
                    status: JobState::Failed,
                    stdout: String::new(),
                    stderr: format!("Failed to spawn docker process (is Docker running?): {}", e),
                    exit_code: Some(1),
                    error_message: Some(format!("Docker invocation error: {}", e)),
                    duration_ms: start.elapsed().as_millis() as u64,
                };
            }
        };

        // Write stdin if provided and close pipe to send EOF
        if let Some(mut stdin) = child.stdin.take() {
            if let Some(ref input) = job.stdin {
                let _ = stdin.write_all(input.as_bytes());
            }
        }

        let mut stdout_handle = child.stdout.take().unwrap();
        let mut stderr_handle = child.stderr.take().unwrap();

        let stdout_thread = thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = (&mut stdout_handle).take(MAX_OUTPUT_BYTES).read_to_end(&mut buf);
            let _ = std::io::copy(&mut stdout_handle , &mut std::io::sink());
            String::from_utf8_lossy(&buf).to_string()
        });

        let stderr_thread = thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = (&mut stderr_handle).take(MAX_OUTPUT_BYTES).read_to_end(&mut buf);
            let _ = std::io::copy(&mut stderr_handle , &mut std::io::sink());
            String::from_utf8_lossy(&buf).to_string()
        });

        let mut timed_out = false;
        let mut exit_status = None;
        let mut sleep_ms = 1;

        while start.elapsed() < timeout {
            match child.try_wait() {
                Ok(Some(status)) => {
                    exit_status = Some(status);
                    break;
                }
                Ok(None) => {
                    thread::sleep(Duration::from_millis(sleep_ms));
                    sleep_ms = (sleep_ms * 2).min(25);
                }
                Err(e) => {
                    eprintln!("Error waiting on child: {}", e);
                    break;
                }
            }
        }

        if exit_status.is_none() {
            timed_out = true;
            let _ = Command::new("docker")
                .args(["kill", &container_name])
                .output();
            let _ = child.kill();
            let _ = child.wait();
        }

        let stdout = stdout_thread.join().unwrap_or_default();
        let mut stderr = stderr_thread.join().unwrap_or_default();
        let _ = fs::remove_dir_all(&host_temp_dir);
        let duration_ms = start.elapsed().as_millis() as u64;

        if timed_out {
            stderr.push_str(&format!(
                "\n[Broker] Execution timed out after {} seconds and was forcibly killed.",
                job.timeout_secs
            ));
            SandboxExecutionResult {
                status: JobState::TimedOut,
                stdout,
                stderr,
                exit_code: None,
                error_message: Some(format!("Job timed out after {} seconds", job.timeout_secs)),
                duration_ms,
            }
        } else {
            let code = exit_status.and_then(|s| s.code());
            let status = match code {
                Some(0) => JobState::Done, 
                _ => JobState::Failed,
            };
            SandboxExecutionResult {
                status,
                stdout,
                stderr,
                exit_code: code,
                error_message: if status == JobState::Failed {
                    Some(format!("Process exited with code {:?}", code))
                } else {
                    None
                },
                duration_ms,
            }
        }
    }
}

impl Sandbox for DockerSandbox {
    fn execute(&self, job: &Job) -> SandboxExecutionResult {
        let start = Instant::now();
        let timeout = Duration::from_secs(job.timeout_secs);

        let is_python_or_sh = matches!(job.language.to_lowercase().as_str(), "python" | "python3" | "py" | "sh" | "bash" | "shell");

        // Fast path: use a pre-warmed container from standby pool if available
        if is_python_or_sh
            && let Some(pool) = &self.pool
            && let Some(warm_name) = pool.claim()
        {
            let result = self.execute_warm(&warm_name, job, start, timeout);

            // Asynchronously burn the container in background (zero latency impact for user)
            thread::spawn(move || {
                let _ = Command::new("docker").args(["rm", "-f", &warm_name]).output();
            });

            return result;
        }

        // On-demand path: docker run --rm
        self.execute_on_demand(job, start, timeout)
    }

    fn shutdown(&self) {
        if let Some(pool) = &self.pool {
            pool.shutdown();
        }
    }
}

// ---------------------------------------------------------------------------
// nsjail Sandbox (Lightweight Linux Namespaces & Seccomp Sandbox)
// ---------------------------------------------------------------------------

fn parse_memory_bytes(mem: &str) -> u64 {
    let trimmed = mem.trim();
    if let Some(val) = trimmed.strip_suffix(|c| c == 'm' || c == 'M') {
        val.parse::<u64>().unwrap_or(128) * 1024 * 1024
    } else if let Some(val) = trimmed.strip_suffix(|c| c == 'g' || c == 'G') {
        val.parse::<u64>().unwrap_or(1) * 1024 * 1024 * 1024
    } else if let Some(val) = trimmed.strip_suffix(|c| c == 'k' || c == 'K') {
        val.parse::<u64>().unwrap_or(128 * 1024) * 1024
    } else {
        trimmed.parse::<u64>().unwrap_or(128 * 1024 * 1024)
    }
}

/// Translates a host file or directory path into its corresponding path inside the
/// `nsjail-dev` Docker container where the host project workspace is bind-mounted at `/workspace`.
pub fn resolve_shim_container_path(path: &str) -> String {
    if path.is_empty() {
        return String::new();
    }
    if path.starts_with("/workspace") {
        return path.to_string();
    }
    let clean = path.strip_prefix("./").unwrap_or(path);
    if !clean.starts_with('/') {
        format!("/workspace/{}", clean)
    } else if let Ok(cwd) = std::env::current_dir() {
        if let Some(cwd_str) = cwd.to_str() {
            if let Some(rel) = clean.strip_prefix(cwd_str) {
                let rel_clean = rel.strip_prefix('/').unwrap_or(rel);
                return format!("/workspace/{}", rel_clean);
            }
        }
        path.to_string()
    } else {
        path.to_string()
    }
}

pub struct NsjailSandbox {
    pub nsjail_bin: String,
    pub rootfs_path: String,
    pub memory_limit_bytes: u64,
    pub pids_limit: u64,
    pub enable_cgroups: bool,
    pub uid_pool_size: u32,
    pub seccomp_policy: String,
    next_slot_id: AtomicU32,
}

impl NsjailSandbox {
    pub fn new(config: &Config) -> Self {
        // Dynamically derive the UID pool size from server concurrency settings.
        let uid_pool_size = ((config.worker_count * 4).max(16)) as u32;
        /*
        
        so because we disabled CLONE_NEWUSER , all jobs we used to run with the same user id (which was hardcoded to 1000) 
        Thats bad because the rlimits we set (in case of a fallback , which occurs on non linux machines , cuz in that case we run nsjail inside a docker container... => we cant set cgroups) 
        Rlimits (rlimit_nproc ) keep track of processes spawned by each uid. So different user's code (which are running with the same uid , start contributing to this limit.) 
        Hence triggering false alarms for fork bombs..

        So we rotate amongst some slots of uids . As long as the num of available uids >= number of workers , then it is mathematically guarenteed that two jobs never share the same uid.As long as it is guarenteed that because of timeout limits we can prune long lastinng jobs so we cant loop back to the same uid . 
        In our case we just do an atomic addition each time we run a job (which is way cheaper than say picking a random uid)
        
         */

        // Safety check: uid_pool_size must strictly be >= worker_count to guarantee
        // that concurrent worker threads never collide on the same Linux UID.
        assert!(
            (uid_pool_size as usize) >= config.worker_count,
            "Safety invariant violated: Nsjail uid_pool_size ({}) must be >= worker_count ({}) to guarantee zero concurrent UID collisions!",
            uid_pool_size,
            config.worker_count
        );
        

        let is_shim = config.nsjail_bin.contains("nsjail_docker_shim.sh");
        let rootfs_path = if is_shim {
            resolve_shim_container_path(&config.nsjail_rootfs)
        } else {
            config.nsjail_rootfs.clone()
        };
        let seccomp_policy = if is_shim {
            resolve_shim_container_path(&config.nsjail_seccomp_policy)
        } else {
            config.nsjail_seccomp_policy.clone()
        };

        Self {
            nsjail_bin: config.nsjail_bin.clone(),
            rootfs_path,
            memory_limit_bytes: parse_memory_bytes(&config.docker_memory),
            pids_limit: config.docker_pids_limit,
            enable_cgroups: config.nsjail_enable_cgroups,
            uid_pool_size,
            seccomp_policy,
            next_slot_id: AtomicU32::new(0),
        }
    }
}

impl Sandbox for NsjailSandbox {
    fn execute(&self, job: &Job) -> SandboxExecutionResult {
        let start = Instant::now();
        let timeout = Duration::from_secs(job.timeout_secs);

        let (exec_binary, exec_args) = match job.language.to_lowercase().as_str() {
            "sh" | "bash" | "shell" => ("/bin/sh", vec!["-c", &job.code]),
            "python" | "python3" | "py" => ("/usr/local/bin/python3", vec!["-c", &job.code]),
            other => {
                return SandboxExecutionResult {
                    status: JobState::Failed,
                    stdout: String::new(),
                    stderr: format!("Unsupported language for nsjail: '{}'", other),
                    exit_code: Some(1),
                    error_message: Some(format!("Unsupported language: '{}'", other)),
                    duration_ms: start.elapsed().as_millis() as u64,
                };
            }
        };

        // Dynamically partition execution UIDs (1000 .. 1000 + uid_pool_size) so that concurrent
        // jobs running across worker threads never share the same Linux UID.
        // This guarantees that `RLIMIT_NPROC` (which the Linux kernel tracks per real UID system-wide)
        // is strictly isolated per execution slot, preventing concurrent jobs from starving each other.
        let slot = self.next_slot_id.fetch_add(1, Ordering::Relaxed) % self.uid_pool_size;
        let execution_uid = (1000 + slot).to_string();

        let mut cmd = Command::new(&self.nsjail_bin);
        cmd.arg("-Q") // really quiet (fatal messages only)
            .arg("--mode").arg("o") // standalone once
            .arg("--chroot").arg(&self.rootfs_path) // refers to the rootfile system of the nsjail sandbox 
            .arg("--user").arg(&execution_uid)
            .arg("--group").arg(&execution_uid)
            .arg("--time_limit").arg(job.timeout_secs.to_string())
            .arg("--disable_proc") // disables mounting of proc file system to the sandbox
            .arg("--disable_clone_newuser") // disables nested user namespace so read-only rootfs remount succeeds
            .arg("--mount").arg("none:/tmp:tmpfs:size=67108864"); // ephemeral in-memory tmpfs per job (evaporates on process exit)

        // Restrict multi-core thread pool pre-allocations in linear algebra libraries (OpenBLAS/OpenMP/MKL).
        // Without this, libraries like NumPy detect all host CPU cores and allocate thread buffers
        // per core at import time (~32MB x num_cores), exhausting `RLIMIT_AS` before execution starts.
        cmd.arg("-E").arg("OPENBLAS_NUM_THREADS=1")
            .arg("-E").arg("OMP_NUM_THREADS=1")
            .arg("-E").arg("MKL_NUM_THREADS=1")
            .arg("-E").arg("NUMEXPR_NUM_THREADS=1")
            .arg("-E").arg("VECLIB_MAXIMUM_THREADS=1"); 

        if !self.seccomp_policy.is_empty() {
            cmd.arg("--seccomp_policy").arg(&self.seccomp_policy);
        } 

        // passing the policy as an argument . To disable problematic syscalls (like ptrace). I dont know much about that but the rough idea is that 
        // using ptrace one process (tracer) can trace another process (tracee) and modify the execution of that process (code injection , code reading) 
        // It was involved in major container escape and local privelage escalation bugs.



        // a issue with the previous code here was that , since we were mounting the filesystem as rw any changes to the rootfs would be reflected to the .rootfs dir on the host (since we mount this dir inside the docker container which runs the nsjail binary) 
        // because of that the file system was commmon and easily readable / writable to other clients too. 

        // the rw flag was added (due to negligence on my part , i did not think very hard) , but the rough idea was this . NsJail by default has a ReadOnly filesystem but the nsjail process is running in a user namespace and hence isnt privilaged outside this namespace the linux kernel doesnot allow it to change the mode (ro , rw) of the filesystem . 
        // hence my coding agent used -rw to explicitly run nsjail to allow writes to the filesystem . 

        // The fixes were : removed rw flag . disabled_clone_newuser , which in the source code of nsjail has definition : 

        //"disable_clone_newuser", no_argument, nullptr, 0x0402 }, "Don't use CLONE_NEWUSER. Requires euid==0" }  

        // Which basically just disables the formation of a new user namespace , so that nsjail can modify the filesystem to be read only. 

        // we did allow writes to tmp dir though , but that dir is emphermal . And we mount it as tmpfs so it is in memory (ram) 


        if self.enable_cgroups {
            cmd.arg("--detect_cgroupv2")
                .arg("--cgroup_mem_max").arg(self.memory_limit_bytes.to_string())
                .arg("--cgroup_pids_max").arg(self.pids_limit.to_string());
        } 
        else {
            //when enable_cgroups is false (e.g. inside a Docker container without cgroup delegation),
            // we fall back to Nsjail's native kernel rlimits.
            let mem_mb = (self.memory_limit_bytes / (1024 * 1024)).max(1);
            cmd.arg("--rlimit_as").arg(mem_mb.to_string())
                .arg("--rlimit_nproc").arg(self.pids_limit.to_string()) // fork bombs 
                .arg("--rlimit_fsize").arg("16") // cap single file writes to 16 MB
                .arg("--rlimit_core").arg("0");  // disable core dumps to prevent disk bloat
            //memory (RLIMIT_AS), num of processes/threads (fork bombs via RLIMIT_NPROC), max file size (RLIMIT_FSIZE).
        }

        cmd.arg("--").arg(exec_binary);
        for a in exec_args {
            cmd.arg(a);
        }

        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                return SandboxExecutionResult {
                    status: JobState::Failed,
                    stdout: String::new(),
                    stderr: format!("Failed to spawn nsjail binary ('{}'): {}. Ensure nsjail is installed.", self.nsjail_bin, e),
                    exit_code: Some(1),
                    error_message: Some(format!("nsjail spawn error: {}", e)),
                    duration_ms: start.elapsed().as_millis() as u64,
                };
            }
        };

        // Write stdin if provided and close pipe to send EOF
        if let Some(mut stdin) = child.stdin.take() {
            if let Some(ref input) = job.stdin {
                let _ = stdin.write_all(input.as_bytes());
            }
        }

        let mut stdout_handle = child.stdout.take().unwrap();
        let mut stderr_handle = child.stderr.take().unwrap();

        let stdout_thread = thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = (&mut stdout_handle).take(MAX_OUTPUT_BYTES).read_to_end(&mut buf);
            let _ = std::io::copy(&mut stdout_handle, &mut std::io::sink());
            String::from_utf8_lossy(&buf).to_string()
        });

        let stderr_thread = thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = (&mut stderr_handle).take(MAX_OUTPUT_BYTES).read_to_end(&mut buf);
            let _ = std::io::copy(&mut stderr_handle, &mut std::io::sink());
            String::from_utf8_lossy(&buf).to_string()
        });

        let mut timed_out = false;
        let mut exit_status = None;
        let mut sleep_ms = 1;

        while start.elapsed() < timeout {
            match child.try_wait() {
                Ok(Some(status)) => {
                    exit_status = Some(status);
                    break;
                }
                Ok(None) => {
                    thread::sleep(Duration::from_millis(sleep_ms));
                    sleep_ms = (sleep_ms * 2).min(20);
                }
                Err(e) => {
                    eprintln!("Error waiting on nsjail child: {}", e);
                    break;
                }
            }
        }

        if exit_status.is_none() {
            timed_out = true;
            let _ = child.kill();
            let _ = child.wait();
        }

        let stdout = stdout_thread.join().unwrap_or_default();
        let mut stderr = stderr_thread.join().unwrap_or_default();
        let duration_ms = start.elapsed().as_millis() as u64;

        if timed_out {
            stderr.push_str(&format!(
                "\n[Broker] Execution timed out after {} seconds and was forcibly killed.",
                job.timeout_secs
            ));
            SandboxExecutionResult {
                status: JobState::TimedOut,
                stdout,
                stderr,
                exit_code: None,
                error_message: Some(format!("Job timed out after {} seconds", job.timeout_secs)),
                duration_ms,
            }
        } else {
            let code = exit_status.and_then(|s| s.code());
            let status = match code {
                Some(0) => JobState::Done,
                Some(137) => JobState::TimedOut, // 128 + 9 (SIGKILL from nsjail's time_limit)
                _ => JobState::Failed,
            };
            SandboxExecutionResult {
                status,
                stdout,
                stderr,
                exit_code: code,
                error_message: if status == JobState::Failed {
                    Some(format!("Process exited with code {:?}", code))
                } else if status == JobState::TimedOut {
                    Some(format!("Job timed out after {} seconds (SIGKILL)", job.timeout_secs))
                } else {
                    None
                },
                duration_ms,
            }
        }
    }
}

// ============================================================================
// Hardened Python Zygote Sandbox (Pre-warmed Copy-on-Write Forking)
// ============================================================================

#[derive(Serialize)]
struct ZygoteRequest<'a> {
    id: &'a str,
    code: &'a str,
    stdin: Option<&'a str>,
    uid: u32,
    timeout_secs: u64,
    mem_bytes: u64,
    pids_limit: u64,
    fsize_bytes: u64,
}

#[derive(Deserialize, Debug)]
struct ZygoteResponse {
    id: String,
    stdout: String,
    stderr: String,
    exit_code: Option<i32>,
    timed_out: bool,
    duration_ms: u64,
}

struct ZygoteDaemonHandle {
    child: Child, // runs the zygote binary container , spawns in as a child process .
    stdin: ChildStdin, // stdin to that child process.
    reader_thread: Option<thread::JoinHandle<()>>, // spawning a reader thread to read responses from the sandbox.
}

pub struct ZygoteSandbox {
    // shared amongst all workers 
    pub rootfs_path: String,
    pub memory_limit_bytes: u64,
    pub pids_limit: u64,
    pub uid_pool_size: u32,
    next_slot_id: AtomicU32,
    daemon: Mutex<Option<ZygoteDaemonHandle>>, // runs the zygote sandbox binary in the container.
    pending: Arc<Mutex<HashMap<String, mpsc::Sender<ZygoteResponse>>>>, // hash map of Job Identifer (job id) and a sender handle
    fallback_nsjail: NsjailSandbox,
}

impl ZygoteSandbox {
    pub fn new(config: &Config) -> Self {
        let uid_pool_size = ((config.worker_count * 4).max(16)) as u32;
        assert!(
            (uid_pool_size as usize) >= config.worker_count,
            "Safety invariant violated: Zygote uid_pool_size ({}) must be >= worker_count ({})!",
            uid_pool_size,
            config.worker_count
        );

        let fallback_nsjail = NsjailSandbox::new(config);

        #[cfg(target_os = "macos")]
        let rootfs_path = resolve_shim_container_path(&config.nsjail_rootfs);
        #[cfg(not(target_os = "macos"))]
        let rootfs_path = config.nsjail_rootfs.clone();

        // Pre-imported NumPy + CPython stdlib occupies ~120-160MB of virtual address space
        // (shared via CoW across all children), so ensure RLIMIT_AS has room above baseline.
        let memory_limit_bytes = parse_memory_bytes(&config.docker_memory).max(256 * 1024 * 1024);

        let pending = Arc::new(Mutex::new(HashMap::new()));
        let daemon = Self::spawn_daemon(&rootfs_path, Arc::clone(&pending))
            .expect("Failed to start Zygote daemon. Ensure nsjail-dev is running and ./zygote/build.sh has been executed.");

        Self {
            rootfs_path,
            memory_limit_bytes,
            pids_limit: config.docker_pids_limit,
            uid_pool_size,
            next_slot_id: AtomicU32::new(0),
            daemon: Mutex::new(Some(daemon)),
            pending,
            fallback_nsjail,
        }
    }

    fn spawn_daemon(
        rootfs_path: &str,
        pending: Arc<Mutex<HashMap<String, mpsc::Sender<ZygoteResponse>>>>,
    ) -> Result<ZygoteDaemonHandle, String> {
        let mut cmd = if cfg!(target_os = "macos") {
            // if the host os is not linux , then run the compiled binary inside the nsjail-dev container 
            let mut c = Command::new("docker");
            c.args([
                "exec",
                "-i",
                "nsjail-dev",
                "/workspace/zygote/zygote_launcher",
                rootfs_path,
                "/workspace/zygote",
            ]);
            c
        } else {
            let mut c = Command::new("./zygote/zygote_launcher");
            c.args([rootfs_path, "./zygote"]);
            c
        };

        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("Failed to spawn zygote_launcher: {}", e))?;

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| "Failed to open zygote stdin".to_string())?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "Failed to open zygote stdout".to_string())?;

        let mut reader = BufReader::new(stdout);
        let mut ready_line = String::new();
        reader
            .read_line(&mut ready_line)
            .map_err(|e| format!("Failed reading Zygote readiness handshake: {}", e))?;
        if !ready_line.contains("\"ready\":true") {
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!(
                "Unexpected Zygote readiness handshake: '{}'",
                ready_line.trim()
            ));
        }

        //block on readline until we recieve a "readiness hanshake" signalling that the zygote child process (job) has finished init. 

        let pending_clone = Arc::clone(&pending);
        let reader_thread = thread::Builder::new()
            .name("distjob-zygote-reader".to_string())
            .spawn(move || {
                let mut line = String::new();
                loop {
                    line.clear();
                    match reader.read_line(&mut line) {
                        Ok(0) => break, // EOF
                        Ok(_) => {
                            let trimmed = line.trim();
                            if trimmed.is_empty() {
                                continue;
                            }
                            if let Ok(resp) = serde_json::from_str::<ZygoteResponse>(trimmed) {
                                // we got a response (non empty and not a EOF) remove that jobid from the pending hashmap and send that job response forward. 
                                let tx = pending_clone.lock().unwrap().remove(&resp.id);
                                if let Some(tx) = tx {
                                    let _ = tx.send(resp);
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }
            })
            .map_err(|e| format!("Failed to spawn Zygote reader thread: {}", e))?;
        // return the daemon handle with that lanucher binary executing and a stdin to that process and a reader thread to read for responses (we spawn a new thread here cuz readline is blocking)
        Ok(ZygoteDaemonHandle {
            child,
            stdin,
            reader_thread: Some(reader_thread),
        })
    }
}

impl Drop for ZygoteSandbox {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.daemon.lock() {
            if let Some(mut handle) = guard.take() {
                let _ = handle.stdin.write_all(b"{\"action\":\"shutdown\"}\n");
                let _ = handle.stdin.flush();
                drop(handle.stdin);
                let _ = handle.child.wait();
                if let Some(t) = handle.reader_thread.take() {
                    let _ = t.join();
                }
            }
        }
    }
}

impl Sandbox for ZygoteSandbox {
    fn execute(&self, job: &Job) -> SandboxExecutionResult {
        let lang = job.language.to_lowercase();
        if !matches!(lang.as_str(), "python" | "python3" | "py") {
            return self.fallback_nsjail.execute(job);
        }

        let start = Instant::now();
        let slot = self.next_slot_id.fetch_add(1, Ordering::Relaxed) % self.uid_pool_size;
        let execution_uid = 1000 + slot;

        let req = ZygoteRequest {
            id: &job.id,
            code: &job.code,
            stdin: job.stdin.as_deref(),
            uid: execution_uid,
            timeout_secs: job.timeout_secs,
            mem_bytes: self.memory_limit_bytes,
            pids_limit: self.pids_limit,
            fsize_bytes: 16 * 1024 * 1024,
        };

        let mut payload = match serde_json::to_string(&req) {
            Ok(s) => s,
            Err(e) => {
                return SandboxExecutionResult {
                    status: JobState::Failed,
                    stdout: String::new(),
                    stderr: format!("Failed to serialize Zygote request: {}", e),
                    exit_code: Some(1),
                    error_message: Some(format!("Serialization error: {}", e)),
                    duration_ms: start.elapsed().as_millis() as u64,
                };
            }
        };
        payload.push('\n');

        let (tx, rx) = mpsc::channel();
        self.pending.lock().unwrap().insert(job.id.clone(), tx);
        // send the transmitting end of the mpsc channel , one for each job 

        // Lock daemon stdin only for the few microseconds needed to write the JSON line
        {
            let mut guard = self.daemon.lock().unwrap();
            let write_res = if let Some(ref mut handle) = *guard {
                handle
                    .stdin
                    .write_all(payload.as_bytes())
                    .and_then(|_| handle.stdin.flush())
            } else {
                Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "Zygote daemon is not running",
                ))
            };

            if let Err(e) = write_res {
                self.pending.lock().unwrap().remove(&job.id);
                return SandboxExecutionResult {
                    status: JobState::Failed,
                    stdout: String::new(),
                    stderr: format!("Failed to dispatch job to Zygote daemon: {}", e),
                    exit_code: Some(1),
                    error_message: Some(format!("Zygote dispatch error: {}", e)),
                    duration_ms: start.elapsed().as_millis() as u64,
                };
            }
        }

        // Wait for Zygote child result (with a small grace buffer above job.timeout_secs)
        let wait_limit = Duration::from_secs(job.timeout_secs + 5);
        match rx.recv_timeout(wait_limit) {
            Ok(resp) => {
                let status = if resp.timed_out {
                    JobState::TimedOut
                } else if resp.exit_code == Some(0) {
                    JobState::Done
                } else {
                    JobState::Failed
                };
                SandboxExecutionResult {
                    status,
                    stdout: resp.stdout,
                    stderr: resp.stderr,
                    exit_code: resp.exit_code,
                    error_message: if status == JobState::TimedOut {
                        Some(format!("Job timed out after {} seconds (Zygote)", job.timeout_secs))
                    } else if status == JobState::Failed {
                        Some(format!("Process exited with code {:?}", resp.exit_code))
                    } else {
                        None
                    },
                    duration_ms: resp.duration_ms.max(start.elapsed().as_millis() as u64),
                }
            }
            Err(_) => {
                self.pending.lock().unwrap().remove(&job.id);
                SandboxExecutionResult {
                    status: JobState::TimedOut,
                    stdout: String::new(),
                    stderr: format!(
                        "[Broker] Timed out waiting for Zygote response after {}s.",
                        job.timeout_secs
                    ),
                    exit_code: None,
                    error_message: Some("Zygote wait timeout".to_string()),
                    duration_ms: start.elapsed().as_millis() as u64,
                }
            }
        }
    }
}


