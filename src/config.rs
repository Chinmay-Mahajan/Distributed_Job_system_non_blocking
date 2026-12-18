use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SandboxType {
    /// Full Docker sandbox with gVisor / limits as specified in plan.md
    Docker,
    /// Fast lightweight Linux namespaces sandbox via nsjail
    Nsjail,
    /// Pre-warmed Python Zygote forking sandbox with per-child namespaces, rlimits & Seccomp-BPF
    Zygote,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub bind_address: String,
    pub worker_count: usize,
    pub max_in_flight_per_client: usize,
    pub default_timeout_secs: u64,
    pub max_timeout_secs: u64,
    pub result_ttl: Duration,
    pub cleanup_interval: Duration,
    pub sandbox_type: SandboxType,
    pub docker_runtime: Option<String>,
    pub docker_memory: String,
    pub docker_cpus: String,
    pub docker_pids_limit: u64,
    pub docker_tmpfs_size: String,
    pub enable_queue_limit: bool,
    pub queue_limit_multiplier: usize,
    pub enable_two_queue_scheduler: bool,
    pub enable_prewarmed_pool: bool,
    pub prewarmed_pool_size: usize,
    pub docker_python_image: String,
    pub store_shards: usize,
    pub enable_async_server: bool,
    pub redis_url: String,
    pub l1_max_capacity: usize,
    pub l1_ttl: Duration,
    pub l2_redis_ttl_secs: u64,
    pub max_polls_per_sec: u32,
    pub max_poll_strikes: u32,
    pub l2_penalty_ttl_secs: u64,
    pub client_idle_timeout: Duration,
    pub auto_scale: bool,
    pub nsjail_bin: String,
    pub nsjail_rootfs: String,
    pub nsjail_enable_cgroups: bool,
    pub nsjail_seccomp_policy: String,
    pub enable_redis_store: bool,
    pub redis_store_url: String,
    pub metrics_port: Option<u16>,
    pub enable_http: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bind_address: "127.0.0.1:7000".to_string(), // the port that we are serving our server on. (locally) 
            worker_count: 4,
            max_in_flight_per_client: 2, // max num of current running jobs for each client 
            default_timeout_secs: 10, //  wall clock time for a single job (running) 
            max_timeout_secs: 60,
            result_ttl: Duration::from_secs(600), // 10 minutes (per plan.md §2.6) WE DONT WANT RESULTS TO STAY IN THE MEMORY FOREVER ! 
            cleanup_interval: Duration::from_secs(30), // A background thread clears the entries in the store with time elapsed > result_ttl
            sandbox_type: SandboxType::Docker,
            docker_runtime: std::env::var("DISTJOB_DOCKER_RUNTIME").ok(), // e.g. "runsc"
            docker_memory: "128m".to_string(),
            docker_cpus: "0.75".to_string(),
            docker_pids_limit: 64,
            docker_tmpfs_size: "64m".to_string(),
            enable_queue_limit: true,
            queue_limit_multiplier: 5,
            enable_two_queue_scheduler: true,
            enable_prewarmed_pool: true,
            prewarmed_pool_size: 4,
            docker_python_image: "distjob-python:latest".to_string(),
            store_shards: crate::store::DEFAULT_SHARDS,
            enable_async_server: false,
            redis_url: "redis://127.0.0.1:6379/1".to_string(),
            l1_max_capacity: 10_000,
            l1_ttl: Duration::from_secs(120),
            l2_redis_ttl_secs: 3600,
            max_polls_per_sec: 25,
            max_poll_strikes: 3,
            l2_penalty_ttl_secs: 60,
            client_idle_timeout: Duration::from_secs(300), // 5 minutes max inactivity before kicking idle client
            auto_scale: false,
            nsjail_bin: "nsjail".to_string(),
            nsjail_rootfs: "./rootfs".to_string(),
            nsjail_enable_cgroups: false,
            nsjail_seccomp_policy: "./policies/sandbox.policy".to_string(), // applying syscall filtering for problematic syscalls  
            enable_redis_store: false,
            redis_store_url: "redis://127.0.0.1:6379/2".to_string(),
            metrics_port: None,
            enable_http: false,
        }
    }
}

impl Config {
    /// Detects host & Docker hardware capacity and updates worker count, prewarmed pool,
    /// client cap, and store shards accordingly.
    pub fn apply_auto_scale(&mut self) -> crate::machine_config::MachineProfile {
        let profile = crate::machine_config::MachineProfile::make_from_machine();
        let auto = profile.autoscale();
        self.worker_count = auto.worker_count;
        self.prewarmed_pool_size = auto.prewarmed_pool_size;
        self.max_in_flight_per_client = auto.max_in_flight_per_client;
        self.store_shards = auto.store_shards;
        self.auto_scale = true;
        profile
    }

    pub fn from_env() -> Self {
        let mut config = Self::default();

        if let Ok(val) = std::env::var("DISTJOB_AUTO") {
            if matches!(val.to_lowercase().as_str(), "true" | "1" | "yes") {
                config.apply_auto_scale();
            }
        }

        if let Ok(addr) = std::env::var("DISTJOB_BIND_ADDR") {
            config.bind_address = addr;
        }
        if let Ok(Ok(val)) = std::env::var("DISTJOB_WORKERS").map(|w| w.parse::<usize>()) {
            config.worker_count = val;
        }
        if let Ok(Ok(val)) = std::env::var("DISTJOB_CLIENT_CAP").map(|c| c.parse::<usize>()) {
            config.max_in_flight_per_client = val;
        }
        if let Ok(s_type) = std::env::var("DISTJOB_SANDBOX") {
            match s_type.to_lowercase().as_str() {
                "docker" => config.sandbox_type = SandboxType::Docker,
                "nsjail" => config.sandbox_type = SandboxType::Nsjail,
                "zygote" => config.sandbox_type = SandboxType::Zygote,
                _ => {}
            }
        }
        if let Ok(bin) = std::env::var("DISTJOB_NSJAIL_BIN") {
            config.nsjail_bin = bin;
        }
        if let Ok(rootfs) = std::env::var("DISTJOB_ROOTFS") {
            config.nsjail_rootfs = rootfs;
        }
        if let Ok(cg) = std::env::var("DISTJOB_NSJAIL_CGROUPS") {
            config.nsjail_enable_cgroups = matches!(cg.to_lowercase().as_str(), "true" | "1" | "yes");
        }
        if let Ok(pol) = std::env::var("DISTJOB_NSJAIL_SECCOMP_POLICY") {
            config.nsjail_seccomp_policy = pol;
        }
        if let Ok(Ok(val)) = std::env::var("DISTJOB_TTL_SECS").map(|t| t.parse::<u64>()) {
            config.result_ttl = Duration::from_secs(val);
        }
        if let Ok(val) = std::env::var("DISTJOB_ENABLE_QUEUE_LIMIT") {
            config.enable_queue_limit = matches!(val.to_lowercase().as_str(), "true" | "1" | "yes");
        }
        if let Ok(Ok(val)) = std::env::var("DISTJOB_QUEUE_LIMIT_MULTIPLIER").map(|m| m.parse::<usize>()) {
            config.queue_limit_multiplier = val;
        }
        if let Ok(val) = std::env::var("DISTJOB_ENABLE_TWO_QUEUE_SCHEDULER") {
            config.enable_two_queue_scheduler = matches!(val.to_lowercase().as_str(), "true" | "1" | "yes");
        }
        if let Ok(val) = std::env::var("DISTJOB_ENABLE_PREWARMED_POOL") {
            config.enable_prewarmed_pool = matches!(val.to_lowercase().as_str(), "true" | "1" | "yes");
        }
        if let Ok(Ok(val)) = std::env::var("DISTJOB_PREWARMED_POOL_SIZE").map(|s| s.parse::<usize>()) {
            config.prewarmed_pool_size = val;
        }
        if let Ok(img) = std::env::var("DISTJOB_PYTHON_IMAGE") {
            config.docker_python_image = img;
        }
        if let Ok(Ok(val)) = std::env::var("DISTJOB_STORE_SHARDS").map(|s| s.parse::<usize>()) {
            config.store_shards = val;
        }
        if let Ok(val) = std::env::var("DISTJOB_ASYNC") {
            config.enable_async_server = matches!(val.to_lowercase().as_str(), "true" | "1" | "yes");
        }
        if let Ok(url) = std::env::var("DISTJOB_REDIS_URL") {
            config.redis_url = url;
        }
        if let Ok(val) = std::env::var("DISTJOB_REDIS_STORE") {
            config.enable_redis_store = matches!(val.to_lowercase().as_str(), "true" | "1" | "yes");
        }
        if let Ok(url) = std::env::var("DISTJOB_REDIS_STORE_URL") {
            config.redis_store_url = url;
        }
        if let Ok(Ok(port)) = std::env::var("DISTJOB_METRICS_PORT").map(|p| p.parse::<u16>()) {
            config.metrics_port = Some(port);
        }
        if let Ok(val) = std::env::var("DISTJOB_HTTP") {
            if matches!(val.to_lowercase().as_str(), "true" | "1" | "yes") {
                config.enable_http = true;
            }
        }
        if let Ok(Ok(val)) = std::env::var("DISTJOB_L1_CAP").map(|v| v.parse::<usize>()) {
            config.l1_max_capacity = val;
        }
        if let Ok(Ok(val)) = std::env::var("DISTJOB_L1_TTL_SECS").map(|v| v.parse::<u64>()) {
            config.l1_ttl = Duration::from_secs(val);
        }
        if let Ok(Ok(val)) = std::env::var("DISTJOB_L2_TTL_SECS").map(|v| v.parse::<u64>()) {
            config.l2_redis_ttl_secs = val;
        }
        if let Ok(Ok(val)) = std::env::var("DISTJOB_MAX_POLLS_PER_SEC").map(|v| v.parse::<u32>()) {
            config.max_polls_per_sec = val;
        }
        if let Ok(Ok(val)) = std::env::var("DISTJOB_MAX_POLL_STRIKES").map(|v| v.parse::<u32>()) {
            config.max_poll_strikes = val;
        }
        if let Ok(Ok(val)) = std::env::var("DISTJOB_L2_PENALTY_SECS").map(|v| v.parse::<u64>()) {
            config.l2_penalty_ttl_secs = val;
        }
        if let Ok(Ok(val)) = std::env::var("DISTJOB_IDLE_TIMEOUT_SECS").map(|v| v.parse::<u64>()) {
            config.client_idle_timeout = Duration::from_secs(val);
        }

        config
    }
}


