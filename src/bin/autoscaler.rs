use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Deserialize;

const MAX_CLUSTER_NODES: usize = 5;
const BASE_METRICS_PORT: u16 = 9091;

// Per-node AtomicU8 state machine
const STATE_STOPPED: u8 = 0;
const STATE_STARTING: u8 = 1;
const STATE_READY: u8 = 2;
const STATE_DRAINING: u8 = 3;

fn state_label(s: u8) -> &'static str {
    match s {
        STATE_STOPPED => "STOPPED",
        STATE_STARTING => "STARTING",
        STATE_READY => "READY",
        STATE_DRAINING => "DRAINING",
        _ => "UNKNOWN",
    }
}

/*

okay so basically this is for autoscaling the cluster of docker containers each running my broker capped at 2cpu cores and some ram 
AIM WAS TO maintain / contain resource mangement whilst trading off slightly in raw throughput (maybe cuz of less num of cpu cores per broker) 

For load balacing i used HAproxy to distribute the INCOMING tcp connections over currently running containers. With scaling i want to be able to 
tell HAproxy to allow traffic to this container (READY) or not allow traffic ot this container (BEFORE SIMPLY STOPPING A CONTAINER WE HAVE TO GIVE A CAREFUL) 
thought about the jobs current being ran by this container we gotta allow this container to run its queued up jobs before exiting. 
SO we impose a deadline and wait till the broker has done wiht all the queued up jobs (THIS WAS THE OLD DESIGN A PROBLEM WE SOLVE) earlier this was aa blocking wait 
meaning we couldnt do anything until that wait was over (as deafult we have a tiemneout on each job t) we gotta wait atleast t to ensure each job concludes .
in case we wanna do a decision of scaling up or down we cant do it in those t seconds so I offloaded the wait to parallell threads (each spwaned for one scaling  ops)

the main thread remains the observer , oberserving the healh reports of all broker and the overall metrics to decide scaling. 

HAproxy STOPS INCOMING TCP CONNECTION and since we also support persistant TCP connections we could either : 
1. immediately kick clients off the server (this drops their submitted jobs if they submitted just before being kicked off)
2. or maintain a Orphan queue in redis for tasks whose broker is in draining state (about to die) we queue those tasks and healthy peer brokers pop them and run them . 
since the result store is shared redis instance the broker can updtae the resault store with the result of the job . 
Though the client does eventually have to be kicked off the broker , we can atleast make the usage the api (a future work perhaps) a bit more easier 
by not having the client deal with sepearate error cases like rate limit exhaustion or timeout or broker disconnect. and for the client dealing with this error is simply just 
reconnect and poll with the old secret key (assuming it still lives in cache... in which case the broker faces L1 cache penalty as L1 cache is in memory storage and L2 on redis) 
since we do write through to l1 once a miss happens we can be sure that next request doesnt result in that extra delay.

optionally switching to HTTP connections as then we can load balance against incoming REQUESTS . prev we only balacned new connections that lead to Pinning of clients to a single broker 
leadiing to increased latency.

*/




/// Shared lock-free cluster state coordinated across the Observer thread
/// and parallel background scale-up / drain worker threads.
struct ClusterState {
    nodes: [AtomicU8; MAX_CLUSTER_NODES],
    shutdown: AtomicBool,
}

impl ClusterState {
    fn new() -> Self {
        Self {
            nodes: std::array::from_fn(|_| AtomicU8::new(STATE_STOPPED)),
            shutdown: AtomicBool::new(false),
        }
    }

    fn get(&self, idx: usize) -> u8 {
        self.nodes[idx].load(Ordering::Acquire)
    }

    fn set(&self, idx: usize, val: u8) {
        self.nodes[idx].store(val, Ordering::Release);
    }

    fn cas(&self, idx: usize, expected: u8, new: u8) -> bool {
        self.nodes[idx]
            .compare_exchange(expected, new, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Exact count of nodes currently serving or booting (STARTING | READY).
    /// Derived directly from the atomic array so parallel transitions never drift or overshoot.
    fn count_effective(&self, max_nodes: usize) -> usize {
        (0..max_nodes)
            .filter(|&i| matches!(self.get(i), STATE_STARTING | STATE_READY))
            .count()
    }

    fn count_state(&self, max_nodes: usize, target: u8) -> usize {
        (0..max_nodes).filter(|&i| self.get(i) == target).count()
    }
}

#[derive(Clone, Debug)]
struct ScalerConfig {
    boot: bool,
    compose_file: PathBuf,
    cluster_port: u16,
    haproxy_host: String,
    haproxy_admin_port: u16,
    min_nodes: usize,
    max_nodes: usize,
    per_node_capacity: usize,
    interval_secs: f64,
    cooldown_secs: f64,
    drain_timeout_secs: u64,
    scale_down_streak: usize,
}

impl Default for ScalerConfig {
    fn default() -> Self {
        Self {
            boot: false,
            compose_file: PathBuf::from("cluster/docker-compose.cluster.yml"),
            cluster_port: 7000,
            haproxy_host: "127.0.0.1".to_string(),
            haproxy_admin_port: 9999,
            min_nodes: 1,
            max_nodes: 5,
            per_node_capacity: 4,
            interval_secs: 2.0,
            cooldown_secs: 10.0,
            drain_timeout_secs: 65,
            scale_down_streak: 3,
        }
    }
}

fn parse_args() -> ScalerConfig {
    let mut cfg = ScalerConfig::default();
    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--boot" => cfg.boot = true,
            "--compose-file" if i + 1 < args.len() => {
                i += 1;
                cfg.compose_file = PathBuf::from(&args[i]);
            }
            "--cluster-port" if i + 1 < args.len() => {
                i += 1;
                cfg.cluster_port = args[i].parse().expect("Invalid --cluster-port");
            }
            "--haproxy-host" if i + 1 < args.len() => {
                i += 1;
                cfg.haproxy_host = args[i].clone();
            }
            "--haproxy-admin-port" if i + 1 < args.len() => {
                i += 1;
                cfg.haproxy_admin_port = args[i].parse().expect("Invalid --haproxy-admin-port");
            }
            "--min-nodes" if i + 1 < args.len() => {
                i += 1;
                cfg.min_nodes = args[i].parse::<usize>().expect("Invalid --min-nodes").clamp(1, MAX_CLUSTER_NODES);
            }
            "--max-nodes" if i + 1 < args.len() => {
                i += 1;
                cfg.max_nodes = args[i].parse::<usize>().expect("Invalid --max-nodes").clamp(1, MAX_CLUSTER_NODES);
            }
            "--per-node-capacity" if i + 1 < args.len() => {
                i += 1;
                cfg.per_node_capacity = args[i].parse::<usize>().expect("Invalid --per-node-capacity").max(1);
            }
            "--interval" if i + 1 < args.len() => {
                i += 1;
                cfg.interval_secs = args[i].parse::<f64>().expect("Invalid --interval").max(0.2);
            }
            "--cooldown" if i + 1 < args.len() => {
                i += 1;
                cfg.cooldown_secs = args[i].parse::<f64>().expect("Invalid --cooldown").max(0.0);
            }
            "--drain-timeout" if i + 1 < args.len() => {
                i += 1;
                cfg.drain_timeout_secs = args[i].parse::<u64>().expect("Invalid --drain-timeout").max(5);
            }
            "--scale-down-streak" if i + 1 < args.len() => {
                i += 1;
                cfg.scale_down_streak = args[i].parse::<usize>().expect("Invalid --scale-down-streak").max(1);
            }
            "-h" | "--help" => {
                println!(
                    "Sandboxed Job Execution Broker (v2) — Parallel CAS-Guarded Rust Autoscaler\n\
                     \n\
                     USAGE:\n\
                       autoscaler [OPTIONS]\n\
                     \n\
                     OPTIONS:\n\
                       --boot                       Boot minimal cluster (redis, broker-1..min, haproxy) first\n\
                       --compose-file <PATH>        Docker Compose file (default: cluster/docker-compose.cluster.yml)\n\
                       --cluster-port <PORT>        HAProxy frontend port (default: 7000)\n\
                       --haproxy-host <HOST>        HAProxy host (default: 127.0.0.1)\n\
                       --haproxy-admin-port <PORT>  HAProxy Runtime API port (default: 9999)\n\
                       --min-nodes <N>              Minimum active brokers 1..5 (default: 1)\n\
                       --max-nodes <N>              Maximum active brokers 1..5 (default: 5)\n\
                       --per-node-capacity <N>      Target concurrent jobs per broker (default: 4)\n\
                       --interval <SECS>            Observer poll interval in seconds (default: 2.0)\n\
                       --cooldown <SECS>            Cooldown between scaling waves in seconds (default: 10.0)\n\
                       --drain-timeout <SECS>       Max wait for graceful drain before abort-if-busy (default: 65)\n\
                       --scale-down-streak <N>      Consecutive low-load ticks before scaling down (default: 3)"
                );
                std::process::exit(0);
            }
            other => {
                eprintln!("Unknown argument: {}", other);
                std::process::exit(1);
            }
        }
        i += 1;
    }
    if cfg.min_nodes > cfg.max_nodes {
        cfg.min_nodes = cfg.max_nodes;
    }
    cfg
}

#[derive(Debug, Deserialize, Default)]
struct BrokerMetrics {
    #[serde(default)]
    worker_count: usize,
    #[serde(default)]
    queued_jobs: usize,
    #[serde(default)]
    in_flight_jobs: usize,
    #[serde(default)]
    total_completed: u64,
    #[serde(default)]
    draining: bool,
}

#[derive(Debug, Default)]
struct HaServerStat {
    status: String,
    scur: usize,
}

#[derive(Debug, Clone)]
struct ClusterSnapshot {
    effective_nodes: usize,
    ready_nodes: usize,
    draining_nodes: usize,
    total_queued: usize,
    total_in_flight: usize,
    total_workers: usize,
    utilization: f64,
}

struct SafetyShield {
    min_nodes: usize,
    max_nodes: usize,
    per_node_capacity: usize,
    cooldown: Duration,
    scale_down_streak_needed: usize,
    low_load_streak: usize,
    last_scale_at: Option<Instant>,
}

#[derive(Debug, PartialEq, Eq)]
struct ScaleDecision {
    delta: isize,
    reason: String,
}

impl SafetyShield {
    fn new(
        min_nodes: usize,
        max_nodes: usize,
        per_node_capacity: usize,
        cooldown: Duration,
        scale_down_streak_needed: usize,
    ) -> Self {
        Self {
            min_nodes,
            max_nodes,
            per_node_capacity: per_node_capacity.max(1),
            cooldown,
            scale_down_streak_needed: scale_down_streak_needed.max(1),
            low_load_streak: 0,
            last_scale_at: None,
        }
    }

    /// Compute proportional jump desired node count and filter through deterministic safety rules.
    fn evaluate(&mut self, snap: &ClusterSnapshot, now: Instant) -> ScaleDecision {
        let total_demand = snap.total_in_flight + snap.total_queued;
        let raw_desired = if total_demand == 0 {
            self.min_nodes
        } else {
            total_demand.div_ceil(self.per_node_capacity)
        };
        let desired = raw_desired.clamp(self.min_nodes, self.max_nodes);
        let raw_delta = desired as isize - snap.effective_nodes as isize;

        // Track consecutive low-load ticks for hysteresis on scale-down
        if raw_delta < 0 && snap.total_queued == 0 {
            self.low_load_streak += 1;
        } else {
            self.low_load_streak = 0;
        }

        if raw_delta == 0 {
            return ScaleDecision {
                delta: 0,
                reason: format!("steady (desired={})", desired),
            };
        }

        // Enforce cooldown window (except if below min_nodes floor OR rescuing warm DRAINING nodes!)
        if snap.effective_nodes >= self.min_nodes {
            if let Some(last) = self.last_scale_at {
                let elapsed = now.saturating_duration_since(last);
                if elapsed < self.cooldown {
                    // Warm Mid-Drain Spike Rescue bypasses cooldown (~1ms, zero container churn!)
                    if raw_delta > 0 && snap.draining_nodes > 0 && (snap.total_queued > 0 || snap.utilization >= 0.50) {
                        let rescue_delta = raw_delta.min(snap.draining_nodes as isize);
                        self.low_load_streak = 0;
                        return ScaleDecision {
                            delta: rescue_delta,
                            reason: format!(
                                "SPIKE RESCUE {:+} (bypass cooldown, draining={}, demand={})",
                                rescue_delta, snap.draining_nodes, total_demand
                            ),
                        };
                    }
                    let rem = (self.cooldown - elapsed).as_secs_f64();
                    return ScaleDecision {
                        delta: 0,
                        reason: format!("VETO(cooldown: {:.1}s left, want {:+})", rem, raw_delta),
                    };
                }
            }
        }

        if raw_delta > 0 {
            // Anti-idle scale-up veto (unless below min_nodes floor)
            if snap.effective_nodes >= self.min_nodes
                && snap.total_queued == 0
                && snap.utilization < 0.50
            {
                return ScaleDecision {
                    delta: 0,
                    reason: format!(
                        "VETO(anti-idle: util={:.0}% < 50%, q=0)",
                        snap.utilization * 100.0
                    ),
                };
            }

            self.last_scale_at = Some(now);
            self.low_load_streak = 0;
            return ScaleDecision {
                delta: raw_delta,
                reason: format!(
                    "SCALE UP {:+} ({} -> {}, demand={})",
                    raw_delta, snap.effective_nodes, desired, total_demand
                ),
            };
        }

        // raw_delta < 0 (Scale DOWN)
        if snap.total_queued > 0 {
            self.low_load_streak = 0;
            return ScaleDecision {
                delta: 0,
                reason: format!("VETO(anti-queue: q={} > 0)", snap.total_queued),
            };
        }

        if self.low_load_streak < self.scale_down_streak_needed {
            return ScaleDecision {
                delta: 0,
                reason: format!(
                    "low load streak {}/{} (want {:+})",
                    self.low_load_streak, self.scale_down_streak_needed, raw_delta
                ),
            };
        }

        self.last_scale_at = Some(now);
        self.low_load_streak = 0;
        ScaleDecision {
            delta: raw_delta,
            reason: format!(
                "SCALE DOWN {:+} ({} -> {}, demand={})",
                raw_delta, snap.effective_nodes, desired, total_demand
            ),
        }
    }
}


fn connect_timeout(host: &str, port: u16, timeout: Duration) -> Option<TcpStream> {
    let addr: SocketAddr = format!("{}:{}", host, port).to_socket_addrs().ok()?.next()?;
    let stream = TcpStream::connect_timeout(&addr, timeout).ok()?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    Some(stream)
}

fn http_request(host: &str, port: u16, method: &str, path: &str, timeout: Duration) -> Option<(u16, String)> {
    let mut stream = connect_timeout(host, port, timeout)?;
    let req = format!(
        "{} {} HTTP/1.1\r\nHost: {}:{}\r\nConnection: close\r\n\r\n",
        method, path, host, port
    );
    stream.write_all(req.as_bytes()).ok()?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw).ok()?;

    let (headers, body) = raw.split_once("\r\n\r\n")?;
    let status_line = headers.lines().next()?;
    let status_code: u16 = status_line.split_whitespace().nth(1)?.parse().ok()?;
    Some((status_code, body.to_string()))
}

fn fetch_broker_metrics(host: &str, port: u16) -> Option<BrokerMetrics> {
    let (status, body) = http_request(host, port, "GET", "/metrics", Duration::from_millis(800))?;
    if status != 200 {
        return None;
    }
    serde_json::from_str(&body).ok()
}

fn check_broker_health(host: &str, port: u16) -> bool {
    matches!(
        http_request(host, port, "GET", "/health", Duration::from_millis(800)),
        Some((200, _))
    )
}

fn broker_drain(host: &str, port: u16) -> bool {
    matches!(
        http_request(host, port, "POST", "/drain", Duration::from_millis(1000)),
        Some((200, _))
    )
}

fn broker_undrain(host: &str, port: u16) -> bool {
    matches!(
        http_request(host, port, "POST", "/undrain", Duration::from_millis(1000)),
        Some((200, _))
    )
}

fn haproxy_cmd(host: &str, port: u16, cmd: &str) -> Result<String, String> {
    let mut stream = connect_timeout(host, port, Duration::from_secs(2))
        .ok_or_else(|| format!("Failed to connect to HAProxy Runtime API {}:{}", host, port))?;
    let payload = format!("{}\n", cmd.trim());
    stream
        .write_all(payload.as_bytes())
        .map_err(|e| format!("HAProxy write error: {}", e))?;
    // Do NOT call shutdown(SHUT_WR) on Alpine HAProxy stats socket; read until EOF.
    let mut resp = String::new();
    let _ = stream.read_to_string(&mut resp);
    Ok(resp)
}

fn haproxy_set_state(host: &str, port: u16, node_name: &str, state: &str) -> bool {
    let cmd = format!("set server broker_nodes/{} state {}", node_name, state);
    haproxy_cmd(host, port, &cmd).is_ok()
}

fn haproxy_server_stats(host: &str, port: u16) -> HashMap<String, HaServerStat> {
    let mut map = HashMap::new();
    let Ok(raw) = haproxy_cmd(host, port, "show stat") else {
        return map;
    };
    for line in raw.lines() {
        if line.starts_with("broker_nodes,broker-") {
            let cols: Vec<&str> = line.split(',').collect();
            if cols.len() > 17 {
                let name = cols[1].to_string();
                let scur = cols[4].parse::<usize>().unwrap_or(0);
                let status = cols[17].to_string();
                map.insert(name, HaServerStat { status, scur });
            }
        }
    }
    map
}

fn docker_compose(compose_file: &PathBuf, cluster_port: u16, args: &[&str]) -> Result<(), String> {
    let output = Command::new("docker")
        .arg("compose")
        .arg("-f")
        .arg(compose_file)
        .args(args)
        .env("CLUSTER_PORT", cluster_port.to_string())
        .output()
        .map_err(|e| format!("Failed to invoke docker compose: {}", e))?;

    if output.status.success() {
        Ok(())
    } else {
        let stderr = String::from_utf8_lossy(&output.stderr);
        Err(format!("docker compose {:?} failed: {}", args, stderr.trim()))
    }
}

fn node_name(idx: usize) -> String {
    format!("broker-{}", idx + 1)
}

fn metrics_port(idx: usize) -> u16 {
    BASE_METRICS_PORT + idx as u16
}

fn timestamp_hms() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let h = (secs / 3600) % 24;
    let m = (secs / 60) % 60;
    let s = secs % 60;
    format!("{:02}:{:02}:{:02}", h, m, s)
}


fn boot_minimal_cluster(cfg: &ScalerConfig, state: &ClusterState) -> Result<(), String> {
    let mut services: Vec<String> = vec!["redis".to_string()];
    for i in 0..cfg.min_nodes {
        services.push(node_name(i));
    }
    services.push("haproxy".to_string());

    println!(
        "[*] Booting minimal cluster ({}) on port {}...",
        services.join(", "),
        cfg.cluster_port
    );
    let mut cmd_args: Vec<&str> = vec!["up", "-d"];
    for s in &services {
        cmd_args.push(s.as_str());
    }
    docker_compose(&cfg.compose_file, cfg.cluster_port, &cmd_args)?;

    // Wait for each initial broker /health
    for i in 0..cfg.min_nodes {
        let port = metrics_port(i);
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut healthy = false;
        while Instant::now() < deadline {
            if check_broker_health(&cfg.haproxy_host, port) {
                healthy = true;
                break;
            }
            thread::sleep(Duration::from_millis(250));
        }
        if !healthy {
            return Err(format!("{} failed to pass /health within 30s", node_name(i)));
        }
        state.set(i, STATE_READY);
    }

    // Wait for HAProxy Runtime API and mark active nodes ready, inactive nodes maint
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if haproxy_cmd(&cfg.haproxy_host, cfg.haproxy_admin_port, "show info").is_ok() {
            break;
        }
        thread::sleep(Duration::from_millis(250));
    }

    for i in 0..MAX_CLUSTER_NODES {
        let name = node_name(i);
        if i < cfg.min_nodes {
            haproxy_set_state(&cfg.haproxy_host, cfg.haproxy_admin_port, &name, "ready");
        } else {
            haproxy_set_state(&cfg.haproxy_host, cfg.haproxy_admin_port, &name, "maint");
            state.set(i, STATE_STOPPED);
        }
    }

    // Wait until HAProxy health check marks broker-1 UP
    let up_deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < up_deadline {
        let stats = haproxy_server_stats(&cfg.haproxy_host, cfg.haproxy_admin_port);
        if stats.get("broker-1").is_some_and(|s| s.status == "UP") {
            break;
        }
        thread::sleep(Duration::from_millis(250));
    }

    println!(
        "[✓] Cluster ready with {} active broker node(s) behind HAProxy :{}.",
        cfg.min_nodes, cfg.cluster_port
    );
    Ok(())
}

fn sync_initial_state(cfg: &ScalerConfig, state: &ClusterState) {
    let ha_stats = haproxy_server_stats(&cfg.haproxy_host, cfg.haproxy_admin_port);
    for i in 0..cfg.max_nodes {
        let name = node_name(i);
        let ha_up = ha_stats.get(&name).is_some_and(|s| s.status == "UP");
        let healthy = check_broker_health(&cfg.haproxy_host, metrics_port(i));
        if ha_up && healthy {
            state.set(i, STATE_READY);
        } else {
            state.set(i, STATE_STOPPED);
        }
    }
}

fn spawn_scale_up_node(idx: usize, cfg: ScalerConfig, state: Arc<ClusterState>) {
    let name = node_name(idx);
    let port = metrics_port(idx);

    thread::Builder::new()
        .name(format!("scale-up-{}", name))
        .spawn(move || {
            let start = Instant::now();
            println!("[{}] [BOOT] Starting {} in parallel...", timestamp_hms(), name);

            if let Err(e) = docker_compose(
                &cfg.compose_file,
                cfg.cluster_port,
                &["up", "-d", "--no-deps", &name],
            ) {
                eprintln!("[{}] [BOOT-ERR] {}: {}", timestamp_hms(), name, e);
                state.cas(idx, STATE_STARTING, STATE_STOPPED);
                return;
            }

            // Poll /health until ready (up to 30s)
            let deadline = Instant::now() + Duration::from_secs(30);
            let mut healthy = false;
            while Instant::now() < deadline && !state.shutdown.load(Ordering::Acquire) {
                if check_broker_health(&cfg.haproxy_host, port) {
                    healthy = true;
                    break;
                }
                thread::sleep(Duration::from_millis(200));
            }

            if !healthy {
                eprintln!(
                    "[{}] [BOOT-ERR] {} did not become healthy within 30s; reverting to STOPPED",
                    timestamp_hms(),
                    name
                );
                state.cas(idx, STATE_STARTING, STATE_STOPPED);
                return;
            }

            // Ensure undrained and bring into HAProxy rotation
            let _ = broker_undrain(&cfg.haproxy_host, port);
            haproxy_set_state(&cfg.haproxy_host, cfg.haproxy_admin_port, &name, "ready");

            if state.cas(idx, STATE_STARTING, STATE_READY) {
                println!(
                    "[{}] [READY] {} online in {:.2}s",
                    timestamp_hms(),
                    name,
                    start.elapsed().as_secs_f64()
                );
            }
        })
        .expect("Failed to spawn scale-up thread");
}

fn spawn_scale_down_node(idx: usize, cfg: ScalerConfig, state: Arc<ClusterState>) {
    let name = node_name(idx);
    let port = metrics_port(idx);

    thread::Builder::new()
        .name(format!("scale-down-{}", name))
        .spawn(move || {
            let start = Instant::now();
            println!(
                "[{}] [DRAIN] Draining {} (timeout={}s, orphan handoff active)...",
                timestamp_hms(),
                name,
                cfg.drain_timeout_secs
            );

            // 1. Stop HAProxy from routing NEW connections to this broker
            haproxy_set_state(&cfg.haproxy_host, cfg.haproxy_admin_port, &name, "drain");

            // 2. Tell broker to forward any new SUBMITs on already-open TCP sockets to Redis orphan_jobs
            let _ = broker_drain(&cfg.haproxy_host, port);

            // 3. Poll /metrics non-blockingly until in_flight == 0 && queued == 0,
            //    watching for Mid-Drain Spike Rescue (state flipped back to READY by Observer).
            let deadline = Instant::now() + Duration::from_secs(cfg.drain_timeout_secs);
            loop {
                if state.shutdown.load(Ordering::Acquire) {
                    return;
                }

                // Check if Observer rescued this node mid-drain!
                if state.get(idx) != STATE_DRAINING {
                    println!(
                        "[{}] [DRAIN-ABORTED] {} was rescued back to {} mid-drain",
                        timestamp_hms(),
                        name,
                        state_label(state.get(idx))
                    );
                    return;
                }

                let drained = match fetch_broker_metrics(&cfg.haproxy_host, port) {
                    Some(m) => m.in_flight_jobs == 0 && m.queued_jobs == 0,
                    None => true, // Already unreachable
                };

                if drained {
                    // Atomically claim STOPPED before stopping the container so we cannot race with a rescue
                    if state.cas(idx, STATE_DRAINING, STATE_STOPPED) {
                        haproxy_set_state(&cfg.haproxy_host, cfg.haproxy_admin_port, &name, "maint");
                        let _ = docker_compose(
                            &cfg.compose_file,
                            cfg.cluster_port,
                            &["stop", &name],
                        );
                        println!(
                            "[{}] [STOPPED] {} drained cleanly with 0 dropped jobs in {:.2}s",
                            timestamp_hms(),
                            name,
                            start.elapsed().as_secs_f64()
                        );
                    } else {
                        println!(
                            "[{}] [DRAIN-ABORTED] {} rescued right at drain completion",
                            timestamp_hms(),
                            name
                        );
                    }
                    return;
                }

                if Instant::now() >= deadline {
                    // Zero-Drop Abort-If-Busy: never kill a container while jobs are still executing
                    if state.cas(idx, STATE_DRAINING, STATE_READY) {
                        let _ = broker_undrain(&cfg.haproxy_host, port);
                        haproxy_set_state(&cfg.haproxy_host, cfg.haproxy_admin_port, &name, "ready");
                        eprintln!(
                            "[{}] [DRAIN-TIMEOUT] {} still had in-flight jobs at {}s deadline; restored to READY (0 jobs dropped)",
                            timestamp_hms(),
                            name,
                            cfg.drain_timeout_secs
                        );
                    }
                    return;
                }

                thread::sleep(Duration::from_millis(300));
            }
        })
        .expect("Failed to spawn scale-down thread");
}

fn dispatch_scale_action(delta: isize, cfg: &ScalerConfig, state: &Arc<ClusterState>) {
    if delta > 0 {
        let mut remaining = delta as usize;

        // Pass 1: Mid-Drain Spike Rescue
        for idx in 0..cfg.max_nodes {
            if remaining == 0 {
                break;
            }
            if state.cas(idx, STATE_DRAINING, STATE_READY) {
                let name = node_name(idx);
                let _ = broker_undrain(&cfg.haproxy_host, metrics_port(idx));
                haproxy_set_state(&cfg.haproxy_host, cfg.haproxy_admin_port, &name, "ready");
                println!(
                    "[{}] [RESCUE] {} DRAINING -> READY (~1ms warm spike rescue!)",
                    timestamp_hms(),
                    name
                );
                remaining -= 1;
            }
        }

        // Pass 2: Parallel boot of STOPPED containers for remaining jump delta
        for idx in 0..cfg.max_nodes {
            if remaining == 0 {
                break;
            }
            if state.cas(idx, STATE_STOPPED, STATE_STARTING) {
                spawn_scale_up_node(idx, cfg.clone(), Arc::clone(state));
                remaining -= 1;
            }
        }
    } else if delta < 0 {
        let mut to_drain = (-delta) as usize;
        // Drain highest-index brokers first (broker-5 -> broker-2), keeping broker-1 as anchor
        for idx in (0..cfg.max_nodes).rev() {
            if to_drain == 0 {
                break;
            }
            if state.cas(idx, STATE_READY, STATE_DRAINING) {
                spawn_scale_down_node(idx, cfg.clone(), Arc::clone(state));
                to_drain -= 1;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Main Observer Control Loop
// ---------------------------------------------------------------------------

fn main() {
    let cfg = parse_args();
    let state = Arc::new(ClusterState::new());

    let shutdown_state = Arc::clone(&state);
    ctrlc::set_handler(move || {
        println!("\n[*] Caught interrupt signal — stopping Rust autoscaler cleanly...");
        shutdown_state.shutdown.store(true, Ordering::Release);
    })
    .expect("Failed to install Ctrl-C handler");

    if cfg.boot {
        if let Err(e) = boot_minimal_cluster(&cfg, &state) {
            eprintln!("[!] Failed to boot minimal cluster: {}", e);
            std::process::exit(1);
        }
    } else {
        sync_initial_state(&cfg, &state);
    }

    let mut shield = SafetyShield::new(
        cfg.min_nodes,
        cfg.max_nodes,
        cfg.per_node_capacity,
        Duration::from_secs_f64(cfg.cooldown_secs),
        cfg.scale_down_streak,
    );

    println!("====================================================================================");
    println!("  PARALLEL CAS-GUARDED RUST AUTOSCALER (Proportional Jump + SafetyShield)");
    println!(
        "  Bounds: {}..{} nodes | Per-node cap: {} | Interval: {:.1}s | Cooldown: {:.1}s | Drain TO: {}s",
        cfg.min_nodes,
        cfg.max_nodes,
        cfg.per_node_capacity,
        cfg.interval_secs,
        cfg.cooldown_secs,
        cfg.drain_timeout_secs
    );
    println!("====================================================================================");

    let poll_interval = Duration::from_secs_f64(cfg.interval_secs);

    while !state.shutdown.load(Ordering::Acquire) {
        let tick_start = Instant::now();
        let ha_stats = haproxy_server_stats(&cfg.haproxy_host, cfg.haproxy_admin_port);

        let mut total_queued = 0usize;
        let mut total_in_flight = 0usize;
        let mut total_workers = 0usize;
        let mut node_summaries = Vec::new();

        for idx in 0..cfg.max_nodes {
            let st = state.get(idx);
            if st == STATE_STOPPED {
                continue;
            }
            let name = node_name(idx);
            let ha_scur = ha_stats.get(&name).map(|s| s.scur).unwrap_or(0);

            if let Some(m) = fetch_broker_metrics(&cfg.haproxy_host, metrics_port(idx)) {
                total_queued += m.queued_jobs;
                total_in_flight += m.in_flight_jobs;
                if st == STATE_READY {
                    total_workers += m.worker_count;
                }
                let drain_tag = if m.draining { ",draining" } else { "" };
                node_summaries.push(format!(
                    "{}[{}:q={},run={},done={},scur={}{}]",
                    name,
                    state_label(st),
                    m.queued_jobs,
                    m.in_flight_jobs,
                    m.total_completed,
                    ha_scur,
                    drain_tag
                ));
            } else {
                node_summaries.push(format!("{}[{}]", name, state_label(st)));
            }
        }

        let effective_nodes = state.count_effective(cfg.max_nodes);
        let ready_nodes = state.count_state(cfg.max_nodes, STATE_READY);
        let draining_nodes = state.count_state(cfg.max_nodes, STATE_DRAINING);
        let utilization = if total_workers > 0 {
            total_in_flight as f64 / total_workers as f64
        } else {
            0.0
        };

        let snap = ClusterSnapshot {
            effective_nodes,
            ready_nodes,
            draining_nodes,
            total_queued,
            total_in_flight,
            total_workers,
            utilization,
        };

        let decision = shield.evaluate(&snap, Instant::now());

        println!(
            "[{}] eff={}/{} (ready={}) q={:<3} run={}/{:<2} util={:5.1}% | act={:+} ({}) | {}",
            timestamp_hms(),
            snap.effective_nodes,
            cfg.max_nodes,
            snap.ready_nodes,
            snap.total_queued,
            snap.total_in_flight,
            snap.total_workers,
            snap.utilization * 100.0,
            decision.delta,
            decision.reason,
            node_summaries.join(" ")
        );

        if decision.delta != 0 {
            dispatch_scale_action(decision.delta, &cfg, &state);
        }

        // Sleep in small increments so Ctrl-C exits promptly
        while tick_start.elapsed() < poll_interval && !state.shutdown.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(100));
        }
    }

    println!("[✓] Rust autoscaler exited.");
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cluster_state_cas_and_effective_count() {
        let st = ClusterState::new();
        assert_eq!(st.count_effective(5), 0);

        // Claim broker-1 STOPPED -> STARTING
        assert!(st.cas(0, STATE_STOPPED, STATE_STARTING));
        // Second concurrent claim must fail
        assert!(!st.cas(0, STATE_STOPPED, STATE_STARTING));
        assert_eq!(st.count_effective(5), 1);

        // Transition STARTING -> READY
        assert!(st.cas(0, STATE_STARTING, STATE_READY));
        assert_eq!(st.count_effective(5), 1);

        // Claim broker-2 -> READY, then DRAINING
        assert!(st.cas(1, STATE_STOPPED, STATE_READY));
        assert_eq!(st.count_effective(5), 2);
        assert!(st.cas(1, STATE_READY, STATE_DRAINING));
        // DRAINING is NOT counted in effective
        assert_eq!(st.count_effective(5), 1);

        // Mid-drain spike rescue: CAS(DRAINING -> READY)
        assert!(st.cas(1, STATE_DRAINING, STATE_READY));
        assert_eq!(st.count_effective(5), 2);
    }

    #[test]
    fn test_proportional_jump_scaling_no_overshoot() {
        let mut shield = SafetyShield::new(1, 5, 4, Duration::from_secs(10), 3);
        let t0 = Instant::now();

        // 1 node running 4 jobs + 10 queued = 14 total demand -> ceil(14/4) = 4 nodes -> jump +3!
        let snap_spike = ClusterSnapshot {
            effective_nodes: 1,
            ready_nodes: 1,
            draining_nodes: 0,
            total_queued: 10,
            total_in_flight: 4,
            total_workers: 4,
            utilization: 1.0,
        };
        let dec = shield.evaluate(&snap_spike, t0);
        assert_eq!(dec.delta, 3);

        // Next tick while 3 nodes are STARTING (effective=4), demand is still 14 -> delta must be 0 (no overshoot!)
        let snap_booting = ClusterSnapshot {
            effective_nodes: 4,
            ready_nodes: 1,
            draining_nodes: 0,
            total_queued: 10,
            total_in_flight: 4,
            total_workers: 4,
            utilization: 1.0,
        };
        let dec2 = shield.evaluate(&snap_booting, t0 + Duration::from_secs(12));
        assert_eq!(dec2.delta, 0);
    }

    #[test]
    fn test_safety_shield_vetoes_and_hysteresis() {
        let mut shield = SafetyShield::new(1, 5, 4, Duration::from_secs(10), 3);
        let t0 = Instant::now();

        // Anti-idle scale-up veto: util < 50% and q=0
        let snap_idle_up = ClusterSnapshot {
            effective_nodes: 1,
            ready_nodes: 1,
            draining_nodes: 0,
            total_queued: 0,
            total_in_flight: 5, // artificially high demand vs workers=20 -> 25% util
            total_workers: 20,
            utilization: 0.25,
        };
        let dec = shield.evaluate(&snap_idle_up, t0);
        assert_eq!(dec.delta, 0);
        assert!(dec.reason.contains("anti-idle"));

        // Anti-queue scale-down veto: 4 nodes active, demand=2 -> wants -3, but q=1 > 0
        let snap_q_down = ClusterSnapshot {
            effective_nodes: 4,
            ready_nodes: 4,
            draining_nodes: 0,
            total_queued: 1,
            total_in_flight: 1,
            total_workers: 16,
            utilization: 0.06,
        };
        let dec_q = shield.evaluate(&snap_q_down, t0 + Duration::from_secs(1));
        assert_eq!(dec_q.delta, 0);
        assert!(dec_q.reason.contains("anti-queue"));

        // Low-load hysteresis: requires 3 consecutive ticks before scaling down 4 -> 1 (-3)
        let snap_low = ClusterSnapshot {
            effective_nodes: 4,
            ready_nodes: 4,
            draining_nodes: 0,
            total_queued: 0,
            total_in_flight: 0,
            total_workers: 16,
            utilization: 0.0,
        };
        assert_eq!(shield.evaluate(&snap_low, t0 + Duration::from_secs(2)).delta, 0);
        assert_eq!(shield.evaluate(&snap_low, t0 + Duration::from_secs(4)).delta, 0);
        let dec_down = shield.evaluate(&snap_low, t0 + Duration::from_secs(6));
        assert_eq!(dec_down.delta, -3);

        // 1s later (inside 10s cooldown!) a sudden spike hits while 3 nodes are DRAINING:
        // Warm Mid-Drain Spike Rescue MUST bypass cooldown and rescue up to draining_nodes!
        let snap_rescue = ClusterSnapshot {
            effective_nodes: 1,
            ready_nodes: 1,
            draining_nodes: 3,
            total_queued: 8,
            total_in_flight: 4,
            total_workers: 4,
            utilization: 1.0,
        };
        let dec_rescue = shield.evaluate(&snap_rescue, t0 + Duration::from_secs(7));
        assert_eq!(dec_rescue.delta, 2); // ceil(12/4)=3 -> want +2, rescued immediately!
        assert!(dec_rescue.reason.contains("SPIKE RESCUE"));
    }
}
