use std::net::TcpListener;
use std::process::Command;

use distributed_jobv2::config::{Config, SandboxType};
use distributed_jobv2::server::BrokerServer;

fn check_docker_available() -> bool {
    Command::new("docker")
        .arg("info")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn validate_nsjail_preflight(config: &Config) -> Result<(), String> {
    // Safety check: UID pool size must strictly be >= worker_count
    let expected_uid_pool = (config.worker_count * 4).max(16);
    if expected_uid_pool < config.worker_count {
        return Err(format!(
            "Safety invariant failed: Nsjail UID pool size ({}) is smaller than worker_count ({})!\n\
             The UID pool size must be >= worker_count to guarantee zero concurrent UID collisions.",
            expected_uid_pool, config.worker_count
        ));
    }

    let output = Command::new(&config.nsjail_bin)
        .arg("--help")
        .output();

    match output {
        Ok(out) => {
            if out.status.success() {
                Ok(())
            } else {
                let stderr = String::from_utf8_lossy(&out.stderr);
                if stderr.contains("is not running") || stderr.contains("No such container") {
                    Err(format!(
                        "The nsjail bridge container 'nsjail-dev' is not running.\n\
                         Please start it with:\n  docker start nsjail-dev\n\
                         Or run the setup script:\n  ./scripts/setup_nsjail.sh"
                    ))
                } else {
                    Err(format!(
                        "Nsjail pre-flight check exited with error ({}):\n{}",
                        out.status, stderr
                    ))
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if cfg!(target_os = "macos") && config.nsjail_bin == "nsjail" {
                Err(format!(
                    "Nsjail binary 'nsjail' was not found on your macOS host.\n\
                     On macOS, nsjail runs inside the 'nsjail-dev' Docker container.\n\
                     Please run './scripts/setup_nsjail.sh' or pass:\n  \
                     --nsjail-bin ./scripts/nsjail_docker_shim.sh --rootfs /workspace/rootfs"
                ))
            } else {
                Err(format!(
                    "Failed to execute nsjail binary ('{}'): {}.\n\
                     Ensure nsjail is installed or the binary path is correct.",
                    config.nsjail_bin, e
                ))
            }
        }
        Err(e) => Err(format!(
            "Failed to spawn nsjail binary ('{}'): {}",
            config.nsjail_bin, e
        )),
    }
}

fn main() -> std::io::Result<()> {
    let mut config = Config::from_env();

    let mut auto_requested = false;
    let mut explicit_workers = None;
    let mut explicit_client_cap = None;
    let mut explicit_pool_size = None;
    let mut explicit_shards = None;

    // Parse command line arguments with support for flags and positional values
    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--auto" => auto_requested = true,
            "--docker" => config.sandbox_type = SandboxType::Docker,
            "--nsjail" => config.sandbox_type = SandboxType::Nsjail,
            "--zygote" => config.sandbox_type = SandboxType::Zygote,
            "--rootfs" => {
                if i + 1 < args.len() {
                    config.nsjail_rootfs = args[i + 1].clone();
                    i += 1;
                }
            }
            "--nsjail-bin" => {
                if i + 1 < args.len() {
                    config.nsjail_bin = args[i + 1].clone();
                    i += 1;
                }
            }
            "--nsjail-cgroups" => config.nsjail_enable_cgroups = true,
            "--seccomp-policy" | "--nsjail-seccomp-policy" => {
                if i + 1 < args.len() {
                    config.nsjail_seccomp_policy = args[i + 1].clone();
                    i += 1;
                }
            }
            "--async" => config.enable_async_server = true,
            "--sync" => config.enable_async_server = false,
            "--http" => {
                config.enable_http = true;
                config.enable_async_server = true; // L7 HTTP ingress runs on the async Tokio reactor
            }
            "--tcp" => config.enable_http = false,
            "--workers" | "-w" => {
                if i + 1 < args.len() {
                    if let Ok(val) = args[i + 1].parse::<usize>() {
                        config.worker_count = val;
                        explicit_workers = Some(val);
                    }
                    i += 1;
                }
            }
            "--client-cap" | "-c" => {
                if i + 1 < args.len() {
                    if let Ok(val) = args[i + 1].parse::<usize>() {
                        config.max_in_flight_per_client = val;
                        explicit_client_cap = Some(val);
                    }
                    i += 1;
                }
            }
            "--pool-size" | "-p" => {
                if i + 1 < args.len() {
                    if let Ok(val) = args[i + 1].parse::<usize>() {
                        config.prewarmed_pool_size = val;
                        explicit_pool_size = Some(val);
                    }
                    i += 1;
                }
            }
            "--shards" | "-s" => {
                if i + 1 < args.len() {
                    if let Ok(val) = args[i + 1].parse::<usize>() {
                        config.store_shards = val;
                        explicit_shards = Some(val);
                    }
                    i += 1;
                }
            }
            "--bind" | "-b" => {
                if i + 1 < args.len() {
                    config.bind_address = args[i + 1].clone();
                    i += 1;
                }
            }
            "--ttl" => {
                if i + 1 < args.len() {
                    if let Ok(val) = args[i + 1].parse::<u64>() {
                        config.result_ttl = std::time::Duration::from_secs(val);
                    }
                    i += 1;
                }
            }
            "--redis-store" => config.enable_redis_store = true,
            "--redis-url" => {
                if i + 1 < args.len() {
                    config.redis_url = args[i + 1].clone();
                    i += 1;
                }
            }
            "--redis-store-url" => {
                if i + 1 < args.len() {
                    config.redis_store_url = args[i + 1].clone();
                    config.enable_redis_store = true;
                    i += 1;
                }
            }
            "--metrics-port" => {
                if i + 1 < args.len() {
                    if let Ok(port) = args[i + 1].parse::<u16>() {
                        config.metrics_port = Some(port);
                    }
                    i += 1;
                }
            }
            "--help" | "-h" => {
                println!("Sandboxed Job Execution Broker (v2)");
                println!("Usage: cargo run -- [OPTIONS]");
                println!();
                println!("Options:");
                println!("  --auto                   Auto-scale workers, pool size, client cap, and shards based on hardware");
                println!("  --async                  Run using Asynchronous Tokio connection model");
                println!("  --sync                   Run using Synchronous thread-per-connection model (default)");
                println!("  --http                   Serve L7 HTTP/1.1 REST API instead of raw TCP (implies --async)");
                println!("  --tcp                    Serve raw TCP line protocol (default)");
                println!("  --docker                 Run using Docker sandbox (default)");
                println!("  --nsjail                 Run using lightweight Linux nsjail sandbox");
                println!("  --rootfs <DIR>           Rootfs directory for nsjail (default: ./rootfs)");
                println!("  --nsjail-bin <PATH>      Path to nsjail binary (default: nsjail)");
                println!("  --nsjail-cgroups         Enable cgroups v2 resource limits in nsjail");
                println!("  --workers, -w <N>        Number of worker threads (default: 4)");
                println!("  --client-cap, -c <N>     Max in-flight jobs per client (default: 2)");
                println!("  --pool-size, -p <N>      Prewarmed Docker pool size (default: 4)");
                println!("  --shards, -s <N>         ResultStore lock striping shard count (default: 32)");
                println!("  --bind, -b <ADDR>        TCP bind address (default: 127.0.0.1:7000)");
                println!("  --ttl <SECS>             ResultStore TTL in seconds (default: 600)");
                println!("  --help, -h               Show this help message");
                println!();
                println!("Environment variables (can be set inline before 'cargo run'):");
                println!("  DISTJOB_AUTO             e.g. DISTJOB_AUTO=1 (auto-scale based on hardware profile)");
                println!("  DISTJOB_ASYNC            e.g. DISTJOB_ASYNC=1 (enables Tokio async model)");
                println!("  DISTJOB_WORKERS          e.g. DISTJOB_WORKERS=16");
                println!("  DISTJOB_CLIENT_CAP       e.g. DISTJOB_CLIENT_CAP=4");
                println!("  DISTJOB_PREWARMED_POOL_SIZE e.g. DISTJOB_PREWARMED_POOL_SIZE=8");
                println!("  DISTJOB_STORE_SHARDS     e.g. DISTJOB_STORE_SHARDS=32");
                println!("  DISTJOB_SANDBOX          e.g. DISTJOB_SANDBOX=docker or DISTJOB_SANDBOX=nsjail");
                println!("  DISTJOB_ROOTFS           e.g. DISTJOB_ROOTFS=./rootfs");
                println!("  DISTJOB_NSJAIL_BIN       e.g. DISTJOB_NSJAIL_BIN=/usr/local/bin/nsjail");
                println!("  DISTJOB_NSJAIL_CGROUPS   e.g. DISTJOB_NSJAIL_CGROUPS=1");
                println!("  DISTJOB_NSJAIL_SECCOMP_POLICY e.g. DISTJOB_NSJAIL_SECCOMP_POLICY=./policies/sandbox.policy");
                println!("  DISTJOB_BIND_ADDR        e.g. DISTJOB_BIND_ADDR=127.0.0.1:7000");
                println!("  DISTJOB_TTL_SECS         e.g. DISTJOB_TTL_SECS=600");
                return Ok(());
            }
            addr if !addr.starts_with('-') => {
                config.bind_address = addr.to_string();
            }
            unknown => {
                eprintln!("[WARN] Unknown CLI argument: {unknown}");
            }
        }
        i += 1;
    }

    let machine_profile = if auto_requested || config.auto_scale {
        let profile = config.apply_auto_scale();
        // If specific CLI flags were provided, they override the auto-scaled values
        if let Some(w) = explicit_workers {
            config.worker_count = w;
        }
        if let Some(c) = explicit_client_cap {
            config.max_in_flight_per_client = c;
        }
        if let Some(p) = explicit_pool_size {
            config.prewarmed_pool_size = p;
        }
        if let Some(s) = explicit_shards {
            config.store_shards = s;
        }
        Some(profile)
    } else {
        None
    };

    // macOS auto-detection for nsjail:
    // If running on macOS with --nsjail and no explicit --nsjail-bin was specified:
    #[cfg(target_os = "macos")]
    if matches!(config.sandbox_type, SandboxType::Nsjail | SandboxType::Zygote)
        && config.nsjail_bin == "nsjail"
    {
        let shim_path = "./scripts/nsjail_docker_shim.sh";
        if std::path::Path::new(shim_path).exists() {
            config.nsjail_bin = shim_path.to_string();
            config.nsjail_rootfs = distributed_jobv2::sandbox::resolve_shim_container_path(&config.nsjail_rootfs);
            config.nsjail_seccomp_policy = distributed_jobv2::sandbox::resolve_shim_container_path(&config.nsjail_seccomp_policy);
        }
    }

    if config.sandbox_type == SandboxType::Docker && !check_docker_available() {
        eprintln!(
            "[WARN] Docker daemon appears unreachable. Starting with Docker sandbox will cause jobs to fail if Docker is not started."
        );
        eprintln!(
            "[INFO] To use local process sandbox for testing/development, run with --local or set DISTJOB_SANDBOX=local."
        );
    }

    if config.sandbox_type == SandboxType::Nsjail {
        if let Err(err_msg) = validate_nsjail_preflight(&config) {
            eprintln!("============================================================");
            eprintln!("[FATAL] Nsjail Pre-Flight Validation Failed:");
            eprintln!("{}", err_msg);
            eprintln!("============================================================");
            std::process::exit(1);
        }
    }

    println!("============================================================");
    println!("          SANDBOXED JOB EXECUTION BROKER (v2)               ");
    println!("============================================================");
    if let Some(ref prof) = machine_profile {
        println!("  Auto-Scaling:        ENABLED");
        println!(
            "  Hardware Detected:   {} host cores, {:.2} GiB RAM",
            prof.num_core,
            prof.total_mem as f64 / (1024.0 * 1024.0 * 1024.0)
        );
        if prof.docker_available {
            println!(
                "  Docker Allocation:   {} cores, {:.2} GiB RAM",
                prof.docker_cpu.unwrap_or(0),
                prof.docker_gib.unwrap_or(0.0)
            );
        }
        println!(
            "  Effective Sizing:    {} cores, {:.2} GiB RAM",
            prof.effective_cpu(),
            prof.effective_mem_gib()
        );
    } else {
        println!("  Auto-Scaling:        DISABLED (manual config)");
    }
    println!("  Bind Address:        {}", config.bind_address);
    println!("  Connection Model:    {}", if config.enable_async_server { "Async (Tokio Event Loop)" } else { "Sync (Thread-per-Connection)" });
    println!("  Worker Threads:      {}", config.worker_count);
    println!("  Per-Client Cap:      {}", config.max_in_flight_per_client);
    println!("  Sandbox Type:        {:?}", config.sandbox_type);
    if config.sandbox_type == SandboxType::Nsjail {
        #[cfg(target_os = "macos")]
        if config.nsjail_bin == "./scripts/nsjail_docker_shim.sh" {
            println!("  Nsjail Binary:       {} (macOS bridge auto-detected)", config.nsjail_bin);
        } else {
            println!("  Nsjail Binary:       {}", config.nsjail_bin);
        }
        #[cfg(not(target_os = "macos"))]
        println!("  Nsjail Binary:       {}", config.nsjail_bin);

        println!("  Nsjail Rootfs:       {}", config.nsjail_rootfs);
        println!("  Nsjail Cgroups:      {}", if config.nsjail_enable_cgroups { "Enabled" } else { "Disabled" });
        let uid_pool = (config.worker_count * 4).max(16);
        println!("  Nsjail UID Pool:     {} slots (UIDs 1000..{})", uid_pool, 1000 + uid_pool - 1);
        println!(
            "  Seccomp Policy:      {}",
            if config.nsjail_seccomp_policy.is_empty() {
                "None (Disabled)".to_string()
            } else {
                format!("{} (Kafel)", config.nsjail_seccomp_policy)
            }
        );
    } else if config.sandbox_type == SandboxType::Zygote {
        println!("  Zygote Rootfs:       {}", config.nsjail_rootfs);
        let uid_pool = (config.worker_count * 4).max(16);
        println!("  Zygote UID Pool:     {} slots (UIDs 1000..{})", uid_pool, 1000 + uid_pool - 1);
        println!("  Zygote Isolation:    CLONE_NEWNET (static) + CLONE_NEWPID/NS/IPC/UTS + tmpfs + Seccomp-BPF");
    } else {
        println!("  Prewarmed Pool:      {} (enabled: {})", config.prewarmed_pool_size, config.enable_prewarmed_pool);
    }
    if config.enable_redis_store {
        println!("  ResultStore:         Redis ({})", config.redis_store_url);
    } else {
        println!("  ResultStore:         In-Memory ({} shards)", config.store_shards);
    }
    println!("  Result TTL:          {:?}", config.result_ttl);
    if let Some(port) = config.metrics_port {
        println!("  Metrics & Health:    http://0.0.0.0:{}/metrics (/health)", port);
    } else {
        println!("  Metrics & Health:    Disabled (pass --metrics-port <PORT> to enable)");
    }
    println!("============================================================");

    let bind_addr = config.bind_address.clone();

    if config.enable_async_server {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .thread_name("My TOKIO THREADS")
            .enable_all()
            .build()?;

        rt.block_on(async move {
            let listener = tokio::net::TcpListener::bind(&bind_addr).await?;
            let server = std::sync::Arc::new(distributed_jobv2::server_async::AsyncBrokerServer::new(config));

            // Register Ctrl+C handler for graceful shutdown
            let server_shutdown = std::sync::Arc::clone(&server);
            ctrlc::set_handler(move || {
                println!("\n[INFO] Received shutdown signal (Ctrl+C). Cleaning up standby containers...");
                server_shutdown.shutdown();
                println!("[INFO] Shutdown complete. All containers cleaned up.");
                std::process::exit(0);
            }).expect("Error setting Ctrl-C handler");

            server.run_listener(listener).await
        })
    } else {
        let listener = TcpListener::bind(&bind_addr)?;
        let server = std::sync::Arc::new(BrokerServer::new(config));

        // Register Ctrl+C handler for graceful shutdown
        let server_shutdown = std::sync::Arc::clone(&server);
        ctrlc::set_handler(move || {
            println!("\n[INFO] Received shutdown signal (Ctrl+C). Cleaning up standby containers...");
            server_shutdown.shutdown();
            println!("[INFO] Shutdown complete. All containers cleaned up.");
            std::process::exit(0);
        }).expect("Error setting Ctrl-C handler");

        server.run_listener(listener)
    }
}
