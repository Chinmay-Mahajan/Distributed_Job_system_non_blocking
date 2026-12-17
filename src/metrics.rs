use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use serde_json::json;

use crate::scheduler::TwoLevelScheduler;
use crate::store::ResultStore;

/// Spawns a lightweight, zero-dependency HTTP/1.1 server on `0.0.0.0:<port>`
/// exposing:
///   - `GET  /health`   -> liveness probe for HAProxy / autoscaler
///   - `GET  /metrics`  -> JSON telemetry for autoscaling controllers
///   - `POST /drain`    -> enters draining mode (new SUBMITs forwarded to shared Redis `orphan_jobs`)
///   - `POST /undrain`  -> exits draining mode (resumes accepting local SUBMITs immediately)
pub fn start_metrics_server(
    port: u16,
    worker_count: usize,
    scheduler: Arc<TwoLevelScheduler>,
    result_store: Arc<ResultStore>,
    draining: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
) -> std::io::Result<thread::JoinHandle<()>> {
    let bind_addr = format!("0.0.0.0:{}", port);
    let listener = TcpListener::bind(&bind_addr)?;
    listener.set_nonblocking(true)?;

    let handle = thread::Builder::new()
        .name("distjob-metrics-http".to_string())
        .spawn(move || {
            while !shutdown.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                        let _ = stream.set_write_timeout(Some(Duration::from_millis(500)));

                        let mut buf = [0u8; 1024];
                        let n = stream.read(&mut buf).unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let first_line = req.lines().next().unwrap_or("");
                        let mut parts = first_line.split_whitespace();
                        let method = parts.next().unwrap_or("GET");
                        let path = parts.next().unwrap_or("/");

                        let (status_line, body) = match (method, path) {
                            ("GET", "/health") => {
                                let is_draining = draining.load(Ordering::Acquire);
                                (
                                    "HTTP/1.1 200 OK",
                                    json!({ "status": "ok", "draining": is_draining }).to_string(),
                                )
                            }
                            ("POST", "/drain") => {
                                draining.store(true, Ordering::Release);
                                (
                                    "HTTP/1.1 200 OK",
                                    json!({ "status": "draining", "draining": true }).to_string(),
                                )
                            }
                            ("POST", "/undrain") => {
                                draining.store(false, Ordering::Release);
                                (
                                    "HTTP/1.1 200 OK",
                                    json!({ "status": "ready", "draining": false }).to_string(),
                                )
                            }
                            ("GET", "/metrics") => {
                                let sched = scheduler.stats();
                                let store = result_store.metrics_snapshot();
                                let is_draining = draining.load(Ordering::Acquire);
                                let utilization = if worker_count > 0 {
                                    (sched.in_flight_jobs as f64) / (worker_count as f64)
                                } else {
                                    0.0
                                };
                                let payload = json!({
                                    "status": "ok",
                                    "draining": is_draining,
                                    "worker_count": worker_count,
                                    "active_clients": sched.active_clients,
                                    "queued_jobs": sched.queued_jobs,
                                    "in_flight_jobs": sched.in_flight_jobs,
                                    "dispatchable_clients": sched.dispatchable_clients,
                                    "waiting_clients": sched.waiting_clients,
                                    "utilization": (utilization * 1000.0).round() / 1000.0,
                                    "total_completed": store.total_completed,
                                    "total_succeeded": store.total_succeeded,
                                    "total_failed": store.total_failed,
                                    "total_timed_out": store.total_timed_out,
                                    "avg_exec_ms": (store.avg_exec_ms * 100.0).round() / 100.0,
                                    "store_backend": if result_store.is_redis_backed() { "redis" } else { "in_memory" },
                                });
                                ("HTTP/1.1 200 OK", payload.to_string())
                            }
                            _ => (
                                "HTTP/1.1 404 Not Found",
                                json!({ "error": "not_found" }).to_string(),
                            ),
                        };

                        let resp = format!(
                            "{}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            status_line,
                            body.len(),
                            body
                        );
                        let _ = stream.write_all(resp.as_bytes());
                        let _ = stream.flush();
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(25));
                    }
                    Err(_) => {
                        thread::sleep(Duration::from_millis(50));
                    }
                }
            }
        })?;

    Ok(handle)
}

/// Spawns a lightweight background thread (active only when Redis ResultStore is enabled)
/// that polls the shared Redis `orphan_jobs` list whenever this broker is NOT draining,
/// seamlessly adopting jobs forwarded by draining peer brokers.
pub fn start_orphan_consumer(
    scheduler: Arc<TwoLevelScheduler>,
    result_store: Arc<ResultStore>,
    draining: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
) -> thread::JoinHandle<()> {
    thread::Builder::new()
        .name("distjob-orphan-consumer".to_string())
        .spawn(move || {
            while !shutdown.load(Ordering::Relaxed) {
                if !draining.load(Ordering::Acquire) {
                    let mut adopted = 0;
                    while !draining.load(Ordering::Acquire) && !shutdown.load(Ordering::Relaxed) {
                        match result_store.pop_orphan_job() {
                            Some(job) => {
                                if scheduler.submit(job.clone()).is_err() {
                                    // Local queue full — return to shared orphan queue for another healthy peer
                                    result_store.push_orphan_job(&job);
                                    break;
                                }
                                adopted += 1;
                                if adopted >= 16 {
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                }
                thread::sleep(Duration::from_millis(15));
            }
        })
        .expect("Failed to spawn distjob-orphan-consumer thread")
}
