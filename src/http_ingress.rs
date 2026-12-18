use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use uuid::Uuid;

use crate::auth::AuthManager;
use crate::config::Config;
use crate::model::Job;
use crate::scheduler::TwoLevelScheduler;
use crate::store::ResultStore;

const MAX_HEADER_LINE_BYTES: usize = 8 * 1024;
const MAX_HEADERS: usize = 64;
const MAX_BODY_BYTES: usize = 64 * 1024;

#[derive(Debug, Deserialize)]
struct HttpSubmitPayload {
    language: String,
    code: String,
    #[serde(default)]
    stdin: Option<String>,
    #[serde(default)]
    timeout_secs: Option<u64>,
    #[serde(default)]
    secret_key: Option<String>,
}

async fn write_http_json(
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    status: &str,
    body: &str,
    keep_alive: bool,
    cache_status: Option<&str>,
) -> std::io::Result<()> {
    let conn_hdr = if keep_alive { "keep-alive" } else { "close" };
    let cache_hdr = match cache_status {
        Some(cs) => format!("X-Cache-Status: {}\r\n", cs),
        None => String::new(),
    };
    let resp = format!(
        "HTTP/1.1 {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{}Connection: {}\r\n\r\n{}",
        status,
        body.len(),
        cache_hdr,
        conn_hdr,
        body
    );
    writer.write_all(resp.as_bytes()).await?;
    writer.flush().await
}
// gives the secret key 
fn extract_bearer(auth_header: Option<&str>, x_secret_key: Option<&str>) -> Option<String> {
    if let Some(h) = auth_header {
        let trimmed = h.trim();
        if let Some(rest) = trimmed.strip_prefix("Bearer ").or_else(|| trimmed.strip_prefix("bearer ")) {
            let tok = rest.trim();
            if !tok.is_empty() {
                return Some(tok.to_string());
            }
        }
    }
    x_secret_key
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Handles a persistent HTTP/1.1 connection on a Tokio task.
///
/// Designed for L7 load balancers (HAProxy `mode http` + `option http-server-close` + `option forwardfor`):
/// every individual HTTP request (`POST /v1/jobs`, `GET /v1/jobs/{id}`, etc.) is independently routed
/// across all healthy brokers with zero TCP connection pinning.
pub async fn handle_http_connection(
    stream: TcpStream,
    scheduler: Arc<TwoLevelScheduler>,
    result_store: Arc<ResultStore>,
    auth_manager: Arc<AuthManager>,
    draining: Arc<AtomicBool>,
    config: Config,
) -> std::io::Result<()> {
    let peer_addr = stream.peer_addr().ok();
    let peer_ip = peer_addr
        .map(|a| a.ip().to_string())
        .unwrap_or_else(|| "unknown".to_string());
    let peer_port = peer_addr.map(|a| a.port().to_string()).unwrap_or_else(|| "0".to_string());

    let (reader_half, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader_half);
    let mut line = String::with_capacity(512);

    loop {
        line.clear();
        let idle_timeout = if draining.load(Ordering::Acquire) {
            Duration::from_secs(2)
        } else {
            config.client_idle_timeout.min(Duration::from_secs(60))
        };

        // 1. Read HTTP request line: "METHOD /path HTTP/1.1\r\n"
        let n = match tokio::time::timeout(
            idle_timeout,
            (&mut reader).take((MAX_HEADER_LINE_BYTES + 1) as u64).read_line(&mut line),
        )
        .await
        {
            Ok(Ok(0)) => break, // Clean EOF
            Ok(Ok(n)) if n > MAX_HEADER_LINE_BYTES => {
                let _ = write_http_json(
                    &mut writer,
                    "414 URI Too Long",
                    &json!({"status": "error", "error": "Request line too long"}).to_string(),
                    false,
                    None,
                )
                .await;
                break;
            }
            Ok(Ok(n)) => n,
            Ok(Err(e)) => return Err(e),
            Err(_) => break, // Idle keep-alive timeout
        };
        if n == 0 {
            break;
        }

        let req_line = line.trim();
        if req_line.is_empty() {
            continue;
        }
        let mut parts = req_line.split_whitespace();
        let method = parts.next().unwrap_or("").to_uppercase();
        let raw_path = parts.next().unwrap_or("/");
        let path = raw_path.split('?').next().unwrap_or("/").to_string();
        let version = parts.next().unwrap_or("HTTP/1.1");

        // 2. Read HTTP headers
        let mut content_length: usize = 0;
        let mut auth_header: Option<String> = None;
        let mut x_secret_key: Option<String> = None;
        let mut x_forwarded_for: Option<String> = None;
        let mut x_client_port: Option<String> = None;
        let mut client_wants_close = version.eq_ignore_ascii_case("HTTP/1.0");
        let mut header_count = 0usize;
        let mut bad_request = false;

        loop {
            line.clear();
            let hn = match tokio::time::timeout(
                Duration::from_secs(5),
                (&mut reader).take((MAX_HEADER_LINE_BYTES + 1) as u64).read_line(&mut line),
            )
            .await
            {
                Ok(Ok(0)) => {
                    bad_request = true;
                    break;
                }
                Ok(Ok(hn)) if hn > MAX_HEADER_LINE_BYTES => {
                    bad_request = true;
                    break;
                }
                Ok(Ok(hn)) => hn,
                _ => {
                    bad_request = true;
                    break;
                }
            };
            if hn == 0 {
                bad_request = true;
                break;
            }
            let h = line.trim();
            if h.is_empty() {
                break; // End of headers
            }
            header_count += 1;
            if header_count > MAX_HEADERS {
                bad_request = true;
                break;
            }
            if let Some((k, v)) = h.split_once(':') {
                let key = k.trim().to_ascii_lowercase();
                let val = v.trim();
                match key.as_str() {
                    "content-length" => {
                        content_length = val.parse::<usize>().unwrap_or(0);
                    }
                    "authorization" => auth_header = Some(val.to_string()),
                    "x-secret-key" => x_secret_key = Some(val.to_string()),
                    "x-forwarded-for" => {
                        let first_ip = val.split(',').next().unwrap_or(val).trim();
                        if !first_ip.is_empty() {
                            x_forwarded_for = Some(first_ip.to_string());
                        }
                    }
                    "x-client-port" => {
                        let p = val.trim();
                        if !p.is_empty() {
                            x_client_port = Some(p.to_string());
                        }
                    }
                    "connection" => {
                        if val.eq_ignore_ascii_case("close") {
                            client_wants_close = true;
                        } else if val.eq_ignore_ascii_case("keep-alive") {
                            client_wants_close = false;
                        }
                    }
                    _ => {}
                }
            }
        }

        if bad_request {
            let _ = write_http_json(
                &mut writer,
                "400 Bad Request",
                &json!({"status": "error", "error": "Malformed HTTP headers"}).to_string(),
                false,
                None,
            )
            .await;
            break;
        }

        if content_length > MAX_BODY_BYTES {
            let _ = write_http_json(
                &mut writer,
                "413 Payload Too Large",
                &json!({"status": "error", "error": "Payload exceeds 64KB limit"}).to_string(),
                false,
                None,
            )
            .await;
            break;
        }

        // 3. Read exact HTTP body if present
        let mut body_buf = vec![0u8; content_length];
        if content_length > 0 {
            if tokio::time::timeout(Duration::from_secs(5), reader.read_exact(&mut body_buf))
                .await
                .is_err()
            {
                break;
            }
        }

        let is_draining = draining.load(Ordering::Acquire);
        let keep_alive = !client_wants_close && !is_draining;
        let client_ip = x_forwarded_for.unwrap_or_else(|| peer_ip.clone());
        let client_port = x_client_port.unwrap_or_else(|| peer_port.clone());
        let client_peer_id = format!("{}:{}", client_ip, client_port);

        // 4. Route request (tracking exact L1-HIT vs L2-MISS for X-Cache-Status header)
        let mut cache_status: Option<&'static str> = None;
        let (status_line, resp_body) = match (method.as_str(), path.as_str()) {
            ("GET", "/health") => (
                "200 OK",
                json!({"status": "ok", "draining": is_draining}).to_string(),
            ),

            ("GET", "/v1/ping") => ("200 OK", json!({"message": "PONG"}).to_string()),

            ("GET", "/v1/stats") => {
                let stats = scheduler.stats();
                let stored = result_store.count();
                (
                    "200 OK",
                    json!({
                        "active_clients": stats.active_clients,
                        "queued_jobs": stats.queued_jobs,
                        "in_flight_jobs": stats.in_flight_jobs,
                        "stored_results": stored,
                        "dispatchable_clients": stats.dispatchable_clients,
                        "waiting_clients": stats.waiting_clients,
                    })
                    .to_string(),
                )
            }

            ("POST", "/v1/register") => {
                match auth_manager.register_for_http_peer_async(&client_peer_id, 60).await {
                    Ok(secret_key) => (
                        "200 OK",
                        json!({
                            "status": "ok",
                            "secret_key": secret_key,
                            "client_ip": client_ip,
                            "client_peer": client_peer_id,
                        })
                        .to_string(),
                    ),
                    Err(err_msg) => (
                        "409 Conflict",
                        json!({"status": "error", "error": err_msg}).to_string(),
                    ),
                }
            }

            ("POST", "/v1/jobs") => {
                match serde_json::from_slice::<HttpSubmitPayload>(&body_buf) {
                    Err(e) => (
                        "400 Bad Request",
                        json!({"status": "error", "error": format!("Invalid JSON body: {}", e)})
                            .to_string(),
                    ),
                    Ok(payload) => {
                        let secret = extract_bearer(auth_header.as_deref(), x_secret_key.as_deref())
                            .or(payload.secret_key);
                        let Some(secret_key) = secret else {
                            let body = json!({"status": "error", "error": "Missing Authorization: Bearer <secret_key>"}).to_string();
                            write_http_json(&mut writer, "401 Unauthorized", &body, keep_alive, None).await?;
                            if !keep_alive {
                                break;
                            }
                            continue;
                        };

                        match auth_manager.verify_submit_with_cache_async(&secret_key).await {
                            Err(err_msg) => (
                                "401 Unauthorized",
                                json!({"status": "error", "error": err_msg}).to_string(),
                            ),
                            Ok((key_hash, l1_hit)) => {
                                cache_status = Some(if l1_hit { "L1-HIT" } else { "L2-MISS" });
                                let job_id = Uuid::new_v4().to_string();
                                let effective_timeout = payload
                                    .timeout_secs
                                    .unwrap_or(config.default_timeout_secs)
                                    .min(config.max_timeout_secs);
                                let job = Job::new(
                                    job_id.clone(),
                                    key_hash,
                                    payload.language,
                                    payload.code,
                                    payload.stdin,
                                    effective_timeout,
                                );

                                if is_draining {
                                    if result_store.is_redis_backed() {
                                        result_store.insert_pending(&job);
                                        if result_store.push_orphan_job(&job) {
                                            (
                                                "202 Accepted",
                                                json!({"status": "ok", "job_id": job_id}).to_string(),
                                            )
                                        } else {
                                            (
                                                "503 Service Unavailable",
                                                json!({"status": "error", "error": "Broker draining; failed to hand off job"}).to_string(),
                                            )
                                        }
                                    } else {
                                        (
                                            "503 Service Unavailable",
                                            json!({"status": "error", "error": "Broker draining; please retry"}).to_string(),
                                        )
                                    }
                                } else {
                                    match scheduler.submit(job.clone()) {
                                        Ok(()) => {
                                            result_store.insert_pending(&job);
                                            (
                                                "202 Accepted",
                                                json!({"status": "ok", "job_id": job_id}).to_string(),
                                            )
                                        }
                                        Err(err_msg) => (
                                            "429 Too Many Requests",
                                            json!({"status": "error", "error": err_msg}).to_string(),
                                        ),
                                    }
                                }
                            }
                        }
                    }
                }
            }

            ("GET", p) if p.starts_with("/v1/jobs/") => {
                let rest = &p["/v1/jobs/".len()..];
                let (job_id, is_status_only) = if let Some(id) = rest.strip_suffix("/status") {
                    (id, true)
                } else {
                    (rest, false)
                };

                let Some(secret_key) = extract_bearer(auth_header.as_deref(), x_secret_key.as_deref()) else {
                    let body = json!({"status": "error", "error": "Missing Authorization: Bearer <secret_key>"}).to_string();
                    write_http_json(&mut writer, "401 Unauthorized", &body, keep_alive, None).await?;
                    if !keep_alive {
                        break;
                    }
                    continue;
                };

                match auth_manager.verify_poll_with_cache_async(&secret_key).await {
                    Err(err_msg) => {
                        let code = if err_msg.to_lowercase().contains("rate limit") {
                            "429 Too Many Requests"
                        } else {
                            "401 Unauthorized"
                        };
                        (code, json!({"status": "error", "error": err_msg}).to_string())
                    }
                    Ok((key_hash, l1_hit)) => {
                        cache_status = Some(if l1_hit { "L1-HIT" } else { "L2-MISS" });
                        if is_status_only {
                            match result_store.get(job_id) {
                                Some(res) if res.client_id == key_hash => (
                                    "200 OK",
                                    json!({"job_id": job_id, "status": res.status}).to_string(),
                                ),
                                Some(_) => (
                                    "403 Forbidden",
                                    json!({"status": "error", "error": "Unauthorized: job belongs to another client"}).to_string(),
                                ),
                                None => (
                                    "404 Not Found",
                                    json!({"status": "error", "error": "Job not found or expired"}).to_string(),
                                ),
                            }
                        } else {
                            match result_store.poll_for_client(job_id, &key_hash) {
                                Ok(Some(res)) => (
                                    "200 OK",
                                    serde_json::to_string(&res).unwrap_or_else(|_| "{}".to_string()),
                                ),
                                Ok(None) => (
                                    "404 Not Found",
                                    json!({"status": "error", "error": "Job not found or expired"}).to_string(),
                                ),
                                Err(err_msg) => (
                                    "403 Forbidden",
                                    json!({"status": "error", "error": err_msg}).to_string(),
                                ),
                            }
                        }
                    }
                }
            }

            _ => (
                "404 Not Found",
                json!({"status": "error", "error": "Endpoint not found"}).to_string(),
            ),
        };

        write_http_json(&mut writer, status_line, &resp_body, keep_alive, cache_status).await?;
        if !keep_alive {
            break;
        }
    }

    Ok(())
}
