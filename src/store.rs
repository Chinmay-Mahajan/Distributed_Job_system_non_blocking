use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use redis::Commands;

use crate::model::{Job, JobResult, JobState};

/// Default number of shards for lock striping.
/// 32 shards provides 32 concurrent write lanes, virtually eliminating
/// lock contention between worker threads and client pollers.
pub const DEFAULT_SHARDS: usize = 32;

/// Maximum stored results per shard before Option B FIFO/oldest eviction kicks in.
pub const DEFAULT_MAX_SHARD_RESULTS: usize = 256;

struct StoredEntry {
    result: JobResult,
    inserted_at: Instant,
    expires_at: Instant,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct StoreMetricsSnapshot {
    pub total_completed: u64,
    pub total_succeeded: u64,
    pub total_failed: u64,
    pub total_timed_out: u64,
    pub avg_exec_ms: f64,
}

struct StoreTelemetry {
    total_completed: AtomicU64,
    total_succeeded: AtomicU64,
    total_failed: AtomicU64,
    total_timed_out: AtomicU64,
    total_exec_ms: AtomicU64,
}

impl Default for StoreTelemetry {
    fn default() -> Self {
        Self {
            total_completed: AtomicU64::new(0),
            total_succeeded: AtomicU64::new(0),
            total_failed: AtomicU64::new(0),
            total_timed_out: AtomicU64::new(0),
            total_exec_ms: AtomicU64::new(0),
        }
    }
}
// added Redis variant to enable us to scale horizontally as per traffic (auto scale basically). 
enum StoreBackend {
    InMemory {
        shards: Vec<RwLock<HashMap<String, StoredEntry>>>,
        shard_mask: usize,
        max_shard_capacity: usize,
    },
    Redis {
        client: redis::Client,
        conn: Mutex<Option<redis::Connection>>,
        key_prefix: String,
    },
}

pub struct ResultStore {
    backend: StoreBackend,
    ttl: Duration,
    telemetry: StoreTelemetry,
}

#[derive(Debug, Clone)]
pub struct ExecutionOutcome {
    pub status: JobState,
    pub stdout: String,
    pub stderr: String,
    pub exit_code: Option<i32>,
    pub error_message: Option<String>,
    pub duration_ms: u64,
}

impl ResultStore {
    /// Creates a new in-memory ResultStore with the default shard count (32).
    pub fn new(ttl: Duration) -> Self {
        Self::with_shards(ttl, DEFAULT_SHARDS)
    }

    /// Creates a new in-memory ResultStore with a customized number of shards.
    /// Shard count is rounded up to the nearest power of two for fast bitwise indexing.
    pub fn with_shards(ttl: Duration, num_shards: usize) -> Self {
        let num_shards = num_shards.next_power_of_two().max(1);
        let mut shards = Vec::with_capacity(num_shards);
        for _ in 0..num_shards {
            shards.push(RwLock::new(HashMap::new()));
        }
        Self {
            backend: StoreBackend::InMemory {
                shards,
                shard_mask: num_shards - 1,
                max_shard_capacity: DEFAULT_MAX_SHARD_RESULTS,
            },
            ttl,
            telemetry: StoreTelemetry::default(),
        }
    }

    /// Creates a shared Redis-backed ResultStore (for multi-node horizontal scaling).
    /// Stores each job result at `job:<job_id>` with native Redis `SETEX` TTL expiration.
    pub fn with_redis(ttl: Duration, redis_url: &str) -> Result<Self, String> {
        let client = redis::Client::open(redis_url)
            .map_err(|e| format!("Invalid Redis ResultStore URL '{}': {}", redis_url, e))?;
        let conn = client
            .get_connection()
            .map_err(|e| format!("Failed connecting to Redis ResultStore '{}': {}", redis_url, e))?;

        Ok(Self {
            backend: StoreBackend::Redis {
                client,
                conn: Mutex::new(Some(conn)),
                key_prefix: "job:".to_string(),
            },
            ttl,
            telemetry: StoreTelemetry::default(),
        })
    }

    pub fn is_redis_backed(&self) -> bool {
        matches!(self.backend, StoreBackend::Redis { .. })
    }

    /// Returns the number of shards configured in this store (0 for Redis backend).
    pub fn num_shards(&self) -> usize {
        match &self.backend {
            StoreBackend::InMemory { shards, .. } => shards.len(),
            StoreBackend::Redis { .. } => 0,
        }
    }

    /// Returns a lock-free snapshot of completed job counters and average execution latency.
    pub fn metrics_snapshot(&self) -> StoreMetricsSnapshot {
        let completed = self.telemetry.total_completed.load(Ordering::Relaxed);
        let exec_ms = self.telemetry.total_exec_ms.load(Ordering::Relaxed);
        StoreMetricsSnapshot {
            total_completed: completed,
            total_succeeded: self.telemetry.total_succeeded.load(Ordering::Relaxed),
            total_failed: self.telemetry.total_failed.load(Ordering::Relaxed),
            total_timed_out: self.telemetry.total_timed_out.load(Ordering::Relaxed),
            avg_exec_ms: if completed > 0 {
                exec_ms as f64 / completed as f64
            } else {
                0.0
            },
        }
    }

    /// Helper to execute an operation against the Redis connection with automatic reconnect.
    fn with_redis_conn<F, R>(
        client: &redis::Client,
        conn_mutex: &Mutex<Option<redis::Connection>>,
        op: F,
    ) -> Option<R>
    where
        F: Fn(&mut redis::Connection) -> redis::RedisResult<R>,
    {
        let mut guard = conn_mutex.lock().unwrap();
        if guard.is_none() {
            *guard = client.get_connection().ok();
        }
        if let Some(ref mut conn) = *guard {
            match op(conn) {
                Ok(val) => return Some(val),
                Err(_) => {
                    // Attempt one reconnect on transient broken pipe / reset
                    if let Ok(mut fresh) = client.get_connection() {
                        let res = op(&mut fresh).ok();
                        *guard = Some(fresh);
                        return res;
                    }
                    *guard = None;
                }
            }
        }
        None
    }

    /// Computes the shard for a given job_id using hash & mask.
    #[inline]
    fn shard_for<'a>(
        shards: &'a [RwLock<HashMap<String, StoredEntry>>],
        shard_mask: usize,
        job_id: &str,
    ) -> &'a RwLock<HashMap<String, StoredEntry>> {
        let mut hasher = DefaultHasher::new();
        job_id.hash(&mut hasher);
        let index = (hasher.finish() as usize) & shard_mask;
        &shards[index]
    }

    fn ttl_secs(&self) -> u64 {
        self.ttl.as_secs().max(1)
    }

    /// Record a newly submitted job in `Pending` state.
    pub fn insert_pending(&self, job: &Job) {
        let pending_result = JobResult::new_pending(job);

        match &self.backend {
            StoreBackend::InMemory {
                shards,
                shard_mask,
                max_shard_capacity,
            } => {
                let now = Instant::now();
                let entry = StoredEntry {
                    result: pending_result,
                    inserted_at: now,
                    expires_at: now + self.ttl,
                };

                let shard = Self::shard_for(shards, *shard_mask, &job.id);
                let mut lock = shard.write().unwrap();

                if !lock.contains_key(&job.id) && lock.len() >= *max_shard_capacity {
                    lock.retain(|_, v| now < v.expires_at);

                    if lock.len() >= *max_shard_capacity {
                        let oldest_completed_key = lock
                            .iter()
                            .filter(|(_, v)| {
                                matches!(
                                    v.result.status,
                                    JobState::Done | JobState::Failed | JobState::TimedOut
                                )
                            })
                            .min_by_key(|(_, v)| v.inserted_at)
                            .map(|(k, _)| k.clone())
                            .or_else(|| {
                                lock.iter()
                                    .min_by_key(|(_, v)| v.inserted_at)
                                    .map(|(k, _)| k.clone())
                            });

                        if let Some(evict_key) = oldest_completed_key {
                            lock.remove(&evict_key);
                        }
                    }
                }

                lock.insert(job.id.clone(), entry);
            }
            StoreBackend::Redis {
                client,
                conn,
                key_prefix,
            } => {
                let key = format!("{}{}", key_prefix, job.id);
                let ttl = self.ttl_secs();
                if let Ok(json) = serde_json::to_string(&pending_result) {
                    let _ = Self::with_redis_conn(client, conn, |c| {
                        c.set_ex::<_, _, ()>(&key, &json, ttl)
                    });
                }
            }
        }
    }

    /// Mark a job as `Running` when picked up by a worker.
    pub fn set_running(&self, job_id: &str) {
        match &self.backend {
            StoreBackend::InMemory {
                shards, shard_mask, ..
            } => {
                let shard = Self::shard_for(shards, *shard_mask, job_id);
                let mut lock = shard.write().unwrap();
                if let Some(entry) = lock.get_mut(job_id) {
                    entry.result.status = JobState::Running;
                    entry.expires_at = Instant::now() + self.ttl;
                }
            }
            StoreBackend::Redis {
                client,
                conn,
                key_prefix,
            } => {
                let key = format!("{}{}", key_prefix, job_id);
                let ttl = self.ttl_secs();
                let _ = Self::with_redis_conn(client, conn, |c| {
                    let raw: Option<String> = c.get(&key)?;
                    if let Some(s) = raw {
                        if let Ok(mut res) = serde_json::from_str::<JobResult>(&s) {
                            res.status = JobState::Running;
                            if let Ok(updated) = serde_json::to_string(&res) {
                                c.set_ex::<_, _, ()>(&key, &updated, ttl)?;
                            }
                        }
                    }
                    Ok(())
                });
            }
        }
    }

    /// Record the final outcome of a job execution.
    pub fn set_completed(&self, job_id: &str, outcome: ExecutionOutcome) {
        self.telemetry.total_completed.fetch_add(1, Ordering::Relaxed);
        self.telemetry
            .total_exec_ms
            .fetch_add(outcome.duration_ms, Ordering::Relaxed);
        match outcome.status {
            JobState::Done => {
                self.telemetry.total_succeeded.fetch_add(1, Ordering::Relaxed);
            }
            JobState::TimedOut => {
                self.telemetry.total_timed_out.fetch_add(1, Ordering::Relaxed);
            }
            _ => {
                self.telemetry.total_failed.fetch_add(1, Ordering::Relaxed);
            }
        }

        let now_sys = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        match &self.backend {
            StoreBackend::InMemory {
                shards, shard_mask, ..
            } => {
                let shard = Self::shard_for(shards, *shard_mask, job_id);
                let mut lock = shard.write().unwrap();
                if let Some(entry) = lock.get_mut(job_id) {
                    entry.result.status = outcome.status;
                    entry.result.stdout = outcome.stdout;
                    entry.result.stderr = outcome.stderr;
                    entry.result.exit_code = outcome.exit_code;
                    entry.result.error_message = outcome.error_message;
                    entry.result.completed_at_ms = Some(now_sys);
                    entry.result.execution_duration_ms = Some(outcome.duration_ms);
                    entry.expires_at = Instant::now() + self.ttl;
                }
            }
            StoreBackend::Redis {
                client,
                conn,
                key_prefix,
            } => {
                let key = format!("{}{}", key_prefix, job_id);
                let ttl = self.ttl_secs();
                let _ = Self::with_redis_conn(client, conn, |c| {
                    let raw: Option<String> = c.get(&key)?;
                    if let Some(s) = raw {
                        if let Ok(mut res) = serde_json::from_str::<JobResult>(&s) {
                            res.status = outcome.status;
                            res.stdout = outcome.stdout.clone();
                            res.stderr = outcome.stderr.clone();
                            res.exit_code = outcome.exit_code;
                            res.error_message = outcome.error_message.clone();
                            res.completed_at_ms = Some(now_sys);
                            res.execution_duration_ms = Some(outcome.duration_ms);
                            if let Ok(updated) = serde_json::to_string(&res) {
                                c.set_ex::<_, _, ()>(&key, &updated, ttl)?;
                            }
                        }
                    }
                    Ok(())
                });
            }
        }
    }

    /// Retrieve the result of a job. If expired, removes it and returns None.
    pub fn get(&self, job_id: &str) -> Option<JobResult> {
        match &self.backend {
            StoreBackend::InMemory {
                shards, shard_mask, ..
            } => {
                let now = Instant::now();
                let shard = Self::shard_for(shards, *shard_mask, job_id);

                {
                    let lock = shard.read().unwrap();
                    if let Some(entry) = lock.get(job_id) {
                        if now < entry.expires_at {
                            return Some(entry.result.clone());
                        }
                    } else {
                        return None;
                    }
                }

                let mut lock = shard.write().unwrap();
                if let Some(entry) = lock.get(job_id) {
                    if now >= entry.expires_at {
                        lock.remove(job_id);
                        return None;
                    }
                    return Some(entry.result.clone());
                }

                None
            }
            StoreBackend::Redis {
                client,
                conn,
                key_prefix,
            } => {
                let key = format!("{}{}", key_prefix, job_id);
                let raw: Option<String> =
                    Self::with_redis_conn(client, conn, |c| c.get(&key)).flatten();
                raw.and_then(|s| serde_json::from_str::<JobResult>(&s).ok())
            }
        }
    }

    /// Owner-verified Pop-on-Poll:
    /// - If the job does not exist or is expired, returns `Ok(None)`.
    /// - If `entry.result.client_id != client_id`, returns `Err(...)` without removing the job.
    /// - If the job is in a terminal state (`Done`, `Failed`, `TimedOut`), removes (pops) it
    ///   from `ResultStore` and returns `Ok(Some(result))`.
    /// - If the job is still `Pending` or `Running`, returns a clone and keeps it in the store.
    pub fn poll_for_client(
        &self,
        job_id: &str,
        client_id: &str,
    ) -> Result<Option<JobResult>, &'static str> {
        match &self.backend {
            StoreBackend::InMemory {
                shards, shard_mask, ..
            } => {
                let now = Instant::now();
                let shard = Self::shard_for(shards, *shard_mask, job_id);
                let mut lock = shard.write().unwrap();

                let Some(entry) = lock.get(job_id) else {
                    return Ok(None);
                };

                if now >= entry.expires_at {
                    lock.remove(job_id);
                    return Ok(None);
                }

                if entry.result.client_id != client_id {
                    return Err("Unauthorized: job belongs to another client");
                }

                let is_terminal = matches!(
                    entry.result.status,
                    JobState::Done | JobState::Failed | JobState::TimedOut
                );

                if is_terminal {
                    let popped = lock.remove(job_id).unwrap();
                    Ok(Some(popped.result))
                } else {
                    Ok(Some(entry.result.clone()))
                }
            }
            StoreBackend::Redis {
                client,
                conn,
                key_prefix,
            } => {
                let key = format!("{}{}", key_prefix, job_id);
                let raw: Option<String> =
                    Self::with_redis_conn(client, conn, |c| c.get(&key)).flatten();
                let Some(s) = raw else {
                    return Ok(None);
                };
                let Ok(result) = serde_json::from_str::<JobResult>(&s) else {
                    return Ok(None);
                };

                if result.client_id != client_id {
                    return Err("Unauthorized: job belongs to another client");
                }

                let is_terminal = matches!(
                    result.status,
                    JobState::Done | JobState::Failed | JobState::TimedOut
                );
                if is_terminal {
                    let _ = Self::with_redis_conn(client, conn, |c| c.del::<_, ()>(&key));
                }
                Ok(Some(result))
            }
        }
    }

    /// Purges all unpopped results belonging to `client_id` across all shards
    /// (for Redis backend, keys naturally expire via Redis TTL).
    pub fn remove_client_results(&self, client_id: &str) -> usize {
        match &self.backend {
            StoreBackend::InMemory { shards, .. } => {
                let mut removed = 0;
                for shard in shards {
                    let mut lock = shard.write().unwrap();
                    let before = lock.len();
                    lock.retain(|_, entry| entry.result.client_id != client_id);
                    removed += before - lock.len();
                }
                removed
            }
            StoreBackend::Redis { .. } => 0,
        }
    }

    /// Remove all expired entries across all shards (no-op for Redis which handles TTL natively).
    pub fn cleanup_expired(&self) -> usize {
        match &self.backend {
            StoreBackend::InMemory { shards, .. } => {
                let now = Instant::now();
                let mut total_removed = 0;
                for shard in shards {
                    let mut lock = shard.write().unwrap();
                    let initial_len = lock.len();
                    lock.retain(|_, entry| now < entry.expires_at);
                    total_removed += initial_len - lock.len();
                }
                total_removed
            }
            StoreBackend::Redis { .. } => 0,
        }
    }

    /// Current count of stored entries across all shards.
    pub fn count(&self) -> usize {
        match &self.backend {
            StoreBackend::InMemory { shards, .. } => {
                shards.iter().map(|shard| shard.read().unwrap().len()).sum()
            }
            StoreBackend::Redis { .. } => 0,
        }
    }

    /// Returns the number of items currently stored in each individual shard.
    pub fn shard_counts(&self) -> Vec<usize> {
        match &self.backend {
            StoreBackend::InMemory { shards, .. } => {
                shards.iter().map(|s| s.read().unwrap().len()).collect()
            }
            StoreBackend::Redis { .. } => Vec::new(),
        }
    }

    /// Pushes an orphaned job (submitted to a draining broker) onto the shared Redis
    /// `orphan_jobs` queue so any healthy peer broker can transparently pick it up.
    pub fn push_orphan_job(&self, job: &Job) -> bool {
        match &self.backend {
            StoreBackend::Redis { client, conn, .. } => {
                if let Ok(json) = serde_json::to_string(job) {
                    return Self::with_redis_conn(client, conn, |c| {
                        c.rpush::<_, _, ()>("orphan_jobs", &json)
                    })
                    .is_some();
                }
                false
            }
            StoreBackend::InMemory { .. } => false,
        }
    }

    /// Pops one orphaned job from the shared Redis `orphan_jobs` queue (non-blocking LPOP).
    pub fn pop_orphan_job(&self) -> Option<Job> {
        match &self.backend {
            StoreBackend::Redis { client, conn, .. } => {
                let raw: Option<String> =
                    Self::with_redis_conn(client, conn, |c| c.lpop("orphan_jobs", None)).flatten();
                raw.and_then(|s| serde_json::from_str::<Job>(&s).ok())
            }
            StoreBackend::InMemory { .. } => None,
        }
    }

    /// Spawns a background worker thread that periodically cleans up expired entries.
    pub fn start_cleanup_thread(
        self: Arc<Self>,
        interval: Duration,
        shutdown: Arc<AtomicBool>,
    ) -> thread::JoinHandle<()> {
        thread::spawn(move || {
            let slice = Duration::from_millis(50);
            while !shutdown.load(Ordering::Relaxed) {
                let mut elapsed = Duration::ZERO;
                while elapsed < interval && !shutdown.load(Ordering::Relaxed) {
                    let to_sleep = slice.min(interval.saturating_sub(elapsed));
                    thread::sleep(to_sleep);
                    elapsed += to_sleep;
                }
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }
                self.cleanup_expired();
            }
        })
    }
}
