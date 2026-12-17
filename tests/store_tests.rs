use std::thread;
use std::time::Duration;

use distributed_jobv2::model::{Job, JobState};
use distributed_jobv2::store::{ExecutionOutcome, ResultStore};

#[test]
fn test_result_store_lifecycle() {
    let store = ResultStore::new(Duration::from_secs(60));

    let job = Job::new(
        "job-100".into(),
        "client-1".into(),
        "python".into(),
        "print('hi')".into(),
        None,
        10,
    );

    // 1. Pending
    store.insert_pending(&job);
    let res = store.get("job-100").expect("should exist");
    assert_eq!(res.status, JobState::Pending);
    assert_eq!(res.client_id, "client-1");

    // 2. Running
    store.set_running("job-100");
    let res2 = store.get("job-100").expect("should exist");
    assert_eq!(res2.status, JobState::Running);

    // 3. Completed (Done)
    store.set_completed(
        "job-100",
        distributed_jobv2::store::ExecutionOutcome {
            status: JobState::Done,
            stdout: "hi\n".to_string(),
            stderr: "".to_string(),
            exit_code: Some(0),
            error_message: None,
            duration_ms: 42,
        },
    );
    let res3 = store
        .poll_for_client("job-100", "client-1")
        .expect("authorized")
        .expect("should exist");
    assert_eq!(res3.status, JobState::Done);
    assert_eq!(res3.stdout, "hi\n");
    assert_eq!(res3.exit_code, Some(0));
    assert_eq!(res3.execution_duration_ms, Some(42));
    assert!(res3.completed_at_ms.is_some());

    // 4. Pop-on-Poll: once a terminal job is polled by its owner, it is removed from ResultStore!
    assert!(
        store.get("job-100").is_none(),
        "Terminal job must be popped from ResultStore after owner polls it"
    );
}

#[test]
fn test_result_store_ttl_expiry() {
    // Very short TTL for test
    let store = ResultStore::new(Duration::from_millis(50));

    let job = Job::new(
        "job-exp".into(),
        "client-1".into(),
        "sh".into(),
        "echo 1".into(),
        None,
        5,
    );

    store.insert_pending(&job);
    assert!(store.get("job-exp").is_some());

    // Wait past TTL
    thread::sleep(Duration::from_millis(70));

    // Should return None because it expired
    assert!(store.get("job-exp").is_none());
}

#[test]
fn test_result_store_sharding_distribution() {
    let shard_count = 16;
    let store = ResultStore::with_shards(Duration::from_secs(60), shard_count);
    assert_eq!(store.num_shards(), shard_count);

    // Insert 128 jobs across different clients
    for i in 0..128 {
        let job = Job::new(
            format!("job-shard-{i}"),
            format!("client-{}", i % 8),
            "python".into(),
            format!("print({i})"),
            None,
            10,
        );
        store.insert_pending(&job);
    }

    assert_eq!(store.count(), 128);

    // Verify all jobs can be retrieved
    for i in 0..128 {
        let job_id = format!("job-shard-{i}");
        let res = store.get(&job_id).expect("job should exist in store");
        assert_eq!(res.status, JobState::Pending);
    }

    // Inspect individual shard distribution
    let counts = store.shard_counts();
    assert_eq!(counts.len(), shard_count);
    let total: usize = counts.iter().sum();
    assert_eq!(total, 128);

    // Verify hash distribution: entries should be spread across shards,
    // not clustered exclusively into a single bucket.
    let populated_shards = counts.iter().filter(|&&c| c > 0).count();
    assert!(
        populated_shards >= 10,
        "Expected at least 10/16 shards populated, got {populated_shards}"
    );
}

#[test]
fn test_result_store_concurrent_sharded_access() {
    let store = std::sync::Arc::new(ResultStore::with_shards(Duration::from_secs(60), 32));
    let num_threads = 8;
    let jobs_per_thread = 25;

    let mut handles = Vec::new();
    for thread_idx in 0..num_threads {
        let store_clone = std::sync::Arc::clone(&store);
        let handle = thread::spawn(move || {
            for j in 0..jobs_per_thread {
                let job_id = format!("concurrent-t{thread_idx}-j{j}");
                let job = Job::new(
                    job_id.clone(),
                    format!("client-{thread_idx}"),
                    "python".into(),
                    "x = 1".into(),
                    None,
                    10,
                );

                // Insert pending
                store_clone.insert_pending(&job);

                // Transition to running
                store_clone.set_running(&job_id);

                // Transition to completed
                store_clone.set_completed(
                    &job_id,
                    distributed_jobv2::store::ExecutionOutcome {
                        status: JobState::Done,
                        stdout: format!("result {thread_idx}-{j}"),
                        stderr: String::new(),
                        exit_code: Some(0),
                        error_message: None,
                        duration_ms: 10,
                    },
                );

                // Read back
                let res = store_clone.get(&job_id).expect("should find result");
                assert_eq!(res.status, JobState::Done);
            }
        });
        handles.push(handle);
    }

    for h in handles {
        h.join().expect("thread panicked");
    }

    assert_eq!(store.count(), num_threads * jobs_per_thread);
}

#[test]
fn test_result_store_sharded_cleanup() {
    let store = ResultStore::with_shards(Duration::from_millis(50), 8);

    for i in 0..40 {
        let job = Job::new(
            format!("purge-job-{i}"),
            "purger".into(),
            "python".into(),
            "pass".into(),
            None,
            5,
        );
        store.insert_pending(&job);
    }

    assert_eq!(store.count(), 40);

    // Wait for TTL to expire
    thread::sleep(Duration::from_millis(70));

    // Cleanup should prune all 40 expired entries across the 8 shards
    let removed = store.cleanup_expired();
    assert_eq!(removed, 40);
    assert_eq!(store.count(), 0);

    let counts = store.shard_counts();
    assert!(counts.iter().all(|&c| c == 0));
}

#[test]
fn test_metrics_http_health_and_metrics_endpoints() {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use distributed_jobv2::metrics::start_metrics_server;
    use distributed_jobv2::scheduler::TwoLevelScheduler;

    // Reserve a free ephemeral port
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);

    let scheduler = Arc::new(TwoLevelScheduler::new(2));
    let store = Arc::new(ResultStore::new(Duration::from_secs(60)));
    let draining = Arc::new(AtomicBool::new(false));
    let shutdown = Arc::new(AtomicBool::new(false));

    // Record 1 completed job to verify telemetry counters
    let job = Job::new("m-job-1".into(), "c1".into(), "python".into(), "print(1)".into(), None, 5);
    store.insert_pending(&job);
    store.set_completed(
        "m-job-1",
        ExecutionOutcome {
            status: JobState::Done,
            stdout: "1\n".into(),
            stderr: String::new(),
            exit_code: Some(0),
            error_message: None,
            duration_ms: 42,
        },
    );

    let handle = start_metrics_server(
        port,
        4,
        Arc::clone(&scheduler),
        Arc::clone(&store),
        Arc::clone(&draining),
        Arc::clone(&shutdown),
    )
    .expect("metrics server failed to start");

    let http_req = |method: &str, path: &str| -> String {
        let mut s = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
        let req = format!("{} {} HTTP/1.1\r\nHost: localhost\r\n\r\n", method, path);
        s.write_all(req.as_bytes()).unwrap();
        let mut resp = String::new();
        s.read_to_string(&mut resp).unwrap();
        resp
    };

    let health = http_req("GET", "/health");
    assert!(health.starts_with("HTTP/1.1 200 OK"), "health: {}", health);
    assert!(health.contains("\"status\":\"ok\""));
    assert!(health.contains("\"draining\":false"));

    let metrics = http_req("GET", "/metrics");
    assert!(metrics.starts_with("HTTP/1.1 200 OK"), "metrics: {}", metrics);
    assert!(metrics.contains("\"worker_count\":4"));
    assert!(metrics.contains("\"total_completed\":1"));
    assert!(metrics.contains("\"avg_exec_ms\":42.0"));
    assert!(metrics.contains("\"store_backend\":\"in_memory\""));
    assert!(metrics.contains("\"draining\":false"));

    // Toggle drain mode on and back off
    let drain_resp = http_req("POST", "/drain");
    assert!(drain_resp.starts_with("HTTP/1.1 200 OK"), "drain: {}", drain_resp);
    assert!(drain_resp.contains("\"draining\":true"));
    assert!(draining.load(Ordering::Acquire));

    let metrics_draining = http_req("GET", "/metrics");
    assert!(metrics_draining.contains("\"draining\":true"));

    let undrain_resp = http_req("POST", "/undrain");
    assert!(undrain_resp.starts_with("HTTP/1.1 200 OK"), "undrain: {}", undrain_resp);
    assert!(undrain_resp.contains("\"draining\":false"));
    assert!(!draining.load(Ordering::Acquire));

    let not_found = http_req("GET", "/does-not-exist");
    assert!(not_found.starts_with("HTTP/1.1 404 Not Found"));

    shutdown.store(true, Ordering::Relaxed);
    handle.join().unwrap();
}

#[test]
fn test_redis_result_store_cross_node_sharing() {
    // Simulates Broker Node 1 writing a job result and Broker Node 2 polling/popping it via Redis DB 2.
    let Ok(node1) = ResultStore::with_redis(Duration::from_secs(30), "redis://127.0.0.1:6379/2") else {
        return; // Skip gracefully if local Redis is not running
    };
    let node2 = ResultStore::with_redis(Duration::from_secs(30), "redis://127.0.0.1:6379/2").unwrap();
    assert!(node1.is_redis_backed());

    let job_id = format!("redis-cross-node-{}", uuid::Uuid::new_v4());
    let job = Job::new(job_id.clone(), "owner-hash".into(), "python".into(), "print(7)".into(), None, 5);

    // Node 1 inserts pending -> running -> completed
    node1.insert_pending(&job);
    node1.set_running(&job_id);
    node1.set_completed(
        &job_id,
        ExecutionOutcome {
            status: JobState::Done,
            stdout: "7\n".into(),
            stderr: String::new(),
            exit_code: Some(0),
            error_message: None,
            duration_ms: 15,
        },
    );

    // Node 2 rejects unauthorized client
    let unauth = node2.poll_for_client(&job_id, "other-client");
    assert!(unauth.is_err());

    // Node 2 pops completed job for legitimate owner
    let polled = node2.poll_for_client(&job_id, "owner-hash").unwrap().expect("expected job on node 2");
    assert_eq!(polled.status, JobState::Done);
    assert_eq!(polled.stdout, "7\n");

    // Subsequent poll on Node 1 returns None (popped from shared Redis!)
    assert!(node1.poll_for_client(&job_id, "owner-hash").unwrap().is_none());
}

#[test]
fn test_redis_orphan_job_handoff() {
    let Ok(draining_node) = ResultStore::with_redis(Duration::from_secs(30), "redis://127.0.0.1:6379/2") else {
        return; // Skip gracefully if local Redis is not running
    };
    let healthy_node = ResultStore::with_redis(Duration::from_secs(30), "redis://127.0.0.1:6379/2").unwrap();

    let job_id = format!("orphan-handoff-{}", uuid::Uuid::new_v4());
    let job = Job::new(job_id.clone(), "client-orphan".into(), "python".into(), "print(99)".into(), None, 5);

    assert!(draining_node.push_orphan_job(&job));

    // Pop until we see our job_id (in case other tests left anything)
    let mut found = None;
    for _ in 0..10 {
        if let Some(popped) = healthy_node.pop_orphan_job() {
            if popped.id == job_id {
                found = Some(popped);
                break;
            }
        } else {
            break;
        }
    }
    let adopted = found.expect("healthy node should pop orphaned job from Redis");
    assert_eq!(adopted.client_id, "client-orphan");
    assert_eq!(adopted.code, "print(99)");
}

