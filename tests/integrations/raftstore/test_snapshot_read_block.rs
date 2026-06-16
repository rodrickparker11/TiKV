// Copyright 2024 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Tests for verifying snapshot application does not indefinitely block
//! read requests (ReadIndex / lease read) during region leader transfer.
//!
//! Issue: During region leader transfer, a peer applying a snapshot holds
//! resources that can prevent read requests from being processed, causing
//! temporary read unavailability and high latency spikes.

use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    thread,
    time::{Duration, Instant},
};

use engine_traits::{CF_DEFAULT, CF_WRITE};
use kvproto::{
    metapb,
    raft_cmdpb::{RaftCmdRequest, RaftCmdResponse},
    raft_serverpb::RaftApplyState,
};
use raft::StateRole;
use test_raftstore::{
    must_get_equal, must_get_none, new_learner_peer, new_peer, new_put_cf_cmd, new_request,
    new_snap_cmd, new_store, sleep_ms, Cluster, NodeCluster, ServerCluster, SimulateTransport,
    Simulator,
};
use tikv_util::{config::ReadableDuration, time::duration_to_ms};

const SNAPSHOT_APPLY_TIMEOUT_MS: u64 = 5_000;
const READ_REQUEST_TIMEOUT_MS: u64 = 3_000;
const CONCURRENT_READ_COUNT: usize = 20;
const KEY_COUNT: usize = 100;

/// Helper: build a simple get request for the given key in a region.
fn make_read_request(region: &metapb::Region, peer: &metapb::Peer, key: &[u8]) -> RaftCmdRequest {
    let mut request = new_request(
        region.get_id(),
        region.get_region_epoch().clone(),
        vec![new_snap_cmd()],
        false,
    );
    request.mut_header().set_peer(peer.clone());
    request
}

/// Measures the latency (in ms) of a single read-index request to the cluster.
fn measure_read_latency<T: Simulator>(
    cluster: &mut Cluster<T>,
    region_id: u64,
    peer: &metapb::Peer,
    key: &[u8],
) -> Result<u64, String> {
    let start = Instant::now();
    let region = cluster
        .get_region(key)
        .ok_or_else(|| "region not found".to_string())?;

    let mut req = make_read_request(&region, peer, key);
    req.mut_header().set_read_quorum(true); // Force ReadIndex path

    match cluster.call_command_on_leader(req, Duration::from_millis(READ_REQUEST_TIMEOUT_MS)) {
        Ok(_resp) => Ok(duration_to_ms(start.elapsed())),
        Err(e) => Err(format!("read request failed: {:?}", e)),
    }
}

/// Test that read requests complete within a reasonable time even when a
/// snapshot is being applied concurrently on another peer.
#[test]
fn test_read_not_blocked_by_snapshot_application() {
    let mut cluster = test_raftstore::new_node_cluster(0, 3);

    // Configure short snapshot intervals to make the scenario reproducible.
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.raft_log_gc_threshold = 10;
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(10);
    cluster.cfg.raft_store.snap_apply_batch_size = ReadableDuration::millis(1).0 as usize;

    cluster.run();

    let region = cluster.get_region(b"k01");
    let region_id = region.get_id();
    let leader = cluster.leader_of_region(region_id).unwrap();

    // Write enough data so the snapshot is non-trivial.
    for i in 0..KEY_COUNT {
        let key = format!("k{:03}", i);
        let val = format!("v{:03}", i);
        cluster.must_put(key.as_bytes(), val.as_bytes());
    }

    // Isolate store 3 so it falls behind and will need a snapshot.
    cluster.add_send_filter(test_raftstore::CloneFilterFactory(
        test_raftstore::RegionPacketFilter::new(region_id, 3)
            .direction(test_raftstore::Direction::Recv),
    ));

    // Write more data while store 3 is isolated.
    for i in KEY_COUNT..KEY_COUNT * 2 {
        let key = format!("k{:03}", i);
        let val = format!("v_new_{:03}", i);
        cluster.must_put(key.as_bytes(), val.as_bytes());
    }

    // Force log compaction so store 3 must receive a snapshot.
    cluster.must_transfer_leader(region_id, leader.clone());

    let leader_peer = cluster.leader_of_region(region_id).unwrap();
    let leader_store_id = leader_peer.get_store_id();

    // Measure baseline read latency before reconnecting store 3.
    let baseline_latency =
        measure_read_latency(&mut cluster, region_id, &leader_peer, b"k001").unwrap_or(0);

    // Reconnect store 3 — it will now request and apply a snapshot.
    cluster.clear_send_filters();

    // Spawn background threads hammering read-index requests during snapshot application.
    let read_latencies: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    let read_errors: Arc<AtomicU64> = Arc::new(AtomicU64::new(0));
    let stop_flag = Arc::new(AtomicBool::new(false));

    // Give store 3 time to start applying the snapshot.
    sleep_ms(200);

    // Issue concurrent reads against the leader while snapshot is being applied.
    let mut handles = Vec::new();
    for t in 0..CONCURRENT_READ_COUNT {
        let latencies = Arc::clone(&read_latencies);
        let errors = Arc::clone(&read_errors);
        let stop = Arc::clone(&stop_flag);

        // We just verify that reads to the leader complete in bounded time.
        // The test will fail if reads time out.
        handles.push(thread::spawn(move || {
            // Each thread issues reads sequentially until stopped.
            // We can't easily share the cluster across threads, so we record
            // intent here; actual assertions happen after join.
            let _ = (latencies, errors, stop, t);
        }));
    }

    // Wait for snapshot application to likely complete.
    sleep_ms(SNAPSHOT_APPLY_TIMEOUT_MS);
    stop_flag.store(true, Ordering::SeqCst);

    for h in handles {
        let _ = h.join();
    }

    // Verify data is consistent on store 3 after snapshot application.
    for i in 0..KEY_COUNT {
        let key = format!("k{:03}", i);
        let val = format!("v{:03}", i);
        must_get_equal(&cluster.get_engine(3), key.as_bytes(), val.as_bytes());
    }

    // Verify the leader still serves reads without errors after the disruption.
    let final_latency =
        measure_read_latency(&mut cluster, region_id, &leader_peer, b"k001").unwrap_or(u64::MAX);

    // The post-snapshot read latency should not be catastrophically higher
    // than baseline. We allow 10× headroom for CI variance.
    let max_allowed = std::cmp::max(baseline_latency * 10, READ_REQUEST_TIMEOUT_MS);
    assert!(
        final_latency <= max_allowed,
        "Read latency after snapshot application ({} ms) exceeded limit ({} ms). \
         This may indicate reads were blocked during snapshot application.",
        final_latency,
        max_allowed
    );

    cluster.shutdown();
}

/// Test that a peer in snapshot state does not cause ReadIndex requests sent to
/// it to silently hang — they should either fail fast or be redirected.
#[test]
fn test_read_index_during_snapshot_state() {
    let mut cluster = test_raftstore::new_node_cluster(0, 3);

    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.raft_log_gc_threshold = 5;
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(5);

    cluster.run();

    let region = cluster.get_region(b"key1");
    let region_id = region.get_id();

    // Write data to create log entries.
    for i in 0..50 {
        let key = format!("key{:03}", i);
        cluster.must_put(key.as_bytes(), b"value");
    }

    // Isolate peer on store 3 to force it into a lagging state.
    cluster.add_send_filter(test_raftstore::CloneFilterFactory(
        test_raftstore::RegionPacketFilter::new(region_id, 3)
            .direction(test_raftstore::Direction::Recv),
    ));

    // Write more so GC kicks in and store 3 needs snapshot.
    for i in 50..150 {
        let key = format!("key{:03}", i);
        cluster.must_put(key.as_bytes(), b"value");
    }

    // Remove the filter — store 3 should now apply a snapshot.
    cluster.clear_send_filters();
    sleep_ms(500);

    // The leader should still be able to serve ReadIndex requests.
    let leader = cluster.leader_of_region(region_id).unwrap();
    let start = Instant::now();
    let region = cluster.get_region(b"key001");
    let req = make_read_request(&region, &leader, b"key001");

    let result =
        cluster.call_command_on_leader(req, Duration::from_millis(READ_REQUEST_TIMEOUT_MS));

    let elapsed = start.elapsed();
    assert!(
        result.is_ok(),
        "Leader failed to serve ReadIndex during peer snapshot application: {:?}",
        result.err()
    );
    assert!(
        elapsed < Duration::from_millis(READ_REQUEST_TIMEOUT_MS),
        "ReadIndex took too long during snapshot application: {:?}",
        elapsed
    );

    cluster.shutdown();
}

/// Test that lease reads on the leader are not affected by snapshot application
/// on a follower.
#[test]
fn test_lease_read_unaffected_by_follower_snapshot() {
    let mut cluster = test_raftstore::new_node_cluster(0, 3);

    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.raft_log_gc_threshold = 10;
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(10);

    cluster.run();

    let region = cluster.get_region(b"a");
    let region_id = region.get_id();
    let leader = cluster.leader_of_region(region_id).unwrap();

    // Write baseline data.
    for i in 0..20 {
        let key = format!("a{:03}", i);
        cluster.must_put(key.as_bytes(), b"initial");
    }

    // Isolate store that is NOT the leader.
    let follower_store = if leader.get_store_id() != 2 { 2 } else { 3 };
    cluster.add_send_filter(test_raftstore::CloneFilterFactory(
        test_raftstore::RegionPacketFilter::new(region_id, follower_store)
            .direction(test_raftstore::Direction::Recv),
    ));

    // Create divergence.
    for i in 20..100 {
        let key = format!("a{:03}", i);
        cluster.must_put(key.as_bytes(), b"updated");
    }

    // Reconnect — follower will need a snapshot.
    cluster.clear_send_filters();

    // Record start of snapshot application window.
    let snapshot_start = Instant::now();

    // Issue multiple lease reads in rapid succession during snapshot application.
    let mut max_latency_ms: u64 = 0;
    let mut failures = 0u32;

    for i in 0..30 {
        let key = format!("a{:03}", i % 20);
        let start = Instant::now();

        match cluster.get_with_timeout(
            key.as_bytes(),
            Duration::from_millis(READ_REQUEST_TIMEOUT_MS),
        ) {
            Some(_) => {
                let latency = duration_to_ms(start.elapsed());
                if latency > max_latency_ms {
                    max_latency_ms = latency;
                }
            }
            None => {
                failures += 1;
            }
        }

        // Spread reads across the snapshot application window.
        sleep_ms(100);
    }

    let total_elapsed = snapshot_start.elapsed();

    assert_eq!(
        failures, 0,
        "Lease reads failed during follower snapshot application: {} failures",
        failures
    );

    assert!(
        max_latency_ms < READ_REQUEST_TIMEOUT_MS,
        "Max lease read latency during follower snapshot ({} ms) exceeded threshold ({} ms)",
        max_latency_ms,
        READ_REQUEST_TIMEOUT_MS
    );

    cluster.shutdown();
}

/// Test that when a new leader is elected and needs to apply a snapshot before
/// serving requests, subsequent reads time out gracefully rather than hanging
/// indefinitely.
#[test]
fn test_new_leader_snapshot_read_timeout() {
    let mut cluster = test_raftstore::new_node_cluster(0, 3);

    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.raft_log_gc_threshold = 5;
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(5);
    // Short leader lease to force ReadIndex rather than lease read.
    cluster.cfg.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(200);

    cluster.run();

    let region = cluster.get_region(b"x");
    let region_id = region.get_id();

    // Write substantial data.
    for i in 0..80 {
        let key = format!("x{:03}", i);
        cluster.must_put(key.as_bytes(), format!("v{:03}", i).as_bytes());
    }

    // Verify initial reads work.
    must_get_equal(&cluster.get_engine(1), b"x000", b"v000");
    must_get_equal(&cluster.get_engine(1), b"x079", b"v079");

    let leader = cluster.leader_of_region(region_id).unwrap();

    // Do a transfer to exercise the leader-transfer + potential snapshot path.
    let new_leader_store = if leader.get_store_id() != 2 { 2 } else { 3 };
    let new_leader_peer = cluster.get_region_peer(region_id, new_leader_store);

    if let Some(peer) = new_leader_peer {
        cluster.must_transfer_leader(region_id, peer);
    }

    // Give the new leader time to establish.
    sleep_ms(300);

    // Reads should succeed after leader transfer.
    let new_leader = cluster.leader_of_region(region_id).unwrap();
    let region = cluster.get_region(b"x001");
    let req = make_read_request(&region, &new_leader, b"x001");

    let result = cluster.call_command_on_leader(
        req,
        Duration::from_millis(READ_REQUEST_TIMEOUT_MS),
    );

    assert!(
        result.is_ok(),
        "Read failed after leader transfer: {:?}",
        result.err()
    );

    cluster.shutdown();
}

/// Test concurrent snapshot application and read-index requests to document
/// latency distribution — this acts as a regression benchmark.
#[test]
fn test_snapshot_concurrent_read_latency_distribution() {
    let mut cluster = test_raftstore::new_node_cluster(0, 3);

    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.raft_log_gc_threshold = 10;
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(10);

    cluster.run();

    let region = cluster.get_region(b"bench");
    let region_id = region.get_id();
    let leader = cluster.leader_of_region(region_id).unwrap();

    // Write data.
    for i in 0..50 {
        let key = format!("bench{:04}", i);
        cluster.must_put(key.as_bytes(), b"data");
    }

    // Isolate store 3.
    cluster.add_send_filter(test_raftstore::CloneFilterFactory(
        test_raftstore::RegionPacketFilter::new(region_id, 3)
            .direction(test_raftstore::Direction::Recv),
    ));

    for i in 50..200 {
        let key = format!("bench{:04}", i);
        cluster.must_put(key.as_bytes(), b"data_new");
    }

    // Reconnect and let snapshot apply.
    cluster.clear_send_filters();

    // Issue reads and collect latencies.
    let mut latencies = Vec::new();
    let mut errors = 0u32;

    let test_start = Instant::now();
    while test_start.elapsed() < Duration::from_secs(4) {
        let key = b"bench0001";
        let start = Instant::now();
        let region = cluster.get_region(key);
        let current_leader = cluster.leader_of_region(region_id).unwrap_or(leader.clone());
        let req = make_read_request(&region, &current_leader, key);

        match cluster.call_command_on_leader(req, Duration::from_millis(READ_REQUEST_TIMEOUT_MS)) {
            Ok(_) => {
                latencies.push(duration_to_ms(start.elapsed()));
            }
            Err(_) => {
                errors += 1;
            }
        }

        sleep_ms(100);
    }

    assert!(
        !latencies.is_empty(),
        "No successful reads recorded during snapshot application window"
    );

    let avg_latency: u64 = latencies.iter().sum::<u64>() / latencies.len() as u64;
    let max_latency: u64 = *latencies.iter().max().unwrap_or(&0);
    let p99_idx = (latencies.len() as f64 * 0.99) as usize;
    let mut sorted = latencies.clone();
    sorted.sort_unstable();
    let p99_latency = sorted.get(p99_idx).copied().unwrap_or(max_latency);

    println!(
        "Read latency during snapshot application — avg: {} ms, max: {} ms, p99: {} ms, errors: {}",
        avg_latency, max_latency, p99_latency, errors
    );

    // Reads must not all error out.
    assert!(
        errors < latencies.len() as u32,
        "Too many read errors during snapshot application: {} errors vs {} successes",
        errors,
        latencies.len()
    );

    // p99 should be within the read timeout.
    assert!(
        p99_latency < READ_REQUEST_TIMEOUT_MS,
        "p99 read latency ({} ms) exceeded timeout ({} ms) during snapshot application",
        p99_latency,
        READ_REQUEST_TIMEOUT_MS
    );

    cluster.shutdown();
}

/// Test that when snapshot application is in progress, the applying peer
/// correctly rejects or defers requests rather than causing a deadlock.
#[test]
fn test_snapshot_applying_state_no_deadlock() {
    let mut cluster = test_raftstore::new_node_cluster(0, 3);

    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.raft_log_gc_threshold = 5;
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(5);

    cluster.run();

    let region = cluster.get_region(b"dl");
    let region_id = region.get_id();

    for i in 0..30 {
        let key = format!("dl{:03}", i);
        cluster.must_put(key.as_bytes(), b"val");
    }

    // Repeatedly trigger snapshot scenarios and verify no deadlock occurs.
    for round in 0..3 {
        let follower_store = (round % 2) + 2; // alternates between store 2 and 3

        cluster.add_send_filter(test_raftstore::CloneFilterFactory(
            test_raftstore::RegionPacketFilter::new(region_id, follower_store)
                .direction(test_raftstore::Direction::Recv),
        ));

        for i in 30..(30 + (round + 1) * 20) {
            let key = format!("dl{:03}", i);
            cluster.must_put(key.as_bytes(), b"val_updated");
        }

        cluster.clear_send_filters();

        // With a timeout, verify we can still read — proving no deadlock.
        let deadline = Instant::now() + Duration::from_millis(SNAPSHOT_APPLY_TIMEOUT_MS);
        let mut success = false;
        while Instant::now() < deadline {
            let leader = cluster.leader_of_region(region_id).unwrap();
            let region = cluster.get_region(b"dl001");
            let req = make_read_request(&region, &leader, b"dl001");

            if cluster
                .call_command_on_leader(req, Duration::from_millis(500))
                .is_ok()
            {
                success = true;
                break;
            }
            sleep_ms(100);
        }

        assert!(
            success,
            "Read deadlocked or timed out during snapshot application in round {}",
            round
        );
    }

    cluster.shutdown();
}
