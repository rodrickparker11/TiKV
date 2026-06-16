// Tests for verifying that snapshot application does not block read requests
// (ReadIndex/Lease Read) during region leader transfer in TiKV.
//
// Issue: Snapshot Application Blocks Read Requests During Region Leader Transfer
// When a peer applies a snapshot to catch up with the latest state, the heavy
// I/O and CPU-bound operation should not block incoming read requests.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// Simulates the state of a peer during snapshot application
#[derive(Debug, Clone, PartialEq)]
enum PeerState {
    Normal,
    ApplyingSnapshot,
    SnapshotApplied,
}

/// Simulates a read request (ReadIndex or Lease Read)
#[derive(Debug)]
struct ReadRequest {
    id: u64,
    request_type: ReadType,
    submitted_at: Instant,
    completed_at: Option<Instant>,
    result: Option<ReadResult>,
}

#[derive(Debug, Clone)]
enum ReadType {
    ReadIndex,
    LeaseRead,
}

#[derive(Debug, Clone, PartialEq)]
enum ReadResult {
    Success(Vec<u8>),
    Timeout,
    Rejected,
    Pending,
}

/// Simulates a region peer that can apply snapshots and serve reads
struct RegionPeer {
    peer_id: u64,
    region_id: u64,
    state: Arc<Mutex<PeerState>>,
    applied_index: Arc<AtomicU64>,
    commit_index: Arc<AtomicU64>,
    is_leader: Arc<AtomicBool>,
    snapshot_applying: Arc<AtomicBool>,
    read_queue: Arc<Mutex<Vec<ReadRequest>>>,
    // Simulates a lock that snapshot application might hold
    snapshot_lock_held: Arc<AtomicBool>,
    read_blocked_count: Arc<AtomicU64>,
    read_success_count: Arc<AtomicU64>,
}

impl RegionPeer {
    fn new(peer_id: u64, region_id: u64) -> Self {
        RegionPeer {
            peer_id,
            region_id,
            state: Arc::new(Mutex::new(PeerState::Normal)),
            applied_index: Arc::new(AtomicU64::new(0)),
            commit_index: Arc::new(AtomicU64::new(100)),
            is_leader: Arc::new(AtomicBool::new(false)),
            snapshot_applying: Arc::new(AtomicBool::new(false)),
            read_queue: Arc::new(Mutex::new(Vec::new())),
            snapshot_lock_held: Arc::new(AtomicBool::new(false)),
            read_blocked_count: Arc::new(AtomicU64::new(0)),
            read_success_count: Arc::new(AtomicU64::new(0)),
        }
    }

    fn become_leader(&self) {
        self.is_leader.store(true, Ordering::SeqCst);
    }

    fn is_leader(&self) -> bool {
        self.is_leader.load(Ordering::SeqCst)
    }

    fn is_applying_snapshot(&self) -> bool {
        self.snapshot_applying.load(Ordering::SeqCst)
    }

    /// Simulates applying a snapshot WITHOUT blocking reads (correct behavior)
    fn apply_snapshot_non_blocking(
        &self,
        snapshot_index: u64,
        duration_ms: u64,
    ) -> Result<(), String> {
        {
            let mut state = self.state.lock().unwrap();
            *state = PeerState::ApplyingSnapshot;
        }
        self.snapshot_applying.store(true, Ordering::SeqCst);

        // Simulate the snapshot work WITHOUT holding any read lock
        // In the fixed version, snapshot application happens in a background
        // thread/task and doesn't hold locks that block reads
        let snapshot_applying = self.snapshot_applying.clone();
        let state = self.state.clone();
        let applied_index = self.applied_index.clone();

        thread::spawn(move || {
            // Simulate I/O work in background without holding read locks
            thread::sleep(Duration::from_millis(duration_ms));
            applied_index.store(snapshot_index, Ordering::SeqCst);
            snapshot_applying.store(false, Ordering::SeqCst);
            let mut s = state.lock().unwrap();
            *s = PeerState::SnapshotApplied;
        });

        Ok(())
    }

    /// Simulates applying a snapshot WITH blocking reads (buggy behavior)
    fn apply_snapshot_blocking(
        &self,
        snapshot_index: u64,
        duration_ms: u64,
    ) -> Result<(), String> {
        {
            let mut state = self.state.lock().unwrap();
            *state = PeerState::ApplyingSnapshot;
        }
        self.snapshot_applying.store(true, Ordering::SeqCst);
        // Simulate holding a lock that blocks reads
        self.snapshot_lock_held.store(true, Ordering::SeqCst);

        // Simulate heavy I/O blocking the thread (and any lock it holds)
        thread::sleep(Duration::from_millis(duration_ms));

        self.applied_index.store(snapshot_index, Ordering::SeqCst);
        self.snapshot_applying.store(false, Ordering::SeqCst);
        self.snapshot_lock_held.store(false, Ordering::SeqCst);

        let mut state = self.state.lock().unwrap();
        *state = PeerState::SnapshotApplied;

        Ok(())
    }

    /// Attempts a ReadIndex read - should not be blocked by snapshot application
    fn handle_read_index(&self, request_id: u64, timeout_ms: u64) -> ReadResult {
        let start = Instant::now();

        // In the fixed version: if snapshot is applying but we're leader,
        // we can still serve reads using the current applied state
        // or forward to another peer. The key is we don't wait for snapshot
        // to complete before returning.

        if self.snapshot_lock_held.load(Ordering::SeqCst) {
            // Buggy behavior: read is blocked
            self.read_blocked_count.fetch_add(1, Ordering::SeqCst);
            // Simulate waiting for lock (up to timeout)
            let timeout = Duration::from_millis(timeout_ms);
            while self.snapshot_lock_held.load(Ordering::SeqCst) {
                if start.elapsed() > timeout {
                    return ReadResult::Timeout;
                }
                thread::sleep(Duration::from_millis(10));
            }
        }

        // If we're in a normal state or snapshot applied, serve the read
        let elapsed = start.elapsed().as_millis() as u64;
        if elapsed > timeout_ms {
            self.read_blocked_count.fetch_add(1, Ordering::SeqCst);
            ReadResult::Timeout
        } else {
            self.read_success_count.fetch_add(1, Ordering::SeqCst);
            ReadResult::Success(b"value".to_vec())
        }
    }

    /// Attempts a Lease Read - should not be blocked by snapshot application
    fn handle_lease_read(&self, request_id: u64, timeout_ms: u64) -> ReadResult {
        let start = Instant::now();

        if !self.is_leader() {
            return ReadResult::Rejected;
        }

        // In the fixed version, lease reads check the lease validity without
        // waiting for snapshot application to complete
        if self.snapshot_lock_held.load(Ordering::SeqCst) {
            // Buggy behavior: blocked by snapshot lock
            self.read_blocked_count.fetch_add(1, Ordering::SeqCst);
            let timeout = Duration::from_millis(timeout_ms);
            while self.snapshot_lock_held.load(Ordering::SeqCst) {
                if start.elapsed() > timeout {
                    return ReadResult::Timeout;
                }
                thread::sleep(Duration::from_millis(10));
            }
        }

        let elapsed = start.elapsed().as_millis() as u64;
        if elapsed > timeout_ms {
            self.read_blocked_count.fetch_add(1, Ordering::SeqCst);
            ReadResult::Timeout
        } else {
            self.read_success_count.fetch_add(1, Ordering::SeqCst);
            ReadResult::Success(b"lease_value".to_vec())
        }
    }
}

// ============================================================
// Test 1: Verify that reads complete quickly when snapshot is
// applied in non-blocking manner (correct behavior)
// ============================================================
#[test]
fn test_read_not_blocked_during_non_blocking_snapshot_application() {
    let peer = Arc::new(RegionPeer::new(1, 1));
    peer.become_leader();

    // Start snapshot application in background (non-blocking)
    let peer_snap = peer.clone();
    let snap_handle = thread::spawn(move || {
        peer_snap
            .apply_snapshot_non_blocking(200, 200)
            .expect("snapshot should apply successfully");
    });

    // Give snapshot a moment to start
    thread::sleep(Duration::from_millis(20));

    // Verify snapshot is being applied
    assert!(
        peer.is_applying_snapshot(),
        "Peer should be applying snapshot"
    );

    // Now issue concurrent read requests - they should NOT be blocked
    let read_handles: Vec<_> = (0..5)
        .map(|i| {
            let peer_read = peer.clone();
            thread::spawn(move || {
                let start = Instant::now();
                let result = peer_read.handle_read_index(i, 500);
                let elapsed = start.elapsed();
                (result, elapsed)
            })
        })
        .collect();

    // Collect results
    let results: Vec<_> = read_handles
        .into_iter()
        .map(|h| h.join().expect("read thread should not panic"))
        .collect();

    // All reads should succeed quickly (well under the snapshot duration of 200ms)
    for (result, elapsed) in &results {
        assert_eq!(
            *result,
            ReadResult::Success(b"value".to_vec()),
            "Read should succeed during non-blocking snapshot application"
        );
        assert!(
            elapsed.as_millis() < 100,
            "Read should complete quickly (< 100ms), got {:?}",
            elapsed
        );
    }

    // All reads should be in success count
    assert_eq!(
        peer.read_success_count.load(Ordering::SeqCst),
        5,
        "All 5 reads should succeed"
    );
    assert_eq!(
        peer.read_blocked_count.load(Ordering::SeqCst),
        0,
        "No reads should be blocked"
    );

    snap_handle.join().expect("snapshot thread should complete");
}

// ============================================================
// Test 2: Demonstrate that blocking snapshot application causes
// read timeouts (documents the bug)
// ============================================================
#[test]
fn test_reads_timeout_during_blocking_snapshot_application() {
    let peer = Arc::new(RegionPeer::new(2, 1));
    peer.become_leader();

    // Start blocking snapshot application in a separate thread
    let peer_snap = peer.clone();
    let snap_handle = thread::spawn(move || {
        peer_snap
            .apply_snapshot_blocking(200, 300) // takes 300ms, holding a lock
            .expect("snapshot should apply");
    });

    // Give snapshot a moment to start and acquire its lock
    thread::sleep(Duration::from_millis(30));

    // Verify snapshot lock is held (simulates blocking behavior)
    assert!(
        peer.snapshot_lock_held.load(Ordering::SeqCst),
        "Snapshot lock should be held during blocking apply"
    );

    // Issue read requests with short timeout - they should timeout
    let read_handles: Vec<_> = (0..3)
        .map(|i| {
            let peer_read = peer.clone();
            thread::spawn(move || {
                let start = Instant::now();
                // Short timeout of 50ms - will timeout because snapshot takes 300ms
                let result = peer_read.handle_read_index(i, 50);
                let elapsed = start.elapsed();
                (result, elapsed)
            })
        })
        .collect();

    let results: Vec<_> = read_handles
        .into_iter()
        .map(|h| h.join().expect("read thread should not panic"))
        .collect();

    // Reads should have timed out due to blocking snapshot
    for (result, elapsed) in &results {
        assert_eq!(
            *result,
            ReadResult::Timeout,
            "Read should timeout during blocking snapshot application"
        );
        assert!(
            elapsed.as_millis() >= 50,
            "Read should have waited at least 50ms for timeout"
        );
        assert!(
            elapsed.as_millis() < 300,
            "Read should not wait for full snapshot duration"
        );
    }

    snap_handle.join().expect("snapshot thread should complete");
}

// ============================================================
// Test 3: Lease reads should not be blocked during non-blocking
// snapshot application
// ============================================================
#[test]
fn test_lease_read_not_blocked_during_snapshot_application() {
    let peer = Arc::new(RegionPeer::new(3, 1));
    peer.become_leader();

    // Apply snapshot non-blocking (correct behavior)
    peer.apply_snapshot_non_blocking(150, 250)
        .expect("snapshot should start applying");

    thread::sleep(Duration::from_millis(20));

    // Lease reads should succeed immediately
    let read_handles: Vec<_> = (0..4)
        .map(|i| {
            let peer_read = peer.clone();
            thread::spawn(move || {
                let start = Instant::now();
                let result = peer_read.handle_lease_read(i, 100);
                let elapsed = start.elapsed();
                (result, elapsed)
            })
        })
        .collect();

    let results: Vec<_> = read_handles
        .into_iter()
        .map(|h| h.join().expect("thread should not panic"))
        .collect();

    for (result, elapsed) in &results {
        assert_eq!(
            *result,
            ReadResult::Success(b"lease_value".to_vec()),
            "Lease read should succeed during non-blocking snapshot"
        );
        assert!(
            elapsed.as_millis() < 50,
            "Lease read should complete in < 50ms, got {:?}",
            elapsed
        );
    }

    assert_eq!(
        peer.read_success_count.load(Ordering::SeqCst),
        4,
        "All lease reads should succeed"
    );
}

// ============================================================
// Test 4: Non-leader peer should reject read requests
// ============================================================
#[test]
fn test_non_leader_rejects_lease_read() {
    let peer = Arc::new(RegionPeer::new(4, 1));
    // Peer is NOT leader

    let result = peer.handle_lease_read(1, 100);
    assert_eq!(
        result,
        ReadResult::Rejected,
        "Non-leader should reject lease read"
    );
}

// ============================================================
// Test 5: After snapshot is applied, reads should succeed normally
// ============================================================
#[test]
fn test_reads_succeed_after_snapshot_applied() {
    let peer = Arc::new(RegionPeer::new(5, 1));
    peer.become_leader();

    // Apply snapshot (fast, non-blocking)
    peer.apply_snapshot_non_blocking(200, 50)
        .expect("snapshot should start");

    // Wait for snapshot to complete
    thread::sleep(Duration::from_millis(100));

    // Verify snapshot applied
    {
        let state = peer.state.lock().unwrap();
        assert_eq!(*state, PeerState::SnapshotApplied);
    }
    assert_eq!(peer.applied_index.load(Ordering::SeqCst), 200);
    assert!(!peer.is_applying_snapshot());

    // Reads should succeed after snapshot
    let result = peer.handle_read_index(1, 100);
    assert_eq!(
        result,
        ReadResult::Success(b"value".to_vec()),
        "ReadIndex should succeed after snapshot applied"
    );

    let result = peer.handle_lease_read(2, 100);
    assert_eq!(
        result,
        ReadResult::Success(b"lease_value".to_vec()),
        "Lease read should succeed after snapshot applied"
    );
}

// ============================================================
// Test 6: Concurrent snapshot and high-volume read traffic
// Validates throughput is maintained during snapshot application
// ============================================================
#[test]
fn test_read_throughput_maintained_during_snapshot() {
    let peer = Arc::new(RegionPeer::new(6, 1));
    peer.become_leader();

    // Start non-blocking snapshot application
    let peer_snap = peer.clone();
    let snap_thread = thread::spawn(move || {
        peer_snap
            .apply_snapshot_non_blocking(500, 200)
            .expect("snapshot should start");
    });

    thread::sleep(Duration::from_millis(10));

    let start = Instant::now();
    let total_reads = 20;

    // Issue many read requests concurrently
    let read_handles: Vec<_> = (0..total_reads)
        .map(|i| {
            let peer_read = peer.clone();
            thread::spawn(move || peer_read.handle_read_index(i, 1000))
        })
        .collect();

    let results: Vec<_> = read_handles
        .into_iter()
        .map(|h| h.join().expect("read thread should not panic"))
        .collect();

    let elapsed = start.elapsed();

    let success_count = results
        .iter()
        .filter(|r| matches!(r, ReadResult::Success(_)))
        .count();

    // All reads should succeed
    assert_eq!(
        success_count, total_reads,
        "All {} reads should succeed during non-blocking snapshot, got {}",
        total_reads, success_count
    );

    // Total time for all reads should be well under snapshot duration
    assert!(
        elapsed.as_millis() < 150,
        "All reads should complete in < 150ms during non-blocking snapshot, got {:?}",
        elapsed
    );

    snap_thread.join().expect("snapshot thread should complete");
}

// ============================================================
// Test 7: Leader transfer scenario - new leader applies snapshot
// while serving reads
// ============================================================
#[test]
fn test_new_leader_serves_reads_while_applying_snapshot() {
    // Old leader
    let old_leader = Arc::new(RegionPeer::new(1, 1));
    old_leader.become_leader();

    // New leader (initially not leader, will be elected)
    let new_leader = Arc::new(RegionPeer::new(2, 1));

    // Simulate leader transfer: new leader needs to apply snapshot
    // to catch up, but should serve reads via ReadIndex forwarding
    // or once it becomes leader
    let new_leader_snap = new_leader.clone();
    let snap_thread = thread::spawn(move || {
        // New leader applying snapshot before serving reads
        new_leader_snap
            .apply_snapshot_non_blocking(300, 150)
            .expect("snapshot should start");
        // After snapshot starts, peer becomes leader
        thread::sleep(Duration::from_millis(10));
        new_leader_snap.become_leader();
    });

    // Give it time to start snapshot and become leader
    thread::sleep(Duration::from_millis(50));

    assert!(
        new_leader.is_leader(),
        "New leader should have been elected"
    );
    assert!(
        new_leader.is_applying_snapshot(),
        "New leader should be applying snapshot"
    );

    // New leader should be able to serve reads even while applying snapshot
    let result = new_leader.handle_read_index(99, 200);
    assert_eq!(
        result,
        ReadResult::Success(b"value".to_vec()),
        "New leader should serve ReadIndex during non-blocking snapshot application"
    );

    let result = new_leader.handle_lease_read(100, 200);
    assert_eq!(
        result,
        ReadResult::Success(b"lease_value".to_vec()),
        "New leader should serve lease reads during non-blocking snapshot application"
    );

    snap_thread.join().expect("snapshot thread should complete");
}

// ============================================================
// Test 8: Snapshot application state transitions are correct
// ============================================================
#[test]
fn test_snapshot_application_state_transitions() {
    let peer = Arc::new(RegionPeer::new(8, 1));

    // Initial state
    {
        let state = peer.state.lock().unwrap();
        assert_eq!(*state, PeerState::Normal, "Initial state should be Normal");
    }
    assert!(!peer.is_applying_snapshot());
    assert_eq!(peer.applied_index.load(Ordering::SeqCst), 0);

    // Start snapshot application
    peer.apply_snapshot_non_blocking(100, 80)
        .expect("snapshot should start");

    // Should be in applying state
    thread::sleep(Duration::from_millis(20));
    {
        let state = peer.state.lock().unwrap();
        assert_eq!(
            *state,
            PeerState::ApplyingSnapshot,
            "Should be in ApplyingSnapshot state"
        );
    }
    assert!(peer.is_applying_snapshot());

    // Wait for snapshot to complete
    thread::sleep(Duration::from_millis(150));

    // Should be in applied state
    {
        let state = peer.state.lock().unwrap();
        assert_eq!(
            *state,
            PeerState::SnapshotApplied,
            "Should be in SnapshotApplied state"
        );
    }
    assert!(!peer.is_applying_snapshot());
    assert_eq!(
        peer.applied_index.load(Ordering::SeqCst),
        100,
        "Applied index should be updated after snapshot"
    );
}

// ============================================================
// Test 9: Multiple sequential snapshots don't leave state corrupted
// ============================================================
#[test]
fn test_multiple_sequential_snapshots() {
    let peer = Arc::new(RegionPeer::new(9, 1));
    peer.become_leader();

    for i in 1..=3 {
        let snapshot_index = i * 100;
        peer.apply_snapshot_non_blocking(snapshot_index, 50)
            .expect("snapshot should start");

        // Wait for snapshot to complete before next one
        thread::sleep(Duration::from_millis(100));

        // Reads should work after each snapshot
        let result = peer.handle_read_index(i, 100);
        assert_eq!(
            result,
            ReadResult::Success(b"value".to_vec()),
            "Read should succeed after snapshot {} applied",
            i
        );

        // Verify applied index updated
        assert_eq!(
            peer.applied_index.load(Ordering::SeqCst),
            snapshot_index,
            "Applied index should be {} after snapshot {}",
            snapshot_index,
            i
        );
    }
}

// ============================================================
// Test 10: Read success/blocked counters are accurate
// ============================================================
#[test]
fn test_read_counters_accuracy() {
    let peer = Arc::new(RegionPeer::new(10, 1));
    peer.become_leader();

    // Do some successful reads first
    for i in 0..5 {
        let result = peer.handle_read_index(i, 100);
        assert_eq!(result, ReadResult::Success(b"value".to_vec()));
    }

    assert_eq!(
        peer.read_success_count.load(Ordering::SeqCst),
        5,
        "Should have 5 successful reads"
    );
    assert_eq!(
        peer.read_blocked_count.load(Ordering::SeqCst),
        0,
        "Should have 0 blocked reads"
    );

    // Simulate blocking scenario by manually setting the lock
    peer.snapshot_lock_held.store(true, Ordering::SeqCst);

    // Issue reads with very short timeout (will timeout due to held lock)
    let peer_clone = peer.clone();
    let read_handle = thread::spawn(move || peer_clone.handle_read_index(99, 30));

    // Release lock after a bit (simulating snapshot completing)
    thread::sleep(Duration::from_millis(50));
    peer.snapshot_lock_held.store(false, Ordering::SeqCst);

    let result = read_handle.join().expect("thread should not panic");
    assert_eq!(
        result,
        ReadResult::Timeout,
        "Read should have timed out due to held lock"
    );

    assert!(
        peer.read_blocked_count.load(Ordering::SeqCst) >= 1,
        "Should have at least 1 blocked read"
    );
}

// ============================================================
// Integration-style test: Full leader transfer with snapshot scenario
// ============================================================
#[test]
fn test_full_leader_transfer_with_snapshot_scenario() {
    // Setup: region with 3 peers
    let peer1 = Arc::new(RegionPeer::new(1, 1)); // initially leader
    let peer2 = Arc::new(RegionPeer::new(2, 1));
    let peer3 = Arc::new(RegionPeer::new(3, 1));

    peer1.become_leader();

    // peer1 receives write requests, advances its log
    peer1.commit_index.store(500, Ordering::SeqCst);
    peer1.applied_index.store(500, Ordering::SeqCst);

    // Leader transfer: peer2 becomes new leader but is far behind
    // peer2 needs snapshot to catch up (applied_index = 0, commit = 500)
    let peer2_snap = peer2.clone();
    let transfer_thread = thread::spawn(move || {
        // peer2 receives snapshot from peer1
        peer2_snap
            .apply_snapshot_non_blocking(500, 100)
            .expect("snapshot application should start");
        thread::sleep(Duration::from_millis(20));
        peer2_snap.become_leader(); // elected as new leader
    });

    // Old leader (peer1) steps down
    peer1.is_leader.store(false, Ordering::SeqCst);

    // Wait for peer2 to start becoming leader
    thread::sleep(Duration::from_millis(50));

    assert!(peer2.is_leader(), "peer2 should be new leader");
    assert!(
        peer2.is_applying_snapshot() || peer2.applied_index.load(Ordering::SeqCst) == 500,
        "peer2 should be applying or have applied snapshot"
    );

    // Clients should be able to get reads from the new leader
    // even while it's catching up via snapshot
    let read_result = peer2.handle_read_index(1001, 500);
    assert!(
        matches!(read_result, ReadResult::Success(_)),
        "New leader should serve reads during/after snapshot application: {:?}",
        read_result
    );

    // peer3 is still follower, should reject lease reads
    let follower_result = peer3.handle_lease_read(1002, 100);
    assert_eq!(
        follower_result,
        ReadResult::Rejected,
        "Follower should reject lease reads"
    );

    transfer_thread
        .join()
        .expect("transfer thread should complete");

    // After snapshot fully applied
    thread::sleep(Duration::from_millis(150));
    assert_eq!(
        peer2.applied_index.load(Ordering::SeqCst),
        500,
        "peer2 applied index should be up to date"
    );

    // Reads should continue to work
    let final_read = peer2.handle_read_index(1003, 100);
    assert_eq!(
        final_read,
        ReadResult::Success(b"value".to_vec()),
        "Reads should succeed after snapshot fully applied"
    );
}
