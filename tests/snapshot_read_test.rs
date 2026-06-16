// Tests for snapshot application blocking read requests during region leader transfer
// Covers the bug where apply_snapshot blocks ReadIndex/lease reads in ApplyFsm

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

/// Simulates the state of a peer during snapshot application
#[derive(Debug, Clone, PartialEq)]
enum PeerState {
    Normal,
    ApplyingSnapshot,
    SnapshotApplied,
}

/// Simulates a read request (ReadIndex or lease read)
#[derive(Debug, Clone)]
struct ReadRequest {
    id: u64,
    read_index: u64,
    timestamp: Instant,
}

/// Simulates a snapshot being applied
#[derive(Debug)]
struct Snapshot {
    region_id: u64,
    index: u64,
    term: u64,
    data_size_mb: u64,
}

/// Simulates metrics for read latency tracking
#[derive(Debug, Default)]
struct ReadMetrics {
    total_requests: AtomicU64,
    blocked_requests: AtomicU64,
    completed_requests: AtomicU64,
    max_latency_ms: AtomicU64,
}

impl ReadMetrics {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn record_latency(&self, latency_ms: u64) {
        self.completed_requests.fetch_add(1, Ordering::SeqCst);
        let mut current_max = self.max_latency_ms.load(Ordering::SeqCst);
        loop {
            if latency_ms <= current_max {
                break;
            }
            match self.max_latency_ms.compare_exchange(
                current_max,
                latency_ms,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(actual) => current_max = actual,
            }
        }
    }
}

/// Simulates the ApplyFsm with non-blocking snapshot support
struct ApplyFsm {
    region_id: u64,
    peer_state: Arc<Mutex<PeerState>>,
    applied_index: Arc<AtomicU64>,
    snapshot_applying: Arc<AtomicBool>,
    read_metrics: Arc<ReadMetrics>,
    /// Simulates the read-only lock used during snapshot application
    /// In the fixed version, this should NOT be held during I/O operations
    pending_reads: Arc<Mutex<Vec<ReadRequest>>>,
}

impl ApplyFsm {
    fn new(region_id: u64) -> Self {
        ApplyFsm {
            region_id,
            peer_state: Arc::new(Mutex::new(PeerState::Normal)),
            applied_index: Arc::new(AtomicU64::new(0)),
            snapshot_applying: Arc::new(AtomicBool::new(false)),
            read_metrics: ReadMetrics::new(),
            pending_reads: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Apply snapshot in a non-blocking manner (the fixed behavior).
    /// The key insight is that heavy I/O should not hold locks that block reads.
    fn apply_snapshot_non_blocking(&self, snapshot: &Snapshot, simulated_io_ms: u64) {
        // Step 1: Mark that we are applying a snapshot (fast, lock is brief)
        {
            let mut state = self.peer_state.lock().unwrap();
            *state = PeerState::ApplyingSnapshot;
        }
        self.snapshot_applying.store(true, Ordering::SeqCst);

        // Step 2: Perform heavy I/O WITHOUT holding any read-blocking locks
        // In a real fix, SST file writes and RocksDB ingestion happen here
        // without holding the apply mutex or any lock that blocks reads.
        thread::sleep(Duration::from_millis(simulated_io_ms));

        // Step 3: Update applied index atomically after I/O completes
        self.applied_index
            .store(snapshot.index, Ordering::SeqCst);

        // Step 4: Process any pending reads that were queued during snapshot
        let pending = {
            let mut reads = self.pending_reads.lock().unwrap();
            std::mem::take(&mut *reads)
        };
        for read in pending {
            self.read_metrics.record_latency(
                read.timestamp.elapsed().as_millis() as u64,
            );
            self.read_metrics.completed_requests.fetch_add(0, Ordering::SeqCst); // already counted
        }

        // Step 5: Mark snapshot as complete
        self.snapshot_applying.store(false, Ordering::SeqCst);
        {
            let mut state = self.peer_state.lock().unwrap();
            *state = PeerState::SnapshotApplied;
        }
    }

    /// Simulates the buggy blocking behavior where reads are blocked during snapshot I/O
    fn apply_snapshot_blocking(&self, snapshot: &Snapshot, simulated_io_ms: u64) {
        // BUG: This holds the state lock during the entire I/O operation,
        // which blocks any read that needs to check peer state.
        let mut state = self.peer_state.lock().unwrap();
        *state = PeerState::ApplyingSnapshot;
        self.snapshot_applying.store(true, Ordering::SeqCst);

        // Heavy I/O while holding the lock — this is the bug
        thread::sleep(Duration::from_millis(simulated_io_ms));

        self.applied_index.store(snapshot.index, Ordering::SeqCst);
        self.snapshot_applying.store(false, Ordering::SeqCst);
        *state = PeerState::SnapshotApplied;
        // Lock is released here, but reads were blocked for simulated_io_ms
    }

    /// Handle a ReadIndex request.
    /// In the non-blocking design, this should complete quickly even during snapshot application.
    fn handle_read_index(&self, request: ReadRequest) -> Result<u64, String> {
        self.read_metrics.total_requests.fetch_add(1, Ordering::SeqCst);

        // Check if snapshot is being applied — in the fixed version,
        // we can still serve reads up to our current applied index.
        if self.snapshot_applying.load(Ordering::SeqCst) {
            let applied = self.applied_index.load(Ordering::SeqCst);
            if request.read_index <= applied {
                // Can serve this read without waiting for snapshot to complete
                let latency = request.timestamp.elapsed().as_millis() as u64;
                self.read_metrics.record_latency(latency);
                return Ok(applied);
            } else {
                // Queue for after snapshot completes
                self.read_metrics.blocked_requests.fetch_add(1, Ordering::SeqCst);
                let mut pending = self.pending_reads.lock().unwrap();
                pending.push(request);
                return Err("queued_for_snapshot".to_string());
            }
        }

        let applied = self.applied_index.load(Ordering::SeqCst);
        let latency = request.timestamp.elapsed().as_millis() as u64;
        self.read_metrics.record_latency(latency);
        Ok(applied)
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper: create a snapshot with given index
    fn make_snapshot(region_id: u64, index: u64) -> Snapshot {
        Snapshot {
            region_id,
            index,
            term: 1,
            data_size_mb: 512,
        }
    }

    /// Helper: create a read request
    fn make_read_request(id: u64, read_index: u64) -> ReadRequest {
        ReadRequest {
            id,
            read_index,
            timestamp: Instant::now(),
        }
    }

    // ─── Test 1: Basic non-blocking snapshot ────────────────────────────────

    #[test]
    fn test_non_blocking_snapshot_allows_reads() {
        let fsm = Arc::new(ApplyFsm::new(1));
        let fsm_snap = Arc::clone(&fsm);

        // Set initial applied index
        fsm.applied_index.store(100, Ordering::SeqCst);

        // Start snapshot application in a separate thread (simulating async apply)
        let snap = make_snapshot(1, 200);
        let snap_thread = thread::spawn(move || {
            // Small delay so the read thread starts first
            thread::sleep(Duration::from_millis(10));
            fsm_snap.apply_snapshot_non_blocking(&snap, 100);
        });

        // While snapshot is being applied, try to serve a read for index <= applied_index
        thread::sleep(Duration::from_millis(20)); // let snapshot start
        let req = make_read_request(1, 50); // read_index 50 <= applied 100
        let result = fsm.handle_read_index(req);

        snap_thread.join().unwrap();

        assert!(
            result.is_ok(),
            "Read request should succeed during snapshot application for already-applied index"
        );
        assert_eq!(result.unwrap(), 100);
    }

    // ─── Test 2: Reads above snapshot index are queued, not dropped ─────────

    #[test]
    fn test_reads_above_snapshot_index_are_queued() {
        let fsm = Arc::new(ApplyFsm::new(2));
        fsm.applied_index.store(100, Ordering::SeqCst);

        // Manually set snapshot_applying to true
        fsm.snapshot_applying.store(true, Ordering::SeqCst);

        // Request for index > current applied → should be queued
        let req = make_read_request(1, 150);
        let result = fsm.handle_read_index(req);

        assert!(result.is_err(), "Read for future index should be queued");
        assert_eq!(result.unwrap_err(), "queued_for_snapshot");

        let pending = fsm.pending_reads.lock().unwrap();
        assert_eq!(pending.len(), 1, "One pending read should be queued");
        assert_eq!(pending[0].read_index, 150);
    }

    // ─── Test 3: Concurrent reads during snapshot don't block ───────────────

    #[test]
    fn test_concurrent_reads_not_blocked_during_snapshot() {
        let fsm = Arc::new(ApplyFsm::new(3));
        fsm.applied_index.store(100, Ordering::SeqCst);

        let fsm_clone = Arc::clone(&fsm);
        let snap = make_snapshot(3, 300);

        // Start snapshot application
        let snap_thread = thread::spawn(move || {
            thread::sleep(Duration::from_millis(5));
            fsm_clone.apply_snapshot_non_blocking(&snap, 150);
        });

        thread::sleep(Duration::from_millis(15)); // snapshot is in progress

        // Fire multiple concurrent read threads
        let mut read_threads = vec![];
        let completed = Arc::new(AtomicU64::new(0));

        for i in 0..10u64 {
            let fsm_r = Arc::clone(&fsm);
            let completed_r = Arc::clone(&completed);
            let t = thread::spawn(move || {
                // Reads for index <= 100 should all succeed immediately
                let req = make_read_request(i, 50);
                let start = Instant::now();
                let result = fsm_r.handle_read_index(req);
                let elapsed = start.elapsed();

                if result.is_ok() {
                    completed_r.fetch_add(1, Ordering::SeqCst);
                    // Non-blocking: read should complete quickly (< 50ms)
                    assert!(
                        elapsed < Duration::from_millis(50),
                        "Read completed in {:?}, expected < 50ms during snapshot",
                        elapsed
                    );
                }
            });
            read_threads.push(t);
        }

        for t in read_threads {
            t.join().unwrap();
        }
        snap_thread.join().unwrap();

        let done = completed.load(Ordering::SeqCst);
        assert_eq!(done, 10, "All 10 concurrent reads should complete without blocking");
    }

    // ─── Test 4: Blocking snapshot causes high read latency (demonstrates bug) ──

    #[test]
    fn test_blocking_snapshot_causes_high_latency() {
        let fsm = Arc::new(ApplyFsm::new(4));
        fsm.applied_index.store(100, Ordering::SeqCst);

        let fsm_snap = Arc::clone(&fsm);
        let snap = make_snapshot(4, 200);

        // Start blocking snapshot — holds the state lock during I/O
        let snap_thread = thread::spawn(move || {
            // Small delay so the read thread can try to acquire the lock
            thread::sleep(Duration::from_millis(5));
            fsm_snap.apply_snapshot_blocking(&snap, 200);
        });

        thread::sleep(Duration::from_millis(10)); // snapshot has started

        // Attempt to check peer state — this will block because snapshot holds the lock
        let start = Instant::now();
        {
            // This simulates a read path that checks peer_state
            let _state = fsm.peer_state.lock().unwrap();
        }
        let elapsed = start.elapsed();

        snap_thread.join().unwrap();

        // The read was blocked for approximately the I/O duration (~200ms)
        assert!(
            elapsed >= Duration::from_millis(150),
            "Blocking snapshot should cause read latency >= 150ms, got {:?}",
            elapsed
        );
    }

    // ─── Test 5: Non-blocking snapshot does NOT cause high read latency ──────

    #[test]
    fn test_non_blocking_snapshot_low_latency() {
        let fsm = Arc::new(ApplyFsm::new(5));
        fsm.applied_index.store(100, Ordering::SeqCst);

        let fsm_snap = Arc::clone(&fsm);
        let snap = make_snapshot(5, 200);

        let snap_thread = thread::spawn(move || {
            thread::sleep(Duration::from_millis(5));
            fsm_snap.apply_snapshot_non_blocking(&snap, 200);
        });

        thread::sleep(Duration::from_millis(10));

        // Attempt to check peer state — should NOT block since lock is not held during I/O
        let start = Instant::now();
        {
            let _state = fsm.peer_state.lock().unwrap();
        }
        let elapsed = start.elapsed();

        snap_thread.join().unwrap();

        assert!(
            elapsed < Duration::from_millis(50),
            "Non-blocking snapshot should NOT block reads, got {:?}",
            elapsed
        );
    }

    // ─── Test 6: Applied index is correctly updated after snapshot ───────────

    #[test]
    fn test_applied_index_updated_after_snapshot() {
        let fsm = ApplyFsm::new(6);
        fsm.applied_index.store(50, Ordering::SeqCst);

        let snap = make_snapshot(6, 500);
        fsm.apply_snapshot_non_blocking(&snap, 10);

        let applied = fsm.applied_index.load(Ordering::SeqCst);
        assert_eq!(applied, 500, "Applied index should be 500 after snapshot");
    }

    // ─── Test 7: Peer state transitions correctly during snapshot ────────────

    #[test]
    fn test_peer_state_transitions_during_snapshot() {
        let fsm = Arc::new(ApplyFsm::new(7));
        assert_eq!(*fsm.peer_state.lock().unwrap(), PeerState::Normal);

        let fsm_clone = Arc::clone(&fsm);
        let snap = make_snapshot(7, 100);

        let handle = thread::spawn(move || {
            fsm_clone.apply_snapshot_non_blocking(&snap, 50);
        });

        // Wait for snapshot to start
        thread::sleep(Duration::from_millis(20));
        assert_eq!(
            *fsm.peer_state.lock().unwrap(),
            PeerState::ApplyingSnapshot,
            "Peer should be in ApplyingSnapshot state during apply"
        );

        handle.join().unwrap();

        assert_eq!(
            *fsm.peer_state.lock().unwrap(),
            PeerState::SnapshotApplied,
            "Peer should be in SnapshotApplied state after apply"
        );
    }

    // ─── Test 8: Pending reads are processed after snapshot completes ────────

    #[test]
    fn test_pending_reads_processed_after_snapshot() {
        let fsm = Arc::new(ApplyFsm::new(8));
        fsm.applied_index.store(100, Ordering::SeqCst);
        fsm.snapshot_applying.store(true, Ordering::SeqCst);

        // Queue several reads for future index
        for i in 0..5u64 {
            let req = make_read_request(i, 150 + i);
            let _ = fsm.handle_read_index(req);
        }

        {
            let pending = fsm.pending_reads.lock().unwrap();
            assert_eq!(pending.len(), 5, "5 reads should be pending");
        }

        // Now apply snapshot which will process pending reads
        fsm.snapshot_applying.store(false, Ordering::SeqCst);
        let snap = make_snapshot(8, 200);
        fsm.apply_snapshot_non_blocking(&snap, 10);

        // After snapshot, pending reads should be cleared
        let pending = fsm.pending_reads.lock().unwrap();
        assert_eq!(pending.len(), 0, "All pending reads should be processed");
    }

    // ─── Test 9: Read availability percentage during snapshot application ────

    #[test]
    fn test_read_availability_during_snapshot() {
        let fsm = Arc::new(ApplyFsm::new(9));
        fsm.applied_index.store(200, Ordering::SeqCst);

        let fsm_snap = Arc::clone(&fsm);
        let snap = make_snapshot(9, 400);

        // Start snapshot with 200ms simulated I/O
        let snap_thread = thread::spawn(move || {
            thread::sleep(Duration::from_millis(5));
            fsm_snap.apply_snapshot_non_blocking(&snap, 200);
        });

        thread::sleep(Duration::from_millis(10)); // snapshot is applying

        let mut succeeded = 0u32;
        let mut total = 0u32;

        // Send 50 read requests for index <= applied_index (all should succeed)
        for i in 0..50u64 {
            let req = make_read_request(i, 100); // well below applied_index=200
            total += 1;
            if fsm.handle_read_index(req).is_ok() {
                succeeded += 1;
            }
        }

        snap_thread.join().unwrap();

        let availability = (succeeded as f64 / total as f64) * 100.0;
        assert!(
            availability >= 95.0,
            "Read availability should be >= 95% during snapshot, got {:.1}%",
            availability
        );
    }

    // ─── Test 10: Multiple sequential snapshots don't accumulate blocking ────

    #[test]
    fn test_multiple_sequential_snapshots() {
        let fsm = ApplyFsm::new(10);
        fsm.applied_index.store(0, Ordering::SeqCst);

        let indices = [100u64, 200, 300, 400, 500];
        for &idx in &indices {
            let snap = make_snapshot(10, idx);
            fsm.apply_snapshot_non_blocking(&snap, 10);
            assert_eq!(
                fsm.applied_index.load(Ordering::SeqCst),
                idx,
                "Applied index should be {} after snapshot",
                idx
            );
            assert_eq!(
                *fsm.peer_state.lock().unwrap(),
                PeerState::SnapshotApplied
            );
        }
    }

    // ─── Test 11: Lease reads not blocked during snapshot ────────────────────

    #[test]
    fn test_lease_read_not_blocked_during_snapshot() {
        // Lease reads bypass Raft consensus and directly check the local applied index.
        // They should be unaffected by snapshot I/O.
        let fsm = Arc::new(ApplyFsm::new(11));
        fsm.applied_index.store(100, Ordering::SeqCst);

        let fsm_snap = Arc::clone(&fsm);
        let snap = make_snapshot(11, 300);

        let snap_thread = thread::spawn(move || {
            thread::sleep(Duration::from_millis(5));
            fsm_snap.apply_snapshot_non_blocking(&snap, 300);
        });

        thread::sleep(Duration::from_millis(15)); // snapshot in progress

        // Simulate lease read: directly read applied index (no lock contention in fixed version)
        let start = Instant::now();
        let applied = fsm.applied_index.load(Ordering::SeqCst);
        let elapsed = start.elapsed();

        snap_thread.join().unwrap();

        assert_eq!(applied, 100, "Lease read should return current applied index");
        assert!(
            elapsed < Duration::from_millis(5),
            "Lease read should complete in < 5ms, got {:?}",
            elapsed
        );
    }

    // ─── Test 12: Read metrics collected correctly ────────────────────────────

    #[test]
    fn test_read_metrics_collected_correctly() {
        let fsm = ApplyFsm::new(12);
        fsm.applied_index.store(100, Ordering::SeqCst);

        // Submit 5 successful reads
        for i in 0..5u64 {
            let req = make_read_request(i, 50);
            let _ = fsm.handle_read_index(req);
        }

        // Submit 3 reads that will be blocked (snapshot_applying = true, read_index > applied)
        fsm.snapshot_applying.store(true, Ordering::SeqCst);
        for i in 5..8u64 {
            let req = make_read_request(i, 200); // > applied 100
            let _ = fsm.handle_read_index(req);
        }

        let total = fsm.read_metrics.total_requests.load(Ordering::SeqCst);
        let blocked = fsm.read_metrics.blocked_requests.load(Ordering::SeqCst);
        let completed = fsm.read_metrics.completed_requests.load(Ordering::SeqCst);

        assert_eq!(total, 8, "Should have 8 total read requests");
        assert_eq!(blocked, 3, "Should have 3 blocked read requests");
        assert_eq!(completed, 5, "Should have 5 completed read requests");
    }

    // ─── Test 13: snapshot_applying flag is reset on completion ──────────────

    #[test]
    fn test_snapshot_applying_flag_reset_after_completion() {
        let fsm = ApplyFsm::new(13);
        fsm.applied_index.store(0, Ordering::SeqCst);

        assert!(!fsm.snapshot_applying.load(Ordering::SeqCst));

        let snap = make_snapshot(13, 100);
        fsm.apply_snapshot_non_blocking(&snap, 20);

        assert!(
            !fsm.snapshot_applying.load(Ordering::SeqCst),
            "snapshot_applying flag should be false after completion"
        );
    }

    // ─── Test 14: ReadIndex for exact applied index succeeds ──────────────────

    #[test]
    fn test_read_index_exact_applied_succeeds_during_snapshot() {
        let fsm = ApplyFsm::new(14);
        fsm.applied_index.store(100, Ordering::SeqCst);
        fsm.snapshot_applying.store(true, Ordering::SeqCst);

        // Read for exactly the applied index should succeed
        let req = make_read_request(1, 100);
        let result = fsm.handle_read_index(req);

        assert!(
            result.is_ok(),
            "Read for exact applied index should succeed during snapshot"
        );
        assert_eq!(result.unwrap(), 100);
    }

    // ─── Test 15: Stress test — concurrent snapshot + many reads ─────────────

    #[test]
    fn test_stress_concurrent_snapshot_and_reads() {
        let fsm = Arc::new(ApplyFsm::new(15));
        fsm.applied_index.store(1000, Ordering::SeqCst);

        let success_count = Arc::new(AtomicU64::new(0));
        let mut threads = vec![];

        // 3 sequential snapshots in background
        let fsm_snap = Arc::clone(&fsm);
        let snap_thread = thread::spawn(move || {
            for i in 0..3u64 {
                let snap = make_snapshot(15, 1000 + (i + 1) * 500);
                fsm_snap.apply_snapshot_non_blocking(&snap, 30);
                thread::sleep(Duration::from_millis(5));
            }
        });

        // 20 reader threads
        for i in 0..20u64 {
            let fsm_r = Arc::clone(&fsm);
            let success_r = Arc::clone(&success_count);
            let t = thread::spawn(move || {
                thread::sleep(Duration::from_millis(i * 5)); // staggered start
                for j in 0..10u64 {
                    let req = make_read_request(i * 10 + j, 500); // well below applied
                    if fsm_r.handle_read_index(req).is_ok() {
                        success_r.fetch_add(1, Ordering::SeqCst);
                    }
                    thread::sleep(Duration::from_millis(2));
                }
            });
            threads.push(t);
        }

        for t in threads {
            t.join().unwrap();
        }
        snap_thread.join().unwrap();

        let successes = success_count.load(Ordering::SeqCst);
        // At least 90% of reads should succeed (some may be stale during transition)
        assert!(
            successes >= 180,
            "At least 180/200 reads should succeed during concurrent snapshots, got {}",
            successes
        );
    }
}
