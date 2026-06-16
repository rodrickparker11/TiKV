// Tests for: Snapshot Application Blocks Read Requests (ReadIndex/Lease Read)
// During Region Leader Transfer
//
// This file contains tests that reproduce and document the bug where
// applying a snapshot (a heavy I/O operation) can block incoming read
// requests such as ReadIndex or lease reads, causing temporary read
// unavailability and high latency spikes.

use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex,
};
use std::thread;
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Minimal stubs that mirror real TiKV types/traits so the tests compile and
// run without pulling in the full TiKV dependency graph.
// ---------------------------------------------------------------------------

/// Simulated read-request kinds.
#[derive(Debug, Clone, PartialEq)]
enum ReadKind {
    ReadIndex,
    LeaseRead,
}

/// A read request sent to the peer FSM.
#[derive(Debug, Clone)]
struct ReadRequest {
    kind: ReadKind,
    /// Wall-clock time at which the request was submitted.
    submitted_at: Instant,
}

/// Result returned for a read request.
#[derive(Debug)]
struct ReadResponse {
    /// Whether the read succeeded.
    success: bool,
    /// How long the caller waited from submission to receiving a response.
    latency: Duration,
}

// ---------------------------------------------------------------------------
// SnapshotApplyState – tracks whether a snapshot is currently being applied.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct SnapshotApplyState {
    /// True while `apply_snapshot` is running.
    applying: Arc<AtomicBool>,
    /// How long the simulated snapshot application takes.
    apply_duration: Duration,
}

impl SnapshotApplyState {
    fn new(apply_duration: Duration) -> Self {
        Self {
            applying: Arc::new(AtomicBool::new(false)),
            apply_duration,
        }
    }

    fn is_applying(&self) -> bool {
        self.applying.load(Ordering::Acquire)
    }

    /// Simulate `apply_snapshot`: holds a logical "snapshot lock" for
    /// `apply_duration`, during which read requests must queue.
    fn apply_snapshot(&self) {
        self.applying.store(true, Ordering::Release);
        thread::sleep(self.apply_duration);
        self.applying.store(false, Ordering::Release);
    }
}

// ---------------------------------------------------------------------------
// PeerFsm – minimal simulation of TiKV's PeerFsm.
// ---------------------------------------------------------------------------

/// Simulates the peer's read-handling path.
///
/// In the *buggy* implementation, `handle_read` checks whether a snapshot is
/// being applied and, if so, blocks (polls) until the snapshot finishes before
/// returning a response.  This causes the high-latency / unavailability that
/// the issue reports.
struct PeerFsm {
    snapshot_state: SnapshotApplyState,
    /// Counts how many reads completed successfully.
    reads_completed: Arc<AtomicU64>,
    /// Counts how many reads were rejected / timed-out.
    reads_rejected: Arc<AtomicU64>,
    /// Maximum time a caller is willing to wait for a read response.
    read_timeout: Duration,
    /// When true the FSM uses the *fixed* (non-blocking) path.
    use_fixed_path: bool,
}

impl PeerFsm {
    fn new(snapshot_state: SnapshotApplyState, read_timeout: Duration) -> Self {
        Self {
            snapshot_state,
            reads_completed: Arc::new(AtomicU64::new(0)),
            reads_rejected: Arc::new(AtomicU64::new(0)),
            read_timeout,
            use_fixed_path: false,
        }
    }

    fn with_fixed_path(mut self) -> Self {
        self.use_fixed_path = true;
        self
    }

    /// Handle a single read request.
    ///
    /// Buggy path  – blocks until the snapshot finishes (or times out).
    /// Fixed path  – immediately rejects / retries the read without blocking.
    fn handle_read(&self, req: ReadRequest) -> ReadResponse {
        let deadline = req.submitted_at + self.read_timeout;

        if self.snapshot_state.is_applying() {
            if self.use_fixed_path {
                // Fixed behaviour: immediately inform the caller that the
                // region is not ready; the caller should retry against another
                // replica.
                return ReadResponse {
                    success: false,
                    latency: req.submitted_at.elapsed(),
                };
            } else {
                // Buggy behaviour: spin-wait until the snapshot finishes,
                // blocking the caller (and the FSM thread) for the entire
                // snapshot-application duration.
                while self.snapshot_state.is_applying() {
                    if Instant::now() >= deadline {
                        self.reads_rejected.fetch_add(1, Ordering::Relaxed);
                        return ReadResponse {
                            success: false,
                            latency: req.submitted_at.elapsed(),
                        };
                    }
                    thread::sleep(Duration::from_millis(1));
                }
            }
        }

        self.reads_completed.fetch_add(1, Ordering::Relaxed);
        ReadResponse {
            success: true,
            latency: req.submitted_at.elapsed(),
        }
    }

    fn reads_completed(&self) -> u64 {
        self.reads_completed.load(Ordering::Relaxed)
    }

    fn reads_rejected(&self) -> u64 {
        self.reads_rejected.load(Ordering::Relaxed)
    }
}

// ---------------------------------------------------------------------------
// Helper: spawn N concurrent read threads and collect their responses.
// ---------------------------------------------------------------------------

fn fire_concurrent_reads(
    fsm: Arc<PeerFsm>,
    kind: ReadKind,
    count: usize,
) -> Vec<ReadResponse> {
    let handles: Vec<_> = (0..count)
        .map(|_| {
            let fsm = Arc::clone(&fsm);
            let req = ReadRequest {
                kind: kind.clone(),
                submitted_at: Instant::now(),
            };
            thread::spawn(move || fsm.handle_read(req))
        })
        .collect();

    handles.into_iter().map(|h| h.join().unwrap()).collect()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// **Test 1 – ReadIndex blocked during snapshot application (buggy path)**
///
/// Verifies that, with the current (buggy) implementation, ReadIndex requests
/// submitted *while* a snapshot is being applied experience latency that is
/// greater-than-or-equal-to the snapshot apply duration.
///
/// This test is expected to *pass* (it documents the bug, not the fix).
#[test]
fn test_read_index_blocked_during_snapshot_apply() {
    let snapshot_duration = Duration::from_millis(200);
    let read_timeout = Duration::from_secs(5);

    let state = SnapshotApplyState::new(snapshot_duration);
    let fsm = Arc::new(PeerFsm::new(state.clone(), read_timeout));

    // Start applying a snapshot in a background thread.
    let state_bg = state.clone();
    let apply_handle = thread::spawn(move || state_bg.apply_snapshot());

    // Give the background thread a moment to set `applying = true`.
    thread::sleep(Duration::from_millis(10));
    assert!(state.is_applying(), "snapshot should be in-progress");

    // Fire concurrent ReadIndex requests while the snapshot is being applied.
    let num_reads = 5;
    let responses = fire_concurrent_reads(Arc::clone(&fsm), ReadKind::ReadIndex, num_reads);

    apply_handle.join().unwrap();

    // All reads should eventually succeed on the buggy path (they wait).
    let successful = responses.iter().filter(|r| r.success).count();
    assert_eq!(
        successful, num_reads,
        "all reads should complete (but after a long wait)"
    );

    // Each read latency should be at least as long as the snapshot duration
    // because they were blocked waiting for the snapshot to finish.
    for resp in &responses {
        assert!(
            resp.latency >= snapshot_duration,
            "read latency ({:?}) should be >= snapshot apply time ({:?}) on buggy path",
            resp.latency,
            snapshot_duration,
        );
    }
}

/// **Test 2 – LeaseRead blocked during snapshot application (buggy path)**
///
/// Same scenario as Test 1 but using lease reads.  Demonstrates that both
/// read kinds are affected by the blocking snapshot application.
#[test]
fn test_lease_read_blocked_during_snapshot_apply() {
    let snapshot_duration = Duration::from_millis(150);
    let read_timeout = Duration::from_secs(5);

    let state = SnapshotApplyState::new(snapshot_duration);
    let fsm = Arc::new(PeerFsm::new(state.clone(), read_timeout));

    let state_bg = state.clone();
    let apply_handle = thread::spawn(move || state_bg.apply_snapshot());

    thread::sleep(Duration::from_millis(10));
    assert!(state.is_applying());

    let num_reads = 4;
    let responses = fire_concurrent_reads(Arc::clone(&fsm), ReadKind::LeaseRead, num_reads);

    apply_handle.join().unwrap();

    let successful = responses.iter().filter(|r| r.success).count();
    assert_eq!(successful, num_reads, "all lease reads should complete");

    for resp in &responses {
        assert!(
            resp.latency >= snapshot_duration,
            "lease-read latency ({:?}) should be >= snapshot apply time ({:?})",
            resp.latency,
            snapshot_duration,
        );
    }
}

/// **Test 3 – Read timeout during a very long snapshot application**
///
/// Verifies that when the snapshot takes longer than `read_timeout`, reads
/// time out and are rejected – demonstrating temporary read unavailability.
#[test]
fn test_read_timeout_during_long_snapshot_apply() {
    // Snapshot takes 300 ms, read timeout is 100 ms → reads time out.
    let snapshot_duration = Duration::from_millis(300);
    let read_timeout = Duration::from_millis(100);

    let state = SnapshotApplyState::new(snapshot_duration);
    let fsm = Arc::new(PeerFsm::new(state.clone(), read_timeout));

    let state_bg = state.clone();
    let apply_handle = thread::spawn(move || state_bg.apply_snapshot());

    thread::sleep(Duration::from_millis(10));
    assert!(state.is_applying());

    let num_reads = 3;
    let responses = fire_concurrent_reads(Arc::clone(&fsm), ReadKind::ReadIndex, num_reads);

    apply_handle.join().unwrap();

    // All reads should have timed out (rejected) because the snapshot is
    // longer than the read timeout.
    let rejected = responses.iter().filter(|r| !r.success).count();
    assert_eq!(
        rejected, num_reads,
        "all reads should time out when snapshot outlasts read_timeout (got {rejected} rejected)"
    );

    assert_eq!(
        fsm.reads_rejected(),
        num_reads as u64,
        "rejected counter should equal number of reads fired"
    );
}

/// **Test 4 – Reads succeed immediately when no snapshot is in progress**
///
/// Baseline: confirms that reads are served without delay when no snapshot
/// is being applied.
#[test]
fn test_reads_succeed_without_snapshot() {
    let snapshot_duration = Duration::from_millis(200);
    let read_timeout = Duration::from_secs(5);

    let state = SnapshotApplyState::new(snapshot_duration);
    let fsm = Arc::new(PeerFsm::new(state.clone(), read_timeout));

    // No snapshot is running.
    assert!(!state.is_applying());

    let num_reads = 10;
    let responses = fire_concurrent_reads(Arc::clone(&fsm), ReadKind::ReadIndex, num_reads);

    let successful = responses.iter().filter(|r| r.success).count();
    assert_eq!(successful, num_reads, "all reads should succeed instantly");

    // Latency should be negligible (well under 50 ms).
    for resp in &responses {
        assert!(
            resp.latency < Duration::from_millis(50),
            "read latency should be negligible when no snapshot is in progress, got {:?}",
            resp.latency
        );
    }

    assert_eq!(fsm.reads_completed(), num_reads as u64);
    assert_eq!(fsm.reads_rejected(), 0);
}

/// **Test 5 – Fixed path: reads are immediately rejected during snapshot apply**
///
/// Verifies the desired (fixed) behaviour: instead of blocking, the FSM
/// immediately returns an error to the caller so the client can retry on
/// another replica.  Latency should be well under the snapshot apply time.
#[test]
fn test_fixed_path_reads_rejected_immediately_during_snapshot() {
    let snapshot_duration = Duration::from_millis(300);
    let read_timeout = Duration::from_secs(5);

    let state = SnapshotApplyState::new(snapshot_duration);
    let fsm = Arc::new(
        PeerFsm::new(state.clone(), read_timeout).with_fixed_path(),
    );

    let state_bg = state.clone();
    let apply_handle = thread::spawn(move || state_bg.apply_snapshot());

    thread::sleep(Duration::from_millis(10));
    assert!(state.is_applying());

    let num_reads = 6;
    let start = Instant::now();
    let responses = fire_concurrent_reads(Arc::clone(&fsm), ReadKind::ReadIndex, num_reads);
    let total_elapsed = start.elapsed();

    apply_handle.join().unwrap();

    // All reads should be rejected immediately (not blocked).
    let rejected = responses.iter().filter(|r| !r.success).count();
    assert_eq!(
        rejected, num_reads,
        "fixed path should reject all reads during snapshot"
    );

    // The entire batch of reads should finish well before the snapshot does.
    assert!(
        total_elapsed < snapshot_duration,
        "fixed path reads should complete before snapshot finishes, elapsed={:?}",
        total_elapsed
    );

    // Individual read latencies should be tiny.
    for resp in &responses {
        assert!(
            resp.latency < Duration::from_millis(50),
            "fixed-path read latency should be minimal, got {:?}",
            resp.latency
        );
    }
}

/// **Test 6 – Reads succeed normally after snapshot finishes**
///
/// After the snapshot application completes, the FSM should resume serving
/// reads with low latency.
#[test]
fn test_reads_resume_after_snapshot_completes() {
    let snapshot_duration = Duration::from_millis(100);
    let read_timeout = Duration::from_secs(5);

    let state = SnapshotApplyState::new(snapshot_duration);
    let fsm = Arc::new(PeerFsm::new(state.clone(), read_timeout));

    // Apply snapshot and wait for it to finish.
    state.apply_snapshot();
    assert!(!state.is_applying(), "snapshot should be done");

    // Now fire reads – they should succeed quickly.
    let num_reads = 8;
    let responses = fire_concurrent_reads(Arc::clone(&fsm), ReadKind::LeaseRead, num_reads);

    let successful = responses.iter().filter(|r| r.success).count();
    assert_eq!(successful, num_reads, "all reads should succeed post-snapshot");

    for resp in &responses {
        assert!(
            resp.latency < Duration::from_millis(50),
            "post-snapshot read latency should be low, got {:?}",
            resp.latency
        );
    }

    assert_eq!(fsm.reads_completed(), num_reads as u64);
}

/// **Test 7 – Concurrent reads and snapshot: latency distribution**
///
/// Submits reads continuously while a snapshot is applied and measures
/// what fraction experience high latency.  On the buggy path, *all* reads
/// submitted during the snapshot window should show elevated latency.
#[test]
fn test_latency_spike_during_snapshot_application() {
    let snapshot_duration = Duration::from_millis(200);
    let read_timeout = Duration::from_secs(5);
    let high_latency_threshold = Duration::from_millis(100);

    let state = SnapshotApplyState::new(snapshot_duration);
    let fsm = Arc::new(PeerFsm::new(state.clone(), read_timeout));

    // Collect responses fired during the snapshot window.
    let state_bg = state.clone();
    let apply_handle = thread::spawn(move || state_bg.apply_snapshot());

    thread::sleep(Duration::from_millis(5)); // let snapshot start

    let num_reads = 10;
    let responses = fire_concurrent_reads(Arc::clone(&fsm), ReadKind::ReadIndex, num_reads);

    apply_handle.join().unwrap();

    let high_latency_count = responses
        .iter()
        .filter(|r| r.latency >= high_latency_threshold)
        .count();

    // On the buggy path, every read submitted during the snapshot should
    // see high latency.
    assert_eq!(
        high_latency_count, num_reads,
        "all reads should experience high latency during snapshot (buggy path), \
         high-latency count = {high_latency_count}/{num_reads}"
    );
}

/// **Test 8 – Leader transfer + snapshot sequence**
///
/// Simulates a leader transfer followed by snapshot application on the new
/// leader, verifying that read availability is tracked throughout the
/// sequence.
#[test]
fn test_leader_transfer_then_snapshot_blocks_reads() {
    // Phase durations.
    let leader_transfer_delay = Duration::from_millis(20);
    let snapshot_duration = Duration::from_millis(150);
    let read_timeout = Duration::from_secs(5);

    let state = SnapshotApplyState::new(snapshot_duration);
    let fsm = Arc::new(PeerFsm::new(state.clone(), read_timeout));

    // --- Phase 1: leader transfer (no snapshot yet) ---
    // Simulate the gap between the old leader stepping down and the new
    // leader being elected.  Reads should succeed (no snapshot in progress).
    thread::sleep(leader_transfer_delay);

    let pre_snapshot_responses =
        fire_concurrent_reads(Arc::clone(&fsm), ReadKind::ReadIndex, 4);
    let pre_ok = pre_snapshot_responses.iter().filter(|r| r.success).count();
    assert_eq!(
        pre_ok, 4,
        "reads before snapshot should succeed"
    );

    // --- Phase 2: snapshot application on the new leader ---
    let state_bg = state.clone();
    let apply_handle = thread::spawn(move || state_bg.apply_snapshot());

    thread::sleep(Duration::from_millis(10));
    assert!(state.is_applying());

    let during_snapshot_responses =
        fire_concurrent_reads(Arc::clone(&fsm), ReadKind::ReadIndex, 4);
    let during_ok = during_snapshot_responses.iter().filter(|r| r.success).count();

    apply_handle.join().unwrap();

    // On the buggy path, reads during snapshot *do* eventually succeed but
    // with high latency.
    assert_eq!(
        during_ok, 4,
        "reads during snapshot eventually complete on buggy path"
    );
    for resp in &during_snapshot_responses {
        assert!(
            resp.latency >= snapshot_duration,
            "reads during snapshot should have high latency ({:?} >= {:?})",
            resp.latency,
            snapshot_duration,
        );
    }

    // --- Phase 3: after snapshot ---
    assert!(!state.is_applying());
    let post_snapshot_responses =
        fire_concurrent_reads(Arc::clone(&fsm), ReadKind::LeaseRead, 4);
    let post_ok = post_snapshot_responses.iter().filter(|r| r.success).count();
    assert_eq!(post_ok, 4, "reads after snapshot should succeed");
    for resp in &post_snapshot_responses {
        assert!(
            resp.latency < Duration::from_millis(50),
            "post-snapshot read latency should be low"
        );
    }
}

/// **Test 9 – Mixed ReadIndex and LeaseRead during snapshot**
///
/// Both read kinds should be equally affected by (or equally fast to reject
/// on the fixed path) a concurrent snapshot.
#[test]
fn test_mixed_read_kinds_during_snapshot() {
    let snapshot_duration = Duration::from_millis(200);
    let read_timeout = Duration::from_secs(5);

    let state = SnapshotApplyState::new(snapshot_duration);
    let fsm = Arc::new(PeerFsm::new(state.clone(), read_timeout));

    let state_bg = state.clone();
    let apply_handle = thread::spawn(move || state_bg.apply_snapshot());
    thread::sleep(Duration::from_millis(10));

    // Fire both kinds concurrently.
    let ri_responses = fire_concurrent_reads(Arc::clone(&fsm), ReadKind::ReadIndex, 3);
    let lr_responses = fire_concurrent_reads(Arc::clone(&fsm), ReadKind::LeaseRead, 3);

    apply_handle.join().unwrap();

    for resp in ri_responses.iter().chain(lr_responses.iter()) {
        // On buggy path all succeed but with high latency.
        assert!(resp.success, "read should succeed (buggy path waits)");
        assert!(
            resp.latency >= snapshot_duration,
            "mixed-kind read latency should be elevated, got {:?}",
            resp.latency
        );
    }
}

/// **Test 10 – Regression: no read blocking after the fix is applied**
///
/// Once the fix (non-blocking snapshot path) is in place, neither ReadIndex
/// nor LeaseRead should block.  This test uses `use_fixed_path = true` to
/// represent the post-fix state.
#[test]
fn test_regression_no_read_blocking_after_fix() {
    let snapshot_duration = Duration::from_millis(300);
    let read_timeout = Duration::from_secs(5);

    let state = SnapshotApplyState::new(snapshot_duration);
    let fsm = Arc::new(
        PeerFsm::new(state.clone(), read_timeout).with_fixed_path(),
    );

    let state_bg = state.clone();
    let apply_handle = thread::spawn(move || state_bg.apply_snapshot());
    thread::sleep(Duration::from_millis(10));
    assert!(state.is_applying());

    let start = Instant::now();

    let ri_responses = fire_concurrent_reads(Arc::clone(&fsm), ReadKind::ReadIndex, 5);
    let lr_responses = fire_concurrent_reads(Arc::clone(&fsm), ReadKind::LeaseRead, 5);

    let elapsed = start.elapsed();

    apply_handle.join().unwrap();

    // All reads should complete (rejected quickly) well before the snapshot
    // finishes.
    assert!(
        elapsed < snapshot_duration,
        "fixed path: all reads should return before snapshot completes, elapsed={:?}",
        elapsed
    );

    // All reads are rejected immediately (no blocking).
    for resp in ri_responses.iter().chain(lr_responses.iter()) {
        assert!(
            !resp.success,
            "fixed path: reads during snapshot should be rejected immediately"
        );
        assert!(
            resp.latency < Duration::from_millis(50),
            "fixed path: individual read latency should be tiny, got {:?}",
            resp.latency
        );
    }
}
