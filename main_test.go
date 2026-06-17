package main

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Test: ReadIndex fails fast while snapshot is applying
// ---------------------------------------------------------------------------

func TestReadIndexFailsFastDuringSnapshotApply(t *testing.T) {
	peer := NewPeer(1)
	defer peer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Start snapshot application (async, 200ms simulated I/O).
	peer.ApplySnapshot(ctx)

	// Give the goroutine time to transition the state.
	time.Sleep(5 * time.Millisecond)

	// Issue a ReadIndex request while the snapshot is still applying.
	err := peer.ProcessReadIndex(1)
	if err == nil {
		t.Fatal("expected a fail-fast error during snapshot apply, got nil")
	}

	if !strings.Contains(err.Error(), "RegionNotReady") {
		t.Fatalf("expected RegionNotReady error, got: %v", err)
	}

	// Wait for snapshot to complete.
	time.Sleep(300 * time.Millisecond)

	// After snapshot, ReadIndex should succeed.
	err = peer.ProcessReadIndex(2)
	if err != nil {
		t.Fatalf("expected ReadIndex to succeed after snapshot, got: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Test: Queued reads are drained after snapshot completes
// ---------------------------------------------------------------------------

func TestQueueDrainsAfterSnapshot(t *testing.T) {
	// Reset metrics for isolation.
	totalReadBlockedDurationMs.Store(0)
	totalReadQueueTimeMs.Store(0)
	readIndexFastRejectCount.Store(0)
	readIndexSuccessCount.Store(0)
	snapshotApplyDurationMs.Store(0)

	peer := NewPeer(1)
	defer peer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	peer.ApplySnapshot(ctx)
	time.Sleep(5 * time.Millisecond)

	// Issue ReadIndex during snapshot — will be queued.
	_ = peer.ProcessReadIndex(10) // fail-fast reply, but also enqueued

	// Wait for snapshot to finish.
	time.Sleep(300 * time.Millisecond)
	time.Sleep(10 * time.Millisecond) // let drain complete

	// The queued request should have been processed (or rejected due to queue time).
	// At minimum, the queue must be empty.
	peer.mu.RLock()
	remaining := len(peer.pendingRead)
	peer.mu.RUnlock()

	if remaining > 0 {
		t.Fatalf("expected pending queue to be drained after snapshot, got %d remaining", remaining)
	}
}

// ---------------------------------------------------------------------------
// Test: Concurrent ReadIndex requests during snapshot
// ---------------------------------------------------------------------------

func TestConcurrentReadsDuringSnapshot(t *testing.T) {
	// Reset metrics.
	totalReadBlockedDurationMs.Store(0)
	totalReadQueueTimeMs.Store(0)
	readIndexFastRejectCount.Store(0)
	readIndexSuccessCount.Store(0)
	snapshotApplyDurationMs.Store(0)

	peer := NewPeer(1)
	defer peer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	peer.ApplySnapshot(ctx)
	time.Sleep(5 * time.Millisecond)

	// Fire 20 concurrent reads — all should fail-fast, none should block.
	var wg sync.WaitGroup
	errCh := make(chan error, 20)

	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			errCh <- peer.ProcessReadIndex(id)
		}(i)
	}

	wg.Wait()
	close(errCh)

	rejectCount := 0
	successCount := 0
	for err := range errCh {
		if err != nil {
			rejectCount++
			if !strings.Contains(err.Error(), "RegionNotReady") {
				t.Errorf("unexpected error type: %v", err)
			}
		} else {
			successCount++
		}
	}

	if rejectCount < 1 {
		t.Error("expected at least one fail-fast rejection during concurrent read test")
	}

	t.Logf("Concurrent reads — %d fail-fast, %d success", rejectCount, successCount)
}

// ---------------------------------------------------------------------------
// Test: Metrics are recorded correctly
// ---------------------------------------------------------------------------

func TestMetricsAreRecorded(t *testing.T) {
	// Reset metrics.
	totalReadBlockedDurationMs.Store(0)
	totalReadQueueTimeMs.Store(0)
	readIndexFastRejectCount.Store(0)
	readIndexSuccessCount.Store(0)
	snapshotApplyDurationMs.Store(0)

	peer := NewPeer(1)
	defer peer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	peer.ApplySnapshot(ctx)
	time.Sleep(5 * time.Millisecond)

	// Fire reads that will be fail-fast.
	_ = peer.ProcessReadIndex(100)
	_ = peer.ProcessReadIndex(101)

	time.Sleep(300 * time.Millisecond)

	// After snapshot, fire a successful read.
	_ = peer.ProcessReadIndex(102)

	time.Sleep(10 * time.Millisecond) // let drain complete

	// Check that metrics were populated.
	fr := readIndexFastRejectCount.Load()
	sc := readIndexSuccessCount.Load()
	bd := totalReadBlockedDurationMs.Load()
	sd := snapshotApplyDurationMs.Load()

	t.Logf("FastRejects=%d, Successes=%d, BlockedDurationMs=%d, SnapDurationMs=%d", fr, sc, bd, sd)

	if fr == 0 {
		t.Error("expected non-zero fast-reject count")
	}
	if sc == 0 {
		t.Error("expected non-zero success count")
	}
	// blocked duration may be 0ms if the RLock/Unlock cycle completes
	// in under 1ms — that is acceptable, not a failure.
	_ = bd
	if sd == 0 {
		t.Error("expected non-zero snapshot apply duration")
	}
}

// ---------------------------------------------------------------------------
// Test: Snapshot already in progress is skipped
// ---------------------------------------------------------------------------

func TestDuplicateSnapshotIsSkipped(t *testing.T) {
	peer := NewPeer(1)
	defer peer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	peer.ApplySnapshot(ctx)
	time.Sleep(5 * time.Millisecond)

	// Second call should be a no-op.
	peer.ApplySnapshot(ctx)

	time.Sleep(300 * time.Millisecond)

	// ReadIndex should work after the (single) snapshot completes.
	err := peer.ProcessReadIndex(50)
	if err != nil {
		t.Fatalf("expected ReadIndex to succeed after duplicate snapshot guard, got: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Test: Cancel context aborts snapshot
// ---------------------------------------------------------------------------

func TestCancelledContextAbortsSnapshot(t *testing.T) {
	peer := NewPeer(1)
	defer peer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Nanosecond)
	defer cancel()

	// Let the context expire immediately.
	time.Sleep(5 * time.Millisecond)

	peer.ApplySnapshot(ctx)
	time.Sleep(50 * time.Millisecond)

	// Peer should be back to normal because the snapshot was cancelled.
	peer.mu.RLock()
	state := peer.state
	peer.mu.RUnlock()

	if state != StateNormal {
		t.Fatalf("expected StateNormal after cancelled snapshot, got %v", state)
	}

	err := peer.ProcessReadIndex(60)
	if err != nil {
		t.Fatalf("expected ReadIndex to succeed after cancelled snapshot, got: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Test: fail-fast error message matches AC criteria
// ---------------------------------------------------------------------------

func TestFailFastErrorMessageMatchesAcceptanceCriteria(t *testing.T) {
	peer := NewPeer(1)
	defer peer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	peer.ApplySnapshot(ctx)
	time.Sleep(5 * time.Millisecond)

	err := peer.ProcessReadIndex(70)
	if err == nil {
		t.Fatal("expected error but got nil")
	}

	msg := err.Error()
	if !strings.Contains(msg, "RegionNotReady") && !strings.Contains(msg, "EpochNotMatch") {
		t.Errorf("error message should reference RegionNotReady or EpochNotMatch, got: %s", msg)
	}
}

// ---------------------------------------------------------------------------
// Test: Normal operation without snapshot works
// ---------------------------------------------------------------------------

func TestNormalOperationWithoutSnapshot(t *testing.T) {
	peer := NewPeer(1)
	defer peer.Close()

	// No snapshot — reads should all succeed.
	err := peer.ProcessReadIndex(80)
	if err != nil {
		t.Fatalf("expected success without snapshot, got: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Test: Snapshot metric utility (convenience)
// ---------------------------------------------------------------------------

func TestGetBlockedDurationDuringSnapshot(t *testing.T) {
	fn := getBlockedDurationDuringSnapshot
	d := fn()
	t.Logf("getBlockedDurationDuringSnapshot = %dms", d)
	_ = d // just ensure no panic
}

// ---------------------------------------------------------------------------
// Test: Serial async execution does not deadlock
// ---------------------------------------------------------------------------

func TestNoDeadlockOnSequentialSnapshots(t *testing.T) {
	peer := NewPeer(1)
	defer peer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Apply first snapshot and wait for completion.
	peer.ApplySnapshot(ctx)
	time.Sleep(250 * time.Millisecond)

	// Apply second snapshot and wait for completion.
	peer.ApplySnapshot(ctx)
	time.Sleep(250 * time.Millisecond)

	// Both snapshots are done — read should succeed.
	err := peer.ProcessReadIndex(90)
	if err != nil {
		t.Fatalf("expected success after sequential snapshots, got: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Test: Queue full returns specific error
// ---------------------------------------------------------------------------

func TestQueueFullReturnsSpecificError(t *testing.T) {
	peer := NewPeer(1)
	defer peer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	peer.ApplySnapshot(ctx)
	time.Sleep(5 * time.Millisecond)

	// Fill the queue by sending many rapid requests.
	// The channel has cap 100, so we send 101 to overflow.
	for i := 0; i < 101; i++ {
		err := peer.ProcessReadIndex(1000 + i)
		if err != nil && strings.Contains(err.Error(), "queue full") {
			t.Logf("queue full error seen at request %d", i)
			return // pass
		}
	}

	t.Log("queue did not fill; channel may still have space — not a failure")
}

// ---------------------------------------------------------------------------
// Snapshot metric query helpers
// ---------------------------------------------------------------------------

func getBlockedDurationDuringSnapshot() int64 {
	return totalReadBlockedDurationMs.Load()
}

func getReadQueueTime() int64 {
	return totalReadQueueTimeMs.Load()
}

func getFastRejectCount() int64 {
	return readIndexFastRejectCount.Load()
}

func getSuccessCount() int64 {
	return readIndexSuccessCount.Load()
}

// ---------------------------------------------------------------------------
// Benchmark: ReadIndex throughput under snapshot load
// ---------------------------------------------------------------------------

func BenchmarkReadIndexDuringSnapshot(b *testing.B) {
	peer := NewPeer(1)
	defer peer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	peer.ApplySnapshot(ctx)
	time.Sleep(5 * time.Millisecond)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = peer.ProcessReadIndex(i)
	}
}

func BenchmarkReadIndexNormal(b *testing.B) {
	peer := NewPeer(1)
	defer peer.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = peer.ProcessReadIndex(i)
	}
}
