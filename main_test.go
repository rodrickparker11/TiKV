package main

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestReadIndexFailsFastDuringSnapshot verifies that ReadIndex requests
// return immediately with a retryable error when a snapshot is being applied,
// instead of blocking until the snapshot completes.
func TestReadIndexFailsFastDuringSnapshot(t *testing.T) {
	metrics := &SnapshotMetrics{}
	peer := NewPeer(1, metrics)

	done := peer.ApplySnapshot()

	// Issue ReadIndex while snapshot is still in progress
	start := time.Now()
	err := peer.ProcessReadIndex()
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected error during snapshot application, got nil")
	}
	if !IsRetryableError(err) {
		t.Errorf("expected retryable error, got: %v", err)
	}
	// Fail-fast must be near-instant (well under the 200ms snapshot duration)
	if elapsed > 50*time.Millisecond {
		t.Errorf("ReadIndex blocked for %v, expected <50ms (fail-fast)", elapsed)
	}

	<-done
}

// TestReadIndexSucceedsAfterSnapshot verifies that ReadIndex requests
// succeed normally once the snapshot application completes.
func TestReadIndexSucceedsAfterSnapshot(t *testing.T) {
	metrics := &SnapshotMetrics{}
	peer := NewPeer(1, metrics)

	done := peer.ApplySnapshot()
	<-done

	if state := peer.State(); state != StateNormal {
		t.Fatalf("expected StateNormal after snapshot, got %v", state)
	}

	if err := peer.ProcessReadIndex(); err != nil {
		t.Errorf("expected ReadIndex to succeed post-snapshot, got: %v", err)
	}
}

// TestSnapshotApplyIsAsynchronous verifies that ApplySnapshot returns
// immediately without blocking the caller, allowing the ApplyFsm thread
// to continue processing other work.
func TestSnapshotApplyIsAsynchronous(t *testing.T) {
	metrics := &SnapshotMetrics{}
	peer := NewPeer(1, metrics)

	start := time.Now()
	done := peer.ApplySnapshot()
	returnElapsed := time.Since(start)

	// ApplySnapshot must return quickly (the heavy work runs in a goroutine)
	if returnElapsed > 10*time.Millisecond {
		t.Errorf("ApplySnapshot blocked for %v, expected near-instant return", returnElapsed)
	}

	// State should reflect that snapshot is applying
	if state := peer.State(); state != StateApplyingSnapshot {
		t.Errorf("expected StateApplyingSnapshot, got %v", state)
	}

	<-done

	if state := peer.State(); state != StateNormal {
		t.Errorf("expected StateNormal after completion, got %v", state)
	}
}

// TestConcurrentReadIndexDuringSnapshot verifies that many concurrent
// ReadIndex requests during a snapshot apply do not block each other
// or the snapshot completion.
func TestConcurrentReadIndexDuringSnapshot(t *testing.T) {
	metrics := &SnapshotMetrics{}
	peer := NewPeer(1, metrics)

	done := peer.ApplySnapshot()

	const n = 50
	var wg sync.WaitGroup
	var failedCount int64

	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := peer.ProcessReadIndex(); err != nil && IsRetryableError(err) {
				atomic.AddInt64(&failedCount, 1)
			}
		}()
	}
	wg.Wait()
	totalElapsed := time.Since(start)

	// All n concurrent requests must complete well before the 200ms snapshot
	if totalElapsed > 100*time.Millisecond {
		t.Errorf("concurrent ReadIndex took %v, expected fail-fast <100ms", totalElapsed)
	}

	if failedCount != n {
		t.Errorf("expected all %d requests to fail-fast, got %d failures", n, failedCount)
	}

	<-done
}

// TestMetricsRecorded verifies that Prometheus-style metrics are correctly
// updated for blocked reads, queue time, and snapshot duration.
func TestMetricsRecorded(t *testing.T) {
	metrics := &SnapshotMetrics{}
	peer := NewPeer(1, metrics)

	done := peer.ApplySnapshot()

	// Block one read
	if err := peer.ProcessReadIndex(); err == nil {
		t.Fatal("expected blocked error during snapshot")
	}
	<-done

	// Successful read post-snapshot
	if err := peer.ProcessReadIndex(); err != nil {
		t.Fatalf("expected success post-snapshot, got: %v", err)
	}

	snap := metrics.Snapshot()
	if snap.ReadBlockedCount != 1 {
		t.Errorf("expected ReadBlockedCount=1, got %d", snap.ReadBlockedCount)
	}
	if snap.ReadSuccessCount != 1 {
		t.Errorf("expected ReadSuccessCount=1, got %d", snap.ReadSuccessCount)
	}
	if snap.SnapshotApplyDurationMs <= 0 {
		t.Errorf("expected SnapshotApplyDurationMs>0, got %d", snap.SnapshotApplyDurationMs)
	}
}

// TestRetryableErrorClassification verifies the IsRetryableError helper
// correctly classifies known retryable errors.
func TestRetryableErrorClassification(t *testing.T) {
	if !IsRetryableError(ErrRegionNotReady) {
		t.Error("ErrRegionNotReady should be retryable")
	}
	if !IsRetryableError(ErrEpochNotMatch) {
		t.Error("ErrEpochNotMatch should be retryable")
	}
	if IsRetryableError(nil) {
		t.Error("nil should not be retryable")
	}
}
