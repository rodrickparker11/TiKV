package main

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Retryable error types for read request fail-fast
var (
	ErrRegionNotReady = errors.New("RegionNotReady: snapshot is being applied, retry on another peer")
	ErrEpochNotMatch  = errors.New("EpochNotMatch: region epoch changed during snapshot application")
)

// IsRetryableError reports whether the error signals a transient condition
// that the client should retry (possibly on a different peer).
func IsRetryableError(err error) bool {
	return errors.Is(err, ErrRegionNotReady) || errors.Is(err, ErrEpochNotMatch)
}

// --- Prometheus-style Metrics ---

// SnapshotMetrics tracks read-path behaviour during snapshot application.
type SnapshotMetrics struct {
	// ReadBlockedDurationMs tracks the cumulative milliseconds that read
	// requests were blocked (failed-fast) due to ongoing snapshot application.
	ReadBlockedDurationMs int64

	// ReadIndexQueueTimeMs tracks cumulative queue time in milliseconds for
	// ReadIndex messages observed during snapshot apply phases.
	ReadIndexQueueTimeMs int64

	// ReadBlockedCount counts how many read requests were rejected because
	// a snapshot was being applied.
	ReadBlockedCount int64

	// ReadSuccessCount counts successful ReadIndex completions.
	ReadSuccessCount int64

	// SnapshotApplyDurationMs records the duration of the last snapshot apply.
	SnapshotApplyDurationMs int64
}

// RecordBlocked atomically records a blocked read request with its observed duration.
func (m *SnapshotMetrics) RecordBlocked(durationMs int64) {
	atomic.AddInt64(&m.ReadBlockedDurationMs, durationMs)
	atomic.AddInt64(&m.ReadBlockedCount, 1)
}

// RecordQueueTime atomically records the queue time for a successful ReadIndex.
func (m *SnapshotMetrics) RecordQueueTime(queueTimeMs int64) {
	atomic.AddInt64(&m.ReadIndexQueueTimeMs, queueTimeMs)
	atomic.AddInt64(&m.ReadSuccessCount, 1)
}

// RecordSnapshotDuration atomically records the snapshot apply duration.
func (m *SnapshotMetrics) RecordSnapshotDuration(durationMs int64) {
	atomic.StoreInt64(&m.SnapshotApplyDurationMs, durationMs)
}

// Snapshot returns a point-in-time copy of all metrics (safe for concurrent read).
func (m *SnapshotMetrics) Snapshot() SnapshotMetrics {
	return SnapshotMetrics{
		ReadBlockedDurationMs:   atomic.LoadInt64(&m.ReadBlockedDurationMs),
		ReadIndexQueueTimeMs:    atomic.LoadInt64(&m.ReadIndexQueueTimeMs),
		ReadBlockedCount:        atomic.LoadInt64(&m.ReadBlockedCount),
		ReadSuccessCount:        atomic.LoadInt64(&m.ReadSuccessCount),
		SnapshotApplyDurationMs: atomic.LoadInt64(&m.SnapshotApplyDurationMs),
	}
}

// --- Peer State Machine ---

// PeerState represents the current state of a raft peer.
type PeerState int32

const (
	StateNormal           PeerState = iota
	StateApplyingSnapshot           // Snapshot ingestion is in progress
)

// Peer simulates a TiKV raftstore peer that handles snapshot application
// and ReadIndex requests concurrently.
type Peer struct {
	mu       sync.RWMutex
	state    PeerState
	regionID uint64
	epoch    uint64
	metrics  *SnapshotMetrics

	// snapshotDone is closed when the async snapshot ingestion completes.
	// Readers can select on this to detect completion without polling.
	snapshotDone chan struct{}
}

// NewPeer creates a new Peer in normal state.
func NewPeer(regionID uint64, metrics *SnapshotMetrics) *Peer {
	return &Peer{
		regionID:     regionID,
		state:        StateNormal,
		epoch:        1,
		metrics:      metrics,
		snapshotDone: make(chan struct{}),
	}
}

// State returns the current peer state (thread-safe).
func (p *Peer) State() PeerState {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.state
}

// ApplySnapshot starts asynchronous snapshot ingestion. The heavy I/O work
// runs in a background goroutine so the main ApplyFsm loop can continue
// processing high-priority tasks (like ReadIndex status checks) without
// being blocked.
func (p *Peer) ApplySnapshot() <-chan struct{} {
	p.mu.Lock()
	p.state = StateApplyingSnapshot
	p.snapshotDone = make(chan struct{})
	done := p.snapshotDone
	p.mu.Unlock()

	fmt.Printf("[Peer region=%d] Started applying snapshot asynchronously\n", p.regionID)

	// Heavy I/O runs in background — does not block the ApplyFsm thread.
	go func() {
		start := time.Now()

		// Simulate downloading SST files and RocksDB ingestion.
		// In production this would be chunked to yield back to the scheduler.
		time.Sleep(200 * time.Millisecond)

		p.mu.Lock()
		p.state = StateNormal
		p.epoch++ // Epoch bumps after snapshot application
		p.mu.Unlock()

		duration := time.Since(start).Milliseconds()
		p.metrics.RecordSnapshotDuration(duration)
		fmt.Printf("[Peer region=%d] Snapshot applied in %dms\n", p.regionID, duration)

		close(done)
	}()

	return done
}

// ProcessReadIndex handles a ReadIndex request with non-blocking fail-fast
// semantics. If the peer is currently applying a snapshot, it immediately
// returns a retryable error instead of blocking the caller.
func (p *Peer) ProcessReadIndex() error {
	start := time.Now()

	p.mu.RLock()
	currentState := p.state
	p.mu.RUnlock()

	// Fail-Fast: reject immediately with retryable error during snapshot apply
	if currentState == StateApplyingSnapshot {
		elapsed := time.Since(start).Milliseconds()
		p.metrics.RecordBlocked(elapsed)
		return ErrRegionNotReady
	}

	// Normal ReadIndex processing (simulate raft round-trip)
	time.Sleep(10 * time.Millisecond)

	queueTime := time.Since(start).Milliseconds()
	p.metrics.RecordQueueTime(queueTime)

	return nil
}

func main() {
	fmt.Println("TiKV Snapshot Read-Block Mitigation Simulation")
	fmt.Println("================================================")

	metrics := &SnapshotMetrics{}
	peer := NewPeer(1, metrics)

	// Start async snapshot application (simulates leader transfer catch-up)
	done := peer.ApplySnapshot()

	// Concurrently issue ReadIndex requests during snapshot apply
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			err := peer.ProcessReadIndex()
			if err != nil {
				if IsRetryableError(err) {
					fmt.Printf("[ReadIndex %d] Retryable failure: %v\n", id, err)
				} else {
					fmt.Printf("[ReadIndex %d] Non-retryable failure: %v\n", id, err)
				}
			} else {
				fmt.Printf("[ReadIndex %d] Succeeded\n", id)
			}
		}(i)
	}

	// Wait for snapshot to finish
	<-done

	// Post-snapshot ReadIndex should succeed
	err := peer.ProcessReadIndex()
	if err != nil {
		fmt.Printf("[ReadIndex Post-Snap] Failed: %v\n", err)
	} else {
		fmt.Println("[ReadIndex Post-Snap] Succeeded")
	}

	wg.Wait()

	// Report metrics
	snap := metrics.Snapshot()
	fmt.Println("\n--- Prometheus Metrics ---")
	fmt.Printf("tikv_snapshot_read_blocked_duration_ms_total: %d\n", snap.ReadBlockedDurationMs)
	fmt.Printf("tikv_snapshot_read_blocked_count_total: %d\n", snap.ReadBlockedCount)
	fmt.Printf("tikv_snapshot_readindex_queue_time_ms_total: %d\n", snap.ReadIndexQueueTimeMs)
	fmt.Printf("tikv_snapshot_read_success_count_total: %d\n", snap.ReadSuccessCount)
	fmt.Printf("tikv_snapshot_apply_duration_ms: %d\n", snap.SnapshotApplyDurationMs)
}
