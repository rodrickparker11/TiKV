package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ---------------------------------------------------------------------------
// Metrics — Prometheus-style counters
// ---------------------------------------------------------------------------

var (
	// Total milliseconds that ReadIndex requests were blocked (summed).
	totalReadBlockedDurationMs atomic.Int64
	// Total milliseconds that ReadIndex requests spent in the pending queue.
	totalReadQueueTimeMs atomic.Int64
	// Number of ReadIndex requests that were fail-fast rejected.
	readIndexFastRejectCount atomic.Int64
	// Number of ReadIndex requests successfully processed.
	readIndexSuccessCount atomic.Int64
	// Current snapshot application duration in milliseconds (updated on completion).
	snapshotApplyDurationMs atomic.Int64
)

// ---------------------------------------------------------------------------
// Peer state machine
// ---------------------------------------------------------------------------

// PeerState indicates whether a peer is available or applying a snapshot.
type PeerState int32

const (
	StateNormal PeerState = iota
	StateApplyingSnapshot
)

// readRequest represents a pending ReadIndex request waiting in the queue.
type readRequest struct {
	id        int
	createdAt time.Time
	result    chan error
}

// Peer models a Raft peer in the store.
type Peer struct {
	mu          sync.RWMutex
	state       PeerState
	regionID    uint64
	pendingRead chan *readRequest
	closeCh     chan struct{}
}

// NewPeer creates a new peer in StateNormal.
func NewPeer(regionID uint64) *Peer {
	return &Peer{
		regionID:    regionID,
		state:       StateNormal,
		pendingRead: make(chan *readRequest, 100),
		closeCh:     make(chan struct{}),
	}
}

// ---------------------------------------------------------------------------
// Snapshot application — fully asynchronous
// ---------------------------------------------------------------------------

// ApplySnapshot starts an asynchronous snapshot ingestion.
// It immediately transitions the peer to StateApplyingSnapshot and spawns
// a background goroutine to perform the heavy I/O. When the snapshot
// completes, the peer returns to StateNormal and any queued read requests
// are drained.
func (p *Peer) ApplySnapshot(ctx context.Context) {
	p.mu.Lock()
	if p.state == StateApplyingSnapshot {
		p.mu.Unlock()
		fmt.Println("[Peer] Snapshot already in progress, skipping.")
		return
	}
	p.state = StateApplyingSnapshot
	p.mu.Unlock()

	fmt.Println("[Peer] Transitioned to ApplyingSnapshot — reads will fail-fast.")

	go func() {
		start := time.Now()

		// Simulate heavy I/O: download SSTs, write to disk, RocksDB IngestExternalFile.
		select {
		case <-time.After(200 * time.Millisecond):
		case <-ctx.Done():
			fmt.Println("[Peer] Snapshot ingestion cancelled.")
			p.mu.Lock()
			p.state = StateNormal
			p.mu.Unlock()
			return
		}

		duration := time.Since(start)
		snapshotApplyDurationMs.Store(duration.Milliseconds())
		fmt.Printf("[Peer] Snapshot applied in %dms\n", duration.Milliseconds())

		// Transition back to normal and drain the pending-read queue.
		p.mu.Lock()
		p.state = StateNormal
		p.mu.Unlock()

		p.drainPendingReads()
	}()
}

// drainPendingReads processes all queued read requests after snapshot application.
// Requests that have waited too long (exceeded deadline) are rejected with a
// retryable error — the rest succeed.
func (p *Peer) drainPendingReads() {
	for {
		select {
		case req := <-p.pendingRead:
			queueTime := time.Since(req.createdAt)
			totalReadQueueTimeMs.Add(queueTime.Milliseconds())

			const maxQueueTime = 500 * time.Millisecond
			if queueTime > maxQueueTime {
				readIndexFastRejectCount.Add(1)
				req.result <- errors.New("EpochNotMatch: snapshot was just applied, retry")
			} else {
				readIndexSuccessCount.Add(1)
				req.result <- nil
			}
			close(req.result)
		default:
			return // queue empty
		}
	}
}

// ---------------------------------------------------------------------------
// ReadIndex — fail-fast + non-blocking queue
// ---------------------------------------------------------------------------

// ProcessReadIndex handles a ReadIndex request.
//
//   - If the peer is in StateNormal   => process inline (fast path).
//   - If the peer is in StateApplyingSnapshot => enqueue the request and
//     return RegionNotReady immediately so the caller can retry.
func (p *Peer) ProcessReadIndex(id int) error {
	start := time.Now()

	p.mu.RLock()
	currentState := p.state
	p.mu.RUnlock()

	if currentState == StateApplyingSnapshot {
		// Fail-Fast: do not block — return a retryable error immediately.
		blockedMs := time.Since(start).Milliseconds()
		totalReadBlockedDurationMs.Add(blockedMs)
		readIndexFastRejectCount.Add(1)

		// Enqueue the request so it can be processed once the snapshot finishes.
		req := &readRequest{
			id:        id,
			createdAt: time.Now(),
			result:    make(chan error, 1),
		}
		select {
		case p.pendingRead <- req:
		default:
			// Queue full — drop and let caller retry via upper-layer logic.
			return errors.New("RegionNotReady: snapshot in progress, queue full")
		}

		return errors.New("RegionNotReady: snapshot is being applied, retry later")
	}

	// Normal path: simulate ReadIndex processing (lease check, etc.).
	select {
	case <-time.After(10 * time.Millisecond):
	case <-p.closeCh:
		return errors.New("peer closed")
	}

	queueTime := time.Since(start).Milliseconds()
	totalReadQueueTimeMs.Add(queueTime)
	readIndexSuccessCount.Add(1)
	return nil
}

// Close stops background goroutines and drains remaining requests.
func (p *Peer) Close() {
	close(p.closeCh)
}

// ---------------------------------------------------------------------------
// Main simulation
// ---------------------------------------------------------------------------

func main() {
	fmt.Println("=== TiKV Snapshot Read-Block Mitigation ===")
	fmt.Println()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	peer := NewPeer(1)

	// Phase 1 — start snapshot application.
	peer.ApplySnapshot(ctx)

	// Phase 2 — fire ReadIndex requests concurrently while snapshot applies.
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			err := peer.ProcessReadIndex(id)
			if err != nil {
				fmt.Printf("[ReadIndex %d] Fail-Fast → %v\n", id, err)
			} else {
				fmt.Printf("[ReadIndex %d] OK\n", id)
			}
		}(i)
	}

	// Wait for snapshot to complete.
	time.Sleep(300 * time.Millisecond)

	// Phase 3 — ReadIndex after snapshot is fully applied.
	err := peer.ProcessReadIndex(999)
	if err != nil {
		fmt.Printf("[ReadIndex Post-Snap] Fail-Fast → %v\n", err)
	} else {
		fmt.Println("[ReadIndex Post-Snap] OK")
	}

	wg.Wait()
	peer.Close()

	fmt.Println()
	fmt.Println("=== Metrics ===")
	fmt.Printf("  Total Read Blocked Duration (ms):  %d\n", totalReadBlockedDurationMs.Load())
	fmt.Printf("  Total Read Queue Time (ms):         %d\n", totalReadQueueTimeMs.Load())
	fmt.Printf("  ReadIndex Fast-Rejects:             %d\n", readIndexFastRejectCount.Load())
	fmt.Printf("  ReadIndex Successes:                %d\n", readIndexSuccessCount.Load())
	fmt.Printf("  Snapshot Apply Duration (ms):       %d\n", snapshotApplyDurationMs.Load())
	fmt.Println("=== Simulation Complete ===")
}
