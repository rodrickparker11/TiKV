// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

//! Prometheus metrics for tracking read request behavior during snapshot application.
//!
//! These metrics help diagnose read availability issues during leader transfers
//! when a peer is applying a snapshot.

use lazy_static::lazy_static;
use prometheus::{
    exponential_buckets, register_histogram, register_histogram_vec, register_int_counter,
    register_int_counter_vec, register_int_gauge, Histogram, HistogramVec, IntCounter,
    IntCounterVec, IntGauge,
};

lazy_static! {
    /// Tracks the duration (in seconds) that read requests were blocked specifically
    /// because a snapshot was being applied on the peer.
    pub static ref SNAPSHOT_READ_BLOCK_DURATION: Histogram = register_histogram!(
        "tikv_raftstore_snapshot_read_block_duration_seconds",
        "Duration in seconds that read requests were blocked by snapshot application",
        exponential_buckets(0.0005, 2.0, 20).unwrap()
    )
    .unwrap();

    /// Tracks how long ReadIndex messages spend in the queue during snapshot apply phases.
    pub static ref READ_INDEX_QUEUE_TIME_DURING_SNAP: Histogram = register_histogram!(
        "tikv_raftstore_read_index_queue_time_during_snapshot_seconds",
        "Queue time of ReadIndex messages during snapshot apply phases",
        exponential_buckets(0.0005, 2.0, 20).unwrap()
    )
    .unwrap();

    /// Counts the total number of read requests that were rejected fast due to snapshot application.
    pub static ref SNAPSHOT_READ_REJECT_TOTAL: IntCounter = register_int_counter!(
        "tikv_raftstore_snapshot_read_reject_total",
        "Total number of read requests rejected fast due to snapshot application"
    )
    .unwrap();

    /// Counts read requests rejected by error type during snapshot application.
    pub static ref SNAPSHOT_READ_REJECT_BY_TYPE: IntCounterVec = register_int_counter_vec!(
        "tikv_raftstore_snapshot_read_reject_by_type_total",
        "Read requests rejected during snapshot application, broken down by error type",
        &["error_type"]
    )
    .unwrap();

    /// Current number of peers actively applying a snapshot.
    pub static ref SNAPSHOT_APPLYING_PEERS: IntGauge = register_int_gauge!(
        "tikv_raftstore_snapshot_applying_peers",
        "Number of peers currently applying a snapshot"
    )
    .unwrap();

    /// Histogram of ReadIndex requests processed per phase (normal vs snapshot).
    pub static ref READ_INDEX_PROCESSED_BY_PHASE: HistogramVec = register_histogram_vec!(
        "tikv_raftstore_read_index_processed_duration_seconds",
        "Duration of ReadIndex request processing by phase",
        &["phase"],
        exponential_buckets(0.0005, 2.0, 20).unwrap()
    )
    .unwrap();
}

/// Phase labels for READ_INDEX_PROCESSED_BY_PHASE metric.
pub mod phase {
    pub const NORMAL: &str = "normal";
    pub const SNAPSHOT_APPLYING: &str = "snapshot_applying";
}

/// Error type labels for SNAPSHOT_READ_REJECT_BY_TYPE metric.
pub mod error_type {
    pub const REGION_NOT_READY: &str = "region_not_ready";
    pub const EPOCH_NOT_MATCH: &str = "epoch_not_match";
    pub const NOT_LEADER: &str = "not_leader";
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_initialization() {
        // Verify all metrics can be accessed without panic
        let _ = SNAPSHOT_READ_BLOCK_DURATION.get_sample_count();
        let _ = READ_INDEX_QUEUE_TIME_DURING_SNAP.get_sample_count();
        let _ = SNAPSHOT_READ_REJECT_TOTAL.get();
        let _ = SNAPSHOT_APPLYING_PEERS.get();
    }

    #[test]
    fn test_snapshot_read_block_duration_observe() {
        let before = SNAPSHOT_READ_BLOCK_DURATION.get_sample_count();
        SNAPSHOT_READ_BLOCK_DURATION.observe(0.001);
        SNAPSHOT_READ_BLOCK_DURATION.observe(0.5);
        let after = SNAPSHOT_READ_BLOCK_DURATION.get_sample_count();
        assert_eq!(after - before, 2);
    }

    #[test]
    fn test_read_index_queue_time_observe() {
        let before = READ_INDEX_QUEUE_TIME_DURING_SNAP.get_sample_count();
        READ_INDEX_QUEUE_TIME_DURING_SNAP.observe(0.002);
        let after = READ_INDEX_QUEUE_TIME_DURING_SNAP.get_sample_count();
        assert_eq!(after - before, 1);
    }

    #[test]
    fn test_reject_counter_increment() {
        let before = SNAPSHOT_READ_REJECT_TOTAL.get();
        SNAPSHOT_READ_REJECT_TOTAL.inc();
        SNAPSHOT_READ_REJECT_TOTAL.inc_by(5);
        let after = SNAPSHOT_READ_REJECT_TOTAL.get();
        assert_eq!(after - before, 6);
    }

    #[test]
    fn test_reject_by_type_counter() {
        let before_rn = SNAPSHOT_READ_REJECT_BY_TYPE
            .with_label_values(&[error_type::REGION_NOT_READY])
            .get();
        SNAPSHOT_READ_REJECT_BY_TYPE
            .with_label_values(&[error_type::REGION_NOT_READY])
            .inc();
        let after_rn = SNAPSHOT_READ_REJECT_BY_TYPE
            .with_label_values(&[error_type::REGION_NOT_READY])
            .get();
        assert_eq!(after_rn - before_rn, 1);

        let before_en = SNAPSHOT_READ_REJECT_BY_TYPE
            .with_label_values(&[error_type::EPOCH_NOT_MATCH])
            .get();
        SNAPSHOT_READ_REJECT_BY_TYPE
            .with_label_values(&[error_type::EPOCH_NOT_MATCH])
            .inc();
        let after_en = SNAPSHOT_READ_REJECT_BY_TYPE
            .with_label_values(&[error_type::EPOCH_NOT_MATCH])
            .get();
        assert_eq!(after_en - before_en, 1);
    }

    #[test]
    fn test_snapshot_applying_peers_gauge() {
        let initial = SNAPSHOT_APPLYING_PEERS.get();
        SNAPSHOT_APPLYING_PEERS.inc();
        assert_eq!(SNAPSHOT_APPLYING_PEERS.get(), initial + 1);
        SNAPSHOT_APPLYING_PEERS.dec();
        assert_eq!(SNAPSHOT_APPLYING_PEERS.get(), initial);
    }

    #[test]
    fn test_read_index_processed_by_phase() {
        let before_normal = READ_INDEX_PROCESSED_BY_PHASE
            .with_label_values(&[phase::NORMAL])
            .get_sample_count();
        READ_INDEX_PROCESSED_BY_PHASE
            .with_label_values(&[phase::NORMAL])
            .observe(0.001);
        let after_normal = READ_INDEX_PROCESSED_BY_PHASE
            .with_label_values(&[phase::NORMAL])
            .get_sample_count();
        assert_eq!(after_normal - before_normal, 1);

        let before_snap = READ_INDEX_PROCESSED_BY_PHASE
            .with_label_values(&[phase::SNAPSHOT_APPLYING])
            .get_sample_count();
        READ_INDEX_PROCESSED_BY_PHASE
            .with_label_values(&[phase::SNAPSHOT_APPLYING])
            .observe(0.005);
        let after_snap = READ_INDEX_PROCESSED_BY_PHASE
            .with_label_values(&[phase::SNAPSHOT_APPLYING])
            .get_sample_count();
        assert_eq!(after_snap - before_snap, 1);
    }
}
