use futures::executor::block_on;
use std::sync::Arc;
use tokio::task;

// Import necessary modules
use prometheus::{register_histogram, Histogram};

lazy_static! {
    static ref SNAPSHOT_APPLY_DURATION: Histogram = register_histogram!(
        "tikv_raftstore_snapshot_apply_duration_seconds",
        "Duration of snapshot apply in seconds",
        vec![0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]
    )
   .unwrap();

    static ref READ_INDEX_BLOCKED_DURATION: Histogram = register_histogram!(
        "tikv_raftstore_read_index_blocked_duration_seconds",
        "Duration of read index requests blocked by snapshot apply in seconds",
        vec![0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]
    )
   .unwrap();

    static ref READ_INDEX_QUEUE_TIME: Histogram = register_histogram!(
        "tikv_raftstore_read_index_queue_time_seconds",
        "Queue time of read index messages during snapshot apply in seconds",
        vec![0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]
    )
   .unwrap();
}

impl ApplyFsm {
    async fn apply_snapshot_async(&self, snapshot: Snapshot) -> Result<(), Error> {
        let start = std::time::Instant::now();
        // Simulate I/O heavy operation (replace with actual implementation)
        PeerStorage::apply_snapshot(snapshot).await?;
        let elapsed = start.elapsed();
        SNAPSHOT_APPLY_DURATION.observe(elapsed.as_secs_f64());
        Ok(())
    }

    pub fn on_apply_task(&self, task: ApplyTask) {
        match task {
            ApplyTask::Snapshot(snapshot) => {
                let self_clone = Arc::clone(self);
                let snapshot_clone = snapshot.clone();
                task::spawn(async move {
                    if let Err(e) = block_on(self_clone.apply_snapshot_async(snapshot_clone)) {
                        error!("Failed to apply snapshot: {:?}", e);
                    }
                });
            }
            _ => {
                // Handle other tasks
            }
        }
    }

    pub fn on_read_index(&self, request: ReadIndexRequest) -> Result<ReadIndexResponse, Error> {
        let start = std::time::Instant::now();
        if self.is_snapshot_applying() {
            let elapsed = start.elapsed();
            READ_INDEX_BLOCKED_DURATION.observe(elapsed.as_secs_f64());
            return Err(Error::RegionNotReady);
        }

        // Process the read index request
        // (existing code for processing read index request)

        let queue_time = start.elapsed().as_secs_f64();
        READ_INDEX_QUEUE_TIME.observe(queue_time);

        Ok(response)
    }

    fn is_snapshot_applying(&self) -> bool {
        // Check if a snapshot is currently being applied
        // (implement this based on the current state of the system)
        false
    }
}