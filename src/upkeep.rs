//! Background work on logs: retention and compaction.

use std::sync::Arc;
use std::time::Duration;

use tokio::task::spawn_blocking;
use tokio::time::sleep;
use tracing::{error, info};

use crate::catalog::Topic;
use crate::compact::Stopped;
use crate::handlers::{Broker, now_ms};
use crate::log::Partition;

impl Broker {
    /// Runs until dropped. The two jobs are independent, because compaction can
    /// take long and must not keep disks from being freed.
    pub async fn run_upkeep(self: &Arc<Self>) {
        tokio::join!(
            self.repeat(self.retention_check_interval, apply_retention),
            self.repeat(self.compaction_check_interval, compact),
        );
    }

    async fn repeat(self: &Arc<Self>, interval: Duration, job: fn(&Topic, usize, &Partition)) {
        loop {
            sleep(interval).await;
            let broker = Arc::clone(self);
            let round = spawn_blocking(move || {
                for topic in broker.catalog.all() {
                    for (i, partition) in topic.partitions.iter().enumerate() {
                        job(&topic, i, partition);
                    }
                }
            });
            if let Err(e) = round.await {
                error!("log upkeep: {e}");
            }
        }
    }
}

fn apply_retention(topic: &Topic, index: usize, partition: &Partition) {
    match partition.apply_retention(&topic.settings, now_ms()) {
        Ok(0) => {}
        Ok(count) => {
            info!(
                "{}-{index}: deleted {count} segments, now starts at {}",
                topic.name,
                partition.log().start_offset()
            );
        }
        Err(e) => error!("{}-{index}: deleting old segments: {e}", topic.name),
    }
}

fn compact(topic: &Topic, index: usize, partition: &Partition) {
    if !topic.settings.compact {
        return;
    }
    if let Err(e) = partition.compact(&topic.settings, now_ms())
        && !e.is::<Stopped>()
    {
        error!("{}-{index}: compaction failed: {e:#}", topic.name);
    }
}
