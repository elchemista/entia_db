//! Contatori cumulativi e istogramma logaritmico a spazio costante.
use super::*;
use std::time::Duration;

#[derive(Default)]
pub struct Metrics {
    pub commits: u64,
    pub changes: u64,
    pub notifications: u64,
    pub retries: u64,
    pub persistence_us: u64,
    pub commit_us: u64,
    pub max_commit_us: u64,
    /// Tempo di pubblicazione delle revisioni (RAM, indici, notifiche).
    pub publish_us: u64,
    /// Lotti di group commit, revisioni pubblicate nei lotti e lotto più grande.
    pub batches: u64,
    pub batched: u64,
    pub max_batch: u64,
    buckets: [u64; 32],
}

impl Metrics {
    pub(super) fn record_batch(&mut self, size: usize) {
        if size == 0 {
            return;
        }
        self.batches += 1;
        self.batched += size as u64;
        self.max_batch = self.max_batch.max(size as u64);
    }

    pub(super) fn record(&mut self, elapsed: Duration, changes: usize, notifications: usize) {
        let us = elapsed.as_micros() as u64;
        self.commits += 1;
        self.changes += changes as u64;
        self.notifications += notifications as u64;
        self.commit_us += us;
        self.max_commit_us = self.max_commit_us.max(us);
        let bucket = (64 - us.saturating_sub(1).leading_zeros() as usize).min(31);
        self.buckets[bucket] += 1;
    }

    pub fn percentile(&self, p: u64) -> u64 {
        let rank = self.commits.saturating_mul(p.min(100)).div_ceil(100);
        let mut total = 0;
        for (i, count) in self.buckets.iter().enumerate() {
            total += count;
            if total >= rank {
                return if i == 31 {
                    self.max_commit_us
                } else {
                    (1u64 << i).min(self.max_commit_us)
                };
            }
        }
        self.max_commit_us
    }
}

impl Database {
    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }
    pub fn diagnostics(&self) -> [(&'static str, u64); 18] {
        let (bytes, checkpoints) = self.storage.wal_stats();
        let [objects, dependencies, candidates, rows] = self.subs.diagnostics();
        let failed = self.jobs.len() - self.ready_jobs.len();
        [
            objects,
            dependencies,
            candidates,
            rows,
            ("pending_jobs", (self.jobs.len() - failed) as u64),
            ("failed_jobs", failed as u64),
            ("buffered_objects", self.persistence.pending_count() as u64),
            ("indexes", self.views.index_count() as u64),
            ("rules", self.behavior.rules.len() as u64),
            ("schemas", self.behavior.schemas.len() as u64),
            ("leases", self.actors.leases.len() as u64),
            (
                "queued_messages",
                self.actors.queues.values().map(|q| q.len() as u64).sum(),
            ),
            ("groups", self.groups.len() as u64),
            ("physical_writes", self.persistence.writes()),
            ("storage_us", self.persistence.storage_us()),
            ("wal_bytes", bytes),
            ("wal_checkpoints", checkpoints),
            ("wal_discarded_bytes", self.wal_discarded),
        ]
    }
}
