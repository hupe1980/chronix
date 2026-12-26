//! Compaction picker — decides which segments to merge.
//!
//! Every merge stays inside one `(shard, measurement)` group and takes the
//! group's **newest** segments: a run that starts at the newest one and grows
//! while the next older segment is no larger than the run so far. A run of
//! [`trigger_threshold`](CompactionPicker::trigger_threshold) segments is
//! merged.
//!
//! The size rule is what bounds write amplification. A segment is rewritten
//! only together with at least its own size of newer data, so its bytes at
//! least double each time and a row is rewritten `O(log n)` times over `n`
//! flushes. Merging the whole group whenever it holds four segments, by
//! contrast, rewrites the entire open shard every third flush.
//!
//! Taking a run from the new end, never from the middle, is what keeps
//! last-write-wins: the output replaces its inputs' place in age order.

use std::collections::BTreeMap;
use std::path::PathBuf;

use crate::index::SegmentCatalogEntry;
use chronix_core::{SegmentFile, SegmentId, ShardId};

/// Segments a run needs before it is merged.
const TRIGGER_THRESHOLD: usize = 4;

/// A compaction task describing which segments to merge.
#[derive(Debug, Clone)]
pub struct CompactionTask {
    /// The shard being compacted.
    pub shard_id: ShardId,
    /// Input segments to merge, oldest first.
    pub input_segments: Vec<SegmentCatalogEntry>,
    /// The id the output is published under.
    ///
    /// Reserved when the inputs are chosen, so the output sorts after them
    /// and before every segment flushed while the merge runs.
    pub output_id: SegmentId,
    /// The `segments/` directory the inputs and the output live under.
    ///
    /// Carried on the task because every path in `input_segments` is
    /// relative to it — see [`SegmentFile`].
    pub segments_dir: PathBuf,
    /// Where the compacted segment goes, relative to `segments_dir`.
    pub output: SegmentFile,
}

impl CompactionTask {
    /// The output's absolute path.
    #[must_use]
    pub fn output_path(&self) -> PathBuf {
        self.output.resolve(&self.segments_dir)
    }
}

/// Picks merges by age and relative size; see the module documentation.
#[derive(Debug, Clone)]
pub struct CompactionPicker {
    trigger_threshold: usize,
}

impl Default for CompactionPicker {
    fn default() -> Self {
        Self::new(TRIGGER_THRESHOLD)
    }
}

impl CompactionPicker {
    /// A picker that merges runs of at least `trigger_threshold` segments
    /// (at least two).
    #[must_use]
    pub fn new(trigger_threshold: usize) -> Self {
        Self {
            trigger_threshold: trigger_threshold.max(2),
        }
    }

    /// Segments a run needs before it is merged.
    #[must_use]
    pub fn trigger_threshold(&self) -> usize {
        self.trigger_threshold
    }

    /// Choose the merges for a set of active segments.
    ///
    /// `reserve_id` hands out the id of each output. Call this with the
    /// catalog locked, so that no flush can take an id between the choice of
    /// inputs and the reservation.
    #[must_use]
    pub fn pick(
        &self,
        segments: &[SegmentCatalogEntry],
        segments_dir: &std::path::Path,
        mut reserve_id: impl FnMut() -> SegmentId,
    ) -> Vec<CompactionTask> {
        let mut groups: BTreeMap<(ShardId, &str), Vec<&SegmentCatalogEntry>> = BTreeMap::new();
        for seg in segments {
            groups
                .entry((seg.shard_id, seg.measurement.as_str()))
                .or_default()
                .push(seg);
        }

        let mut tasks = Vec::new();
        for ((shard_id, measurement), mut group) in groups {
            group.sort_by_key(|s| s.segment_id);
            let run = Self::newest_run(&group);
            if run.len() < self.trigger_threshold {
                continue;
            }
            let output_id = reserve_id();
            tasks.push(CompactionTask {
                shard_id,
                input_segments: run.iter().map(|s| (*s).clone()).collect(),
                output_id,
                segments_dir: segments_dir.to_path_buf(),
                output: Self::output_file(shard_id, measurement, output_id),
            });
        }
        tasks
    }

    /// The newest segments of `group` (oldest first) worth merging together.
    fn newest_run<'g, 's>(group: &'g [&'s SegmentCatalogEntry]) -> &'g [&'s SegmentCatalogEntry] {
        let mut start = group.len();
        let mut bytes = 0u64;
        // The two newest always start a run: with one segment there is no
        // sum to compare against that says anything about the pattern.
        while start > 0 {
            let next = group[start - 1].byte_size;
            if group.len() - start >= 2 && next > bytes {
                break;
            }
            bytes = bytes.saturating_add(next);
            start -= 1;
        }
        &group[start..]
    }

    /// The output file for a task, relative to the segments directory.
    ///
    /// A measurement is user input, so the fallible constructor is the one to
    /// call; the id alone is a valid name if the measurement is not.
    fn output_file(shard_id: ShardId, measurement: &str, id: SegmentId) -> SegmentFile {
        SegmentFile::new(shard_id, &format!("{measurement}_compacted_{}.csx", id.0)).unwrap_or_else(
            |_| {
                SegmentFile::new(shard_id, &format!("compacted_{}.csx", id.0))
                    .expect("a name built from digits is always a valid segment file")
            },
        )
    }

    /// How long a write should wait, in milliseconds, for compaction to catch
    /// up: zero up to four times the trigger, then 10 ms per further segment,
    /// at most 500 ms.
    #[must_use]
    pub fn backpressure_delay_ms(&self, segments: usize) -> u64 {
        let excess = segments.saturating_sub(self.trigger_threshold * 4);
        (excess as u64 * 10).min(500)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronix_core::SegmentState;

    fn entry(id: u64, shard: i64, measurement: &str, size: u64) -> SegmentCatalogEntry {
        SegmentCatalogEntry {
            segment_id: SegmentId(id),
            shard_id: ShardId(shard),
            measurement: measurement.to_string(),
            file: SegmentFile::new(ShardId(shard), &format!("seg_{id}.csx")).unwrap(),
            min_timestamp: id as i64 * 1000,
            max_timestamp: id as i64 * 1000 + 999,
            row_count: 1000,
            series_count: 10,
            byte_size: size,
            row_group_count: 1,
            column_count: 5,
            column_stats: Vec::new(),
            state: SegmentState::default(),
        }
    }

    fn pick(segments: &[SegmentCatalogEntry]) -> Vec<CompactionTask> {
        let mut next = segments.iter().map(|s| s.segment_id.0).max().unwrap_or(0);
        CompactionPicker::default().pick(segments, std::path::Path::new("/out"), || {
            next += 1;
            SegmentId(next)
        })
    }

    fn inputs(task: &CompactionTask) -> Vec<u64> {
        task.input_segments.iter().map(|s| s.segment_id.0).collect()
    }

    #[test]
    fn merges_four_alike_and_no_fewer() {
        let mut segments: Vec<_> = (1..=3).map(|i| entry(i, 0, "cpu", 100)).collect();
        assert!(pick(&segments).is_empty());
        segments.push(entry(4, 0, "cpu", 100));
        let tasks = pick(&segments);
        assert_eq!(tasks.len(), 1);
        assert_eq!(inputs(&tasks[0]), [1, 2, 3, 4]);
        assert_eq!(tasks[0].output_id, SegmentId(5));
    }

    #[test]
    fn never_crosses_a_shard_or_a_measurement() {
        let segments = [
            entry(1, 0, "cpu", 100),
            entry(2, 0, "cpu", 100),
            entry(3, 0, "mem", 100),
            entry(4, 0, "mem", 100),
            entry(5, 1, "cpu", 100),
            entry(6, 1, "cpu", 100),
        ];
        assert!(pick(&segments).is_empty());
    }

    #[test]
    fn a_large_old_segment_waits_for_its_own_size_of_new_data() {
        let mut segments = vec![entry(1, 0, "cpu", 1000)];
        segments.extend((2..=5).map(|i| entry(i, 0, "cpu", 100)));
        assert_eq!(inputs(&pick(&segments)[0]), [2, 3, 4, 5]);

        segments.truncate(1);
        segments.extend((2..=5).map(|i| entry(i, 0, "cpu", 250)));
        assert_eq!(inputs(&pick(&segments)[0]), [1, 2, 3, 4, 5]);
    }

    /// Rewriting stays logarithmic: an open shard flushed 240 times.
    #[test]
    fn write_amplification_is_logarithmic() {
        const FLUSHES: u64 = 240;
        let mut live: Vec<SegmentCatalogEntry> = Vec::new();
        let (mut next, mut rewritten, mut most) = (0, 0, 0);
        for _ in 0..FLUSHES {
            next += 1;
            live.push(entry(next, 0, "cpu", 100));
            let tasks =
                CompactionPicker::default().pick(&live, std::path::Path::new("/out"), || {
                    next += 1;
                    SegmentId(next)
                });
            for task in tasks {
                let gone = inputs(&task);
                let bytes = task.input_segments.iter().map(|s| s.byte_size).sum();
                live.retain(|s| !gone.contains(&s.segment_id.0));
                live.push(entry(task.output_id.0, 0, "cpu", bytes));
                rewritten += bytes;
            }
            most = most.max(live.len());
        }
        let ratio = rewritten as f64 / (FLUSHES * 100) as f64;
        assert!(ratio < 5.0, "each byte was rewritten {ratio} times");
        assert!(most <= 12, "a read has to merge {most} segments");
    }

    #[test]
    fn backpressure_starts_late_and_is_capped() {
        let picker = CompactionPicker::default();
        assert_eq!(picker.backpressure_delay_ms(16), 0);
        assert_eq!(picker.backpressure_delay_ms(17), 10);
        assert_eq!(picker.backpressure_delay_ms(1000), 500);
    }
}
