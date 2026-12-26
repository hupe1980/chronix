//! What the memtable's skip list holds: series, keys and rows.

use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::atomic::AtomicI64;

use chronix_core::{FieldValue, Point, SeriesKey, Timestamp};
use parking_lot::RwLock;

/// The field names of a row, sorted, shared by every row that has the same.
pub(super) type Shape = Arc<[Arc<str>]>;

/// Shapes a measurement remembers. A writer that sends more than this many
/// different field sets stores the names of the rest with each row.
const MAX_SHAPES: usize = 32;

/// A measurement held by a memtable.
#[derive(Debug, Default)]
pub(super) struct Measurement {
    pub series: RwLock<Vec<Arc<Series>>>,
    shapes: RwLock<Vec<Shape>>,
}

impl Measurement {
    /// The shape of `point`'s fields.
    pub fn shape_of(&self, point: &Point) -> Shape {
        let matches = |shape: &&Shape| {
            shape.len() == point.fields().len()
                && shape.iter().zip(point.fields()).all(|(a, (b, _))| a == b)
        };
        if let Some(shape) = self.shapes.read().iter().find(matches) {
            return Arc::clone(shape);
        }
        let shape: Shape = point.fields().iter().map(|(k, _)| Arc::clone(k)).collect();
        let mut shapes = self.shapes.write();
        if let Some(existing) = shapes.iter().find(matches) {
            return Arc::clone(existing);
        }
        if shapes.len() < MAX_SHAPES {
            shapes.push(Arc::clone(&shape));
        }
        shape
    }
}

/// A series held by a memtable: stored once, shared by its rows.
#[derive(Debug)]
pub(super) struct Series {
    pub key: SeriesKey,
    pub hash: u64,
    pub measurement: Arc<Measurement>,
    /// The newest timestamp inserted, so that an append needs no lookup to
    /// know that it replaces nothing.
    pub newest: AtomicI64,
}

/// Orders rows by series and then time.
///
/// The hash decides between series almost always; the canonical form decides
/// when two series share a hash, so neither can overwrite the other.
#[derive(Debug, Clone)]
pub(super) struct MemtableKey {
    hash: u64,
    pub series: Arc<Series>,
    pub timestamp: Timestamp,
}

impl MemtableKey {
    pub fn new(series: Arc<Series>, timestamp: Timestamp) -> Self {
        Self {
            hash: series.hash,
            series,
            timestamp,
        }
    }
}

impl Ord for MemtableKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.hash
            .cmp(&other.hash)
            .then_with(|| {
                if Arc::ptr_eq(&self.series, &other.series) {
                    Ordering::Equal
                } else {
                    let (a, b) = (&self.series.key, &other.series.key);
                    a.canonical_form().cmp(b.canonical_form())
                }
            })
            .then(self.timestamp.cmp(&other.timestamp))
    }
}

impl PartialOrd for MemtableKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for MemtableKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for MemtableKey {}

/// One row's fields: a value for each name of its shape.
#[derive(Debug)]
pub(super) struct Row {
    pub shape: Shape,
    pub values: Box<[FieldValue]>,
}

impl Row {
    pub fn of(point: &Point, measurement: &Measurement) -> Self {
        Self {
            shape: measurement.shape_of(point),
            values: point.fields().iter().map(|(_, v)| v.clone()).collect(),
        }
    }

    /// Heap and skip-list bytes the row takes, its key's included.
    pub fn estimated_size(&self) -> usize {
        std::mem::size_of::<MemtableKey>()
            + std::mem::size_of::<Self>()
            + NODE_OVERHEAD
            + std::mem::size_of_val(&*self.values)
            + self.values.iter().map(FieldValue::heap_size).sum::<usize>()
    }

    pub fn to_point(&self, key: &MemtableKey) -> Point {
        let fields = self.shape.iter().cloned().zip(self.values.iter().cloned());
        Point::from_stored(key.series.key.clone(), fields.collect(), key.timestamp)
    }
}

/// What one skip-list node costs beyond its key and value: its header and a
/// tower of two pointers on average. `the_estimate_tracks_the_allocator` holds
/// it to the allocator's number.
const NODE_OVERHEAD: usize = 24;
