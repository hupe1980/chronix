//! Vector and matrix selector evaluation for PromQL.
//!
//! Handles instant vector selectors (`metric{label="val"}`) and range
//! vector / matrix selectors (`metric{label="val"}[5m]`).
//!
//! # One read for each selector
//!
//! A range query evaluates its selectors once per step, each time over another
//! window. [`read_metric`](PromQLEvaluator::read_metric) reads the span all of
//! those windows lie in, once, and groups it into series. A step then finds
//! its window in each series by binary search.
//!
//! # One metric, one field
//!
//! A selector names a *metric*, and a metric is one `(measurement, field)`
//! pair — [`crate::promql::metric`] owns that mapping. A selector that names
//! nothing storable resolves to no targets and evaluates to an empty vector,
//! as PromQL expects of an unknown metric. Every returned name can be typed
//! back into a query, and one label set is one series.
//!
//! # Window boundaries
//!
//! Range selectors and the lookback window are **left-open and
//! right-closed** — `(start, end]`. Prometheus 3.0 made this change so that
//! perfectly spaced samples yield a constant sample count: with 1 m samples,
//! `[5m]` selects five of them regardless of whether a sample happens to land
//! exactly on the left boundary.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{Array, BinaryArray, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use chronix_core::ColumnRole;
use chronix_core::histogram::Histogram;

use crate::promql::ast::{
    AtModifier, DurationExpr, Expr, HistogramSample, LabelMatcher, MatchOp, PromQLValue,
    RangeModifier, Sample, Series,
};
use crate::promql::metric::{self, ClassicView, MetricRef};

use super::{CompiledMatcher, EvalError, PromQLEvaluator, QueryParams};
use super::{SELECTED_CAPACITY, SelectorKey};

/// What one series accumulates over the steps of a range query.
///
/// Two lists rather than one, matching [`Series`] — see its documentation for
/// why floats and histograms are kept apart. In practice exactly one of these
/// is non-empty for a given series: a column is `Binary` (a histogram) or it
/// is numeric, and that is a property of the schema rather than of a row.
#[derive(Default)]
pub(crate) struct SeriesSamples {
    samples: Vec<Sample>,
    histograms: Vec<crate::promql::ast::HistogramSample>,
}

impl SeriesSamples {
    /// Everything, as a range-vector series.
    pub(super) fn all(self, labels: Vec<(String, String)>) -> Series {
        Series {
            labels,
            samples: self.samples,
            histograms: self.histograms,
        }
    }

    /// Append what `series` holds as of step `t`, returning its size in bytes.
    pub(super) fn push_at(&mut self, t: i64, series: &Series) -> usize {
        use crate::promql::ast::HistogramSample;
        let mut bytes = 0;
        for sample in &series.samples {
            self.samples.push(Sample {
                timestamp: t,
                value: sample.value,
            });
            bytes += std::mem::size_of::<Sample>();
        }
        for sample in &series.histograms {
            let h = &sample.histogram;
            bytes += std::mem::size_of::<HistogramSample>()
                + std::mem::size_of_val(h.as_ref())
                + (h.positive.len() + h.negative.len())
                    * std::mem::size_of::<chronix_core::histogram::Bucket>()
                + h.custom_values.len() * std::mem::size_of::<f64>();
            self.histograms.push(HistogramSample {
                timestamp: t,
                histogram: h.clone(),
            });
        }
        bytes
    }
}

/// A selector's window over the samples of one series: `(start, end]`.
fn within<T>(samples: &[T], time: impl Fn(&T) -> i64, (start, end): (i64, i64)) -> &[T] {
    let from = samples.partition_point(|s| time(s) <= start);
    let to = from + samples[from..].partition_point(|s| time(s) <= end);
    &samples[from..to]
}

// ── PromQLEvaluator methods ────────────────────────────────────────────

impl PromQLEvaluator {
    /// The metrics a selector reads.
    ///
    /// One resolver for every `__name__` shape — a bare name, an equality
    /// matcher, a regex, a negation — because the discovery endpoints answer
    /// the same syntax and the two disagreeing is what let
    /// `/series?match[]={__name__=~".+"}` return nothing while `/query` with
    /// that selector returned every series.
    fn resolve_targets(
        &self,
        name: &Option<String>,
        matchers: &[LabelMatcher],
    ) -> Result<Vec<MetricRef>, EvalError> {
        let registry = self.db.schema_registry();

        let named = name.as_deref().or_else(|| {
            matchers
                .iter()
                .find(|m| m.name == "__name__" && m.op == MatchOp::Equal)
                .map(|m| m.value.as_str())
        });

        let name_matchers: Vec<_> = matchers
            .iter()
            .filter(|m| m.name == "__name__" && m.op != MatchOp::Equal)
            .map(CompiledMatcher::compile)
            .collect::<Result<_, _>>()?;

        // A name-less selector reaches every metric. The parser has already
        // refused the shape that means "the whole database" — one whose every
        // matcher is satisfied by an absent label — which is Prometheus's rule
        // and the reason `{host="a"}` is legal here.
        let mut candidates = match named {
            Some(n) => metric::resolve(registry, n),
            None => metric::all_metrics(registry),
        };

        // The registry still lists a measurement pending a soft-delete;
        // `db.schema` is the one place that answers "gone or not" and every
        // discovery surface has to agree with it, or a metric a query can
        // no longer read stays offered by the browser that found it.
        candidates.retain(|m| self.db.schema(&m.measurement).is_some());

        if !name_matchers.is_empty() {
            candidates.retain(|m| {
                let labels = [("__name__".to_string(), m.name.clone())];
                name_matchers.iter().all(|f| f.matches(&labels))
            });
        }
        Ok(candidates)
    }

    /// Every series of one metric that `matchers` select, with its samples in
    /// `[start, end)`. Read once for each selector of a query.
    fn read_metric(
        &self,
        target: &MetricRef,
        matchers: &[LabelMatcher],
        (start, end): (i64, i64),
        deadline: Option<super::Deadline>,
    ) -> Result<Arc<Vec<Series>>, EvalError> {
        let key = SelectorKey {
            target: target.clone(),
            matchers: matchers.to_vec(),
            start,
            end,
        };
        let mut stats = self.scan_stats.get();
        if let Some(hit) = self.selected.borrow().get(&key) {
            stats.cache_hits += 1;
            self.scan_stats.set(stats);
            return Ok(Arc::clone(hit));
        }
        stats.scans += 1;
        self.scan_stats.set(stats);
        if let Some(deadline) = deadline {
            deadline.check()?;
        }

        // `le` of a classic bucket view is not a stored tag: the view makes it
        // from the histogram's boundaries, so it is matched after that.
        let (scanned, matched): (Vec<_>, Vec<_>) = matchers
            .iter()
            .filter(|m| m.name != "__name__")
            .partition(|m| {
                super::is_pushed_down(m)
                    && m.name != chronix_core::NAMESPACE_TAG
                    && !(target.view == ClassicView::Bucket && m.name == LE_LABEL)
            });
        let matched = matched
            .into_iter()
            .map(CompiledMatcher::compile)
            .collect::<Result<Vec<_>, _>>()?;
        let mut query = self
            .db
            .query()
            .measurement(&target.measurement)
            .present(&target.field)
            .range(start, end);
        for matcher in scanned {
            query = query.tag(&matcher.name, &matcher.value);
        }
        if let Some(namespace) = &self.namespace {
            query = query.tag(chronix_core::NAMESPACE_TAG, namespace);
        }
        // The one field the metric is, and every tag: they are its labels.
        let schema = self.db.schema(&target.measurement);
        let tags = schema
            .iter()
            .flat_map(|s| s.columns())
            .filter(|c| c.role == ColumnRole::Tag);
        for tag in tags {
            query = query.field(&*tag.name);
        }
        let plan = query
            .field(&target.field)
            .build()
            .map_err(|e| EvalError(e.to_string()))?;
        let batches = self
            .db
            .execute_stream(&plan)
            .map_err(|e| EvalError(e.to_string()))?;
        let series = Arc::new(collect_series(&batches, target, &matched)?);
        let mut selected = self.selected.borrow_mut();
        if selected.len() < SELECTED_CAPACITY {
            selected.insert(key, Arc::clone(&series));
        }
        Ok(series)
    }

    pub(crate) fn eval_vector_selector(
        &self,
        name: &Option<String>,
        matchers: &[LabelMatcher],
        offset: Option<&DurationExpr>,
        at: Option<AtModifier>,
        smoothed: bool,
        params: &QueryParams,
    ) -> Result<PromQLValue, EvalError> {
        let targets = self.resolve_targets(name, matchers)?;
        let offset_ns = offset.map_or(0, DurationExpr::as_nanos);
        let eval_time = pinned_eval_time(params, at).saturating_sub(offset_ns);
        let lookback_start = eval_time - params.lookback_delta;
        // `smoothed` interpolates between the samples either side of the
        // evaluation time, so it also reads one lookback past it.
        let (right_reach, window_end) = if smoothed {
            (params.lookback_delta, eval_time + params.lookback_delta)
        } else {
            (0, eval_time)
        };

        let fetch = fetch_window(
            params,
            offset_ns,
            params.lookback_delta,
            right_reach,
            lookback_start,
            eval_time,
            at.is_some(),
        );
        let window = (lookback_start, window_end);

        let mut result = Vec::new();
        for target in &targets {
            for series in self
                .read_metric(target, matchers, fetch, params.deadline)?
                .iter()
            {
                let floats = within(&series.samples, |s| s.timestamp, window);
                let histograms = within(&series.histograms, |s| s.timestamp, window);
                if !smoothed {
                    // An instant vector is the newest sample in the window.
                    let labels = || series.labels.clone();
                    result.extend(match (histograms.last(), floats.last()) {
                        (Some(h), _) => Some(Series::histograms(labels(), vec![h.clone()])),
                        (None, Some(sample)) => Some(Series::floats(labels(), vec![*sample])),
                        (None, None) => None,
                    });
                    continue;
                }
                if !histograms.is_empty() {
                    return Err(EvalError(
                        "smoothed modifier is not supported with histograms".into(),
                    ));
                }
                if let Some(value) = super::extended::smoothed_at(floats, eval_time) {
                    result.push(Series::floats(
                        series.labels.clone(),
                        vec![Sample {
                            timestamp: params.time,
                            value,
                        }],
                    ));
                }
            }
        }

        Ok(PromQLValue::Vector(result))
    }

    /// A range selector evaluated on its own: `m[5m]`, `m[5m] anchored`.
    pub(crate) fn eval_matrix_selector(
        &self,
        vector: &Expr,
        range: &DurationExpr,
        modifier: Option<RangeModifier>,
        params: &QueryParams,
    ) -> Result<PromQLValue, EvalError> {
        let window = self.read_range(vector, range, modifier, params)?;
        let Some(modifier) = modifier else {
            return Ok(PromQLValue::Matrix(window.series));
        };
        let smoothed = modifier == RangeModifier::Smoothed;
        let mut out = Vec::with_capacity(window.series.len());
        for s in window.series {
            if s.is_histogram() {
                return Err(EvalError(format!(
                    "{} modifier is not supported with histograms",
                    modifier_name(modifier)
                )));
            }
            let samples = super::extended::extend_floats(
                &s.samples,
                window.range_start,
                window.range_end,
                smoothed,
            );
            if !samples.is_empty() {
                out.push(Series::floats(s.labels, samples));
            }
        }
        Ok(PromQLValue::Matrix(out))
    }

    /// The samples a range selector reads: `(range_start, range_end]`, widened
    /// by one lookback to the left for `anchored` and `smoothed`, and to the
    /// right for `smoothed` — the raw input of upstream's extended functions.
    pub(crate) fn read_range(
        &self,
        vector: &Expr,
        range: &DurationExpr,
        modifier: Option<RangeModifier>,
        params: &QueryParams,
    ) -> Result<RangeWindow, EvalError> {
        let Expr::VectorSelector {
            name,
            matchers,
            offset,
            at,
            smoothed: _,
        } = vector
        else {
            return Err(EvalError("matrix selector requires vector selector".into()));
        };

        let targets = self.resolve_targets(name, matchers)?;
        let offset_ns = offset.as_ref().map_or(0, DurationExpr::as_nanos);
        let eval_time = pinned_eval_time(params, *at).saturating_sub(offset_ns);
        let range_ns = range.as_nanos();
        let range_start = eval_time - range_ns;
        let lookback = params.lookback_delta;
        let (left_extra, right_extra) = match modifier {
            None => (0, 0),
            Some(RangeModifier::Anchored) => (lookback, 0),
            Some(RangeModifier::Smoothed) => (lookback, lookback),
        };

        let fetch = fetch_window(
            params,
            offset_ns,
            range_ns + left_extra,
            right_extra,
            range_start - left_extra,
            eval_time,
            at.is_some(),
        );
        let window = (range_start - left_extra, eval_time + right_extra);

        let mut series = Vec::new();
        for target in &targets {
            let selected = self.read_metric(target, matchers, fetch, params.deadline)?;
            series.extend(selected.iter().filter_map(|s| {
                let samples = within(&s.samples, |s| s.timestamp, window);
                let histograms = within(&s.histograms, |s| s.timestamp, window);
                (!samples.is_empty() || !histograms.is_empty()).then(|| Series {
                    labels: s.labels.clone(),
                    samples: samples.to_vec(),
                    histograms: histograms.to_vec(),
                })
            }));
        }

        Ok(RangeWindow {
            series,
            range_start,
            range_end: eval_time,
            range_secs: range.as_secs(),
        })
    }
}

/// What [`PromQLEvaluator::read_range`] read, with the range it is about.
pub(crate) struct RangeWindow {
    /// Every series, its samples sorted by time.
    pub(crate) series: Vec<Series>,
    /// The range's start (exclusive), after `offset` and `@`.
    pub(crate) range_start: i64,
    /// The range's end (inclusive), after `offset` and `@`.
    pub(crate) range_end: i64,
    /// The range's length in seconds.
    pub(crate) range_secs: f64,
}

/// `anchored` or `smoothed`, as upstream spells it in messages.
pub(crate) fn modifier_name(m: RangeModifier) -> &'static str {
    match m {
        RangeModifier::Anchored => "anchored",
        RangeModifier::Smoothed => "smoothed",
    }
}

// ── Helper functions ───────────────────────────────────────────────────

/// The window actually read from storage.
///
/// Inside a range query this is the whole query window, read once and cached;
/// otherwise it is just the window this step needs. Either way it is a
/// superset of `(window_start, eval_time]`, which [`within`] finds in it.
///
/// `reach_ns` is how far back this selector looks from its evaluation
/// instant — the lookback delta for an instant vector, the range for a matrix
/// selector. It has to be part of the widening rather than applied
/// afterwards, because **the window must be identical at every step or the
/// cache never hits**: taking the widened window and then intersecting it with
/// the step's own `[t − range, t]` gives a different lower bound at each step,
/// which is a cache miss per step and the full-range read back again for any
/// range longer than the lookback.
fn fetch_window(
    params: &QueryParams,
    offset_ns: i64,
    reach_ns: i64,
    right_reach_ns: i64,
    window_start: i64,
    eval_time: i64,
    pinned: bool,
) -> (i64, i64) {
    let eval_end = eval_time.saturating_add(right_reach_ns);
    // A selector pinned with `@` reads one fixed window whatever the step, and
    // that window is usually *outside* the range query's prefetch span — so
    // widening to the prefetch window would miss the data entirely. Its own
    // window is also the cheapest scan available, since it is read once.
    if pinned {
        return (window_start, eval_end.saturating_add(1));
    }
    match (params.range_fetch_start, params.range_fetch_end) {
        // `range_fetch_start` is `query_start - lookback_delta`; recover the
        // query start so the selector's own reach can be applied instead.
        (Some(rs), Some(re)) => {
            let query_start = rs.saturating_add(params.lookback_delta);
            (
                query_start
                    .saturating_sub(reach_ns)
                    .saturating_sub(offset_ns),
                re.saturating_sub(offset_ns)
                    .saturating_add(right_reach_ns)
                    .saturating_add(1),
            )
        }
        _ => (window_start, eval_end.saturating_add(1)),
    }
}

/// The instant a selector evaluates at, before its offset is applied.
///
/// `@` replaces the evaluation time outright; `@ start()` and `@ end()` take
/// the range query's own bounds, which for an instant query are both the
/// evaluation time — the same resolution Prometheus's engine makes.
fn pinned_eval_time(params: &QueryParams, at: Option<AtModifier>) -> i64 {
    match at {
        None => params.time,
        Some(at) => at.resolve(
            params.start.unwrap_or(params.time),
            params.end.unwrap_or(params.time),
        ),
    }
}

/// Group scanned rows into series, ordered by label set, each in time order.
///
/// Reads one field, `target.field`, and names every series `target.name`.
fn collect_series(
    batches: &[RecordBatch],
    target: &MetricRef,
    matchers: &[CompiledMatcher],
) -> Result<Vec<Series>, EvalError> {
    let mut found = Found {
        matchers,
        series: Vec::new(),
        by_labels: BTreeMap::new(),
    };
    // Rows arrive by time, so the series change from row to row. A row finds
    // its series by the bytes of its tags; labels are built once for each.
    let mut known: HashMap<Vec<u8>, usize> = HashMap::new();
    let mut labels: Vec<Vec<(String, String)>> = Vec::new();
    // Where a stored series' samples go, or `None` if the matchers refuse it.
    let mut single: Vec<Option<usize>> = Vec::new();
    let mut buckets: HashMap<(usize, u64), Option<usize>> = HashMap::new();
    let mut tags_of_row = Vec::new();

    for batch in batches {
        let schema = batch.schema();
        let Some(values) = batch.column_by_name(&target.field) else {
            continue;
        };
        let times = batch
            .column_by_name(chronix_core::TIME_COLUMN)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| EvalError("a scan returned no time column".into()))?;
        // The namespace marker is internal: it must not become a label, so
        // that a client can neither see it nor match on it.
        let tags: Vec<(&str, &StringArray)> = schema
            .fields()
            .iter()
            .zip(batch.columns())
            .filter(|(field, _)| {
                field
                    .metadata()
                    .get(crate::db::ROLE_KEY)
                    .map(String::as_str)
                    == Some("tag")
                    && field.name() != chronix_core::NAMESPACE_TAG
            })
            .filter_map(|(field, column)| {
                Some((field.name().as_str(), column.as_any().downcast_ref()?))
            })
            .collect();
        let histograms = values.as_any().downcast_ref::<BinaryArray>();

        for row in 0..batch.num_rows() {
            if values.is_null(row) {
                continue;
            }
            tags_of_row.clear();
            for (_, column) in &tags {
                // Null and empty differ; the length keeps values apart.
                let value = column.is_valid(row).then(|| column.value(row));
                let len = value.map_or(0, |v| v.len() as u32 + 1);
                tags_of_row.extend_from_slice(&len.to_le_bytes());
                tags_of_row.extend_from_slice(value.unwrap_or_default().as_bytes());
            }
            let stored = match known.get(&tags_of_row) {
                Some(&stored) => stored,
                None => {
                    let mut set = vec![("__name__".to_string(), target.name.clone())];
                    set.extend(tags.iter().filter(|(_, column)| column.is_valid(row)).map(
                        |(name, column)| ((*name).to_string(), column.value(row).to_string()),
                    ));
                    set.sort();
                    single.push(if target.view == ClassicView::Bucket {
                        None
                    } else {
                        found.series_for(set.clone())
                    });
                    labels.push(set);
                    known.insert(tags_of_row.clone(), labels.len() - 1);
                    labels.len() - 1
                }
            };
            let timestamp = times.value(row);
            let sample = |value| Sample { timestamp, value };
            let Some(histograms) = histograms else {
                // A classic view of a column that is not a histogram reads
                // nothing: its type changed after the name was resolved.
                if let Some(series) = single[stored]
                    && target.view == ClassicView::Native
                {
                    let value = extract_f64(values, row)?;
                    found.series[series].samples.push(sample(value));
                }
                continue;
            };
            if single[stored].is_none() && target.view != ClassicView::Bucket {
                continue;
            }
            // One unreadable sample must not fail the query; it shows as a gap.
            let Ok(histogram) = postcard::from_bytes::<Histogram>(histograms.value(row)) else {
                continue;
            };
            match (target.view, single[stored]) {
                (ClassicView::Native, Some(series)) => {
                    found.series[series].histograms.push(HistogramSample {
                        timestamp,
                        histogram: Box::new(histogram),
                    });
                }
                (ClassicView::Count, Some(series)) => {
                    found.series[series].samples.push(sample(histogram.count));
                }
                (ClassicView::Sum, Some(series)) => {
                    found.series[series].samples.push(sample(histogram.sum));
                }
                // One series for each boundary, with a cumulative count.
                (ClassicView::Bucket, _) => {
                    for (le, cumulative) in histogram.classic_buckets() {
                        let series = *buckets.entry((stored, le.to_bits())).or_insert_with(|| {
                            // The boundary wins over a tag of the same name.
                            let mut set = labels[stored].clone();
                            set.retain(|(name, _)| name != LE_LABEL);
                            set.push((LE_LABEL.to_string(), format_le(le)));
                            set.sort();
                            found.series_for(set)
                        });
                        if let Some(series) = series {
                            found.series[series].samples.push(sample(cumulative));
                        }
                    }
                }
                (_, None) => {}
            }
        }
    }

    let Found {
        mut series,
        by_labels,
        ..
    } = found;
    for s in &mut series {
        s.samples.sort_by_key(|s| s.timestamp);
        s.histograms.sort_by_key(|s| s.timestamp);
    }
    Ok(by_labels
        .into_iter()
        .map(|(labels, i)| Series {
            labels,
            samples: std::mem::take(&mut series[i].samples),
            histograms: std::mem::take(&mut series[i].histograms),
        })
        .filter(|s| !s.samples.is_empty() || !s.histograms.is_empty())
        .collect())
}

/// The series [`collect_series`] has come across.
struct Found<'a> {
    matchers: &'a [CompiledMatcher],
    series: Vec<SeriesSamples>,
    by_labels: BTreeMap<Vec<(String, String)>, usize>,
}

impl Found<'_> {
    /// The series with this label set, if the matchers accept it. Two stored
    /// series that differ only in what is no label are one series here.
    fn series_for(&mut self, labels: Vec<(String, String)>) -> Option<usize> {
        if !super::label_set_matches(self.matchers, &labels) {
            return None;
        }
        Some(*self.by_labels.entry(labels).or_insert_with(|| {
            self.series.push(SeriesSamples::default());
            self.series.len() - 1
        }))
    }
}

/// The label a classic bucket series carries its upper bound in.
const LE_LABEL: &str = "le";

/// A bucket boundary as Prometheus writes it in an `le` label.
///
/// `+Inf` rather than Rust's `inf`, because that is the literal a dashboard
/// written years ago has in its query and the one `histogram_quantile`'s
/// classic path looks for.
fn format_le(le: f64) -> String {
    if le.is_infinite() {
        if le > 0.0 { "+Inf" } else { "-Inf" }.to_string()
    } else {
        le.to_string()
    }
}

/// One sample's value, as the `f64` PromQL is defined over.
///
/// PromQL has one numeric type, so a `Decimal` column selected here is
/// converted — and converted through the workspace's single conversion
/// function, so the boundary is the one named in
/// [`chronix_query::extract_f64`] rather than another copy of it. A register
/// on a dashboard is exactly the case where that is the right answer; a
/// register in a settlement is not, and SQL is where that query belongs.
///
/// The caller has already skipped null rows, so a `None` from the shared
/// function here means an unsupported column type.
pub(crate) fn extract_f64(col: &arrow::array::ArrayRef, row: usize) -> Result<f64, EvalError> {
    // Two types PromQL accepts that the storage layer never produces, so
    // they are not in the shared extractor: a 32-bit float and a boolean.
    if let Some(a) = col.as_any().downcast_ref::<arrow::array::Float32Array>() {
        return Ok(f64::from(a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<arrow::array::BooleanArray>() {
        return Ok(if a.value(row) { 1.0 } else { 0.0 });
    }
    chronix_query::extract_f64(col.as_ref(), row)
        .ok_or_else(|| EvalError(format!("cannot extract f64 from {:?}", col.data_type())))
}
