//! OpenTelemetry OTLP metrics ingestion handler.
//!
//! `POST /api/v1/otlp/metrics` — accepts OTLP protobuf or JSON payloads
//! and maps them to Chronix points.
//!
//! Mapping:
//! - Metric name → measurement name
//! - Resource attributes + data-point attributes → tags
//! - Gauge data points → field `gauge` (float64)
//! - Sum data points → field `value` (float64)
//! - Histogram → field `value` (a native histogram with custom buckets)
//! - Exponential histogram → field `value` (a native histogram)
//! - Summary → fields: `count`, `sum`, `quantile_<q>`
//!
//! ## Both histogram shapes become one histogram
//!
//! Both shapes land in a single `value` column of type histogram: explicit
//! bounds as schema −53 (custom buckets), exponential as the matching base-2
//! schema. `histogram_quantile`, `histogram_count`, `histogram_sum` and the
//! rest read them, a rollup merges them, and the metric keeps its own name
//! because the field is `value`. No per-bucket fields are stored.
//!
//! ## What is not stored is reported
//!
//! A data point that cannot be stored as it was sent does not fail its batch:
//! a collector would drop the whole of it. The rest is written, and the
//! response's `partial_success` says how many points were refused and why.
//! Delta temporality is refused this way. A change since the last export,
//! stored as a counter, makes every `rate()` over it wrong.

use std::collections::BTreeMap;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use prost::Message;
use tracing::debug;

use chronix::prelude::*;
use chronix::promql::metric::VALUE_FIELD;

use crate::error::ServerError;
use crate::http::AppState;
use crate::otlp;

/// `POST /api/v1/otlp/metrics` — OpenTelemetry OTLP metrics endpoint.
///
/// Supports both protobuf (`application/x-protobuf`) and JSON
/// (`application/json`) content types.
pub async fn otlp_metrics_handler(
    State(state): State<AppState>,
    caller: crate::namespace::Caller,
    axum::extract::Query(backfill): axum::extract::Query<crate::util::BackfillParam>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<impl IntoResponse, ServerError> {
    let scope = caller.scope.clone();
    let content_type = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/x-protobuf");

    let json = content_type.contains("json");
    let request = if json {
        // JSON format — parse via serde
        let json_str = std::str::from_utf8(&body)
            .map_err(|e| ServerError::BadRequest(format!("invalid UTF-8: {e}")))?;
        serde_json::from_str::<OtlpJsonRequest>(json_str)
            .map_err(|e| ServerError::BadRequest(format!("OTLP JSON parse error: {e}")))?
            .into_proto()
    } else {
        // Protobuf format
        otlp::ExportMetricsServiceRequest::decode(body.as_ref())
            .map_err(|e| ServerError::BadRequest(format!("OTLP protobuf decode error: {e}")))?
    };

    let Converted {
        points,
        mut rejected,
        mut reason,
    } = convert_otlp_request(&request);
    let mut stored = points.len();

    if !points.is_empty() {
        let written = crate::util::insert_batch_with_mode(
            &state.db,
            &state.namespace_ingest_limiter,
            scope.as_deref(),
            points,
            state.write_timeout,
            backfill.mode(),
        )
        .await;
        match written {
            Err(ServerError::PartialWrite {
                accepted,
                rejected: refused,
                reason: why,
            }) => {
                stored = accepted;
                rejected += refused;
                reason.get_or_insert_with(|| why.trim_start_matches(": ").to_owned());
            }
            other => other?,
        }
    }

    debug!(stored, rejected, "wrote points via OTLP metrics");
    metrics::counter!("chronix_otlp_metrics_points_total").increment(stored as u64);
    metrics::counter!("chronix_otlp_rejected_points_total").increment(rejected as u64);
    Ok(export_response(json, rejected, reason.unwrap_or_default()))
}

/// The `ExportMetricsServiceResponse`, in the encoding of the request.
fn export_response(json: bool, rejected: usize, error_message: String) -> Response {
    let rejected = i64::try_from(rejected).unwrap_or(i64::MAX);
    if json {
        // The protobuf JSON mapping writes an int64 as a string.
        let body = if rejected == 0 {
            serde_json::json!({})
        } else {
            serde_json::json!({ "partialSuccess": {
                "rejectedDataPoints": rejected.to_string(),
                "errorMessage": error_message,
            }})
        };
        return axum::Json(body).into_response();
    }
    let response = otlp::ExportMetricsServiceResponse {
        partial_success: (rejected > 0).then_some(otlp::ExportMetricsPartialSuccess {
            rejected_data_points: rejected,
            error_message,
        }),
    };
    let content_type = [(axum::http::header::CONTENT_TYPE, "application/x-protobuf")];
    (content_type, response.encode_to_vec()).into_response()
}

/// A request's points, and how many it had that cannot be stored.
#[derive(Debug, Default)]
struct Converted {
    points: Vec<Point>,
    rejected: usize,
    /// Why the first of them was refused.
    reason: Option<String>,
}

impl Converted {
    fn reject(&mut self, metric: &str, points: usize, why: impl std::fmt::Display) {
        if points > 0 {
            self.rejected += points;
            self.reason
                .get_or_insert_with(|| format!("metric {metric}: {why}"));
        }
    }
}

/// Convert an OTLP `ExportMetricsServiceRequest` to Chronix points.
fn convert_otlp_request(req: &otlp::ExportMetricsServiceRequest) -> Converted {
    let mut converted = Converted::default();

    for rm in &req.resource_metrics {
        // Extract resource attributes as base tags
        let resource_tags = rm
            .resource
            .as_ref()
            .map(|r| extract_attributes(&r.attributes))
            .unwrap_or_default();

        for sm in &rm.scope_metrics {
            // Optionally add scope name as tag
            let scope_tags = sm
                .scope
                .as_ref()
                .map(|s| {
                    let mut t = BTreeMap::new();
                    if !s.name.is_empty() {
                        t.insert("otel_scope_name".to_string(), s.name.clone());
                    }
                    if !s.version.is_empty() {
                        t.insert("otel_scope_version".to_string(), s.version.clone());
                    }
                    t
                })
                .unwrap_or_default();

            for metric in &sm.metrics {
                let measurement = &metric.name;

                if let Some(ref data) = metric.data {
                    convert_metric_data(
                        measurement,
                        data,
                        &resource_tags,
                        &scope_tags,
                        &mut converted,
                    );
                }
            }
        }
    }

    converted
}

/// `DataPointFlags::NO_RECORDED_VALUE_MASK`: the series ended, or its source
/// was not there to be read. The point's value means nothing.
const NO_RECORDED_VALUE: u32 = 1;

/// Convert a single metric's data points to Chronix points.
fn convert_metric_data(
    metric: &str,
    data: &otlp::metric::Data,
    resource_tags: &BTreeMap<String, String>,
    scope_tags: &BTreeMap<String, String>,
    out: &mut Converted,
) {
    use otlp::metric::Data;

    let (temporality, points) = match data {
        Data::Sum(m) => (m.aggregation_temporality, m.data_points.len()),
        Data::Histogram(m) => (m.aggregation_temporality, m.data_points.len()),
        Data::ExponentialHistogram(m) => (m.aggregation_temporality, m.data_points.len()),
        Data::Gauge(_) | Data::Summary(_) => (0, 0),
    };
    if temporality == otlp::AggregationTemporality::Delta as i32 {
        out.reject(
            metric,
            points,
            "delta temporality is not stored; export cumulative, or run the collector's \
             deltatocumulative processor",
        );
        return;
    }

    let mut add = |attributes: &[otlp::KeyValue],
                   start_unix_nano: u64,
                   time_unix_nano: u64,
                   flags: u32,
                   fields: Result<BTreeMap<String, FieldValue>, String>| {
        if flags & NO_RECORDED_VALUE != 0 {
            return;
        }
        let point = fields.and_then(|fields| {
            // Nothing finite was measured, which the skip counter says.
            if fields.is_empty() {
                return Ok(None);
            }
            let tags = merge_tags(resource_tags, scope_tags, attributes);
            point(metric, tags, fields, start_unix_nano, time_unix_nano).map(Some)
        });
        match point {
            Ok(point) => out.points.extend(point),
            Err(why) => out.reject(metric, 1, why),
        }
    };

    match data {
        Data::Gauge(gauge) => {
            for dp in &gauge.data_points {
                // A gauge's start time has no meaning.
                let fields = number_field("gauge", dp);
                add(&dp.attributes, 0, dp.time_unix_nano, dp.flags, fields);
            }
        }
        Data::Sum(sum) => {
            for dp in &sum.data_points {
                add(
                    &dp.attributes,
                    dp.start_time_unix_nano,
                    dp.time_unix_nano,
                    dp.flags,
                    number_field(VALUE_FIELD, dp),
                );
            }
        }
        Data::Histogram(histogram) => {
            for dp in &histogram.data_points {
                let histogram = crate::wire::histogram::from_otlp_explicit(
                    &dp.explicit_bounds,
                    &dp.bucket_counts,
                    dp.count,
                    dp.sum,
                );
                add(
                    &dp.attributes,
                    dp.start_time_unix_nano,
                    dp.time_unix_nano,
                    dp.flags,
                    histogram
                        .map(histogram_field)
                        .map_err(|e| format!("explicit-bucket histogram: {e}")),
                );
            }
        }
        Data::ExponentialHistogram(histogram) => {
            fn buckets(
                b: &Option<otlp::exponential_histogram_data_point::Buckets>,
            ) -> Option<crate::wire::histogram::OtlpBuckets<'_>> {
                b.as_ref().map(|b| crate::wire::histogram::OtlpBuckets {
                    offset: b.offset,
                    counts: &b.bucket_counts,
                })
            }
            for dp in &histogram.data_points {
                let histogram = crate::wire::histogram::from_otlp_exponential(
                    dp.scale,
                    dp.zero_threshold,
                    dp.zero_count,
                    dp.count,
                    dp.sum,
                    buckets(&dp.positive),
                    buckets(&dp.negative),
                );
                add(
                    &dp.attributes,
                    dp.start_time_unix_nano,
                    dp.time_unix_nano,
                    dp.flags,
                    histogram
                        .map(histogram_field)
                        .map_err(|e| format!("exponential histogram: {e}")),
                );
            }
        }
        Data::Summary(summary) => {
            for dp in &summary.data_points {
                let mut fields = BTreeMap::from([("count".to_string(), FieldValue::U64(dp.count))]);
                // OTLP leaves `sum` unset for a summary that recorded negative
                // events, which is not a sum of zero.
                if let Some(sum) = dp.sum.and_then(crate::util::storable_sample) {
                    fields.insert("sum".to_string(), FieldValue::F64(sum));
                }
                // A quantile with no observations behind it is NaN, the normal
                // state of a freshly started summary.
                for qv in &dp.quantile_values {
                    if let Some(v) = crate::util::storable_sample(qv.value) {
                        fields.insert(format!("quantile_{}", qv.quantile), FieldValue::F64(v));
                    }
                }
                add(
                    &dp.attributes,
                    dp.start_time_unix_nano,
                    dp.time_unix_nano,
                    dp.flags,
                    Ok(fields),
                );
            }
        }
    }
}

fn point(
    metric: &str,
    tags: BTreeMap<String, String>,
    fields: BTreeMap<String, FieldValue>,
    start_unix_nano: u64,
    time_unix_nano: u64,
) -> Result<Point, String> {
    // Zero is "unknown", which is not 1970.
    if time_unix_nano == 0 {
        return Err("a data point has no time_unix_nano".into());
    }
    let ns = |t: u64| i64::try_from(t).map_err(|_| format!("time {t} ns is past the year 2262"));
    let key = SeriesKey::new(metric, tags).map_err(|e| e.to_string())?;
    let point = Point::new(key, fields, ns(time_unix_nano)?).map_err(|e| e.to_string())?;
    if start_unix_nano == 0 {
        return Ok(point);
    }
    point
        .with_start_timestamp(ns(start_unix_nano)?)
        .map_err(|e| e.to_string())
}

/// A number as `field`; no fields when it is one that is not stored.
fn number_field(
    field: &str,
    dp: &otlp::NumberDataPoint,
) -> Result<BTreeMap<String, FieldValue>, String> {
    use otlp::number_data_point::Value;
    let value = match &dp.value {
        Some(Value::AsDouble(v)) => *v,
        Some(Value::AsInt(v)) => *v as f64,
        None if dp.flags & NO_RECORDED_VALUE != 0 => return Ok(BTreeMap::new()),
        None => return Err("a data point has no value".into()),
    };
    Ok(crate::util::storable_sample(value)
        .map(|v| (field.to_string(), FieldValue::F64(v)))
        .into_iter()
        .collect())
}

fn histogram_field(histogram: chronix_core::histogram::Histogram) -> BTreeMap<String, FieldValue> {
    BTreeMap::from([(
        VALUE_FIELD.to_string(),
        FieldValue::Histogram(Box::new(histogram)),
    )])
}

/// Extract string attributes from OTLP `KeyValue` list.
fn extract_attributes(attrs: &[otlp::KeyValue]) -> BTreeMap<String, String> {
    let mut tags = BTreeMap::new();
    for kv in attrs {
        if let Some(ref val) = kv.value {
            let s = any_value_to_string(val);
            if !s.is_empty() {
                tags.insert(kv.key.clone(), s);
            }
        }
    }
    tags
}

/// An attribute value as tag text. An array or a map becomes its JSON: a
/// dropped attribute would make one series out of two.
fn any_value_to_string(val: &otlp::AnyValue) -> String {
    use otlp::any_value::Value;
    match &val.value {
        None => String::new(),
        Some(Value::StringValue(s)) => s.clone(),
        Some(Value::BytesValue(b)) => hex_encode(b),
        Some(_) => any_value_to_json(val).to_string(),
    }
}

fn any_value_to_json(val: &otlp::AnyValue) -> serde_json::Value {
    use otlp::any_value::Value;
    use serde_json::Value as Json;
    match &val.value {
        None => Json::Null,
        Some(Value::StringValue(s)) => s.as_str().into(),
        Some(Value::BoolValue(b)) => (*b).into(),
        Some(Value::IntValue(i)) => (*i).into(),
        // `1.0` stays `1`, as Rust and Prometheus write it.
        Some(Value::DoubleValue(d)) if d.is_finite() => {
            serde_json::from_str(&d.to_string()).unwrap_or(Json::Null)
        }
        Some(Value::DoubleValue(d)) => d.to_string().into(),
        Some(Value::BytesValue(b)) => hex_encode(b).into(),
        Some(Value::ArrayValue(a)) => a.values.iter().map(any_value_to_json).collect(),
        Some(Value::KvlistValue(map)) => map
            .values
            .iter()
            .map(|kv| {
                let value = kv.value.as_ref().map_or(Json::Null, any_value_to_json);
                (kv.key.clone(), value)
            })
            .collect::<serde_json::Map<_, _>>()
            .into(),
    }
}

/// Bytes as lowercase hex, safe in a tag.
fn hex_encode(data: &[u8]) -> String {
    data.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Merge resource tags, scope tags, and data-point attributes.
fn merge_tags(
    resource: &BTreeMap<String, String>,
    scope: &BTreeMap<String, String>,
    attrs: &[otlp::KeyValue],
) -> BTreeMap<String, String> {
    let mut tags = resource.clone();
    tags.extend(scope.iter().map(|(k, v)| (k.clone(), v.clone())));
    tags.extend(extract_attributes(attrs));
    tags
}

/// Simplified JSON representation for OTLP JSON ingestion.
///
/// This supports the subset needed for OpenTelemetry Collector `otlphttp`
/// exporter JSON format. Full spec conformance defers to protobuf.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonRequest {
    #[serde(default)]
    resource_metrics: Vec<OtlpJsonResourceMetrics>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonResourceMetrics {
    #[serde(default)]
    resource: Option<OtlpJsonResource>,
    #[serde(default)]
    scope_metrics: Vec<OtlpJsonScopeMetrics>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonResource {
    #[serde(default)]
    attributes: Vec<OtlpJsonKeyValue>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonScopeMetrics {
    #[serde(default)]
    scope: Option<OtlpJsonScope>,
    #[serde(default)]
    metrics: Vec<OtlpJsonMetric>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonScope {
    #[serde(default)]
    name: String,
    #[serde(default)]
    version: String,
}

/// Numbers as the protobuf JSON mapping writes them.
///
/// It encodes a 64-bit integer **as a string**, which is what a conformant
/// exporter sends (`"timeUnixNano": "1700000000000000000"`), and has a parser
/// accept a number too. A double may be `"NaN"` or `"Infinity"`, which JSON
/// has no number for. A value that does not fit is an error, never a zero.
mod json_num {
    use serde::de::{Deserialize, Deserializer, Error, Unexpected};

    fn parse<'de, D, T>(d: D, expected: &str) -> Result<T, D::Error>
    where
        D: Deserializer<'de>,
        T: std::str::FromStr,
    {
        #[derive(serde::Deserialize)]
        #[serde(untagged)]
        enum Text {
            String(String),
            Number(serde_json::Number),
        }
        let text = match Text::deserialize(d)? {
            Text::String(s) => s,
            Text::Number(n) => n.to_string(),
        };
        text.parse()
            .map_err(|_| D::Error::invalid_value(Unexpected::Str(&text), &expected))
    }

    #[derive(serde::Deserialize)]
    #[serde(transparent)]
    pub struct Int64(#[serde(deserialize_with = "i64")] pub i64);

    #[derive(serde::Deserialize)]
    #[serde(transparent)]
    pub struct Uint64(#[serde(deserialize_with = "u64")] pub u64);

    #[derive(serde::Deserialize)]
    #[serde(transparent)]
    pub struct Double(#[serde(deserialize_with = "f64")] pub f64);

    fn i64<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
        parse(d, "a 64-bit integer")
    }

    pub fn u64<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
        parse(d, "an unsigned 64-bit integer")
    }

    fn f64<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
        parse(d, "a number")
    }

    pub fn opt_i64<'de, D: Deserializer<'de>>(d: D) -> Result<Option<i64>, D::Error> {
        Ok(Option::<Int64>::deserialize(d)?.map(|v| v.0))
    }

    pub fn opt_f64<'de, D: Deserializer<'de>>(d: D) -> Result<Option<f64>, D::Error> {
        Ok(Option::<Double>::deserialize(d)?.map(|v| v.0))
    }

    pub fn vec_u64<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u64>, D::Error> {
        Ok(Vec::<Uint64>::deserialize(d)?
            .into_iter()
            .map(|v| v.0)
            .collect())
    }

    /// An enum value, as its number or its name.
    pub fn temporality<'de, D: Deserializer<'de>>(d: D) -> Result<i32, D::Error> {
        #[derive(serde::Deserialize)]
        #[serde(untagged)]
        enum Either {
            Number(i32),
            Name(String),
        }
        match Either::deserialize(d)? {
            Either::Number(n) => Ok(n),
            Either::Name(name) => crate::otlp::AggregationTemporality::from_str_name(&name)
                .map(|t| t as i32)
                .ok_or_else(|| {
                    D::Error::invalid_value(Unexpected::Str(&name), &"an aggregation temporality")
                }),
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonKeyValue {
    key: String,
    value: OtlpJsonAnyValue,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonAnyValue {
    #[serde(default)]
    string_value: Option<String>,
    #[serde(default, deserialize_with = "json_num::opt_i64")]
    int_value: Option<i64>,
    #[serde(default, deserialize_with = "json_num::opt_f64")]
    double_value: Option<f64>,
    #[serde(default)]
    bool_value: Option<bool>,
    #[serde(default)]
    bytes_value: Option<String>,
    #[serde(default)]
    array_value: Option<OtlpJsonArray>,
    #[serde(default)]
    kvlist_value: Option<OtlpJsonMap>,
}

#[derive(serde::Deserialize)]
struct OtlpJsonArray {
    #[serde(default)]
    values: Vec<OtlpJsonAnyValue>,
}

#[derive(serde::Deserialize)]
struct OtlpJsonMap {
    #[serde(default)]
    values: Vec<OtlpJsonKeyValue>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonMetric {
    name: String,
    #[serde(default)]
    gauge: Option<OtlpJsonGauge>,
    #[serde(default)]
    sum: Option<OtlpJsonSum>,
    #[serde(default)]
    histogram: Option<OtlpJsonHistogram>,
    #[serde(default)]
    exponential_histogram: Option<OtlpJsonExponentialHistogram>,
    #[serde(default)]
    summary: Option<OtlpJsonSummary>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonGauge {
    #[serde(default)]
    data_points: Vec<OtlpJsonNumberDataPoint>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonSum {
    #[serde(default)]
    data_points: Vec<OtlpJsonNumberDataPoint>,
    #[serde(default, deserialize_with = "json_num::temporality")]
    aggregation_temporality: i32,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonNumberDataPoint {
    #[serde(default)]
    flags: u32,
    #[serde(default)]
    attributes: Vec<OtlpJsonKeyValue>,
    #[serde(default, deserialize_with = "json_num::u64")]
    start_time_unix_nano: u64,
    #[serde(default, deserialize_with = "json_num::u64")]
    time_unix_nano: u64,
    #[serde(default, deserialize_with = "json_num::opt_f64")]
    as_double: Option<f64>,
    #[serde(default, deserialize_with = "json_num::opt_i64")]
    as_int: Option<i64>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonHistogram {
    #[serde(default)]
    data_points: Vec<OtlpJsonHistogramDataPoint>,
    #[serde(default, deserialize_with = "json_num::temporality")]
    aggregation_temporality: i32,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonHistogramDataPoint {
    #[serde(default)]
    flags: u32,
    #[serde(default)]
    attributes: Vec<OtlpJsonKeyValue>,
    #[serde(default, deserialize_with = "json_num::u64")]
    start_time_unix_nano: u64,
    #[serde(default, deserialize_with = "json_num::u64")]
    time_unix_nano: u64,
    #[serde(default, deserialize_with = "json_num::u64")]
    count: u64,
    #[serde(default, deserialize_with = "json_num::opt_f64")]
    sum: Option<f64>,
    #[serde(default, deserialize_with = "json_num::vec_u64")]
    bucket_counts: Vec<u64>,
    #[serde(default)]
    explicit_bounds: Vec<f64>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonExponentialHistogram {
    #[serde(default)]
    data_points: Vec<OtlpJsonExponentialHistogramDataPoint>,
    #[serde(default, deserialize_with = "json_num::temporality")]
    aggregation_temporality: i32,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonExponentialHistogramDataPoint {
    #[serde(default)]
    flags: u32,
    #[serde(default)]
    attributes: Vec<OtlpJsonKeyValue>,
    #[serde(default, deserialize_with = "json_num::u64")]
    start_time_unix_nano: u64,
    #[serde(default, deserialize_with = "json_num::u64")]
    time_unix_nano: u64,
    #[serde(default, deserialize_with = "json_num::u64")]
    count: u64,
    #[serde(default, deserialize_with = "json_num::opt_f64")]
    sum: Option<f64>,
    #[serde(default)]
    scale: i32,
    #[serde(default, deserialize_with = "json_num::u64")]
    zero_count: u64,
    #[serde(default)]
    zero_threshold: f64,
    #[serde(default)]
    positive: Option<OtlpJsonBuckets>,
    #[serde(default)]
    negative: Option<OtlpJsonBuckets>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonBuckets {
    #[serde(default)]
    offset: i32,
    #[serde(default, deserialize_with = "json_num::vec_u64")]
    bucket_counts: Vec<u64>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonSummary {
    #[serde(default)]
    data_points: Vec<OtlpJsonSummaryDataPoint>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonSummaryDataPoint {
    #[serde(default)]
    flags: u32,
    #[serde(default)]
    attributes: Vec<OtlpJsonKeyValue>,
    #[serde(default, deserialize_with = "json_num::u64")]
    start_time_unix_nano: u64,
    #[serde(default, deserialize_with = "json_num::u64")]
    time_unix_nano: u64,
    #[serde(default, deserialize_with = "json_num::u64")]
    count: u64,
    #[serde(default, deserialize_with = "json_num::opt_f64")]
    sum: Option<f64>,
    #[serde(default)]
    quantile_values: Vec<OtlpJsonValueAtQuantile>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct OtlpJsonValueAtQuantile {
    #[serde(default)]
    quantile: f64,
    #[serde(default, deserialize_with = "json_num::opt_f64")]
    value: Option<f64>,
}

impl OtlpJsonRequest {
    /// Convert JSON request to proto for unified handling.
    fn into_proto(self) -> otlp::ExportMetricsServiceRequest {
        let resource_metrics = self
            .resource_metrics
            .into_iter()
            .map(|rm| {
                let resource = rm.resource.map(|r| otlp::Resource {
                    attributes: r.attributes.into_iter().map(json_kv_to_proto).collect(),
                    dropped_attributes_count: 0,
                });

                let scope_metrics = rm
                    .scope_metrics
                    .into_iter()
                    .map(|sm| {
                        let scope = sm.scope.map(|s| otlp::InstrumentationScope {
                            name: s.name,
                            version: s.version,
                            attributes: vec![],
                        });

                        let metrics = sm
                            .metrics
                            .into_iter()
                            .map(|m| {
                                let data = if let Some(gauge) = m.gauge {
                                    Some(otlp::metric::Data::Gauge(otlp::Gauge {
                                        data_points: gauge
                                            .data_points
                                            .into_iter()
                                            .map(json_number_dp_to_proto)
                                            .collect(),
                                    }))
                                } else if let Some(sum) = m.sum {
                                    Some(otlp::metric::Data::Sum(otlp::Sum {
                                        data_points: sum
                                            .data_points
                                            .into_iter()
                                            .map(json_number_dp_to_proto)
                                            .collect(),
                                        aggregation_temporality: sum.aggregation_temporality,
                                        is_monotonic: false,
                                    }))
                                } else if let Some(hist) = m.histogram {
                                    Some(otlp::metric::Data::Histogram(otlp::Histogram {
                                        data_points: hist
                                            .data_points
                                            .into_iter()
                                            .map(json_histogram_dp_to_proto)
                                            .collect(),
                                        aggregation_temporality: hist.aggregation_temporality,
                                    }))
                                } else if let Some(exp) = m.exponential_histogram {
                                    Some(otlp::metric::Data::ExponentialHistogram(
                                        otlp::ExponentialHistogram {
                                            data_points: exp
                                                .data_points
                                                .into_iter()
                                                .map(json_exponential_histogram_dp_to_proto)
                                                .collect(),
                                            aggregation_temporality: exp.aggregation_temporality,
                                        },
                                    ))
                                } else if let Some(summary) = m.summary {
                                    Some(otlp::metric::Data::Summary(otlp::Summary {
                                        data_points: summary
                                            .data_points
                                            .into_iter()
                                            .map(json_summary_dp_to_proto)
                                            .collect(),
                                    }))
                                } else {
                                    None
                                };

                                otlp::Metric {
                                    name: m.name,
                                    description: String::new(),
                                    unit: String::new(),
                                    data,
                                }
                            })
                            .collect();

                        otlp::ScopeMetrics { scope, metrics }
                    })
                    .collect();

                otlp::ResourceMetrics {
                    resource,
                    scope_metrics,
                }
            })
            .collect();

        otlp::ExportMetricsServiceRequest { resource_metrics }
    }
}

fn json_kv_to_proto(kv: OtlpJsonKeyValue) -> otlp::KeyValue {
    otlp::KeyValue {
        key: kv.key,
        value: Some(json_value_to_proto(kv.value)),
    }
}

fn json_value_to_proto(value: OtlpJsonAnyValue) -> otlp::AnyValue {
    use base64::Engine;
    use otlp::any_value::Value;
    let value = if let Some(s) = value.string_value {
        Some(Value::StringValue(s))
    } else if let Some(i) = value.int_value {
        Some(Value::IntValue(i))
    } else if let Some(d) = value.double_value {
        Some(Value::DoubleValue(d))
    } else if let Some(b) = value.bool_value {
        Some(Value::BoolValue(b))
    } else if let Some(text) = value.bytes_value {
        // Text that is not base64 still tells one series from another.
        Some(
            base64::engine::general_purpose::STANDARD
                .decode(&text)
                .map_or(Value::StringValue(text), Value::BytesValue),
        )
    } else if let Some(array) = value.array_value {
        Some(Value::ArrayValue(otlp::ArrayValue {
            values: array.values.into_iter().map(json_value_to_proto).collect(),
        }))
    } else {
        value.kvlist_value.map(|map| {
            Value::KvlistValue(otlp::KeyValueList {
                values: map.values.into_iter().map(json_kv_to_proto).collect(),
            })
        })
    };
    otlp::AnyValue { value }
}

fn json_histogram_dp_to_proto(dp: OtlpJsonHistogramDataPoint) -> otlp::HistogramDataPoint {
    otlp::HistogramDataPoint {
        attributes: dp.attributes.into_iter().map(json_kv_to_proto).collect(),
        start_time_unix_nano: dp.start_time_unix_nano,
        time_unix_nano: dp.time_unix_nano,
        count: dp.count,
        sum: dp.sum,
        bucket_counts: dp.bucket_counts,
        explicit_bounds: dp.explicit_bounds,
        flags: dp.flags,
    }
}

fn json_exponential_histogram_dp_to_proto(
    dp: OtlpJsonExponentialHistogramDataPoint,
) -> otlp::ExponentialHistogramDataPoint {
    let buckets = |b: Option<OtlpJsonBuckets>| {
        b.map(|b| otlp::exponential_histogram_data_point::Buckets {
            offset: b.offset,
            bucket_counts: b.bucket_counts,
        })
    };
    otlp::ExponentialHistogramDataPoint {
        attributes: dp.attributes.into_iter().map(json_kv_to_proto).collect(),
        start_time_unix_nano: dp.start_time_unix_nano,
        time_unix_nano: dp.time_unix_nano,
        count: dp.count,
        sum: dp.sum,
        scale: dp.scale,
        zero_count: dp.zero_count,
        positive: buckets(dp.positive),
        negative: buckets(dp.negative),
        flags: dp.flags,
        min: None,
        max: None,
        zero_threshold: dp.zero_threshold,
    }
}

fn json_summary_dp_to_proto(dp: OtlpJsonSummaryDataPoint) -> otlp::SummaryDataPoint {
    otlp::SummaryDataPoint {
        attributes: dp.attributes.into_iter().map(json_kv_to_proto).collect(),
        start_time_unix_nano: dp.start_time_unix_nano,
        time_unix_nano: dp.time_unix_nano,
        count: dp.count,
        sum: dp.sum,
        flags: dp.flags,
        quantile_values: dp
            .quantile_values
            .into_iter()
            .map(|q| otlp::summary_data_point::ValueAtQuantile {
                quantile: q.quantile,
                value: q.value.unwrap_or_default(),
            })
            .collect(),
    }
}

fn json_number_dp_to_proto(dp: OtlpJsonNumberDataPoint) -> otlp::NumberDataPoint {
    let value = if let Some(d) = dp.as_double {
        Some(otlp::number_data_point::Value::AsDouble(d))
    } else {
        dp.as_int.map(otlp::number_data_point::Value::AsInt)
    };

    otlp::NumberDataPoint {
        attributes: dp.attributes.into_iter().map(json_kv_to_proto).collect(),
        start_time_unix_nano: dp.start_time_unix_nano,
        time_unix_nano: dp.time_unix_nano,
        value,
        flags: dp.flags,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_gauge_request(
        metric_name: &str,
        value: f64,
        timestamp_ns: u64,
    ) -> otlp::ExportMetricsServiceRequest {
        otlp::ExportMetricsServiceRequest {
            resource_metrics: vec![otlp::ResourceMetrics {
                resource: Some(otlp::Resource {
                    attributes: vec![otlp::KeyValue {
                        key: "service.name".into(),
                        value: Some(otlp::AnyValue {
                            value: Some(otlp::any_value::Value::StringValue("test-svc".into())),
                        }),
                    }],
                    dropped_attributes_count: 0,
                }),
                scope_metrics: vec![otlp::ScopeMetrics {
                    scope: Some(otlp::InstrumentationScope {
                        name: "test-lib".into(),
                        version: "1.0".into(),
                        attributes: vec![],
                    }),
                    metrics: vec![otlp::Metric {
                        name: metric_name.into(),
                        description: String::new(),
                        unit: String::new(),
                        data: Some(otlp::metric::Data::Gauge(otlp::Gauge {
                            data_points: vec![otlp::NumberDataPoint {
                                attributes: vec![otlp::KeyValue {
                                    key: "host".into(),
                                    value: Some(otlp::AnyValue {
                                        value: Some(otlp::any_value::Value::StringValue(
                                            "srv1".into(),
                                        )),
                                    }),
                                }],
                                start_time_unix_nano: 0,
                                time_unix_nano: timestamp_ns,
                                value: Some(otlp::number_data_point::Value::AsDouble(value)),
                                flags: 0,
                            }],
                        })),
                    }],
                }],
            }],
        }
    }

    #[test]
    fn convert_gauge() {
        let req = make_gauge_request("cpu_usage", 72.5, 1_000_000_000);
        let points = convert_otlp_request(&req).points;

        assert_eq!(points.len(), 1);
        assert_eq!(points[0].series_key().measurement(), "cpu_usage");
        assert_eq!(points[0].timestamp(), 1_000_000_000);
        assert!(matches!(
            points[0].field("gauge"),
            Some(FieldValue::F64(v)) if (*v - 72.5).abs() < f64::EPSILON
        ));
        // Resource attribute → tag
        assert_eq!(points[0].tag("service.name"), Some("test-svc"));
        // Data point attribute → tag
        assert_eq!(points[0].tag("host"), Some("srv1"));
        // Scope tags
        assert_eq!(points[0].tag("otel_scope_name"), Some("test-lib"));
    }

    #[test]
    fn convert_sum() {
        let req = otlp::ExportMetricsServiceRequest {
            resource_metrics: vec![otlp::ResourceMetrics {
                resource: None,
                scope_metrics: vec![otlp::ScopeMetrics {
                    scope: None,
                    metrics: vec![otlp::Metric {
                        name: "requests_total".into(),
                        description: String::new(),
                        unit: String::new(),
                        data: Some(otlp::metric::Data::Sum(otlp::Sum {
                            data_points: vec![otlp::NumberDataPoint {
                                attributes: vec![],
                                start_time_unix_nano: 0,
                                time_unix_nano: 2_000_000_000,
                                value: Some(otlp::number_data_point::Value::AsInt(150)),
                                flags: 0,
                            }],
                            aggregation_temporality: 2,
                            is_monotonic: true,
                        })),
                    }],
                }],
            }],
        };

        let points = convert_otlp_request(&req).points;
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].series_key().measurement(), "requests_total");
        assert!(matches!(
            points[0].field("value"),
            Some(FieldValue::F64(v)) if (*v - 150.0).abs() < f64::EPSILON
        ));
    }

    #[test]
    fn convert_histogram() {
        let req = otlp::ExportMetricsServiceRequest {
            resource_metrics: vec![otlp::ResourceMetrics {
                resource: None,
                scope_metrics: vec![otlp::ScopeMetrics {
                    scope: None,
                    metrics: vec![otlp::Metric {
                        name: "http_duration".into(),
                        description: String::new(),
                        unit: String::new(),
                        data: Some(otlp::metric::Data::Histogram(otlp::Histogram {
                            data_points: vec![otlp::HistogramDataPoint {
                                attributes: vec![],
                                start_time_unix_nano: 0,
                                time_unix_nano: 3_000_000_000,
                                count: 100,
                                sum: Some(50.5),
                                bucket_counts: vec![10, 40, 30, 20],
                                explicit_bounds: vec![0.01, 0.1, 1.0],
                                flags: 0,
                            }],
                            aggregation_temporality: 2,
                        })),
                    }],
                }],
            }],
        };

        let points = convert_otlp_request(&req).points;
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].series_key().measurement(), "http_duration");

        // One histogram column under `value`, not one field per boundary.
        // The metric therefore keeps its own name — `http_duration`, not
        // `http_duration_bucket_0.01` and six siblings — and answers
        // `histogram_quantile` the way a Prometheus user expects.
        let Some(FieldValue::Histogram(h)) = points[0].field("value") else {
            panic!("expected a histogram column, got {:?}", points[0].fields());
        };
        assert_eq!(h.schema, chronix_core::histogram::CUSTOM_BUCKETS_SCHEMA);
        assert_eq!(h.custom_values, vec![0.01, 0.1, 1.0]);
        assert_eq!(h.count, 100.0);
        assert!((h.sum - 50.5).abs() < f64::EPSILON);
        // 10 + 40 + 30 + 20, the last being the +Inf overflow.
        assert_eq!(h.positive.len(), 4);
        assert!((h.fraction(f64::NEG_INFINITY, f64::INFINITY) - 1.0).abs() < 1e-12);
    }

    /// An OTLP exponential histogram is stored, not dropped.
    ///
    /// Before the `ExponentialHistogram` arm existed the message decoded to a
    /// `data` of `None` and the whole data point vanished without a word — an
    /// OTel SDK configured for base-2 histograms wrote nothing and got 200 OK.
    #[test]
    fn convert_exponential_histogram() {
        let req = otlp::ExportMetricsServiceRequest {
            resource_metrics: vec![otlp::ResourceMetrics {
                resource: None,
                scope_metrics: vec![otlp::ScopeMetrics {
                    scope: None,
                    metrics: vec![otlp::Metric {
                        name: "rpc_latency".into(),
                        description: String::new(),
                        unit: String::new(),
                        data: Some(otlp::metric::Data::ExponentialHistogram(
                            otlp::ExponentialHistogram {
                                data_points: vec![otlp::ExponentialHistogramDataPoint {
                                    attributes: vec![],
                                    start_time_unix_nano: 0,
                                    time_unix_nano: 5_000_000_000,
                                    count: 4,
                                    sum: Some(12.0),
                                    scale: 0,
                                    zero_count: 1,
                                    // OTLP index 1 covers (2, 4]; index 2 covers (4, 8].
                                    positive: Some(
                                        otlp::exponential_histogram_data_point::Buckets {
                                            offset: 1,
                                            bucket_counts: vec![2, 1],
                                        },
                                    ),
                                    negative: None,
                                    flags: 0,
                                    min: None,
                                    max: None,
                                    zero_threshold: 0.5,
                                }],
                                aggregation_temporality: 2,
                            },
                        )),
                    }],
                }],
            }],
        };

        let points = convert_otlp_request(&req).points;
        assert_eq!(points.len(), 1);
        let Some(FieldValue::Histogram(h)) = points[0].field("value") else {
            panic!("expected a histogram column");
        };
        assert_eq!(h.schema, 0);
        assert_eq!(h.zero_count, 1.0);
        assert_eq!(h.zero_threshold, 0.5);
        assert_eq!(h.count, 4.0);
        // OTLP index 1 is Prometheus index 2, whose bounds are (2, 4].
        assert_eq!(h.positive[0].index, 2);
        assert_eq!(h.bucket_bounds(2, false), (2.0, 4.0));
        assert_eq!(h.positive[1].index, 3);
        assert_eq!(h.bucket_bounds(3, false), (4.0, 8.0));
    }

    #[test]
    fn convert_summary() {
        let req = otlp::ExportMetricsServiceRequest {
            resource_metrics: vec![otlp::ResourceMetrics {
                resource: None,
                scope_metrics: vec![otlp::ScopeMetrics {
                    scope: None,
                    metrics: vec![otlp::Metric {
                        name: "rpc_duration".into(),
                        description: String::new(),
                        unit: String::new(),
                        data: Some(otlp::metric::Data::Summary(otlp::Summary {
                            data_points: vec![otlp::SummaryDataPoint {
                                attributes: vec![],
                                start_time_unix_nano: 0,
                                time_unix_nano: 4_000_000_000,
                                count: 200,
                                flags: 0,
                                sum: Some(100.0),
                                quantile_values: vec![
                                    otlp::summary_data_point::ValueAtQuantile {
                                        quantile: 0.5,
                                        value: 0.4,
                                    },
                                    otlp::summary_data_point::ValueAtQuantile {
                                        quantile: 0.99,
                                        value: 1.2,
                                    },
                                ],
                            }],
                        })),
                    }],
                }],
            }],
        };

        let points = convert_otlp_request(&req).points;
        assert_eq!(points.len(), 1);
        assert!(matches!(
            points[0].field("quantile_0.5"),
            Some(FieldValue::F64(v)) if (*v - 0.4).abs() < f64::EPSILON
        ));
        assert!(matches!(
            points[0].field("quantile_0.99"),
            Some(FieldValue::F64(v)) if (*v - 1.2).abs() < f64::EPSILON
        ));
    }

    #[test]
    fn convert_json_gauge() {
        let json = r#"{
            "resourceMetrics": [{
                "resource": {
                    "attributes": [{
                        "key": "service.name",
                        "value": {"stringValue": "my-app"}
                    }]
                },
                "scopeMetrics": [{
                    "scope": {"name": "my-lib", "version": "1.0"},
                    "metrics": [{
                        "name": "cpu_temp",
                        "gauge": {
                            "dataPoints": [{
                                "attributes": [],
                                "timeUnixNano": 5000000000,
                                "asDouble": 65.3
                            }]
                        }
                    }]
                }]
            }]
        }"#;

        let json_req: OtlpJsonRequest = serde_json::from_str(json).unwrap();
        let proto = json_req.into_proto();
        let points = convert_otlp_request(&proto).points;

        assert_eq!(points.len(), 1);
        assert_eq!(points[0].series_key().measurement(), "cpu_temp");
        assert_eq!(points[0].tag("service.name"), Some("my-app"));
        assert!(matches!(
            points[0].field("gauge"),
            Some(FieldValue::F64(v)) if (*v - 65.3).abs() < f64::EPSILON
        ));
    }

    #[test]
    fn empty_request_produces_no_points() {
        let req = otlp::ExportMetricsServiceRequest {
            resource_metrics: vec![],
        };
        let points = convert_otlp_request(&req).points;
        assert!(points.is_empty());
    }

    fn json(text: &str) -> Converted {
        let request: OtlpJsonRequest = serde_json::from_str(text).unwrap();
        convert_otlp_request(&request.into_proto())
    }

    fn metric(name: &str, body: &str) -> String {
        format!(
            r#"{{"resourceMetrics":[{{"scopeMetrics":[{{"metrics":[{{"name":"{name}",{body}}}]}}]}}]}}"#
        )
    }

    /// Each was written: a delta as a running total, a point without a value
    /// as 0.0, one without a time in 1970.
    #[test]
    fn a_point_that_cannot_be_stored_as_sent_is_refused_and_counted() {
        let good = r#"{"timeUnixNano":"7","asInt":"5"}"#;
        for (body, refused, why) in [
            (
                format!(r#""sum":{{"aggregationTemporality":1,"dataPoints":[{good},{good}]}}"#),
                2,
                "delta",
            ),
            (
                r#""gauge":{"dataPoints":[{"timeUnixNano":"7"}]}"#.into(),
                1,
                "no value",
            ),
            (
                r#""gauge":{"dataPoints":[{"asDouble":1}]}"#.into(),
                1,
                "time_unix_nano",
            ),
        ] {
            let got = json(&metric("m", &body));
            assert!(got.points.is_empty(), "{body}: {:?}", got.points);
            assert_eq!(got.rejected, refused, "{body}");
            assert!(
                got.reason.as_ref().unwrap().contains(why),
                "{:?}",
                got.reason
            );
        }
        // One bad point leaves its neighbours alone.
        let got = json(&metric(
            "m",
            &format!(
                r#""sum":{{"aggregationTemporality":2,"dataPoints":[{good},{{"timeUnixNano":"8"}}]}}"#
            ),
        ));
        assert_eq!((got.points.len(), got.rejected), (1, 1));
    }

    #[test]
    fn a_point_flagged_as_unrecorded_is_neither_stored_nor_refused() {
        let got = json(&metric(
            "m",
            r#""gauge":{"dataPoints":[{"timeUnixNano":"7","flags":1}]}"#,
        ));
        assert_eq!((got.points.len(), got.rejected), (0, 0));
    }

    /// Two series that differ only in an array attribute were one.
    #[test]
    fn a_structured_attribute_becomes_its_json() {
        let got = json(&metric(
            "m",
            r#""gauge":{"dataPoints":[{"timeUnixNano":"7","asDouble":"1.5","attributes":[
                {"key":"args","value":{"arrayValue":{"values":[{"stringValue":"a"},{"intValue":"2"}]}}},
                {"key":"ratio","value":{"doubleValue":2.0}},
                {"key":"raw","value":{"bytesValue":"/w=="}}]}]}"#,
        ));
        assert_eq!(got.points[0].tag("args"), Some(r#"["a",2]"#));
        assert_eq!(got.points[0].tag("ratio"), Some("2"));
        assert_eq!(got.points[0].tag("raw"), Some("ff"));
    }

    #[test]
    fn a_number_that_does_not_fit_is_an_error_not_a_zero() {
        for value in [r#""asInt":"9223372036854775808""#, r#""asInt":"x""#] {
            let text = metric(
                "m",
                &format!(r#""gauge":{{"dataPoints":[{{"timeUnixNano":"7",{value}}}]}}"#),
            );
            assert!(
                serde_json::from_str::<OtlpJsonRequest>(&text).is_err(),
                "{value}"
            );
        }
        let nan = metric(
            "m",
            r#""gauge":{"dataPoints":[{"timeUnixNano":"7","asDouble":"NaN"}]}"#,
        );
        assert!(json(&nan).points.is_empty());
    }
}
