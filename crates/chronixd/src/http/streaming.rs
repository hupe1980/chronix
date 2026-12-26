//! The change-event stream over Server-Sent Events.

use axum::extract::State;
use serde::Deserialize;

use super::types::AppState;

// ── CDC SSE stream ─────────────────────────────────────────────────────

/// Query parameters for the CDC SSE stream.
#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct CdcStreamParams {
    /// Comma-separated list of measurements to filter on.
    #[serde(default)]
    pub measurement: Option<String>,
    /// Comma-separated list of event types to filter on
    /// (e.g. `point_written,series_deleted,measurement_dropped`).
    #[serde(default)]
    pub event_type: Option<String>,
}

/// `GET /api/v1/cdc/stream` — real-time CDC event stream via Server-Sent Events.
///
/// Subscribes to the in-process `EventBus` and streams matching CDC events
/// as JSON-encoded SSE data frames. Supports optional filtering via query
/// parameters:
///
/// - `measurement=cpu,mem` — only emit events for these measurements
/// - `event_type=point_written` — only emit these event types
///
/// This is the primary integration point for external consumers that need
/// real-time change notifications without polling.
pub async fn cdc_stream_handler(
    State(state): State<AppState>,
    caller: crate::namespace::Caller,
    axum::extract::Query(params): axum::extract::Query<CdcStreamParams>,
) -> axum::response::Sse<
    impl futures::Stream<Item = Result<axum::response::sse::Event, std::convert::Infallible>>,
> {
    use axum::response::sse::Event;
    use chronix::chronix_streaming::cdc::SubscriptionFilter;

    // Build the filter from query parameters
    let mut filter = SubscriptionFilter::all();

    if let Some(measurements) = &params.measurement {
        for m in measurements
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            filter = filter.measurement(m);
        }
    }

    if let Some(event_types) = &params.event_type {
        for et in event_types
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            filter = filter.event_type(et);
        }
    }

    // The bus carries every tenant's writes, **with their field values**, so
    // an unscoped subscription is a continuous cross-tenant data leak — the
    // worst shape of the missing-scope class, because it needs no query.
    // Events are matched on the namespace tag the write path stamps, and the
    // tag itself is stripped before the event is sent: it is the server's
    // bookkeeping, not the subscriber's data.
    let scope = caller.scope.clone();
    let bus = state.db.event_bus();
    let mut subscription = chronix::chronix_streaming::cdc::FilteredSubscription::new(bus, filter);

    let stream = async_stream::stream! {
        // Loop until the channel closes (bus dropped), then end the stream.
        while let Some(event) = subscription.recv().await {
            let Some(event) = scope_cdc_event(event, scope.as_deref()) else {
                continue;
            };
            match serde_json::to_string(&event) {
                Ok(json) => {
                    let sse_event = Event::default()
                        .event(event.event_type())
                        .data(json);
                    yield Ok(sse_event);
                }
                Err(e) => {
                    tracing::warn!(error = %e, "CDC SSE: failed to serialize event");
                }
            }
        }
    };

    metrics::counter!("chronix_cdc_sse_connections_total").increment(1);

    axum::response::Sse::new(stream).keep_alive(
        axum::response::sse::KeepAlive::new()
            .interval(std::time::Duration::from_secs(15))
            .text("keepalive"),
    )
}

/// Keep an event only if it belongs to `scope`, and strip the namespace tag
/// from what the subscriber sees.
///
/// `None` means single-tenant, where every event belongs to the one tenant
/// and the tag is absent anyway.
fn scope_cdc_event(
    mut event: chronix::chronix_streaming::cdc::CdcEvent,
    scope: Option<&str>,
) -> Option<chronix::chronix_streaming::cdc::CdcEvent> {
    use chronix::chronix_streaming::cdc::CdcEvent;
    let Some(ns) = scope else {
        return Some(event);
    };
    let tags = match &mut event {
        CdcEvent::PointWritten { tags, .. } | CdcEvent::SeriesDeleted { tags, .. } => tags,
        // A measurement drop names no series, so it carries no tag to match
        // on. Under multi-tenancy a "drop" is a scoped delete, which arrives
        // as `SeriesDeleted`, so this variant is not reachable from a
        // tenant's action — and forwarding it would leak the fact that
        // another tenant dropped something.
        CdcEvent::MeasurementDropped { .. } => return None,
    };
    if tags
        .get(crate::namespace::NAMESPACE_TAG)
        .map(String::as_str)
        != Some(ns)
    {
        return None;
    }
    tags.remove(crate::namespace::NAMESPACE_TAG);
    Some(event)
}
