//! One span per request, joined to the caller's trace.
//!
//! A request that carries a W3C [Trace Context](https://www.w3.org/TR/trace-context/)
//! `traceparent` header continues that trace, so a query appears inside the
//! trace of the dashboard or service that sent it. A malformed header is
//! ignored and the request starts a trace of its own.
//!
//! The caller's *sampled* flag is not followed: `[tracing.otlp] sampling`
//! alone decides what is exported, so no client can raise its cost.

use std::time::Duration;

use axum::Router;
use axum::extract::MatchedPath;
use axum::http::{Request, Response};
use tower_http::trace::TraceLayer;
use tracing::Span;

/// Give every HTTP request of `router` a span named `METHOD /route/{pattern}`.
///
/// The pattern and not the URL: a query string can hold data, and a name per
/// URL cannot be grouped.
pub fn trace_http<S: Clone + Send + Sync + 'static>(router: Router<S>) -> Router<S> {
    router.layer(
        TraceLayer::new_for_http()
            .make_span_with(|request: &Request<_>| {
                let route = request
                    .extensions()
                    .get::<MatchedPath>()
                    .map_or("unmatched", MatchedPath::as_str);
                let span = server_span(&format!("{} {route}", request.method()), request);
                attribute(&span, "http.request.method", request.method().to_string());
                attribute(&span, "http.route", route.to_owned());
                span
            })
            .on_response(|response: &Response<_>, _latency: Duration, span: &Span| {
                let status = response.status();
                attribute(
                    span,
                    "http.response.status_code",
                    i64::from(status.as_u16()),
                );
                if status.is_server_error() {
                    span.record("otel.status_code", "ERROR");
                }
            }),
    )
}

/// The span of one gRPC or Flight SQL call, named `package.Service/Method`.
pub fn rpc_span<B>(request: &Request<B>) -> Span {
    let method = request.uri().path().trim_start_matches('/');
    let span = server_span(method, request);
    attribute(&span, "rpc.system.name", "grpc");
    attribute(&span, "rpc.method", method.to_owned());
    span
}

fn server_span<B>(name: &str, request: &Request<B>) -> Span {
    let span = tracing::info_span!(
        "request",
        otel.name = name,
        otel.kind = "server",
        otel.status_code = tracing::field::Empty,
    );
    join_caller(&span, request.headers());
    span
}

#[cfg(feature = "otlp")]
fn join_caller(span: &Span, headers: &axum::http::HeaderMap) {
    use opentelemetry::propagation::{Extractor, TextMapPropagator};
    use opentelemetry_sdk::propagation::TraceContextPropagator;
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    struct Headers<'a>(&'a axum::http::HeaderMap);
    impl Extractor for Headers<'_> {
        fn get(&self, key: &str) -> Option<&str> {
            self.0.get(key)?.to_str().ok()
        }
        fn keys(&self) -> Vec<&str> {
            self.0.keys().map(axum::http::HeaderName::as_str).collect()
        }
    }

    if headers.contains_key("traceparent") {
        let caller = TraceContextPropagator::new().extract(&Headers(headers));
        // Fails only when nothing exports spans.
        let _ = span.set_parent(caller);
    }
}

#[cfg(not(feature = "otlp"))]
fn join_caller(_span: &Span, _headers: &axum::http::HeaderMap) {}

/// An attribute for the exported span. It stays out of the log lines, which
/// repeat every field of the span they are written in.
#[cfg(feature = "otlp")]
fn attribute(span: &Span, key: &'static str, value: impl Into<opentelemetry::Value>) {
    tracing_opentelemetry::OpenTelemetrySpanExt::set_attribute(span, key, value);
}

#[cfg(not(feature = "otlp"))]
fn attribute<V>(_span: &Span, _key: &'static str, _value: V) {}

#[cfg(all(test, feature = "otlp"))]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::otel::config::{OtlpConfig, SamplingStrategy};
    use axum::body::Body;
    use axum::routing::get;
    use opentelemetry::trace::{TraceContextExt, TraceId, TracerProvider};
    use tower::ServiceExt;
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    use tracing_subscriber::layer::SubscriberExt;

    const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

    fn exporting() -> tracing::subscriber::DefaultGuard {
        exporting_with(SamplingStrategy::AlwaysOn)
    }

    fn exporting_with(sampling: SamplingStrategy) -> tracing::subscriber::DefaultGuard {
        let sampler = crate::otel::init::sampler(&OtlpConfig {
            sampling,
            always_sample_errors: false,
            ..OtlpConfig::default()
        });
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_sampler(sampler)
            .build();
        let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("test"));
        tracing::subscriber::set_default(tracing_subscriber::registry().with(layer))
    }

    fn trace_of(span: &Span) -> TraceId {
        span.context().span().span_context().trace_id()
    }

    fn request(traceparent: Option<&str>) -> Request<Body> {
        let mut request = Request::builder().uri("/item/7?secret=1");
        if let Some(value) = traceparent {
            request = request.header("traceparent", value);
        }
        request.body(Body::empty()).unwrap()
    }

    #[tokio::test]
    async fn an_http_request_continues_the_callers_trace() {
        let _guard = exporting();
        let app = trace_http(Router::new().route(
            "/item/{id}",
            get(|| async { trace_of(&Span::current()).to_string() }),
        ));
        let trace = async |traceparent: Option<&str>| {
            let response = app.clone().oneshot(request(traceparent)).await.unwrap();
            let body = axum::body::to_bytes(response.into_body(), 64).await;
            String::from_utf8(body.unwrap().to_vec()).unwrap()
        };
        for sampled in ["00", "01"] {
            let header = format!("00-{TRACE}-00f067aa0ba902b7-{sampled}");
            assert_eq!(trace(Some(&header)).await, TRACE);
        }
        for bad in [None, Some("not-valid"), Some("00-zz-00f067aa0ba902b7-01")] {
            let own = trace(bad).await;
            assert_ne!(own, TRACE);
            assert_ne!(own, TraceId::INVALID.to_string());
        }
    }

    #[test]
    fn the_caller_does_not_decide_what_is_exported() {
        let _guard = exporting_with(SamplingStrategy::AlwaysOff);
        let header = format!("00-{TRACE}-00f067aa0ba902b7-01");
        let span = rpc_span(&request(Some(&header)));
        assert!(!span.context().span().span_context().is_sampled());
    }

    #[test]
    fn a_grpc_call_continues_the_callers_trace() {
        let _guard = exporting();
        let header = format!("00-{TRACE}-00f067aa0ba902b7-01");
        assert_eq!(
            trace_of(&rpc_span(&request(Some(&header)))).to_string(),
            TRACE
        );
        assert_ne!(trace_of(&rpc_span(&request(None))).to_string(), TRACE);
    }
}
