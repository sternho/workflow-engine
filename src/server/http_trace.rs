//! A tracing span per HTTP request, joined to the caller's trace.

use axum::{
    body::Body,
    extract::MatchedPath,
    http::{HeaderMap, Request},
    response::Response,
};
use opentelemetry::{global, propagation::Extractor};
use tracing::field::Empty;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

/// One span per HTTP request, joined to the caller's trace if it sent a
/// `traceparent` header.
pub(super) fn make_request_span(req: &Request<Body>) -> tracing::Span {
    let method = req.method().as_str();
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map_or(req.uri().path(), MatchedPath::as_str);
    let span = tracing::info_span!(
        "http.request",
        otel.name = format!("{method} {route}"),
        otel.kind = "server",
        http.request.method = method,
        http.route = route,
        url.path = req.uri().path(),
        http.response.status_code = Empty,
        otel.status_code = Empty,
    );
    let parent = global::get_text_map_propagator(|p| p.extract(&HeaderExtractor(req.headers())));
    // Fails only when no OpenTelemetry layer is installed, which is fine.
    let _ = span.set_parent(parent);
    span
}

pub(super) fn record_response(res: &Response, _latency: std::time::Duration, span: &tracing::Span) {
    // As i64 so OpenTelemetry stores an int, as the semantic conventions ask.
    span.record(
        "http.response.status_code",
        i64::from(res.status().as_u16()),
    );
    if res.status().is_server_error() {
        span.record("otel.status_code", "ERROR");
    }
}

struct HeaderExtractor<'a>(&'a HeaderMap);

impl Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|v| v.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|k| k.as_str()).collect()
    }
}
