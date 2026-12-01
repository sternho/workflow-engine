use axum::http::{header, HeaderName, HeaderValue, Method};
use tower_http::cors::{AllowOrigin, Any, CorsLayer};

/// CORS for browsers on other origins, such as a separately hosted UI.
///
/// `origins` is a comma-separated list (`https://ui.example.com,http://localhost:5173`)
/// or `*` for any origin. Returns `None` for an empty list: no CORS headers,
/// so browsers only allow same-origin calls.
pub fn cors_layer(origins: &str) -> anyhow::Result<Option<CorsLayer>> {
    let origins: Vec<&str> = origins
        .split(',')
        .map(str::trim)
        .filter(|o| !o.is_empty())
        .collect();
    let allow_origin = match origins.as_slice() {
        [] => return Ok(None),
        ["*"] => AllowOrigin::from(Any),
        list => AllowOrigin::list(
            list.iter()
                .map(|o| {
                    HeaderValue::from_str(o)
                        .map_err(|_| anyhow::anyhow!("invalid CORS origin `{o}`"))
                })
                .collect::<anyhow::Result<Vec<_>>>()?,
        ),
    };
    Ok(Some(
        CorsLayer::new()
            .allow_origin(allow_origin)
            .allow_methods([Method::GET, Method::POST, Method::PUT, Method::DELETE])
            .allow_headers([
                header::CONTENT_TYPE,
                header::AUTHORIZATION,
                HeaderName::from_static("traceparent"),
            ]),
    ))
}
