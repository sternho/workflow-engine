use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Context as _;
use async_trait::async_trait;
use indexmap::IndexMap;
use opentelemetry::{global, propagation::Injector};
use reqwest::{
    header::{HeaderMap, HeaderName, HeaderValue},
    Method, Url,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

use crate::workflow_unit::{template, Context, Transition, WorkflowUnit};

/// Calls an HTTP endpoint, by default with a JSON `POST`.
///
/// ```yaml
/// notify_partner:
///   type: http_request
///   params:
///     url: "https://partner.example.com/orders/{{request.order_id}}"
///     method: POST                     # GET, POST, PUT, PATCH or DELETE
///     headers: { x-api-key: "{{env.WORKFLOW_SECRET_PARTNER_KEY}}" }
///     body: { amount: "{{request.amount}}", status: "{{data.status}}" }
///     timeout_ms: 5000                 # per attempt (default 10000)
///     retries: 2                       # on connection errors and 5xx (default 0)
///     save_as: partner_response        # data key for the result (default http_response)
///   routes: { ok: next_step, error: handle_failure }
/// ```
///
/// `url`, `headers` and `body` may use `{{...}}` placeholders, see
/// [`template`](crate::workflow_unit::template).
///
/// Routes: `ok` for a 2xx answer; `error` for any other status, a connection
/// error or a timeout. Either way `data.<save_as>` holds
/// `{ ok, status, body, attempts, duration_ms }`, plus `error` when there was
/// no answer. `body` is the parsed JSON, or text when the answer is not JSON.
///
/// The unit fails the run (instead of routing to `error`) only when its own
/// params are wrong: a placeholder without a value, an invalid URL, or a host
/// that `HTTP_UNIT_ALLOWED_HOSTS` does not allow.
pub struct HttpRequest {
    params: HttpRequestParams,
    method: Method,
    client: reqwest::Client,
    policy: Arc<HttpPolicy>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpRequestParams {
    pub url: String,
    #[serde(default = "default_method")]
    pub method: String,
    #[serde(default)]
    pub headers: IndexMap<String, String>,
    #[serde(default)]
    pub body: Option<Value>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub retries: u32,
    #[serde(default = "default_retry_backoff_ms")]
    pub retry_backoff_ms: u64,
    #[serde(default = "default_save_as")]
    pub save_as: String,
}

fn default_method() -> String {
    "POST".into()
}
fn default_timeout_ms() -> u64 {
    10_000
}
fn default_retry_backoff_ms() -> u64 {
    200
}
fn default_save_as() -> String {
    "http_response".into()
}

const MAX_RETRIES: u32 = 5;
const MAX_TIMEOUT_MS: u64 = 300_000;
const MAX_REDIRECTS: usize = 5;

/// Server-wide limits for `http_request` units.
#[derive(Debug, Clone)]
pub struct HttpPolicy {
    /// Hosts units may call; `None` allows any. `*.example.com` allows
    /// `example.com` and its subdomains.
    pub allowed_hosts: Option<Vec<String>>,
    /// Larger answers are treated as errors.
    pub max_response_bytes: usize,
}

impl Default for HttpPolicy {
    fn default() -> Self {
        Self {
            allowed_hosts: None,
            max_response_bytes: 1024 * 1024,
        }
    }
}

impl HttpPolicy {
    /// `HTTP_UNIT_ALLOWED_HOSTS`: comma-separated hosts, e.g.
    /// `api.partner.com,*.internal.example.com`. Unset allows any host.
    pub fn from_env() -> Self {
        let allowed_hosts = std::env::var("HTTP_UNIT_ALLOWED_HOSTS").ok().map(|v| {
            v.split(',')
                .map(|h| h.trim().to_ascii_lowercase())
                .filter(|h| !h.is_empty())
                .collect::<Vec<_>>()
        });
        Self {
            allowed_hosts,
            ..Self::default()
        }
    }

    pub fn allows(&self, url: &Url) -> bool {
        let Some(list) = &self.allowed_hosts else {
            return true;
        };
        let Some(host) = url.host_str().map(str::to_ascii_lowercase) else {
            return false;
        };
        list.iter().any(|allowed| match allowed.strip_prefix("*.") {
            Some(domain) => host == domain || host.ends_with(&format!(".{domain}")),
            None => &host == allowed,
        })
    }

    fn check(&self, url: &Url) -> anyhow::Result<()> {
        if !matches!(url.scheme(), "http" | "https") {
            anyhow::bail!("url must be http or https, not `{}`", url.scheme());
        }
        if !self.allows(url) {
            anyhow::bail!(
                "host `{}` is not in HTTP_UNIT_ALLOWED_HOSTS",
                url.host_str().unwrap_or_default()
            );
        }
        Ok(())
    }

    /// One HTTP client for all units: connection pooling, and redirects
    /// only to allowed hosts.
    pub fn client(self: &Arc<Self>) -> anyhow::Result<reqwest::Client> {
        let policy = self.clone();
        reqwest::Client::builder()
            .user_agent(concat!("workflow-engine/", env!("CARGO_PKG_VERSION")))
            .redirect(reqwest::redirect::Policy::custom(move |attempt| {
                if attempt.previous().len() >= MAX_REDIRECTS {
                    attempt.error("too many redirects")
                } else if policy.allows(attempt.url()) {
                    attempt.follow()
                } else {
                    let host = attempt.url().host_str().unwrap_or_default().to_string();
                    attempt.error(format!(
                        "redirect to host `{host}` is not in HTTP_UNIT_ALLOWED_HOSTS"
                    ))
                }
            }))
            .build()
            .context("cannot create HTTP client")
    }
}

impl HttpRequest {
    /// Checks the params as far as possible before any run: method, limits,
    /// and the URL when it has no placeholders.
    pub fn new(
        params: HttpRequestParams,
        client: reqwest::Client,
        policy: Arc<HttpPolicy>,
    ) -> anyhow::Result<Self> {
        let method = match params.method.to_ascii_uppercase().as_str() {
            m @ ("GET" | "POST" | "PUT" | "PATCH" | "DELETE") => Method::from_bytes(m.as_bytes())?,
            other => anyhow::bail!("method must be GET, POST, PUT, PATCH or DELETE, not `{other}`"),
        };
        if params.retries > MAX_RETRIES {
            anyhow::bail!("retries must be at most {MAX_RETRIES}");
        }
        if params.timeout_ms == 0 || params.timeout_ms > MAX_TIMEOUT_MS {
            anyhow::bail!("timeout_ms must be between 1 and {MAX_TIMEOUT_MS}");
        }
        if params.save_as.is_empty() {
            anyhow::bail!("save_as must not be empty");
        }
        if !params.url.contains("{{") {
            let url =
                Url::parse(&params.url).with_context(|| format!("invalid url `{}`", params.url))?;
            policy.check(&url)?;
        }
        for name in params.headers.keys() {
            HeaderName::from_bytes(name.as_bytes())
                .with_context(|| format!("invalid header name `{name}`"))?;
        }
        Ok(Self {
            params,
            method,
            client,
            policy,
        })
    }

    fn build_request(&self, ctx: &Context) -> anyhow::Result<(Url, HeaderMap, Option<Value>)> {
        let url_text = template::render_text(&self.params.url, ctx)?;
        let url = Url::parse(&url_text).with_context(|| format!("invalid url `{url_text}`"))?;
        self.policy.check(&url)?;

        let mut headers = HeaderMap::new();
        for (name, value) in &self.params.headers {
            let value = template::render_text(value, ctx)?;
            headers.insert(
                HeaderName::from_bytes(name.as_bytes())?,
                HeaderValue::from_str(&value)
                    .with_context(|| format!("header `{name}` has a value that cannot be sent"))?,
            );
        }
        // Carry the trace on, so the called service joins this run's trace.
        let cx = tracing::Span::current().context();
        global::get_text_map_propagator(|p| {
            p.inject_context(&cx, &mut HeaderInjector(&mut headers))
        });

        let body = self
            .params
            .body
            .as_ref()
            .map(|b| template::render(b, ctx))
            .transpose()?;
        Ok((url, headers, body))
    }

    async fn send_once(
        &self,
        url: &Url,
        headers: &HeaderMap,
        body: Option<&Value>,
        timeout: Duration,
    ) -> Result<(u16, Value), String> {
        let mut req = self
            .client
            .request(self.method.clone(), url.clone())
            .headers(headers.clone())
            .timeout(timeout);
        if let Some(body) = body {
            req = req
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.to_string());
        }
        let mut res = req.send().await.map_err(describe_error)?;
        let status = res.status().as_u16();

        let limit = self.policy.max_response_bytes;
        if res.content_length().is_some_and(|n| n as usize > limit) {
            return Err(format!("response larger than {limit} bytes"));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = res.chunk().await.map_err(describe_error)? {
            if bytes.len() + chunk.len() > limit {
                return Err(format!("response larger than {limit} bytes"));
            }
            bytes.extend_from_slice(&chunk);
        }
        let body = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
        };
        Ok((status, body))
    }
}

#[async_trait]
impl WorkflowUnit for HttpRequest {
    async fn run(&self, ctx: &mut Context) -> anyhow::Result<()> {
        let (url, headers, body) = self.build_request(ctx)?;
        // Logged without the query string, which may carry secrets.
        let shown = format!(
            "{} {}{}",
            self.method,
            url.origin().ascii_serialization(),
            url.path()
        );
        let started = Instant::now();
        let mut attempt = 0;

        let (status, body_out, error) = loop {
            attempt += 1;
            let mut timeout = Duration::from_millis(self.params.timeout_ms);
            if let Some(left) = ctx.remaining() {
                if left.is_zero() {
                    ctx.check_deadline()?;
                }
                timeout = timeout.min(left);
            }
            let result = self.send_once(&url, &headers, body.as_ref(), timeout).await;
            let retryable = match &result {
                Ok((status, _)) => *status >= 500,
                Err(_) => true,
            };
            if retryable && attempt <= self.params.retries {
                let wait =
                    Duration::from_millis(self.params.retry_backoff_ms << (attempt - 1).min(10));
                let why = match &result {
                    Ok((s, _)) => format!("status {s}"),
                    Err(e) => e.clone(),
                };
                ctx.warn(format!(
                    "{shown}: {why}; retrying in {} ms",
                    wait.as_millis()
                ));
                tokio::time::sleep(wait).await;
                continue;
            }
            break match result {
                Ok((status, body)) => (Some(status), body, None),
                Err(e) => (None, Value::Null, Some(e)),
            };
        };

        let ok = status.is_some_and(|s| (200..300).contains(&s));
        let duration_ms = crate::engine::millis(started.elapsed());
        match (status, &error) {
            (Some(s), _) if ok => ctx.info(format!("{shown} -> {s} in {duration_ms} ms")),
            (Some(s), _) => ctx.warn(format!("{shown} -> {s} in {duration_ms} ms")),
            (None, Some(e)) => ctx.warn(format!("{shown} failed after {duration_ms} ms: {e}")),
            (None, None) => {}
        }
        let mut result = json!({
            "ok": ok,
            "status": status,
            "body": body_out,
            "attempts": attempt,
            "duration_ms": duration_ms,
        });
        if let Some(e) = error {
            result["error"] = Value::String(e);
        }
        ctx.set(self.params.save_as.clone(), result);
        Ok(())
    }

    async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> {
        let ok = ctx
            .data
            .get(&self.params.save_as)
            .and_then(|r| r.get("ok"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        Ok(Transition::goto(if ok { "ok" } else { "error" }))
    }
}

/// Short, secret-free description of a failed request.
fn describe_error(e: reqwest::Error) -> String {
    let kind = if e.is_timeout() {
        "timed out"
    } else if e.is_connect() {
        "could not connect"
    } else if e.is_redirect() {
        "redirect refused"
    } else if e.is_body() || e.is_decode() {
        "could not read the response"
    } else {
        "request failed"
    };
    // The source chain says why (DNS, refused, TLS...) without the URL.
    let mut cause = String::new();
    let mut source = std::error::Error::source(&e);
    while let Some(s) = source {
        cause = s.to_string();
        source = s.source();
    }
    if cause.is_empty() {
        kind.to_string()
    } else {
        format!("{kind}: {cause}")
    }
}

struct HeaderInjector<'a>(&'a mut HeaderMap);

impl Injector for HeaderInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(key.as_bytes()),
            HeaderValue::from_str(&value),
        ) {
            self.0.insert(name, value);
        }
    }
}
