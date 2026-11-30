//! Logging and OpenTelemetry setup.
//!
//! Logs always go to stdout. Traces and metrics are exported over OTLP when
//! an OTLP endpoint is configured with the standard environment variables:
//!
//! | Variable                               | Meaning                                        |
//! |----------------------------------------|------------------------------------------------|
//! | `OTEL_EXPORTER_OTLP_ENDPOINT`          | Collector URL; turns export on                 |
//! | `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`   | Same, traces only                              |
//! | `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`  | Same, metrics only                             |
//! | `OTEL_EXPORTER_OTLP_PROTOCOL`          | `http/protobuf` (default, port 4318) or `grpc` (port 4317) |
//! | `OTEL_EXPORTER_OTLP_HEADERS`           | Extra headers, e.g. auth                       |
//! | `OTEL_SERVICE_NAME`                    | Service name (default `workflow-engine`)       |
//! | `OTEL_RESOURCE_ATTRIBUTES`             | Extra resource attributes                      |
//! | `OTEL_SDK_DISABLED`                    | `true` turns export off                        |

use anyhow::Context as _;
use opentelemetry::{global, trace::TracerProvider as _};
use opentelemetry_otlp::{MetricExporter, SpanExporter};
use opentelemetry_sdk::{
    metrics::SdkMeterProvider, propagation::TraceContextPropagator, trace::SdkTracerProvider,
    Resource,
};
use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _, EnvFilter};

/// Name used for the tracer, the meter and the default service name.
pub const SERVICE_NAME: &str = "workflow-engine";

/// Keeps the OpenTelemetry providers alive. Call [`Telemetry::shutdown`]
/// before exiting so buffered spans and metrics are flushed.
#[must_use]
pub struct Telemetry {
    tracer_provider: Option<SdkTracerProvider>,
    meter_provider: Option<SdkMeterProvider>,
}

impl Telemetry {
    pub fn shutdown(self) {
        if let Some(p) = self.tracer_provider {
            if let Err(e) = p.shutdown() {
                eprintln!("failed to flush traces: {e}");
            }
        }
        if let Some(p) = self.meter_provider {
            if let Err(e) = p.shutdown() {
                eprintln!("failed to flush metrics: {e}");
            }
        }
    }
}

/// Installs the global `tracing` subscriber and, if configured, the OTLP
/// trace and metric exporters. Call once, inside the Tokio runtime.
pub fn init() -> anyhow::Result<Telemetry> {
    // W3C `traceparent` is used to join traces started by the caller.
    global::set_text_map_propagator(TraceContextPropagator::new());

    let disabled = env_is("OTEL_SDK_DISABLED", "true");
    let traces_on = !disabled
        && (env_set("OTEL_EXPORTER_OTLP_ENDPOINT")
            || env_set("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"));
    let metrics_on = !disabled
        && (env_set("OTEL_EXPORTER_OTLP_ENDPOINT")
            || env_set("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"));
    let grpc = env_is("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc");

    let service_name =
        std::env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| SERVICE_NAME.to_string());
    let resource = Resource::builder().with_service_name(service_name).build();

    let tracer_provider = if traces_on {
        let exporter = if grpc {
            SpanExporter::builder().with_tonic().build()
        } else {
            SpanExporter::builder().with_http().build()
        }
        .context("cannot create OTLP span exporter")?;
        let provider = SdkTracerProvider::builder()
            .with_resource(resource.clone())
            .with_batch_exporter(exporter)
            .build();
        global::set_tracer_provider(provider.clone());
        Some(provider)
    } else {
        None
    };

    let meter_provider = if metrics_on {
        let exporter = if grpc {
            MetricExporter::builder().with_tonic().build()
        } else {
            MetricExporter::builder().with_http().build()
        }
        .context("cannot create OTLP metric exporter")?;
        let provider = SdkMeterProvider::builder()
            .with_resource(resource)
            .with_periodic_exporter(exporter)
            .build();
        global::set_meter_provider(provider.clone());
        Some(provider)
    } else {
        None
    };

    let otel_layer = tracer_provider
        .as_ref()
        .map(|p| tracing_opentelemetry::layer().with_tracer(p.tracer(SERVICE_NAME)));

    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with(tracing_subscriber::fmt::layer())
        .with(otel_layer)
        .try_init()
        .context("cannot install tracing subscriber")?;

    tracing::info!(
        traces = traces_on,
        metrics = metrics_on,
        protocol = if grpc { "grpc" } else { "http/protobuf" },
        "OpenTelemetry export"
    );
    Ok(Telemetry {
        tracer_provider,
        meter_provider,
    })
}

fn env_set(name: &str) -> bool {
    std::env::var(name).is_ok_and(|v| !v.trim().is_empty())
}

fn env_is(name: &str, value: &str) -> bool {
    std::env::var(name).is_ok_and(|v| v.trim().eq_ignore_ascii_case(value))
}
