//! Checks the metrics sent to OpenTelemetry, using an in-memory exporter.

use opentelemetry::global;
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use serde_json::{json, Value};
use workflow_engine::{Engine, EngineConfig, Registry};

#[tokio::test]
async fn run_metrics_are_recorded() {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(exporter.clone()).build())
        .build();
    global::set_meter_provider(provider.clone());

    // Instruments are created with the engine, after the provider is set.
    let cfg = EngineConfig::from_file("config/workflows.yaml").unwrap();
    let engine = Engine::new(&cfg, &Registry::with_builtins()).unwrap();
    engine
        .run("order_approval", json!({"customer_id": "c", "amount": 1}))
        .await
        .unwrap();
    let _ = engine.run("nope", Value::Null).await;

    provider.force_flush().unwrap();
    let dump = format!("{:?}", exporter.get_finished_metrics().unwrap());
    for name in [
        "workflow.runs",
        "workflow.run.duration",
        "workflow.unit.duration",
    ] {
        assert!(dump.contains(name), "{name} missing");
    }
    // Run counts carry the workflow name and the result.
    assert!(dump.contains("\"order_approval\""));
    assert!(dump.contains("\"output\""));
    // Unknown workflow names are not recorded.
    assert!(!dump.contains("\"nope\""));
}
