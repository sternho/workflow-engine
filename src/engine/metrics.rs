use opentelemetry::{
    global,
    metrics::{Counter, Histogram},
};

use crate::telemetry::SERVICE_NAME;

/// OpenTelemetry instruments. They do nothing unless a meter provider has
/// been installed (see [`crate::telemetry`]).
pub(super) struct Metrics {
    pub(super) runs: Counter<u64>,
    pub(super) run_duration: Histogram<f64>,
    pub(super) unit_duration: Histogram<f64>,
}

impl Metrics {
    pub(super) fn new() -> Self {
        let meter = global::meter(SERVICE_NAME);
        Self {
            runs: meter
                .u64_counter("workflow.runs")
                .with_description("Workflow runs, by workflow and result")
                .build(),
            run_duration: meter
                .f64_histogram("workflow.run.duration")
                .with_description("Duration of a workflow run")
                .with_unit("ms")
                .build(),
            unit_duration: meter
                .f64_histogram("workflow.unit.duration")
                .with_description("Time spent in one unit's run + next")
                .with_unit("ms")
                .build(),
        }
    }
}
