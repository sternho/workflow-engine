use serde::Deserialize;
use serde_json::Value;
use utoipa::ToSchema;

/// Body of `POST /run`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(example = json!({
    "workflow": "order_approval",
    "request": { "customer_id": "c1", "amount": 2500 }
}))]
pub struct RunRequest {
    /// Name of the workflow to run, as defined in the config file.
    pub workflow: String,
    /// The request object handed to the workflow. Units read it as
    /// `ctx.request`. Optional; defaults to `null`.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub request: Value,
}
