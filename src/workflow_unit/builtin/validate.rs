use async_trait::async_trait;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::workflow_unit::{Context, Transition, WorkflowUnit};

/// Validates the request: required fields, plus per-field rules on type,
/// range, length and allowed values.
///
/// ```yaml
/// validate:
///   type: validate
///   params:
///     required: [customer_id, amount]
///     rules:
///       amount:      { type: number, min: 0 }
///       customer_id: { type: string, min_length: 1, max_length: 64 }
///       currency:    { one_of: [HKD, USD] }
///   routes: { ok: next_step, invalid: reject }
/// ```
///
/// Fields are looked up with [`Context::get`] (`data` first, then `request`).
/// A rule only checks a field that is present; use `required` to make it
/// mandatory.
///
/// Routes: `ok`, `invalid`. On `invalid`, the problems are stored in
/// `data.validation_errors` as `[{ "field": .., "message": .. }]`.
///
/// # Adding your own checks
///
/// Rust has no inheritance, so to "override" `Validate`, write your own unit
/// that holds one, calls [`Validate::errors`], adds its own errors and
/// finishes with [`Validate::record`] and [`Validate::route`]:
///
/// ```no_run
/// use async_trait::async_trait;
/// use workflow_engine::{Context, Transition, Validate, ValidationError, WorkflowUnit};
///
/// struct OrderValidate {
///     base: Validate,
///     max_amount: f64,
/// }
///
/// #[async_trait]
/// impl WorkflowUnit for OrderValidate {
///     async fn run(&self, ctx: &mut Context) -> anyhow::Result<()> {
///         let mut errors = self.base.errors(ctx);
///         if ctx.get("amount").and_then(|v| v.as_f64()) > Some(self.max_amount) {
///             errors.push(ValidationError::new("amount", "is over the limit"));
///         }
///         Validate::record(ctx, &errors);
///         Ok(())
///     }
///
///     async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> {
///         Ok(Validate::route(ctx))
///     }
/// }
/// ```
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Validate {
    /// Fields that must be present and not `null`.
    #[serde(default)]
    pub required: Vec<String>,
    /// Checks per field, in the order they are written.
    #[serde(default)]
    pub rules: IndexMap<String, Rule>,
}

/// The checks for one field. Every check is optional.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    /// The JSON type the value must have.
    #[serde(rename = "type")]
    pub kind: Option<FieldType>,
    /// Smallest allowed number (inclusive).
    pub min: Option<f64>,
    /// Largest allowed number (inclusive).
    pub max: Option<f64>,
    /// Shortest allowed string (in characters) or array.
    pub min_length: Option<usize>,
    /// Longest allowed string (in characters) or array.
    pub max_length: Option<usize>,
    /// The value must equal one of these.
    pub one_of: Option<Vec<Value>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FieldType {
    String,
    Number,
    Integer,
    Boolean,
    Object,
    Array,
}

impl FieldType {
    fn matches(self, value: &Value) -> bool {
        match self {
            FieldType::String => value.is_string(),
            FieldType::Number => value.is_number(),
            FieldType::Integer => value.as_f64().is_some_and(|n| n.fract() == 0.0),
            FieldType::Boolean => value.is_boolean(),
            FieldType::Object => value.is_object(),
            FieldType::Array => value.is_array(),
        }
    }

    fn name(self) -> &'static str {
        match self {
            FieldType::String => "a string",
            FieldType::Number => "a number",
            FieldType::Integer => "an integer",
            FieldType::Boolean => "a boolean",
            FieldType::Object => "an object",
            FieldType::Array => "an array",
        }
    }
}

/// One problem found by [`Validate`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ValidationError {
    pub field: String,
    pub message: String,
}

impl ValidationError {
    pub fn new(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            message: message.into(),
        }
    }
}

/// Where [`Validate`] stores the problems it finds.
const ERRORS_KEY: &str = "validation_errors";

impl Validate {
    /// Every problem with the current request, in the order of `required`,
    /// then `rules`. Empty when the request is valid.
    pub fn errors(&self, ctx: &Context) -> Vec<ValidationError> {
        let present = |field: &str| ctx.get(field).filter(|v| !v.is_null());
        let mut errors: Vec<ValidationError> = self
            .required
            .iter()
            .filter(|f| present(f).is_none())
            .map(|f| ValidationError::new(f.as_str(), "is required"))
            .collect();
        for (field, rule) in &self.rules {
            if let Some(value) = present(field) {
                if let Some(message) = rule.check(value) {
                    errors.push(ValidationError::new(field.as_str(), message));
                }
            }
        }
        errors
    }

    /// Logs `errors` and stores them in `data.validation_errors`. Does
    /// nothing when `errors` is empty.
    pub fn record(ctx: &mut Context, errors: &[ValidationError]) {
        if errors.is_empty() {
            return;
        }
        let list = errors
            .iter()
            .map(|e| format!("{} {}", e.field, e.message))
            .collect::<Vec<_>>()
            .join("; ");
        ctx.warn(format!("validation failed: {list}"));
        ctx.set(
            ERRORS_KEY,
            serde_json::to_value(errors).unwrap_or(Value::Null),
        );
    }

    /// `invalid` if [`record`](Validate::record) stored any errors, else `ok`.
    pub fn route(ctx: &Context) -> Transition {
        Transition::goto(if ctx.data.contains_key(ERRORS_KEY) {
            "invalid"
        } else {
            "ok"
        })
    }
}

impl Rule {
    /// The first check `value` fails, as a message, or `None` if it passes.
    fn check(&self, value: &Value) -> Option<String> {
        if let Some(kind) = self.kind {
            if !kind.matches(value) {
                return Some(format!("must be {}", kind.name()));
            }
        }
        if self.min.is_some() || self.max.is_some() {
            let Some(n) = value.as_f64() else {
                return Some("must be a number".into());
            };
            if let Some(min) = self.min.filter(|&min| n < min) {
                return Some(format!("must be at least {min}"));
            }
            if let Some(max) = self.max.filter(|&max| n > max) {
                return Some(format!("must be at most {max}"));
            }
        }
        if self.min_length.is_some() || self.max_length.is_some() {
            let len = match value {
                Value::String(s) => s.chars().count(),
                Value::Array(a) => a.len(),
                _ => return Some("must be a string or an array".into()),
            };
            if let Some(min) = self.min_length.filter(|&min| len < min) {
                return Some(format!("must have at least {min} characters or items"));
            }
            if let Some(max) = self.max_length.filter(|&max| len > max) {
                return Some(format!("must have at most {max} characters or items"));
            }
        }
        if let Some(allowed) = &self.one_of {
            if !allowed.contains(value) {
                return Some(format!("must be one of {}", Value::Array(allowed.clone())));
            }
        }
        None
    }
}

#[async_trait]
impl WorkflowUnit for Validate {
    async fn run(&self, ctx: &mut Context) -> anyhow::Result<()> {
        let errors = self.errors(ctx);
        Self::record(ctx, &errors);
        Ok(())
    }

    async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> {
        Ok(Self::route(ctx))
    }
}
