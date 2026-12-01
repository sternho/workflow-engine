//! `{{...}}` placeholders in unit params, filled from the run's context.
//!
//! | Placeholder              | Value                                           |
//! |--------------------------|-------------------------------------------------|
//! | `{{request.a.b}}`        | `request` of the run, path `a.b`                |
//! | `{{data.a}}`             | `data` written by earlier units                 |
//! | `{{workflow}}`           | the workflow's name                             |
//! | `{{env.WORKFLOW_SECRET_X}}` | an environment variable; only names starting with `WORKFLOW_SECRET_` |
//!
//! A string that is exactly one placeholder becomes that value with its type
//! (a number stays a number, an object stays an object). Placeholders inside
//! longer strings are written as text. A placeholder that finds nothing is an
//! error, so a typo does not silently send `null`.
//!
//! Environment variables are limited to the `WORKFLOW_SECRET_` prefix because
//! workflows can be edited over the API: without it, a workflow could send
//! any of the server's settings (database passwords...) to any URL.

use serde_json::{Map, Value};

use super::Context;

/// Only environment variables with this prefix can be used in templates.
pub const SECRET_ENV_PREFIX: &str = "WORKFLOW_SECRET_";

/// Fills every placeholder in `template` (strings, inside arrays and objects;
/// object keys too).
pub fn render(template: &Value, ctx: &Context) -> anyhow::Result<Value> {
    Ok(match template {
        Value::String(s) => render_string(s, ctx)?,
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|v| render(v, ctx))
                .collect::<anyhow::Result<_>>()?,
        ),
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                out.insert(render_text(k, ctx)?, render(v, ctx)?);
            }
            Value::Object(out)
        }
        other => other.clone(),
    })
}

/// Fills placeholders and always returns text (for URLs and headers).
pub fn render_text(template: &str, ctx: &Context) -> anyhow::Result<String> {
    let mut out = String::new();
    let mut rest = template;
    while let Some(start) = rest.find("{{") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after
            .find("}}")
            .ok_or_else(|| anyhow::anyhow!("unclosed `{{{{` in `{template}`"))?;
        out.push_str(&as_text(&lookup(after[..end].trim(), ctx)?));
        rest = &after[end + 2..];
    }
    out.push_str(rest);
    Ok(out)
}

fn render_string(s: &str, ctx: &Context) -> anyhow::Result<Value> {
    let trimmed = s.trim();
    if let Some(inner) = trimmed
        .strip_prefix("{{")
        .and_then(|t| t.strip_suffix("}}"))
    {
        if !inner.contains("{{") && !inner.contains("}}") {
            return lookup(inner.trim(), ctx);
        }
    }
    render_text(s, ctx).map(Value::String)
}

fn lookup(path: &str, ctx: &Context) -> anyhow::Result<Value> {
    let missing = || anyhow::anyhow!("placeholder `{{{{{path}}}}}` has no value");
    let mut parts = path.split('.');
    let root = parts.next().unwrap_or_default();
    let mut value = match root {
        "request" => ctx.request.clone(),
        "data" => Value::Object(ctx.data.clone()),
        "workflow" => Value::String(ctx.workflow.clone()),
        "env" => {
            let name = parts.next().ok_or_else(missing)?;
            if !name.starts_with(SECRET_ENV_PREFIX) {
                anyhow::bail!(
                    "placeholder `{{{{{path}}}}}`: only environment variables starting with \
                     {SECRET_ENV_PREFIX} can be used"
                );
            }
            if parts.next().is_some() {
                return Err(missing());
            }
            return std::env::var(name)
                .map(Value::String)
                .map_err(|_| anyhow::anyhow!("environment variable {name} is not set"));
        }
        _ => anyhow::bail!(
            "placeholder `{{{{{path}}}}}` must start with request., data., env. or be workflow"
        ),
    };
    for part in parts {
        value = match value {
            Value::Object(mut map) => map.remove(part).ok_or_else(missing)?,
            Value::Array(mut items) => {
                let i: usize = part.parse().map_err(|_| missing())?;
                if i < items.len() {
                    items.swap_remove(i)
                } else {
                    return Err(missing());
                }
            }
            _ => return Err(missing()),
        };
    }
    // An explicit `null` in the data is a value, so it is kept.
    Ok(value)
}

fn as_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ctx() -> Context {
        let mut ctx = Context::new(
            "wf",
            json!({ "id": 7, "customer": { "name": "Ann" }, "items": [10, 20] }),
        );
        ctx.set("status", "approved");
        ctx
    }

    #[test]
    fn keeps_types_for_whole_placeholders_and_builds_text_otherwise() {
        let out = render(
            &json!({
                "id": "{{request.id}}",
                "who": "{{ request.customer }}",
                "second": "{{request.items.1}}",
                "line": "order {{request.id}} is {{data.status}} by {{request.customer.name}}",
                "wf": "{{workflow}}",
                "{{data.status}}_at": 1,
                "plain": [true, null, "x"]
            }),
            &ctx(),
        )
        .unwrap();
        assert_eq!(
            out,
            json!({
                "id": 7,
                "who": { "name": "Ann" },
                "second": 20,
                "line": "order 7 is approved by Ann",
                "wf": "wf",
                "approved_at": 1,
                "plain": [true, null, "x"]
            })
        );
    }

    #[test]
    fn missing_values_and_bad_placeholders_are_errors() {
        let c = ctx();
        for (t, msg) in [
            ("{{request.nope}}", "has no value"),
            ("{{request.items.9}}", "has no value"),
            ("{{data.status.deep}}", "has no value"),
            ("{{other.x}}", "must start with"),
            ("x {{request.id", "unclosed"),
            (
                "{{env.HOME}}",
                "only environment variables starting with WORKFLOW_SECRET_",
            ),
            ("{{env.WORKFLOW_SECRET_SURELY_NOT_SET_42}}", "is not set"),
        ] {
            let err = render(&json!(t), &c).unwrap_err().to_string();
            assert!(err.contains(msg), "{t}: {err}");
        }
    }

    #[test]
    fn reads_secret_environment_variables() {
        std::env::set_var("WORKFLOW_SECRET_TEMPLATE_TEST", "s3cret");
        assert_eq!(
            render_text("Bearer {{env.WORKFLOW_SECRET_TEMPLATE_TEST}}", &ctx()).unwrap(),
            "Bearer s3cret"
        );
    }
}
