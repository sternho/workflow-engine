# workflow-engine

A workflow engine written in Rust and run as a web service. Each workflow is a
graph of **units**. The graph is defined in a YAML config file, and each unit
decides at runtime which branch to take next.

## Concepts

### `WorkflowUnit`: the parent "class"

Rust has no class inheritance, so the parent is a trait whose methods all have
default implementations. Override only what you need:

```rust
#[async_trait]
pub trait WorkflowUnit: Send + Sync {
    /// Does the work. Default: nothing.
    async fn run(&self, ctx: &mut Context) -> anyhow::Result<()> { Ok(()) }
    /// Decides where to go next. Default: follow `next` from the config.
    async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> { Ok(Transition::Default) }
}
```

`next` returns a `Transition`:

| Transition        | Meaning                                                          |
|-------------------|------------------------------------------------------------------|
| `Goto("label")`   | Take the branch `label`, which the unit's `routes` maps to a unit |
| `Default`         | Go to the unit's `next`; if there is none, end without output     |
| `Output(value)`   | End the workflow and return `value`                               |
| `End`             | End the workflow and return nothing                               |

The unit picks only a **label** (for example `high` or `low`). The **config**
decides which unit each label leads to. So you can rewire a workflow without
recompiling, and the same unit type can be reused in different workflows.

`Context` holds the request `input`, a `data` map that units use to pass values
along, and the `trace` of the units run so far. Units are built once at startup
and shared by all requests, so per-request state belongs in `Context`.

### Config file

```yaml
workflows:
  order_approval:
    start: validate            # first unit
    max_steps: 100             # optional loop guard
    units:
      validate:
        type: require_fields   # registered unit type
        params: { fields: [customer_id, amount] }   # constructor params
        routes: { ok: check_amount, missing: reject }
      check_amount:
        type: threshold
        params: { field: amount, threshold: 1000 }
        routes: { high: manual_review, low: approve }
      approve:
        type: set_values
        params: { values: { status: approved } }
        next: respond
      # ...
```

The config is checked at startup: unknown unit types, bad params, and a
`start`, `routes` or `next` that points to a unit that does not exist all stop
the server from starting.

See [`config/workflows.yaml`](config/workflows.yaml) for a full example.

### Writing your own unit

```rust
#[derive(Deserialize)]           // fields come from `params` in the config
struct RiskScore { limit: i64 }

#[async_trait]
impl WorkflowUnit for RiskScore {
    async fn run(&self, ctx: &mut Context) -> anyhow::Result<()> {
        ctx.set("risk_score", 42);
        Ok(())
    }
    async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> {
        let score = ctx.data["risk_score"].as_i64().unwrap_or(0);
        Ok(Transition::goto(if score >= self.limit { "risky" } else { "safe" }))
    }
}

registry.register::<RiskScore>("risk_score");
```

Register it in `src/main.rs`. If a unit needs more than its params, such as a
DB pool or an HTTP client, use `registry.register_factory(...)`. To see a
working example, run `cargo run --example custom_unit`.

### Built-in units

| type             | params                          | routes / behaviour                                        |
|------------------|---------------------------------|-----------------------------------------------------------|
| `require_fields` | `fields: [..]`                  | `ok`, `missing` (sets `data.missing_fields`)              |
| `threshold`      | `field`, `threshold`            | `high` (>=), `low`                                         |
| `set_values`     | `values: {..}`                  | writes into `data`, then follows `next`                   |
| `respond`        | `body?`, `include_data?`        | outputs `body`, or `data` if there is no `body`            |
| `end`            |                                 | ends with no output                                       |

## Running

```sh
cargo run                                   # reads config/workflows.yaml, listens on 0.0.0.0:8080
WORKFLOW_CONFIG=my.yaml BIND_ADDR=127.0.0.1:3000 RUST_LOG=debug cargo run
```

| Method | Path                     | Body        |
|--------|--------------------------|-------------|
| GET    | `/health`                |             |
| GET    | `/workflows`             |             |
| POST   | `/workflows/{name}/run`  | JSON input (optional) |

```sh
$ curl -XPOST localhost:8080/workflows/order_approval/run \
    -H 'content-type: application/json' -d '{"customer_id":"c1","amount":2500}'
{"workflow":"order_approval","outcome":"output","output":{"status":"pending_review"},
 "trace":["validate","check_amount","manual_review","respond"]}

$ curl -XPOST localhost:8080/workflows/audit_log/run
{"workflow":"audit_log","outcome":"ended","trace":["mark","done"]}
```

An unknown workflow returns 404. A failing unit, an unknown route label, or too
many steps returns 500 with `error` and the `trace` up to the failure.

## Development

```sh
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt
```
