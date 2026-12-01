# workflow-engine

A workflow engine written in Rust and run as a web service. Each workflow is a
graph of **units**. The graph is defined in a YAML config file, and each unit
decides at runtime which branch to take next.

## What it is for

You write the steps of a process as units (Rust types that implement
`WorkflowUnit`) and wire them together in a config file. A workflow is started
by an HTTP call or by a message on a Kafka topic, and ends with an HTTP answer
or a message written to Kafka. An HTTP caller gets back the output and a trace
of what happened. Changing the order of steps, or which step follows a decision,
needs only a config change.

- **Start, process and end units:** each workflow begins with one start unit
  (`http_trigger`, `kafka_trigger`) and finishes in end units (`respond`,
  `end`, `kafka_publish`); see [Unit categories](#unit-categories).
- **Dynamic routing:** a unit decides which branch to take (`goto("high")`);
  the config maps each branch to the next unit.
- **Ends with or without output:** a unit can return a value, or just end the run.
- **Trace in every response:** the units that ran, how long each took, the branch
  each took, and the messages each logged.
- **Safety limits:** a timeout and a maximum number of steps per workflow.
- **Inspectable:** an API returns any workflow's full flow as JSON, Swagger UI
  documents the API, and [workflow-ui](https://github.com/sternho/workflow-ui)
  draws the flows.
- **Observable:** OpenTelemetry traces and metrics over OTLP.

## Quick start

Needs Rust 1.89 or newer ([rustup](https://rustup.rs)) and CMake, which
builds the bundled librdkafka (the Kafka client). On Windows use the MSVC
toolchain (`rustup default stable-x86_64-pc-windows-msvc`); Visual Studio
Build Tools ship a CMake, which has to be on `PATH`:
`C:\Program Files (x86)\Microsoft Visual Studio\2022\BuildTools\Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin`.

```sh
git clone https://github.com/sternho/workflow-engine
cd workflow-engine
cargo run            # loads config/workflows.yaml, listens on http://localhost:8080
```

Then, in another terminal:

```sh
# List the workflows
curl localhost:8080/workflows

# Run one
curl -XPOST localhost:8080/run -H 'content-type: application/json' \
  -d '{"workflow": "order_approval", "request": {"customer_id": "c1", "amount": 2500}}'
```

Or open <http://localhost:8080/swagger-ui> to try the API in the browser. To
see the workflows as graphs, run [workflow-ui](https://github.com/sternho/workflow-ui)
next to it.

`config/workflows.yaml` holds two **sample** workflows, `order_approval` and
`audit_log`, built only from the built-in units. Replace them with your own
(see [Writing your own unit](#writing-your-own-unit)). Some tests read the
samples, so move them rather than delete them if you keep the tests.

For a release build: `cargo build --release`, then run
`target/release/workflow-engine` from a directory that has `config/workflows.yaml`,
or set `WORKFLOW_CONFIG`. All settings are in [Running](#running).

### Repository layout

| Path                    | What                                                   |
|-------------------------|--------------------------------------------------------|
| `src/main.rs`           | Reads settings, registers units, starts the server     |
| `src/lib.rs`            | Library root: declares the modules below, re-exports the main types |
| `src/workflow_unit/`    | `WorkflowUnit` (`base.rs`), `Context`, `Transition`    |
| `src/workflow_unit/builtin/` | Built-in units, one file each (`validate.rs`, `threshold.rs`, ...) |
| `src/workflow_unit/template.rs` | `{{request.x}}` / `{{data.x}}` / `{{env.WORKFLOW_SECRET_X}}` placeholders in params |
| `src/request/`          | Request bodies the API accepts (`RunRequest`)          |
| `src/response/`         | Response bodies the API returns (`RunResult`, `RunFailure`, `RunTrace`, `WorkflowDefinition`, ...) |
| `src/config/`           | The config format, and where it is read from: a YAML file or MongoDB (`source.rs`, `mongo.rs`) |
| `src/engine/`           | `Engine` (`runner.rs`), `LiveEngine` for reloads (`live.rs`), building workflows from the config, `Registry` (config `type:` names to unit constructors), errors, metrics |
| `src/kafka/`            | Kafka settings (`KAFKA_BROKERS`) and the consumers that start `kafka_trigger` workflows |
| `src/server/`           | HTTP handlers, OpenAPI document, CORS, request tracing |
| `src/telemetry/`        | Logging and OpenTelemetry setup                        |
| `config/workflows.yaml` | Sample workflows                                       |
| `examples/custom_unit.rs` | A custom unit, run with `cargo run --example custom_unit` |
| `tests/`                | Engine, HTTP API, timeout, telemetry, reload, editing, MongoDB, Kafka and `http_request` tests |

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

`Context` holds the `request` object from the run request, a `data` map that units use to pass values
along, and the logging methods (`ctx.info(..)`, `ctx.error(..)`, ...; see
[Logging from a unit](#logging-from-a-unit)). Units are built once at startup
and shared by all requests, so per-request state belongs in `Context`.

### Config file

```yaml
default_timeout_ms: 30000     # optional, for workflows without timeout_ms
workflows:
  order_approval:
    start: trigger             # the start unit
    max_steps: 100             # optional loop guard
    timeout_ms: 5000           # optional, stop the run after 5 s
    units:
      trigger:
        type: http_trigger     # started by POST /run
        next: validate
      validate:
        type: validate         # registered unit type
        params:                # constructor params
          required: [customer_id, amount]
          rules: { customer_id: { type: string, min_length: 1 } }
        routes: { ok: check_amount, invalid: reject }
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

The config is checked at startup: unknown unit types, bad params, a
`start`, `routes` or `next` that points to a unit that does not exist, and
units out of their place (see below) all stop the server from starting.

### Unit categories

Every unit type is a **start**, **process** or **end** unit. `GET /unit-types`
returns each type's `category`, and the workflow editor groups its palette by it.

| Category  | Built-in types                         | Rules                                        |
|-----------|----------------------------------------|----------------------------------------------|
| `start`   | `http_trigger`, `kafka_trigger`        | Exactly one per workflow, and it is the workflow's `start`. No `routes` or `next` may lead to it. |
| `process` | `validate`, `require_fields`, `threshold`, `set_values`, `http_request` | Anywhere in between. |
| `end`     | `respond`, `end`, `kafka_publish`      | No `routes` or `next`: the run finishes here. |

`GET /workflows` shows how each workflow starts:
`"trigger": { "type": "http" }` or `{ "type": "kafka", "topic": "orders" }`.
A custom unit is a `process` unit unless it is registered with
`.describe(name, UnitDoc { category: UnitCategory::Start, .. })` (or `End`).

```yaml
workflows:
  # Started by POST /run, answered over HTTP.
  order_approval:
    start: trigger
    units:
      trigger: { type: http_trigger, next: validate }
      # ... process units ...
      respond: { type: respond }

  # Started by each message on `orders`, result written to `order-results`.
  order_events:
    start: orders_in
    units:
      orders_in:
        type: kafka_trigger
        params: { topic: orders, start_from: latest }
        next: mark
      mark:
        type: set_values
        params: { values: { status: received } }
        next: publish
      publish:
        type: kafka_publish
        params:
          topic: order-results
          key: "{{request.order_id}}"
          value: { order: "{{request.order_id}}", status: "{{data.status}}" }
```

See [`config/workflows.yaml`](config/workflows.yaml) for a full example.

### Where the config is stored: YAML file or MongoDB

The config can come from a YAML file (the default, handy for development and
tests) or from MongoDB (for running servers). `WORKFLOW_CONFIG_SOURCE` picks
one:

```sh
cargo run                                                    # config/workflows.yaml
WORKFLOW_CONFIG_SOURCE=mongodb MONGODB_URI=mongodb://localhost:27017 cargo run
```

In MongoDB, the `workflows` collection holds one document per workflow. `_id`
is the workflow name and the other fields are the same as in the YAML file:

```json
{
  "_id": "order_approval",
  "start": "validate",
  "timeout_ms": 5000,
  "units": {
    "validate": { "type": "validate", "params": { "required": ["amount"] },
                  "routes": { "ok": "check_amount", "invalid": "reject" } },
    "...": {}
  }
}
```

The optional document `{ "_id": "engine", "default_timeout_ms": 30000 }` in the
`settings` collection replaces the file's `default_timeout_ms`. Workflows are
listed in name order. As with the file, unknown fields are rejected, so a typo
stops the load instead of being ignored.

To fill the database, write the workflows as YAML and import them. The
command checks the file exactly like the server would, so the database never
holds a config the server would reject:

```sh
docker run -d -p 27017:27017 mongo:8          # a local MongoDB, if you need one

export MONGODB_URI=mongodb://localhost:27017
cargo run -- import config/workflows.yaml      # add or update these workflows
cargo run -- import my.yaml --replace          # ...and delete any not in my.yaml
```

It prints which workflows were added, updated, unchanged or removed. You can
also edit the documents directly (mongosh, Compass, your own tools); the server
checks them when it loads them.

### Reloading the config

`POST /admin/reload` reads the config source again (file or MongoDB) and
switches to it, without restarting:

```sh
curl -XPOST localhost:8080/admin/reload -H "authorization: Bearer $ADMIN_TOKEN"
```

```json
{ "source": "mongodb workflow_engine.workflows",
  "workflows": ["audit_log", "hello", "order_approval"],
  "added": ["hello"], "removed": [], "changed": ["order_approval"] }
```

- The new config gets the same checks as at startup. If it cannot be read
  (**503**) or is invalid (**422**), the server keeps the config it has and
  the response says why.
- Runs already in progress finish on the config they started with.
- If `ADMIN_TOKEN` is set, the call needs `Authorization: Bearer <token>`
  (**401** otherwise). Without it anyone who can reach the server can reload,
  and the server logs a warning at startup.
- With several servers, call it on each one.

### Editing workflows through the API

With the config in MongoDB, workflows can be created, changed and deleted
over HTTP. [workflow-ui](https://github.com/sternho/workflow-ui) uses this for
its drag-and-drop editor.

```sh
# The palette: unit types with description, route labels and example params
curl localhost:8080/unit-types

# Read a workflow to change it: its config plus a version
curl localhost:8080/workflows/order_approval/config
# {"name":"order_approval","version":3,"config":{"start":"trigger", ...}}

# Check a draft without saving (no token needed)
curl -XPUT 'localhost:8080/workflows/order_approval?dry_run=true' \
  -H 'content-type: application/json' -d '{"config": {...}}'

# Save it, with the version it was read at
curl -XPUT localhost:8080/workflows/order_approval -H "authorization: Bearer $ADMIN_TOKEN" \
  -H 'content-type: application/json' -d '{"config": {...}, "version": 3}'

# Create one (no version), delete one
curl -XPUT localhost:8080/workflows/refund -H "authorization: Bearer $ADMIN_TOKEN" \
  -H 'content-type: application/json' -d '{"config": {...}}'
curl -XDELETE 'localhost:8080/workflows/refund?version=1' -H "authorization: Bearer $ADMIN_TOKEN"
```

- A save gets the same checks as at startup; an invalid workflow is refused
  with **422** and the reason, and nothing is stored.
- The server that saved switches to the new config at once; other servers on
  `POST /admin/reload`.
- `version` prevents lost updates: if someone saved the workflow since it was
  read, the save is refused with **409** instead of overwriting their change.
  Creating a workflow that exists is also a 409.
- `config` may carry `layout`, the unit positions in the editor. The engine
  ignores it, stores it, and returns it from `GET /workflows/{name}`.
- With the YAML file source these endpoints answer **501**; `dry_run` checks and
  `GET .../config` still work.
- Saving and deleting need `ADMIN_TOKEN` when it is set.

### Timeouts

Every workflow has a timeout: its `timeout_ms`, or the config's
`default_timeout_ms` (30 s when that is not set either). When a run takes
longer, the engine stops it and `POST /run` answers **504** with
`workflow timed out after 5000 ms while running unit \`x\``. The `trace` lists the
units that finished, plus the unit that was cut short, marked `failed`, with
its logs so far.

How a slow unit is stopped depends on what it is doing:

| The unit...                                  | What happens                                                    |
|----------------------------------------------|-----------------------------------------------------------------|
| awaits (HTTP call, DB query, `sleep`, ...)   | Cancelled at that `.await`.                                     |
| loops through quick units via `routes`/`next`| The engine checks the deadline before each unit and stops.     |
| calls `ctx.check_deadline()?` in its loop    | Stops itself; reported as a timeout.                            |
| blocks or spins without ever awaiting        | The request is still answered on time, but Rust cannot kill the thread: it stays busy until the unit returns. Call `ctx.check_deadline()` in such loops, or move blocking work to `tokio::task::spawn_blocking`. |

`ctx.remaining()` gives the time left, for example to set the timeout of an
HTTP call the unit makes.

Each run executes in its own task, so a unit that panics fails only its own
run (500, `unit \`x\` panicked: ...`) and does not take the server down.

`max_steps` is a second guard: it stops a run that goes through too many units
even if it is fast.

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
| `http_trigger`   |                                 | start: run by `POST /run`; follows `next`                  |
| `kafka_trigger`  | `topic`, `group_id?`, `start_from?` | start: run for each message on `topic`; follows `next`; see below |
| `validate`       | `required?: [..]`, `rules?: {field: rule}` | `ok`, `invalid` (sets `data.validation_errors`); see below |
| `require_fields` | `fields: [..]`                  | `ok`, `missing` (sets `data.missing_fields`)              |
| `threshold`      | `field`, `threshold`            | `high` (>=), `low`                                         |
| `set_values`     | `values: {..}`                  | writes into `data`, then follows `next`                   |
| `respond`        | `body?`, `include_data?`        | outputs `body`, or `data` if there is no `body`            |
| `end`            |                                 | ends with no output                                       |
| `http_request`   | `url`, `method?`, `headers?`, `body?`, `timeout_ms?`, `retries?`, `save_as?` | calls another service; `ok` (2xx), `error`; see below |
| `kafka_publish`  | `topic`, `key?`, `value?`, `headers?`, `timeout_ms?` | end: writes a message, outputs `{ topic, partition, offset }`; see below |

#### Kafka: `kafka_trigger` and `kafka_publish`

Both need the server to be started with `KAFKA_BROKERS` (e.g.
`localhost:9092`); without it a workflow that uses them is rejected. Brokers
are set for the whole server, not per unit, so editing a workflow cannot point
the server at another cluster. Other librdkafka settings come from
`KAFKA_CONFIG_*` variables: `KAFKA_CONFIG_SECURITY_PROTOCOL=SASL_PLAINTEXT`
sets `security.protocol`, `KAFKA_CONFIG_SASL_USERNAME` sets `sasl.username`.
SSL is not built in.

**`kafka_trigger`** subscribes to `topic` in consumer group `group_id`
(default `workflow-engine.<workflow>`). A new group starts at the `latest`
messages, or the `earliest` with `start_from: earliest`. For each message:

- the run's `request` is the message value (parsed JSON, or text);
- `data.kafka` is `{ topic, partition, offset, key, timestamp }`;
- the offset is committed once the run has finished, whatever its outcome
  (at least once: a message may run again after a crash). Failed runs are
  logged.

Messages of one workflow are handled one at a time. Consumers start with the
server and follow every reload, save and delete: a new `kafka_trigger` starts
consuming at once, a removed one stops after its current run. `POST /run`
runs such a workflow too, which helps testing.

**`kafka_publish`** renders `topic`, `key`, `value` (default `"{{data}}"`) and
`headers` with the same placeholders as `http_request`, writes the message,
and waits for the broker to confirm it. An object or array value is sent as
JSON, a string as it is. The run ends with
`{ "topic": ..., "partition": 0, "offset": 42 }` as its output, so an HTTP
caller learns where it went; if the write fails, the run fails.

```yaml
publish:
  type: kafka_publish
  params:
    topic: order-results
    key: "{{request.order_id}}"
    value: { order: "{{request.order_id}}", status: "{{data.status}}" }
    headers: { source: "{{workflow}}" }
```

#### `http_request`: calling other services

Sends an HTTP request, a JSON `POST` by default, and stores the answer for
the next units.

```yaml
create_ticket:
  type: http_request
  params:
    url: "https://tickets.example.com/orders/{{request.order_id}}"
    method: POST                         # GET, POST, PUT, PATCH, DELETE
    headers:
      x-api-key: "{{env.WORKFLOW_SECRET_TICKETS_KEY}}"
    body:
      order: "{{request.order_id}}"
      amount: "{{request.amount}}"       # stays a number
      note: "order {{request.order_id}} is {{data.status}}"
    timeout_ms: 5000                     # per attempt; default 10000
    retries: 2                           # on connection errors and 5xx; default 0
    retry_backoff_ms: 200                # doubles after each retry
    save_as: ticket                      # default http_response
  routes: { ok: respond, error: notify_ops }
```

**Placeholders** work in `url`, `headers` and `body`:

| Placeholder                   | Value                                         |
|-------------------------------|-----------------------------------------------|
| `{{request.a.b}}`             | from the run's `request` (array items by index: `items.0`) |
| `{{data.x}}`                  | from what earlier units stored in `data`      |
| `{{workflow}}`                | the workflow's name                           |
| `{{env.WORKFLOW_SECRET_X}}`   | an environment variable of the server         |

A value that is exactly one placeholder keeps its type; inside longer text it
is written as text. A placeholder that finds nothing fails the run before
anything is sent, so a typo never sends `null`.

Only environment variables named `WORKFLOW_SECRET_*` can be used. Workflows can
be edited over the API, and this keeps them from sending the server's other
settings (such as `MONGODB_URI`) anywhere. Put API keys in such variables,
never in the workflow itself.

**Result.** `data.<save_as>` is set in every case:

```json
{ "ok": true, "status": 201, "body": { "ticket": "T-42" }, "attempts": 1, "duration_ms": 41.3 }
```

`body` is the parsed JSON, or the text when the answer is not JSON. With no
answer at all (cannot connect, timed out, too large) `status` is `null` and
`error` says why. The unit then goes to `ok` for a 2xx status and to `error`
otherwise, so a failure can be handled in the workflow. If the workflow has no
`error` route, a failed call fails the run.

**Limits and safety.**

- Each attempt's timeout is cut to the time the workflow has left, so a slow
  service cannot hold a run past its own `timeout_ms`.
- Answers over 1 MB are treated as errors.
- Set `HTTP_UNIT_ALLOWED_HOSTS` (e.g. `api.partner.com,*.internal.example.com`)
  to limit which hosts workflows may call; redirects are checked too. A fixed
  URL to another host is rejected when the config is loaded. Without it, any
  host can be called; anyone who can edit workflows can then make the server
  send requests, including to internal addresses.
- The step log shows the method, host and path, but not the query string or
  headers, which may carry secrets.
- With OpenTelemetry on, the request carries a `traceparent` header, so the
  called service's spans join the run's trace.
- HTTPS uses the system's trusted certificates and honours `HTTPS_PROXY`.

#### `validate`

Checks the request before the rest of the workflow uses it. `required` lists
fields that must be present and not `null`. `rules` maps a field to checks,
all optional, that run only when the field is present:

| Rule                        | Check                                                        |
|-----------------------------|--------------------------------------------------------------|
| `type`                      | `string`, `number`, `integer`, `boolean`, `object` or `array` |
| `min`, `max`                | Number range, inclusive                                      |
| `min_length`, `max_length`  | Length of a string (characters) or an array                  |
| `one_of: [..]`              | The value must equal one of these                            |

```yaml
validate:
  type: validate
  params:
    required: [customer_id, amount]
    rules:
      amount:   { type: number, min: 0 }
      currency: { one_of: [HKD, USD] }
  routes: { ok: next_step, invalid: reject }
```

On failure it takes the `invalid` route and stores every problem in
`data.validation_errors`, for example
`[{ "field": "amount", "message": "must be at least 0" }]`.

To add checks of your own, write a unit that holds a `Validate`, calls
`Validate::errors(ctx)`, pushes its own `ValidationError`s, then calls
`Validate::record(ctx, &errors)` in `run` and returns `Validate::route(ctx)`
from `next`. The doc comment on `Validate` in `src/workflow_unit/builtin/validate.rs` has a
full example.

## Running

```sh
cargo run                                   # reads config/workflows.yaml, listens on 0.0.0.0:8080
WORKFLOW_CONFIG=my.yaml BIND_ADDR=127.0.0.1:3000 RUST_LOG=debug cargo run
cargo run -- import <file.yaml> [--replace] # write a YAML config to MongoDB
cargo run -- --help
```

| Variable             | Default                 | Meaning                                         |
|----------------------|-------------------------|-------------------------------------------------|
| `WORKFLOW_CONFIG_SOURCE` | `file`              | Where the config is read from: `file` or `mongodb` |
| `WORKFLOW_CONFIG`    | `config/workflows.yaml` | Workflow config file, with `file`               |
| `MONGODB_URI`        | (none)                  | MongoDB connection string, with `mongodb` and for `import`. If it does not set `serverSelectionTimeoutMS`, the server gives up after 5 s when MongoDB is unreachable. |
| `MONGODB_DATABASE`   | `workflow_engine`       | Database holding the `workflows` and `settings` collections |
| `ADMIN_TOKEN`        | (none)                  | Bearer token required to reload, save and delete workflows |
| `BIND_ADDR`          | `0.0.0.0:8080`          | Address to listen on                            |
| `RUST_LOG`           | `info`                  | Log level                                       |
| `KAFKA_BROKERS`      | (none)                  | Kafka bootstrap servers; needed by `kafka_trigger` and `kafka_publish` |
| `KAFKA_CONFIG_*`     | (none)                  | Further librdkafka settings: `KAFKA_CONFIG_SASL_MECHANISM` sets `sasl.mechanism` |
| `HTTP_UNIT_ALLOWED_HOSTS` | (any)               | Hosts `http_request` units may call, comma-separated; `*.example.com` for subdomains |
| `WORKFLOW_SECRET_*`  | (none)                  | Values workflows can use as `{{env.WORKFLOW_SECRET_...}}`, e.g. API keys |
| `CORS_ALLOW_ORIGINS` | (none)                  | Comma-separated origins allowed to call the API from a browser, or `*`. Needed when a UI such as [workflow-ui](https://github.com/sternho/workflow-ui) is served from another origin. |

| Method | Path         | Body                                        |
|--------|--------------|---------------------------------------------|
| GET    | `/health`    |                                             |
| GET    | `/workflows` |                                             |
| GET    | `/workflows/{name}` | (returns the whole flow of one workflow) |
| POST   | `/run`       | `{ "workflow": "<name>", "request": {..} }` |
| GET    | `/unit-types` | Unit types, for an editor's palette        |
| GET    | `/workflows/{name}/config` | Stored config and version, to edit |
| PUT    | `/workflows/{name}` | Create or change a workflow (`?dry_run=true` only checks) |
| DELETE | `/workflows/{name}?version=` | Delete a workflow              |
| POST   | `/admin/reload` | Reload the config (see [Reloading the config](#reloading-the-config)) |
| GET    | `/swagger-ui` | Swagger UI                                 |
| GET    | `/api-docs/openapi.json` | OpenAPI 3.1 document            |

Open <http://localhost:8080/swagger-ui> to browse the API and try requests.
The OpenAPI document is generated from the code with
[utoipa](https://github.com/juhaku/utoipa), so it stays in step with the
handlers.

The body of `POST /run` has two fields:

| Field      | Required | Meaning                                                        |
|------------|----------|----------------------------------------------------------------|
| `workflow` | yes      | Name of the workflow to run, as defined in the config file     |
| `request`  | no       | The request object for the workflow (any JSON, default `null`). Units read it as `ctx.request`, and `ctx.get("key")` looks up its top-level keys |

A body with no `workflow`, a field of the wrong type, an unknown field, or one
that is not JSON returns 400 with an `error`.

```sh
$ curl -XPOST localhost:8080/run -H 'content-type: application/json' -d '{
    "workflow": "order_approval",
    "request": { "customer_id": "c1", "amount": 2500 }
  }'
```

```json
{
  "workflow": "order_approval",
  "outcome": "output",
  "output": { "status": "pending_review" },
  "trace": {
    "started_at_unix_ms": 1796028526942,
    "duration_ms": 0.084,
    "steps": [
      { "unit": "validate", "type": "require_fields", "status": "ok",
        "start_ms": 0.003, "duration_ms": 0.012,
        "transition": "goto", "route": "ok", "next": "check_amount" },
      { "unit": "check_amount", "type": "threshold", "status": "ok",
        "start_ms": 0.019, "duration_ms": 0.021,
        "transition": "goto", "route": "high", "next": "manual_review",
        "logs": [ { "level": "info", "message": "amount = 2500, threshold 1000 -> high", "at_ms": 0.035 } ] },
      { "unit": "manual_review", "type": "set_values", "status": "ok",
        "start_ms": 0.044, "duration_ms": 0.004, "transition": "default", "next": "respond" },
      { "unit": "respond", "type": "respond", "status": "ok",
        "start_ms": 0.051, "duration_ms": 0.006, "transition": "output" }
    ]
  }
}
```

A workflow that ends without output returns `"outcome": "ended"` and has no
`output` key.

### Workflow definition

`GET /workflows/{name}` returns the whole flow of one workflow as JSON, which
is enough to draw it as a graph. An unknown name returns 404.

```json
{
  "name": "order_approval",
  "start": "validate",
  "max_steps": 100,
  "order": ["validate", "check_amount", "reject", "manual_review", "approve", "respond"],
  "units": {
    "validate": {
      "type": "require_fields",
      "params": { "fields": ["customer_id", "amount"] },
      "routes": { "ok": "check_amount", "missing": "reject" }
    },
    "approve": {
      "type": "set_values",
      "params": { "values": { "status": "approved" } },
      "next": "respond"
    },
    "respond": { "type": "respond", "params": {} }
  },
  "edges": [
    { "from": "validate", "to": "check_amount", "via": "route", "label": "ok" },
    { "from": "validate", "to": "reject",       "via": "route", "label": "missing" },
    { "from": "approve",  "to": "respond",      "via": "next" }
  ]
}
```
(The example is shortened.)

| Field         | Meaning                                                                  |
|---------------|--------------------------------------------------------------------------|
| `units`       | Every unit as written in the config, in config order                     |
| `edges`       | Every possible move: `via: route` (with its `label`) or `via: next`      |
| `order`       | Units in breadth-first order from `start`; unreachable units come last   |
| `unreachable` | Units that no path from `start` leads to (left out when there are none)  |

`GET /workflows` lists the workflows in config order.

### Trace

Every response, whether it succeeded or failed, has a `trace`:

| Field                      | Meaning                                                        |
|----------------------------|----------------------------------------------------------------|
| `trace_id`                 | OpenTelemetry trace id of the run (only when trace export is on) |
| `started_at_unix_ms`       | Wall-clock start of the run                                    |
| `duration_ms`              | Total run time                                                 |
| `steps[].unit` / `type`    | Unit id and unit type, in the order they ran                   |
| `steps[].status`           | `ok` or `failed`                                               |
| `steps[].start_ms`         | Offset from the start of the run                               |
| `steps[].duration_ms`      | Time spent in the unit's `run` + `next`                        |
| `steps[].transition`       | `goto`, `default`, `output` or `end`                           |
| `steps[].route` / `next`   | Label the unit picked and the unit that ran next               |
| `steps[].logs`             | Messages the unit wrote (left out when empty)                  |
| `steps[].error`            | Why the step failed (only on a failed step)                    |

Times are in milliseconds, rounded to the microsecond.

### Logging from a unit

```rust
ctx.debug("...");
ctx.info(format!("score {score}"));
ctx.warn("field missing, using default");
ctx.error("upstream returned 503, using cached value");
```

These calls work in both `run` and `next`. Each message is added to that
unit's `logs` in the response and also written to the server log through
`tracing`. A message at `error` level does **not** stop the workflow. To fail
the run, return `Err(..)`: the step gets `"status": "failed"` and an `error`,
and the logs written before the failure are kept.

### Errors

An unknown `workflow` returns 404. A failing or panicking unit, an unknown route
label, or too many steps returns 500. A run that hits its timeout returns 504. The body holds `workflow`, `error` and the `trace` up
to the failure:

```json
{
  "workflow": "order_approval",
  "error": "unit `check_amount` failed: field `amount` is not a number",
  "trace": { "started_at_unix_ms": 1796028526942, "duration_ms": 0.05, "steps": [
    { "unit": "validate", "status": "ok", "...": "..." },
    { "unit": "check_amount", "type": "threshold", "status": "failed",
      "start_ms": 0.02, "duration_ms": 0.01,
      "error": "unit `check_amount` failed: field `amount` is not a number" }
  ] }
}
```

## OpenTelemetry

Logs always go to stdout (`RUST_LOG` sets the level, default `info`). Traces
and metrics are exported over OTLP once an endpoint is set:

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 cargo run                 # OTLP/HTTP
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
  OTEL_EXPORTER_OTLP_PROTOCOL=grpc cargo run                                 # OTLP/gRPC
```

| Variable                              | Meaning                                                  |
|---------------------------------------|----------------------------------------------------------|
| `OTEL_EXPORTER_OTLP_ENDPOINT`         | Collector URL; turns traces and metrics export on        |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`  | Same, traces only                                        |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | Same, metrics only                                       |
| `OTEL_EXPORTER_OTLP_PROTOCOL`         | `http/protobuf` (default) or `grpc`                      |
| `OTEL_EXPORTER_OTLP_HEADERS`          | Extra headers, e.g. `authorization=Bearer%20...`         |
| `OTEL_SERVICE_NAME`                   | Service name, default `workflow-engine`                  |
| `OTEL_RESOURCE_ATTRIBUTES`            | Extra resource attributes                                |
| `OTEL_SDK_DISABLED=true`              | Turns export off                                         |

**Traces.** Each run produces this span tree:

```
POST /run                    http.route, http.response.status_code
└─ workflow order_approval   workflow.name, workflow.outcome, workflow.steps
   ├─ unit validate          workflow.unit.id/type/transition/route/next
   ├─ unit check_amount      (ctx.info/warn/... messages are span events)
   └─ ...
```

A failed unit, and the run it belongs to, get status `ERROR` with the error
message. If the request has a W3C `traceparent` header, the spans join the
caller's trace. The response's `trace.trace_id` gives the trace id, so you
can look the run up in your tracing backend.

Messages from `ctx.debug(..)` are only exported when `RUST_LOG` lets debug
through, for example `RUST_LOG=info,workflow_engine=debug`.

**Metrics.**

| Metric                    | Type      | Attributes                          |
|---------------------------|-----------|-------------------------------------|
| `workflow.runs`           | counter   | `workflow`, `result` (`output`, `ended`, `error`, `timeout`) |
| `workflow.run.duration`   | histogram (ms) | `workflow`, `result`           |
| `workflow.unit.duration`  | histogram (ms) | `workflow`, `unit`, `status`   |

Runs of unknown workflows are not counted, so callers cannot add unbounded
`workflow` values.

The server shuts down gracefully on Ctrl-C or SIGTERM and flushes pending
spans and metrics before it exits.

## Development

```sh
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt
```

The MongoDB tests (`tests/mongo.rs`) are skipped unless `MONGODB_TEST_URI` is
set. Each one uses its own database and drops it afterwards:

```sh
docker run -d -p 27017:27017 mongo:8
MONGODB_TEST_URI=mongodb://localhost:27017 cargo test
```

CI runs them against a MongoDB service container.

The Kafka tests against a broker (`tests/kafka.rs`) are skipped unless
`KAFKA_TEST_BROKERS` is set:

```sh
docker run -d -p 9092:9092 apache/kafka
KAFKA_TEST_BROKERS=localhost:9092 cargo test
```
