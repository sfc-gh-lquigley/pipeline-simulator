**Status: Draft**
Covers: Apache Airflow, dbt

---

## Overview

This guide describes how to configure an Airflow + dbt pipeline to send telemetry to
Observe. The goal is distributed trace visibility across the full transformation pipeline:
a single trace from DAG trigger through task execution, dbt model runs, and Snowflake
queries — with metrics for capacity and throughput and logs for debugging failures.

All signals route through the same ingest path:

```
[Airflow / dbt]  →  [OTel Collector]  →  Observe
```

---

## Prerequisites

### Observe Datastream Token

Before configuring any source, create a datastream token in Observe:

1. Go to **Datastreams** in the Observe navigation
2. Click **New Token**
3. Select the appropriate target package (Tracing, Metrics, or Logs — or create one per signal type)
4. Copy the token — you will not be able to retrieve it again

### OTel Collector

Both Airflow and dbt route through an OpenTelemetry Collector. Install the **contrib
distribution** (required for receivers like `filelog` and `hostmetrics`):

```bash
# Amazon Linux / RHEL
sudo rpm -ivh https://github.com/open-telemetry/opentelemetry-collector-releases/releases/download/v0.100.0/otelcol-contrib_0.100.0_linux_amd64.rpm

# Debian / Ubuntu
sudo dpkg -i otelcol-contrib_0.100.0_linux_amd64.deb
```

**Base collector config for Observe** (`/etc/otelcol-contrib/config.yaml`):

```yaml
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: 0.0.0.0:4318

processors:
  resourcedetection:
    detectors: [ec2, system]   # or: gcp, azure, system
    timeout: 5s
  batch:
    timeout: 10s

exporters:
  otlphttp/traces:
    endpoint: https://${env:OBSERVE_CUSTOMER_ID}.collect.observeinc.com/v2/otel
    headers:
      authorization: Bearer ${env:OBSERVE_TOKEN}
      x-observe-target-package: Tracing
    compression: zstd
    retry_on_failure:
      enabled: true

  otlphttp/metrics:
    endpoint: https://${env:OBSERVE_CUSTOMER_ID}.collect.observeinc.com/v2/otel
    headers:
      authorization: Bearer ${env:OBSERVE_TOKEN}
      x-observe-target-package: Metrics
    compression: zstd
    retry_on_failure:
      enabled: true

  otlphttp/logs:
    endpoint: https://${env:OBSERVE_CUSTOMER_ID}.collect.observeinc.com/v2/otel
    headers:
      authorization: Bearer ${env:OBSERVE_TOKEN}
      x-observe-target-package: Host Explorer
    compression: zstd
    retry_on_failure:
      enabled: true

service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [resourcedetection, batch]
      exporters: [otlphttp/traces]
    metrics:
      receivers: [otlp]
      processors: [resourcedetection, batch]
      exporters: [otlphttp/metrics]
    logs:
      receivers: [otlp]
      processors: [resourcedetection, batch]
      exporters: [otlphttp/logs]
```

Set credentials before starting:

```bash
export OBSERVE_CUSTOMER_ID=123456789012
export OBSERVE_TOKEN=ds1Abc...
sudo systemctl start otelcol-contrib
```

The `x-observe-target-package` header routes signals to the right Observe package.
Use `Tracing` for spans, `Metrics` for metrics, and `Host Explorer` for logs (or the
name of whichever package you want to target in your Observe account).

---

## Apache Airflow

### How it works

Airflow 2.7+ has built-in OpenTelemetry support. The scheduler and workers emit spans for
DAG runs and task instances automatically — no custom instrumentation code required.

### Configuration

**`airflow.cfg`:**

```ini
[metrics]
statsd_on = False

[traces]
otel_on = True
otel_host = localhost        # OTel Collector host
otel_port = 4318             # HTTP port (use 4317 for gRPC)
otel_ssl_active = False
otel_prefix = airflow        # optional prefix on all metric names
otel_interval_milliseconds = 30000
```

**Environment variable equivalents** (useful for Docker/Kubernetes):

```bash
AIRFLOW__TRACES__OTEL_ON=True
AIRFLOW__TRACES__OTEL_HOST=otel-collector.internal
AIRFLOW__TRACES__OTEL_PORT=4318
```

**Additional provider package** (recommended for richer span attributes):

```bash
pip install apache-airflow-providers-opentelemetry
```

### What Observe receives

| Signal | Content |
|---|---|
| Traces | `dag_run` span per execution; `task_instance` spans per task with `airflow.dag_id`, `airflow.task_id`, `airflow.run_id`, `airflow.operator`, duration, state |
| Metrics | `airflow.dag.task.duration`, `airflow.task_instance.duration`, `airflow.scheduler.tasks.starving`, `airflow.pool.queued_slots` |
| Logs | Structured task logs if you configure the OTel log handler (see below) |

**Optional: route Airflow task logs to Observe**

Add to `airflow.cfg`:

```ini
[logging]
remote_logging = True
remote_base_log_folder = otlp://localhost:4318
```

Or add the OTel logging handler programmatically in your Airflow environment's logging config.

### Connecting Airflow traces to dbt

Airflow does not automatically propagate trace context into subprocess calls. To link an
Airflow task span to a dbt run, inject the W3C `traceparent` header manually before
invoking dbt:

```python
# In a custom Airflow operator or PythonOperator callable:
from opentelemetry import trace, propagate
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

def run_dbt(**context):
    current_span = trace.get_current_span()
    carrier = {}
    TraceContextTextMapPropagator().inject(carrier)
    # carrier now contains {"traceparent": "00-<trace_id>-<span_id>-01"}

    import subprocess
    env = os.environ.copy()
    env["TRACEPARENT"] = carrier.get("traceparent", "")
    subprocess.run(["dbt", "run", "--target", "prod"], env=env, check=True)
```

Without this, dbt traces in Observe will appear disconnected from the Airflow pipeline.

### What you see in Observe

- **APM Service Map**: `airflow-scheduler` → `airflow-worker` edges with error rate and throughput
- **Traces**: Full DAG run waterfall view — which tasks ran, how long, which failed and retried
- **SLA misses**: Span events on `dag_run` when duration exceeds the configured SLA

---

## dbt

### How it works

dbt Core 1.8+ ships with built-in OpenTelemetry support — set `OTEL_EXPORTER_OTLP_ENDPOINT`
and dbt emits spans for every model run, test, and compilation step automatically. For
earlier versions or dbt Cloud, a community package and webhook approach are available.

### dbt Core 1.8+ (native OTel)

Set the endpoint before running dbt:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
export OTEL_SERVICE_NAME=dbt-cloud
export OTEL_RESOURCE_ATTRIBUTES="service.namespace=data-platform,deployment.environment=prod"

# Propagate parent context from Airflow (see Airflow section above):
export TRACEPARENT=00-<trace_id>-<span_id>-01

dbt run --target prod
```

dbt emits spans for compilation, each model execution, and each test. The `TRACEPARENT`
variable causes dbt to attach its spans as children of the Airflow task span, producing a
single end-to-end trace in Observe.

### dbt Core (pre-1.8): `dbt-opentelemetry` community package

```bash
pip install dbt-opentelemetry
```

Wrap your dbt invocation:

```bash
dbt-otel run --target prod
```

This intercepts dbt events and emits OTel spans for each model execution, test, and
compilation step. Set the same environment variables as above.

**Option B: Parse structured logs manually**

Enable structured JSON logging:

```bash
dbt run --log-format json --target prod 2>&1 | your-log-processor
```

Each log line is a JSON object with `node_info.node_name`, `node_info.node_started_at`,
`node_info.node_finished_at`, `status`, and `execution_time` fields. A log processor can
convert these into OTel spans.

### dbt Cloud

dbt Cloud supports webhook notifications on job completion. Configure a webhook in dbt
Cloud (**Account Settings → Webhooks**) pointing to a receiver endpoint you control.

**Webhook payload (on job completion):**

```json
{
  "eventType": "job.run.completed",
  "data": {
    "jobId": "123",
    "runId": "456",
    "environmentId": "789",
    "durationInSeconds": 94,
    "status": "Success",
    "runStartedAt": "2024-01-01T10:00:00Z",
    "runFinishedAt": "2024-01-01T10:01:34Z"
  }
}
```

**Example webhook receiver** (AWS Lambda or any HTTP endpoint):

```python
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.trace import SpanKind, StatusCode
import datetime

provider = TracerProvider(resource=Resource.create({"service.name": "dbt-cloud"}))
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
tracer = provider.get_tracer("dbt-cloud")

def handle_webhook(payload):
    data = payload["data"]
    start = datetime.datetime.fromisoformat(data["runStartedAt"].replace("Z", "+00:00"))
    end = datetime.datetime.fromisoformat(data["runFinishedAt"].replace("Z", "+00:00"))

    with tracer.start_as_current_span(
        "dbt_run",
        kind=SpanKind.SERVER,
        start_time=int(start.timestamp() * 1e9),
        attributes={
            "dbt.job_id": data["jobId"],
            "dbt.run_id": data["runId"],
            "dbt.environment_id": data["environmentId"],
            "dbt.duration_seconds": data["durationInSeconds"],
        },
    ) as span:
        span.set_status(
            StatusCode.OK if data["status"] == "Success" else StatusCode.ERROR
        )
        span.end(end_time=int(end.timestamp() * 1e9))
```

### dbt test failure detail

dbt's built-in OTel instrumentation emits a span per test with pass/fail status and
failure count. To include the specific failing values (e.g., which `status` strings
triggered an `accepted_values` failure), add an on-run-end hook to your `dbt_project.yml`:

```yaml
# dbt_project.yml
on-run-end:
  - "{{ log_test_failures() }}"
```

```python
# macros/log_test_failures.py
from opentelemetry import trace

def log_test_failures(dbt, session):
    current_span = trace.get_current_span()
    results = dbt.config.get("results", [])
    for result in results:
        if result.status == "fail":
            current_span.add_event("test.failure", attributes={
                "dbt.test_name": result.node.name,
                "dbt.failures": result.failures,
                "dbt.compiled_sql": result.node.compiled_sql,
            })
```

This surfaces in Observe's **Errors & exceptions** tab on the failed test span, giving
direct visibility into what values caused the failure without pivoting to logs.

### What Observe receives

| Signal | Content |
|---|---|
| Traces | `dbt_run` span; per-model `model.<name>` spans with row counts and execution time; `test.<name>` spans with pass/fail status |
| Logs | Compilation errors, model warnings, test failures with affected row counts |

### What you see in Observe

- **APM Service Map**: `dbt-cloud` → `snowflake` edge showing query throughput
- **Traces**: Model execution waterfall — which models ran in parallel, which blocked, which failed
- **Errors**: Test failures surfaced as ERROR status spans with `dbt.failures` count and failing values

---

## End-to-End Trace Propagation

For the full pipeline trace to appear as a single trace in Observe, context must be
propagated at each handoff:

```
airflow-scheduler (dag_run)
    │  dispatches task via Celery
    ▼
airflow-worker (task.run_dbt)
    │  injects TRACEPARENT env var before subprocess call
    ▼
dbt-cloud (dbt_run → model.* → test.*)
    │  reads TRACEPARENT, attaches spans as children
    │  emits CLIENT span "snowflake.query" with db.statement + db.snowflake.query_id
    ▼
snowflake  ← inferred node in Observe (no SDK required)
    │  Observe correlates db.snowflake.query_id → QUERY_HISTORY row (via O4S)
    ▼
Observe: full waterfall trace from DAG trigger through dbt models
         with Snowflake query execution metrics correlated via query_id
```

**Key implementation points:**

1. **Airflow → dbt**: Inject `TRACEPARENT` before calling dbt (see Airflow section above)
2. **dbt → Snowflake**: dbt CLIENT spans set `db.snowflake.query_id` to the Snowflake
   query ID from the result metadata. The native dbt 1.8+ OTel integration and the
   `dbt-opentelemetry` package both handle this automatically.
3. **Snowflake node**: No instrumentation required on the Snowflake side — Observe infers
   the `snowflake` service node from `db.system: snowflake` and `peer.service: snowflake`
   on dbt's CLIENT spans.

---

## Deployment Checklist

Before going to production, verify:

- [ ] OTel Collector is running and healthy (`otelcol-contrib --config=config.yaml`)
- [ ] Observe is receiving data: check **Datastreams** in Observe for recent ingestion
- [ ] `service.name` is set consistently across Airflow and dbt (no typos, no mixed case)
- [ ] `deployment.environment` is set (e.g., `production`, `staging`) to separate environments
- [ ] `service.namespace` is set (e.g., `data-platform`) to group services in the service map
- [ ] Credentials are in environment variables, not config files
- [ ] OTel Collector has `retry_on_failure: enabled: true` on all exporters
- [ ] `resourcedetection` processor is enabled (adds host/cloud metadata automatically)
- [ ] Collector has sufficient queue size for burst traffic (`sending_queue.queue_size: 1000`)
- [ ] `TRACEPARENT` injection is tested end-to-end (check Observe for multi-service traces)
- [ ] dbt test failures surface in Observe's Errors & exceptions tab

---

## Reference: OTel Resource Attributes

Set these on every service to get the most out of Observe's APM:

| Attribute | Example | Purpose |
|---|---|---|
| `service.name` | `airflow-scheduler` | Service identity in APM map |
| `service.namespace` | `data-platform` | Groups related services |
| `service.version` | `2.8.1` | Correlate deployments with error spikes |
| `deployment.environment` | `production` | Separates prod / staging data |
| `host.name` | `ip-10-0-1-42` | Links to infrastructure metrics |
| `cloud.provider` | `aws` | Added by `resourcedetection` processor |
| `cloud.region` | `us-west-2` | Added by `resourcedetection` processor |

Set via environment variable:

```bash
export OTEL_RESOURCE_ATTRIBUTES="service.namespace=data-platform,deployment.environment=production,service.version=1.2.0"
```
