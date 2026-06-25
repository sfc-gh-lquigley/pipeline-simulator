# Airflow + dbt Pipeline Telemetry Simulator

A synthetic OpenTelemetry instrumentation simulator for an Airflow + dbt data pipeline.
Emits realistic traces, metrics, and logs to an OTel Collector, demonstrating what
distributed pipeline observability looks like in [Observe](https://observeinc.com) when
running a production Snowflake data platform.

---

## What it simulates

The simulator runs a continuous loop representing a scheduled Airflow DAG that triggers
a dbt transformation run against Snowflake:

```
airflow-scheduler
    │  dag_run (SERVER span — DAG entry point)
    │  task.dispatch (CLIENT span — Celery queue)
    ▼
airflow-worker
    │  task.extract_from_s3    (SERVER span)
    │  task.wait_for_fivetran  (SERVER span)
    │  task.run_dbt            (SERVER span)
    │  └── dbt.trigger_run     (CLIENT span → dbt-cloud)
    │  task.validate_data_quality
    ▼
dbt-cloud
    │  dbt_run                 (SERVER span)
    │  dbt_compile             (INTERNAL span)
    │  model.stg_orders        (INTERNAL span)
    │  └── snowflake.query     (CLIENT span → snowflake)
    │  model.stg_payments      (INTERNAL span)
    │  └── snowflake.query     (CLIENT span → snowflake)
    │  model.int_orders_pivoted
    │  model.fct_revenue
    │  test.unique_orders_order_id
    │  test.not_null_fct_revenue_amount
    │  test.accepted_values_stg_orders_status  ← can fail
    ▼
snowflake  (inferred node — no SDK required)

alertmanager
    │  notify.slack            (CLIENT span — on DAG failure)
    │  notify.pagerduty        (CLIENT span — on DAG failure)
```

Each service gets its own `TracerProvider` backed by a `Resource` with `service.name`,
so they appear as distinct nodes in Observe's APM service map with accurate edges.

---

## What you see in Observe

- **APM service map**: `airflow-scheduler → airflow-worker → dbt-cloud → snowflake`
- **Distributed traces**: Full waterfall from DAG trigger through model runs to Snowflake queries
- **Error propagation**: dbt test failures bubble up through dbt → Airflow → alertmanager
- **Correlated logs**: Structured logs keyed to the same trace ID as spans
- **Warehouse metrics**: Simulated Snowflake warehouse utilization (credit usage, active queries, queue depth)

---

## Architecture

Each logical service has an isolated OTel stack:

```python
tracer_provider, meter_provider, logger_provider = create_service_telemetry("airflow-scheduler")
```

Trace context propagates across services using the W3C `traceparent` standard via
`context.attach()` / `context.get_current()` — the same mechanism used in production.

All signals route through an OTel Collector before reaching Observe:

```
[Simulator] --OTLP/HTTP--> [OTel Collector :4318] --OTLP/HTTP--> [Observe]
```

---

## Quick start

**Prerequisites**: Python 3.9+, an OTel Collector running on `localhost:4318`

```bash
git clone https://github.com/sfc-gh-lquigley/pipeline-simulator
cd pipeline-simulator

python -m venv venv
source venv/bin/activate
pip install -r requirements.txt

export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
python pipeline_simulator.py
```

### OTel Collector

A ready-to-use collector config targeting Observe is included (`otelcol-config.yaml`).
Set credentials and start:

```bash
export OBSERVE_CUSTOMER_ID=<your customer ID>
export OBSERVE_TOKEN=<your datastream token>
otelcol-contrib --config otelcol-config.yaml
```

---

## Configuration

Edit `config.py` to adjust behaviour:

| Setting | Default | Description |
|---|---|---|
| `AIRFLOW.schedule_interval_seconds` | `300` | How often a DAG run fires (5 min) |
| `AIRFLOW.task_failure_rate` | `0.05` | Probability a task fails |
| `DBT.test_failure_rate` | `0.1` | Probability a dbt test fails |
| `SNOWFLAKE.warehouse` | `TRANSFORM_WH_XS` | Warehouse name on CLIENT spans |
| `OTEL_ENDPOINT` | `http://localhost:4318` | OTel Collector endpoint |

---

## How this differs from a real production deployment

The **instrumentation pattern** is production-accurate. The **events are synthetic**.

| Aspect | This simulator | Production |
|---|---|---|
| Span structure and attributes | Identical — same attribute names, SpanKind values, and hierarchy | Real Airflow + dbt emit the same shape |
| Trace context propagation | `context.attach()` across TracerProviders — same W3C `traceparent` mechanism | Airflow injects `TRACEPARENT` env var before calling dbt subprocess |
| `db.statement` on Snowflake CLIENT spans | Realistic SQL strings (MERGE, CREATE TABLE AS SELECT) | Real query text from dbt model compilation |
| `db.snowflake.query_id` | Random hex string | Actual Snowflake Query ID from result metadata |
| Task durations | `asyncio.sleep()` with jitter | Real task execution time |
| DAG failures | Randomly injected at configured rate | Actual task exceptions |
| dbt test failures | Randomly injected at configured rate | Real data quality violations |

### Deploying for real

To replace this simulator with actual Airflow + dbt instrumentation:

**Airflow** (2.7+): Enable built-in OTel support in `airflow.cfg`:
```ini
[traces]
otel_on = True
otel_host = your-otel-collector
otel_port = 4318
```

**dbt** (Core 1.8+): Set environment variables before each run:
```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=http://your-otel-collector:4318
export OTEL_SERVICE_NAME=dbt-cloud
export TRACEPARENT=<injected by Airflow task>
dbt run --target prod
```

The trace structure in Observe will be identical to what this simulator produces.
See [`docs/airflow-dbt-production-guide.md`](docs/airflow-dbt-production-guide.md) for
the full production instrumentation reference.

### Choosing the right deployment model

The key variable is whether your tools are self-hosted or fully managed SaaS — specifically
whether you can inject environment variables into the execution environment and whether an
OTel Collector is reachable from the workers.

```
┌─────────────────────────────────────────────────────┐
│  START: How is Airflow deployed?                    │
└─────────────────────────────────────────────────────┘
          │
    ┌─────┴──────────────────────────────────────────┐
    │                                                │
    ▼                                                ▼
Self-hosted                                   Managed SaaS
(EC2 / VMs / K8s /                     (MWAA / Cloud Composer /
 Astronomer on your cloud)              Astronomer Cloud)
    │                                                │
    │ Can set env vars ✓                             │ Set endpoint in
    │ Full network control ✓                         │ platform config ✓
    │                                                │ Collector must be
    │                                                │ in same VPC/network
    └───────────────────┬────────────────────────────┘
                        │
              ┌─────────▼─────────┐
              │ Is dbt Core or    │
              │ dbt Cloud (SaaS)? │
              └─────────┬─────────┘
                        │
          ┌─────────────┴───────────────┐
          │                             │
          ▼                             ▼
    dbt Core                       dbt Cloud
    (self-hosted)                  (fully managed SaaS)
          │                             │
          │                             │ No env var access
          │                             │ No subprocess control
          ▼                             ▼
  ┌───────────────────┐      ┌──────────────────────────┐
  │ SET env vars:     │      │ Deploy webhook receiver:  │
  │ OTEL_EXPORTER_   │      │ Lambda / container that   │
  │ OTLP_ENDPOINT    │      │ converts dbt Cloud job    │
  │ TRACEPARENT      │      │ completion webhooks →     │
  │ (injected by     │      │ OTel spans                │
  │  Airflow task)   │      └──────────────────────────┘
  └───────────────────┘                │
          │                            │ No TRACEPARENT possible
          ▼                            ▼
  ✅ FULL END-TO-END          ⚠️  DISCONNECTED TRACES
  TRACE                       Airflow trace + separate
  airflow → worker →          dbt trace (not linked)
  dbt → snowflake
```

**Quick-reference matrix**

| Airflow deployment | dbt deployment | Collector placement | End-to-end trace? |
|---|---|---|---|
| Self-hosted (EC2/VMs) | dbt Core | Same host (`localhost:4318`) | ✅ Yes |
| Kubernetes (any) | dbt Core | Sidecar or cluster deployment | ✅ Yes |
| MWAA (AWS managed) | dbt Core | EC2/ECS in same VPC | ✅ Yes |
| Astronomer (your cloud) | dbt Core | K8s deployment in same cluster | ✅ Yes |
| Cloud Composer (GCP) | dbt Core | GCE instance in same VPC | ✅ Yes |
| Any of the above | **dbt Cloud (SaaS)** | Collector for Airflow + webhook receiver forwarding to Observe logs | ⚠️ Disconnected |

The only hard blocker to a full end-to-end trace is **dbt Cloud** — because you cannot
inject `TRACEPARENT` into a managed SaaS runner. Converting the webhook to an OTel span
creates a disconnected APM node with no edges, which adds no diagnostic value over a
structured log. For dbt Cloud, ingest the webhook payload as a log event in Observe instead.
