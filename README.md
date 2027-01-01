# otel-pipeline

[![ci](https://github.com/builtbyshailendra/otel-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/builtbyshailendra/otel-pipeline/actions/workflows/ci.yml)

Telemetry you can trust and afford. An instrumented Go service sends traces, metrics and logs to **its own OpenTelemetry Collector**, built with the official builder and including a **processor I wrote that strips secrets and personal data**. **Tail-based sampling** in the collector keeps every failed or slow request while dropping most of the rest.

Go 1.27 · OpenTelemetry Go SDK 1.47 · Collector v0.165 (core v1.71) · contrib tail sampling and file exporter. Personal learning project, built pairing with Claude Code. Everything ran on this laptop as real processes; no observability backend is involved (the collector writes files).

## Results (2,000 checkouts per scenario)

| Scenario | Errors kept | Slow kept | Trace data | Secrets reaching the output |
|---|---|---|---|---|
| raw (no scrubbing, no sampling) | 102 / 102 | 34 / 34 | 6,000 KB | 10,306 |
| head sampling 10% + scrub | **11 / 102** | **2 / 34** | 565 KB | 0 |
| tail sampling + scrub | **102 / 102** | **34 / 34** | 1,424 KB (−76%) | 0 |

Other numbers:
- The scrub processor handles 1,000 all-leaky spans in 13.5 ms, down from 35 ms before cheap pre-checks.
- The custom collector has seven components in a 45.7 MB binary.

## How it fits together

```text
loadgen ──traceparent──► checkout ──┐   (OTel Go SDK: traces, metrics, logs; OTLP/HTTP)
   └────────────────────────────────┴──► otelcol-pipeline (built with ocb)
                                            otlp receiver
                                            → memory_limiter → scrub → tail_sampling → batch
                                            → file exporter (traces.jsonl, logs.jsonl, metrics.jsonl)
                                            own metrics on :COLLECTOR_METRICS_PORT (scrub_redactions, ...)
```

## Try it

```bash
go tool builder --config collector/builder-config.yaml   # builds collector/_build/otelcol-pipeline
go test ./... && (cd scrubprocessor && go test ./...)     # unit tests
go test ./e2e -v                                          # the three scenarios, ~40 s
go run ./cmd/gapcheck                                     # empty-chart cases: service, traffic or telemetry?
```

## Did the service fail, or did the telemetry stop?

An empty chart can mean no failures, no traffic or a broken exporter, and the on-call response is different for each. `internal/gapcheck` keeps the telemetry path as it is and adds two observations outside it:

- **A canary** calls each region's service every 30 s from outside. The prober records whether the call worked, and the service records the canary's ID in its own telemetry, so the marker has to travel the whole pipeline to arrive.
- **Edge counts**: the load balancer's requests and failures per region per minute, reported through a separate channel.

A classifier reads the backend, the canary, the edge counts and the collector's own metrics (queue depth and drops, plus the age of the oldest queued sample in the model; a real collector has no metric for that age), and says one of: healthy, idle, failing, down, telemetry stopped while the service serves, or unknown. Three rules carry most of the weight:

- **Freshness is the newest sample time, never the newest arrival.** A replayed or late export fills in history but can't make a region look fresh, and a repeated sample is ignored.
- **Down needs evidence from outside the pipeline**: failed canary calls, with refusals at the edge. Silence alone is never down.
- **When the telemetry, the canary and the edge counts are all silent, the answer is unknown**, never healthy and never down.

Six 40-minute runs of two regions (`internal/gapcheck/scenarios.go`, written before the classifier), each with a 15-minute fault in eu-west. Each run compares this status with a usual dashboard, where no data raises no alert, and with that dashboard plus an alert on the age of the newest arrival:

| Fault in eu-west | Must say | Says it within | Usual dashboard: healthy while it wasn't | With an arrival-age alert |
|---|---|---|---|---|
| Exporter can't reach the backend | telemetry stopped, service serving | 46 s | 900 s (all of it) | 121 s |
| Service stopped | down | 31 s | 900 s | 121 s |
| No traffic, canary only | idle | 64 s | 900 s | 900 s |
| Service can't reach the collector (the demo) | telemetry stopped, service serving | 46 s | 900 s | 121 s |
| Telemetry, canary and edge all silent | unknown | 100 s | 900 s | 121 s |
| Exporter paused, and an old success replayed at minute 15 | telemetry stopped, service serving | 46 s | 900 s | **242 s**: the replay reset it |

- **The careful status is healthy only while a fault is being detected**: at most 46 s in these runs, 64 s with no traffic (an edge minute has to end). It raises 1 s of false alarm in total, at the restart in the service-stopped run.
- **The other region never changes**: after the first minute, us-east is right every second of every run, in every view.
- **The replay changes nothing** in the careful status, second for second: the replayed export is ignored as a duplicate. The arrival-age alert goes back to healthy for two more minutes.
- **The collector's own metrics say where the break is.** A growing queue means the break is after the collector. No readable metrics means the collector is unreachable. An empty queue with no data means the break is between the service and the collector.

What the recovery leaves, in 10-second exports for eu-west (ground truth from the simulation):

| Fault | Recovered, arrived late | Never arrived | Why |
|---|---|---|---|
| Exporter paused 15 min | 60 (10 min) | 30 (5 min) | the collector's queue holds 60 exports, then drops |
| Service can't reach the collector | 4 | 83 | the SDK's exporter gives up after 60 s of retries |
| Service stopped | 0 | 0 | nothing was produced; the edge counted 100% refusals |

After recovery the backend's minutes are shown three ways, on time, late or missing, so a late backfill never looks like data that was there all along, and a gap never looks like zero traffic.

**What this is and isn't.** The pipeline is a model on a virtual clock in 1-second steps: the SDK's export interval and retry limit, the collector's bounded sending queue, the canary, the edge. The classifier is the real code, and it sees only what would reach a monitor. The same checks pass for 20 seeds (`runs_test.go`). The limits (45 s for data, 75 s for the canary) fit a 10 s export interval and would need tuning for another one.

**Checked against the real collector.** `e2e/outage_test.go` runs the collector binary built above with an OTLP/HTTP exporter (`collector/outage.yaml`) against a small backend that answers 503 for 8 s, exports every 250 ms, and feeds what really arrived into the classifier with the limits scaled to match (1.2 s for data). Two runs, one with room in the queue and one with a queue of 5 (`results/outage.json`):

| Queue | Sent | Arrived | Refused by the collector | Largest queue | Replayed lag | Status during the outage |
|---|---|---|---|---|---|---|
| 1000 | 60 | 60 | 0 | 32 | 8.2 s | telemetry stopped, break after the collector |
| 5 | 60 | 33 | 27 | 5 | 8.1 s | telemetry stopped, break after the collector |

- **The queue shows in the collector's own metrics** (`otelcol_exporter_queue_size`) and empties after the backend returns, so "the break is after the collector" rests on something a monitor can read.
- **Replayed exports keep their sample time**, arrive oldest first, and none arrived twice.
- **Refused exports are counted** (`otelcol_exporter_enqueue_failed_metric_points`), and the count equals what the backend never got: 27 and 27.
- **The status never said down**, and was healthy again 0.1 to 0.3 s after the backend returned.
- **Where the model and the collector differ:** the collector doesn't report the age of its oldest queued export, so on a real collector the status can show the queue depth and drops but not that age. The replay of 32 exports took well under a second, so an arrival-age alert was wrong for one 50 ms step here. The 242 s in the table above comes from an old success replayed on purpose, which this run doesn't try.

Demo: `docs/gapcheck.html` (open it locally) plays each run minute by minute, with the careful status, what is true and the two dashboards side by side. Start with "collector disconnected": requests keep succeeding, the usual dashboard stays green, and the careful status changes to "telemetry stopped, service serving" after 46 s.

```bash
go test ./internal/gapcheck          # classifier rules, six runs, 20 seeds, replay and recovery checks
go run ./cmd/gapcheck -write         # regenerate results/gapcheck.json and the demo's data
go test ./e2e -run Outage -v         # the backend outage against the real collector (about 40 s)
```

## Build log

### Step 1: an instrumented service that leaks, on purpose

- `internal/telemetry`: the OpenTelemetry Go SDK (v1.47) for all three signals, exported over OTLP/HTTP: traces (batching, `ParentBased(TraceIDRatioBased)` head sampling from `HEAD_SAMPLE_RATIO`), metrics (every second), logs (Go's `slog` bridged to OTel, so every log line carries its trace and span ID). W3C trace context propagation.
- `internal/checkout`: `POST /checkout` with three child spans (load cart, charge card, send receipt), a request counter and a latency histogram. About 5% of payments fail and 2% are slow. It also leaks the way real services do: the customer's email and card number in span attributes, an `Authorization` header copied onto a span, and the card number in an error log.
- `cmd/loadgen`: an instrumented client, so every trace spans two services (`loadgen` → `checkout`).

Test (in-memory exporters): 200 checkouts produce 200 complete traces; every HTTP failure is a trace marked as an error with no receipt span; slow ones carry a "provider retried" event; the latency histogram carries exemplars (8 here) linking buckets to example traces.

What broke: the test looked for a server span named `POST /checkout`; the current HTTP conventions name it `{method} {route}`, and just `POST` when no route is known (the test has no router). The test now finds the server span by its kind.

### Step 2: a collector processor that scrubs secrets and personal data

`scrubprocessor/` is an OpenTelemetry Collector component (its own Go module, built on the collector's `processor`, `processorhelper` and `pdata` packages, v1.71/v0.165):

- **Drop** attribute keys that must never leave (Authorization and cookie headers, passwords), matched case-insensitively.
- **Mask** values in any string, nested map or list: card numbers (13–19 digits, **only if they pass the Luhn checksum**, so order numbers and timestamps survive), emails, bearer tokens, JWTs, AWS access keys, each replaced with `[REDACTED:<kind>]`.
- Covers resource, span, span-event and span-link attributes, span status messages, log attributes, and log bodies (plain or structured).
- `allow_keys` exempts known-safe fields; an unknown detector name fails config validation at startup instead of silently scrubbing nothing.
- Counts what it does on the collector's own metrics (`scrub_redactions{detector,signal}`, `scrub_dropped_attributes`).
- Declares `MutatesData`, so the collector gives it its own copy when a pipeline fans out.

Tests use the collector's own helpers (`processortest`, `consumertest` sinks): 11 redaction cases including two Luhn-failing numbers that must survive, a full leaky trace (resource, nested map, status message, exception event, a mixed-case header key, an allow-listed ID), structured log bodies, and config validation.

**Performance.** Benchmark: a batch of 1,000 spans that *all* contain secrets (the worst case). First version: **35 ms** per batch (157,000 allocations): every string went through five regular expressions. Adding a cheap check before each one (no `@` → can't be an email; fewer than 13 digits → can't be a card) brought it to **13.5 ms** (61,000 allocations), 2.6× faster. Clean strings, the normal case, now skip the regular expressions entirely.

### Step 3: a custom collector, and the experiment

**The collector.** `collector/builder-config.yaml` lists exactly seven components (OTLP receiver; memory limiter, batch, tail sampling and this repo's `scrub` processors; debug and file exporters), and the OpenTelemetry Collector Builder (`go tool builder`, v0.165.0, pinned as a Go tool) generates and compiles them into one binary: 45.7 MB, about 4.5 minutes to generate, fetch and compile here. `collector/*.yaml` are the configs; the collector merges `common.yaml` with one scenario file.

**The experiment** (`e2e/e2e_test.go`): the real collector, service and load generator as separate processes, 2,000 checkouts per scenario, then the collector's output files are parsed and checked against what the load generator sent:

| Scenario | Traces kept | Spans | Trace data | Errors kept | Slow (≥ 500 ms) kept | Others kept | Secrets in the output |
|---|---|---|---|---|---|---|---|
| **raw**: no scrubbing, no sampling | 2,000 | 11,898 | 6,000 KB | 102 / 102 | 34 / 34 | 1,864 / 1,864 | **10,306**: 2,204 card numbers, 4,102 emails, 2,000 bearer JWTs, 2,000 auth-header keys |
| **head**: scrub + 10% head sampling in the services | 188 | 1,117 | 565 KB | **11 / 102** | **2 / 34** | 175 / 1,864 | 0 |
| **tail**: scrub + tail sampling in the collector | 330 | 1,878 | 1,424 KB | **102 / 102** | **34 / 34** | 194 / 1,864 (10.4%) | 0 |

What it shows:
- **Head sampling throws away what you need most.** It decides when a trace starts, so it kept about 1 in 10 of everything: 11 of the 102 failed checkouts and 2 of the 34 slow ones.
- **Tail sampling keeps every error and every slow trace** and still cuts trace volume by 76% (6,000 → 1,424 KB). It's bigger than head sampling's output because the traces it keeps on purpose are the long ones, with exception events.
- **Nothing sensitive survived scrubbing**: 0 of 10,306. The processor's own metrics account for it: 2,102 card numbers in traces (attributes and exception events), 102 in logs, 4,102 emails; the 2,000 Authorization headers were dropped by key.
- **Sampling traces doesn't reduce logs**: all 2,103 log records arrived in every scenario. Log volume needs its own policy (levels, or keeping logs only for sampled traces).

What broke:
1. **The services wouldn't start**: `conflicting Schema URL: .../1.43.0 and .../1.37.0`. The SDK's default resource uses semantic conventions 1.43.0; my code imported the 1.37.0 package, and merging resources with different schema URLs is an error. The unit test hadn't caught it because it never ran `telemetry.Setup`; the end-to-end run did. Fixed by importing the matching version; in 1.43, `deployment.environment.name` is an enumerated key, so the helper function changed too.

### Step 4: docs

This README's summary, `LEARN.md`, and an interview brief. Where it stands: unit tests, processor tests and the end-to-end experiment pass, locally and in CI (badge above; CI builds the collector too). Published 20 Nov 2026.
