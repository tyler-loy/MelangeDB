# Observability

MelangeDB is instrumented with OpenTelemetry from the first commit, not retrofitted.

> **The rule, as with [CONFIGURATION.md](CONFIGURATION.md):** when a phase adds a span or a metric, it is
> recorded in this document in the same change. **Signal names are public API.** The moment someone builds a
> dashboard or an alert on `melange.applier.lag`, renaming it is a breaking change — so names get the same care
> as method signatures.

Each row lands with its phase. The phase 01 spans and metrics are implemented and asserted by tests over a
collecting `ActivityListener` / `MeterListener`. The phase 03 rows — `melange.subscription.initial`, the
sampled `melange.subscription.delta` (ratio: `Telemetry:DeltaSpanSampleRatio`), `melange.subscriptions.active`,
`melange.subscription.delta_rows`, `melange.subscription.conflated_rows` (ops a conflated table's
merge composed away before sending, road-to-0.6 phase 37: `delta_rows` minus this is what reached
the wire), `melange.subscription.rejected` (dimension: the wire error code), and
`melange.connections.active` — shipped with the transport, emitted on the same `MelangeDB` source and meter.
`CallReducer`'s `traceparent` shipped as specified below: the server parses it into an `ActivityContext` that
parents the `melange.reducer` span directly. The phase 04 rows — `melange.ratelimit.rejected` (dimension:
reducer) and `melange.policy.rows_filtered` (dimension: table) — shipped with identity and policies, on the
same meter. Neither carries an identity dimension, per the cardinality rule below: *whose* call was limited
belongs on the span and in the log, never on a time series. The phase 05 rows — the `melange.scheduler.tick`
span (a new trace root, with the fire's `melange.reducer` span as its child), `melange.scheduler.overruns`
(dimension: reducer; one increment per overrun event), and `melange.scheduler.tick.duration` — shipped with
the scheduler. `melange.shard` stays off the tick span until phase 09 gives timer tables a placement. The
phase 06 rows — the `melange.event.handle` span (a new trace **linked** to the emitting transaction's span,
never parented under it, exactly as specified below; a subscriber catching up from the log gets no link, since
the emitting trace is gone), `melange.events.queue_depth` (the bounded in-memory delivery window), and
`melange.events.deadlettered` (dimension: `event_type` — bounded, being a code-declared set) — shipped with the
event bus on the same source and meter. The phase 07 rows — `melange.store.resident_bytes`,
`melange.store.page_faults`, and `melange.store.scan_rows` (dimension: `table` on all three — bounded, being
the schema) — shipped with the paged store: the hot store self-reports per-table statistics through
`IHotStore.Statistics()`, and the engine's telemetry exposes them as observable instruments, so both store
engines feed the same signals. `page_faults` counts rows served from disk instead of the buffer pool (always
zero for the in-memory store); `scan_rows` counts rows returned by full scans, the runtime shadow of analyzer
MELANGE0017. Phase 08 shipped no new metric — `melange.applier.lag` has carried the postgres applier's story
since phase 01 by design; the tier registers as a decoupled applier, so its checkpoint appears there under
`applier="postgres"` and pins log truncation like any other. The `melange.apply` span is emitted per
**batch** by the Postgres applier as specified below, with one honest narrowing: it starts a new trace with
no links, because a log record persists no trace context — a catch-up batch may cover a hundred committed
transactions whose traces are long gone. (The event bus can link because it carries the emitter's context in
memory; a durable log cannot.) The `melange-applier` health check shipped this phase; its threshold is
`HealthChecks:ApplierLagThreshold`.

## The dependency decision

**`MelangeDB.Core` takes no telemetry package reference at all** — not OpenTelemetry, and not even
`System.Diagnostics.DiagnosticSource`, since `ActivitySource` and `Meter` are in the `net10.0` framework. (The
SDK confirms this: adding the package errors with NU1510, "will not be pruned… likely unnecessary.")

So MelangeDB emits through built-in primitives — `ActivitySource` for traces, `Meter` for metrics, `ILogger` for
logs — and the *host application* chooses exporters. This is the same pattern ASP.NET Core, `HttpClient`, and
EF Core use, and it matters for three reasons:

1. A library that forces an exporter choice on its consumer is a library people fight.
2. Any OpenTelemetry setup, any vendor SDK, or no telemetry at all all work unchanged.
3. It costs nothing when unused — an `ActivitySource` with no listener is a null check.

`MelangeDB.OpenTelemetry` exists purely as convenience, registering the source and meter names. Its
two `AddMelangeDbInstrumentation()` methods live in OpenTelemetry's own `OpenTelemetry.Trace` and
`OpenTelemetry.Metrics` namespaces, as instrumentation packages' methods do, so the call needs no extra
`using`. (Releases up to 0.5.3 published the package empty; use the equivalent below on those.)

```csharp
builder.Services.AddOpenTelemetry()
    .WithTracing(t => t.AddMelangeDbInstrumentation().AddOtlpExporter())
    .WithMetrics(m => m.AddMelangeDbInstrumentation().AddOtlpExporter());
```

Equivalent without the package — which must keep working:

```csharp
.WithTracing(t => t.AddSource("MelangeDB").AddOtlpExporter())
.WithMetrics(m => m.AddMeter("MelangeDB").AddOtlpExporter())
```

### In the Aspire dashboard

Under an Aspire AppHost ([ASPIRE.md](ASPIRE.md)), the two `AddMelangeDbInstrumentation()` calls go in
the `ServiceDefaults` project beside the template's own instrumentation, and the template's
`UseOtlpExporter()` does the exporting: the AppHost sets `OTEL_EXPORTER_OTLP_ENDPOINT` and
`OTEL_SERVICE_NAME` for each node, so the dashboard shows every node's spans and metrics under its
resource name (`hub`, `shard-a`, ...). Nothing else changes: the names, the attributes and the
cardinality rules below are the same in the dashboard as in any other backend.
`samples/MelangeDB.Sample.ClusterHost/ServiceDefaults.cs` is a worked example.

## The cardinality and privacy trap

Getting this wrong is expensive in a real observability bill, and it is the single easiest mistake to make here.

- **Reducer name, table name, applier name, and outcome are bounded** — safe as metric dimensions.
- **Caller identity, row keys, and shard keys are unbounded.** They belong on **spans** (where they're
  per-trace and invaluable for chasing one player's problem) and must **never** be metric dimensions — one
  identity dimension on a counter is one time series per player, forever.
- **Reducer arguments are never auto-attached to spans.** They can contain anything, including secrets, and the
  commit log already records them. Opt-in per reducer at most.
- `Telemetry:IncludeCallerIdentity` exists so identity can be dropped entirely where that's a privacy
  requirement.

## Traces and the log do different jobs

The commit log already records caller, reducer name, arguments, and timestamp for every transaction — a
complete ordered audit trail (see [THREAT-MODEL.md](THREAT-MODEL.md)). So tracing is **not** for *what happened*.

- **The log answers "what happened, and in what order."** It's the truth.
- **Traces answer "how long did it take, and what caused what."** Latency and causality.

Don't duplicate the log into span attributes.

## Spans

Source name: `MelangeDB`.

| Span | Phase | Attributes | Notes |
| --- | --- | --- | --- |
| `melange.reducer` | 01 | `melange.reducer.name`, `melange.outcome` (`commit`/`abort`/`rejected`), `melange.writeset.rows`; `melange.caller` unless `Telemetry:IncludeCallerIdentity` is off; `melange.reducer.args` only when `Telemetry:IncludeReducerArguments` is opted in (formatted values for in-process calls; the hex-encoded argument payload, capped at 256 bytes, for encoded dispatch) | The root span for client-initiated work. |
| `melange.commit` | 01 | `melange.lsn`, `melange.writeset.bytes` | The locked critical section — since phase 17 the append alone, because the durability wait runs after the lock releases. The `melange.fsync` span belongs to whichever transaction performed the shared flush (a lone caller's own, under group commit possibly another commit's trace), so durability cost stays isolated from serialization cost without pretending a batch's flush was private. |
| `melange.apply` | 01 | `melange.applier` | One per applier, per batch. |
| `melange.subscription.initial` | 03 | `melange.table`, `melange.rows`, `melange.bytes` | The expensive half of a subscription; worth its own span. |
| `melange.subscription.delta` | 03 | `melange.table`, `melange.subscribers` | Sampled — this is the highest-frequency operation in the system and must not be traced per row op at full rate. |
| `melange.event.handle` | 06 | `melange.event.type`, `melange.handler` | **Linked, not parented** — see below. |
| `melange.scheduler.tick` | 05 | `melange.reducer.name`, `melange.shard` (attribute from 09) | A tick has no client parent, so it starts a new trace. |
| `melange.producer` | 26 | `melange.producer.name`, `melange.producer.outcome` (`ok`/`invalid_args`/`rate_limited`/`denied`/`rejected`/`timeout`/`too_many_bytes`/`error`); `melange.caller` unless `Telemetry:IncludeCallerIdentity` is off | Parented to the client's `traceparent` when one was sent, as `melange.reducer` is. Producers write nothing, so no `melange.commit` span ever sits under one. |
| `melange.mcp.tool` | 29 | `melange.mcp.tool` (the tool's name), `melange.mcp.outcome` (`ok`/`refused`/`error`), `melange.error.code` on a refusal (the wire code: `sql_disabled`, `reducer_not_allowed`, `rejected`, ...), `melange.reducer` for `call_reducer` | One per agent tool call on the MCP endpoint. A `call_reducer` span parents the call's `melange.reducer` span, which records the caller under `Telemetry:IncludeCallerIdentity` as always. |
| `melange.handoff` | 09 | `melange.shard.from`, `melange.shard.to` | Spans two processes. This is where distributed tracing earns its keep. |

A `melange.reducer` span that exceeds `Telemetry:SlowReducerMs` additionally carries a
`melange.slow_reducer` span event and produces a warning log entry (`1003`) — shipped with phase 02,
threshold live-reloadable. Both carry the same split, because a slow transaction has more than one cause
and they call for opposite responses:

| Field | Span event tag | Log field | What a large value means |
| --- | --- | --- | --- |
| Locked | `melange.locked_ms` | `LockedMs` | How long the write lock was held — global write latency, and what a snapshot transaction is thresholded on. |
| Total | `melange.duration_ms` | `DurationMs` | The whole transaction, durability wait included — and what a serialized transaction is thresholded on. Since phase 17 it exceeds `LockedMs` by that wait even under `Isolation.Serialized`. |
| Fired measure | `melange.fired_measure` | `FiredMeasure` | Which of the two above crossed the threshold: `total` or `write-lock hold`. |
| Body | `melange.body_ms` | `BodyMs` | The module does too much per transaction — narrow the window. |
| Commit | `melange.commit_ms` | `CommitMs` | The log append — buffered since phase 17, so the disk no longer appears here. |
| Fsync | `melange.fsync_ms` | `FsyncMs` | The durability wait this caller experienced — under group commit the shared flush's cost from this transaction's seat. Disk contention on this host — infrastructure, not application. |
| Post-commit | `melange.post_commit_ms` | `PostCommitMs` | A commit observer, an applier handoff, or an automatic snapshot. |
| Rows | `melange.writeset.rows` | `Rows` | Sizes the transaction; a wide body with one row op is a read-side problem. |
| Isolation | `melange.isolation` | `Isolation` | `serialized` or `snapshot` — which of the two numbers above to believe. |

**`LockedMs` is the stall; `DurationMs` is the experience.** Under the default `Isolation.Serialized` the
two differ only by the durability wait (phase 17 moved the fsync outside the lock), so a large gap between
them on a serialized transaction reads as disk, not contention. Under `Isolation.Snapshot` the body also
ran outside the lock, so the gap is the body plus the wait. `melange.isolation` is also a tag on the
`melange.reducer` span itself, so the two populations can be separated before any warning is involved.

**The threshold fires on a different number per isolation level, and the line says which.** A serialized
transaction is thresholded on the **total**: its body ran under the lock, and the durability wait after it
is latency the caller paid, so a stalled disk behind a trivial body still warns — telling those two apart is
what this warning is for. A snapshot transaction is thresholded on the **locked portion** alone, because a
long body is precisely what that isolation level exists to allow; a 500 ms snapshot body does not warn at
all, since it froze nothing, and an alert built to catch write stalls should not fire on a reducer that
caused none.

**So counting long `melange.reducer` spans does not count missing `1003`s.** A snapshot span can run
far past the threshold, in its body or in its durability wait, both outside the lock, and correctly
produce no warning. That is the whole population of slow spans in a workload whose sweeps declare
`Isolation.Snapshot`. [#203](https://github.com/tyler-loy/MelangeDB/issues/203) was opened on exactly this
comparison: 139 production spans over 50 ms in nine days and a handful of `1003`s, every one of the 139 a
snapshot reducer. To find snapshot transactions that are slow *for their caller*, query the span
duration filtered on `melange.isolation = snapshot`; the `1003` stream is for write stalls.

Both numbers are always printed, and `FiredMeasure` names the one that crossed. That field exists because
the message previously asserted the locked portion had crossed the threshold on both paths, which was false
on the serialized one whenever an fsync wait sat between the two numbers — a line reading "held the write
lock 48.9ms, over the … threshold of 50ms" ([#150](https://github.com/tyler-loy/MelangeDB/issues/150)).

`76.9ms body / 2.3ms commit` and `0.5ms body / 141.7ms commit (141.6ms fsync)` are the two failures that
used to produce identical warnings — one fixed in the module, one on the host. Body time is measured
directly rather than derived as *total − commit*: commit observers, applier notification, and any automatic
snapshot run after the append but inside the same span, so subtracting would bill all of them to the
reducer body.

**The fsync field is absent, not zero, when the flush was deferred.** Under `CommitLog:FsyncPolicy` of
`Interval` or `OsBuffered` the flush happens on a timer thread or not at all, so no durability cost belongs
to the appending transaction; a zero would read as "the disk was instant". Those warnings keep event id
`1003` — alerts key on the id — under the event name `SlowReducerDeferredFsync` rather than `SlowReducer`.
Under `OnCommit` the field is always present and can legitimately be near zero: a commit whose record an
in-flight flush already covered waited almost nothing, which is group commit doing its job — the
`melange.log.group_commit.batch_size` histogram beside it is how the amortized view is derived without
either metric lying.

**A transaction that aborts warns too.** For a serialized transaction, rolling back costs nothing and buys
nothing: the write lock was held for the full duration either way, so a reducer that walks five thousand rows
and then rejects the move stalls every other writer exactly as long as one that commits. Those entries carry
`melange.outcome` / `Outcome` — `abort` for a bug, `rejected` for an ordinary refusal that happened to be
expensive — under the event name `SlowReducerAborted`, again on id `1003`. They report `LockedMs`,
`DurationMs`, and `BodyMs` only: nothing was appended, so there is no commit, fsync, or post-commit to
attribute, and zeroes would invite a dashboard to average them into the committed ones. A rejection is a
normal outcome and warning on it is deliberate, because "rejections are cheap" is exactly the assumption that
makes a validating reducer expensive; an alert that disagrees can filter on `Outcome`. A *snapshot*
transaction that threw in its body held no lock and so does not reach this warning at all; one rejected by a
commit guard reports the commit attempt it did hold.

**`1004 SnapshotIsolationUnavailable`** fires once per engine when a reducer declares
`Isolation.Snapshot` but the configured hot store does not implement `IReadViewSource`. Such reducers run
serialized — correct, just not faster — and both shipped stores offer pinned reads, so this is a signal about
a custom or future store rather than about a MelangeDB deployment. Degrading rather than refusing to start is
deliberate: isolation is a latency property, not a semantic one. Degrading *silently* is what would be wrong.

**Read reducer duration as global write latency — unless the span says `snapshot`.** For the default
`Isolation.Serialized`, the engine's write lock is held across the entire transaction: body, commit guards,
append, fsync, commit observers, and any automatic snapshot the commit triggers (see
[DESIGN.md §4](DESIGN.md)). Every millisecond on such a `melange.reducer` span is a millisecond in which no
other transaction on that engine could start. So `Telemetry:SlowReducerMs` is not "how slow is too slow for
this caller" but **"how long is it acceptable to freeze the world"**, and a `melange.reducer` histogram is
the closest thing the system has to a write-stall metric. Reads are exempt: subscription fan-out and
committed reads take no lock and keep serving throughout.

A span tagged `melange.isolation=snapshot` breaks that reading, on purpose — its body ran outside the lock,
so its duration is what the reducer cost and **not** what it cost everyone else. Use `melange.locked_ms` for
the write-stall view and filter the histogram by isolation, or a sweep deliberately moved off the lock will
show up as the worst write-latency offender on the dashboard precisely because it stopped being one.

### Context propagation

Two places, both of which need explicit protocol support:

- **Client → server.** The `CallReducer` frame carries a `traceparent`, so a click in a Godot client links to
  the server-side reducer span. Without this, client and server traces are two disconnected stories.
- **Client lifecycle.** The client library emits no telemetry of its own: what it observes, it reports to
  the application. Automatic reconnect (road-to-0.4 phase 28) is reported through `OnReconnecting` (once
  per attempt, with the attempt number, its backoff, and why the last one failed), `OnReconnected`
  (whether the gap was resumed or re-established), and `OnReconnectFailed` (why it stopped). The
  server's side of the same story is already counted: every attempt is a connection, so
  `melange.connections.active` and the transport's disconnect logs show a reconnect storm from where it
  lands.
- **Node → node.** Handoff and cross-shard sagas propagate context, so a player transfer is one trace across
  both nodes rather than two unrelated spans. A handoff bug is close to undebuggable otherwise.
- **Server → client, on failure.** Every HTTP error response carries the ids that find it again, so a user
  reporting a failure hands over something that resolves to the server's own side of it.

### Correlating a failure a user reports

The failure that costs the most to debug is the one a *person* reports: "couldn't connect around nine." The
server was tracing the whole time, so the id existed — it just never reached the caller. Every error body from
the MelangeDB HTTP endpoints carries it, and the same values are stamped on the response headers for a caller
that never reads the body:

```json
{ "error": "unauthorized", "message": "...", "traceId": "4bf92f...", "requestId": "0HN7...:00000001" }
```

| Field | Header | Present when |
| --- | --- | --- |
| `traceId` | `X-Trace-Id` | The host configured tracing — it is `Activity.Current`'s trace id, so it is the id the server's own spans are filed under |
| `requestId` | `X-Request-Id` | Always — it is `HttpContext.TraceIdentifier`, which exists whether or not anything is exporting traces |

Both are written because a deployment that exports no traces still needs *something* quotable, and a deployment
that does export them needs the id its trace store is keyed by. Neither header overwrites one the host's own
middleware already set: a host with its own correlation convention keeps it, and the client is looking the value
up case-insensitively either way.

On the client, a failure of the connect ticket — the step that runs before the socket exists, and so the one a
player hits first — surfaces all of it on `MelangeCallException`:

```csharp
catch (MelangeCallException failure)
{
    // "Couldn't connect (ref 4bf92f...)" — the string worth putting on a boot screen.
    ShowBootError(failure.Message, failure.Reference);
    // failure.Status and failure.ResponseHeaders carry the rest, for a client that wants
    // a header this type does not name.
}
```

`Reference` is the server's `traceId` where it is tracing and its `requestId` otherwise, read from the error body
or, when a proxy answered in the server's place with a body of its own, from the correlation headers. It is null
only when nothing in the chain stamped anything. It also appears in `Message`, ahead of the response body, so a
client that only logs the message still carries the id into a log line that gets truncated.

### Parent vs. link, and why it matters

An event handler runs **after** the emitting transaction commits, possibly much later and possibly on another
node. Making its span a *child* of the reducer span is wrong: it distorts the reducer's duration and produces
traces that never close. The handler gets its own trace with a **span link** back to the emitter.

Same reasoning for appliers: a Postgres applier batch may cover transactions from a hundred different traces, so
it links rather than parents.

## Metrics

Meter name: `MelangeDB`.

| Metric | Type | Unit | Dimensions | Phase |
| --- | --- | --- | --- | --- |
| `melange.transactions` | counter | `{tx}` | `reducer`, `outcome` | 01 |
| `melange.reducer.duration` | histogram | `ms` | `reducer` | 01 |
| `melange.commit.duration` | histogram | `ms` | — | 01 |
| `melange.fsync.duration` | histogram | `ms` | — | 01 |
| `melange.log.group_commit.batch_size` | histogram | `{record}` | — | 17 |
| `melange.writeset.rows` | histogram | `{row}` | `reducer` | 01 |
| `melange.log.head_lsn` | gauge | `{lsn}` | — | 01 |
| `melange.log.truncation_floor` | gauge | `{lsn}` | `floor` | 18 |
| **`melange.log.pinned_records`** | gauge | `{record}` | — | 18 |
| **`melange.applier.lag`** | gauge | `{tx}` | `applier` | 01 |
| `melange.store.resident_bytes` | gauge | `By` | `table` | 07 |
| `melange.store.page_faults` | counter | `{fault}` | `table` | 07 |
| `melange.store.scan_rows` | counter | `{row}` | `table` | 07 |
| `melange.store.log_bytes` | gauge | `By` | `space` | 0.5.0 |
| `melange.store.live_bytes` | gauge | `By` | `space` | 0.5.0 |
| `melange.store.compaction.reclaimed_bytes` | counter | `By` | `space` | 0.5.0 |
| `melange.store.compaction.relocated_bytes` | counter | `By` | `space` | 0.5.0 |
| `melange.store.flush.stalls` | counter | `{stall}` | `space` | 0.5.0 |
| `melange.store.writes` | counter | `{write}` | `space`, `mode` (`in_place`/`append`) | 0.5.0 |
| `melange.store.memory_bytes` | gauge | `By` | `space` | 0.5.0 |
| `melange.store.directory.native_bytes` | gauge | `By` | — | 0.5.0 |
| `melange.store.flush.lag_bytes` | gauge | `By` | `space` | 0.5.0 |
| `melange.store.segments` | gauge | `{segment}` | `space` | 0.5.0 |
| `melange.store.index.entries` | gauge | `{entry}` | `space` | 0.5.0 |
| `melange.store.index.capacity` | gauge | `{slot}` | `space` | 0.5.0 |
| `melange.store.index.resizes` | counter | `{resize}` | `space` | 0.5.0 |
| `melange.store.integrity_failures` | counter | `{record}` | `space` | 0.5.0 |
| `melange.store.compaction.steps` | counter | `{step}` | `space` | 0.5.0 |
| `melange.store.compaction.lock_time` | counter | `s` | `space` | 0.5.0 |
| `melange.subscriptions.active` | gauge | `{sub}` | `table` | 03 |
| `melange.subscription.delta_rows` | counter | `{row}` | `table` | 03 |
| `melange.subscription.conflated_rows` | counter | `{row}` | `table` | 37 |
| `melange.subscription.rejected` | counter | `{sub}` | `reason` | 03 |
| `melange.subscription.rescope.duration` | histogram | `ms` | `table` | 31 |
| `melange.connections.active` | gauge | `{conn}` | — | 03 |
| `melange.ratelimit.rejected` | counter | `{call}` | `reducer` | 04 |
| `melange.producer.calls` | counter | `{call}` | `producer`, `outcome` | 26 |
| `melange.producer.duration` | histogram | `ms` | `producer` | 26 |
| `melange.producer.pin.duration` | histogram | `ms` | `producer` | 26 |
| `melange.policy.rows_filtered` | counter | `{row}` | `table` | 04 |
| `melange.scheduler.overruns` | counter | `{tick}` | `reducer` | 05 |
| `melange.scheduler.tick.duration` | histogram | `ms` | `reducer` | 05 |
| `melange.events.queue_depth` | gauge | `{event}` | — | 06 |
| `melange.events.deadlettered` | counter | `{event}` | `event_type` | 06 |
| `melange.archive.dead_lettered` | counter | `{row}` | `table` | 25 |
| `melange.handoff.duration` | histogram | `ms` | — | 09 (emitted from 31) |
| `melange.handoff.failed` | counter | `{handoff}` | `reason` | 09 (emitted from 31) |
| `melange.shard.owned` | gauge | `{shard}` | `node` | 09 (emitted from 31) |
| `melange.shard.span_violations` | counter | `{tx}` | `reducer` | 09 (emitted from 31) |
| `melange.shard.band_overruns` | counter | `{tx}` | `table` | 31 |
| `melange.cluster.shard.utilization` | gauge | `{ratio}` | `shard`, `node` | 13 |
| `melange.cluster.shard.resident_bytes` | gauge | `By` | `shard`, `node` | 13 |
| `melange.cluster.shard.authoritative_rows` | gauge | `{row}` | `shard`, `node` | 13 |
| `melange.cluster.shard.borrowed_rows` | gauge | `{row}` | `shard`, `node` | 13 |
| `melange.cluster.nodes` | gauge | `{node}` | — | 14 |
| `melange.cluster.provision.outstanding` | gauge | `{ticket}` | — | 14 |
| `melange.cluster.provision.latency` | histogram | `ms` | — | 14 |
| `melange.cluster.decommissions` | counter | `{node}` | — | 14 |
| `melange.cluster.heartbeat.gap` | histogram | `ms` | `node` | 30 |
| `melange.cluster.nodes.declared_dead` | counter | `{node}` | `reason` | 30 |
| `melange.cluster.lease.renewal_gap` | histogram | `ms` | `node` | 30 |
| `melange.cluster.lease.lapses` | counter | `{lapse}` | `node` | 30 |
| `melange.cluster.replica.lag` | gauge | `{record}` | `shard` | 30 |
| `melange.storage.append.duration` | histogram | `ms` | `shard` | 39 |
| `melange.storage.append.size` | histogram | `By` | `shard` | 39 |
| `melange.storage.retries` | counter | `{retry}` | `operation` | 39 |
| `melange.storage.unavailable` | counter | `{request}` | `operation` | 39 |
| `melange.backup.bytes` | counter | `By` | `outcome` | 15 |
| `melange.backup.duration` | histogram | `ms` | `outcome` | 15 |

### Reading the re-scope histogram

`melange.subscription.rescope.duration` is how long one re-scope (a subscribe frame that reuses a
live subscription's id, the moving-area pattern) held the engine's write lock. That covers
compiling the new scope and diffing the rows it leaves and enters. Commits on that engine wait
for it, so its sum over a second is the share of the lock that re-scoping takes from reducers.
A client that re-scopes on every step of a moving player multiplies it by the step rate.

### Reading the liveness instruments

These four are what `Cluster:HeartbeatIntervalMs` and `Cluster:FailureTimeoutMs` should be chosen
from, on the deployment's own hardware and load.

- `melange.cluster.heartbeat.gap` (hub) is the time between consecutive signs of life from one
  node (heartbeats and liveness pings alike), as the hub received them. The hub declares a node
  dead when this exceeds the failure timeout, so its tail is the margin a healthy cluster keeps.
  Pings do not wait for the thread pool on either end, so what remains is a GC pause on either
  end, a node or hub starved of CPU outright, or the network.
- `melange.cluster.lease.renewal_gap` (shard node) is the time from sending one acknowledged
  heartbeat or ping to the reply to the next: how long the lease had to last. The lease lapses when it
  exceeds nine tenths of the hub's failure timeout, so this one runs out first. It reads a little
  longer than the hub's gap, by one round trip.
- `melange.cluster.nodes.declared_dead` (hub, `reason` = `timeout` or `link_lost`) and
  `melange.cluster.lease.lapses` (node) count the outcomes. Outside a real failure both stay at
  zero; a lapse with no matching death is a node that fenced itself on a gap the hub tolerated.

`ClusterMetrics` carries the same four for tests and tools: `HeartbeatGaps` and `LeaseRenewalGaps`
(`LivenessGaps`: count, maximum, and how many exceeded each of a fixed set of thresholds from
500 ms to 10 s), `NodesDeclaredDead`, and `LeaseLapses`.

### Reading the two shard row gauges

`melange.cluster.shard.authoritative_rows` counts only rows in `Partitioned` tables, minus the
border-band copies the shard holds of its neighbours'. That is deliberately narrower than "rows in
this engine", and the narrowing is the point: it answers **what would be permanently lost if this
shard were removed.** Everything excluded comes back on its own — `Local` tables (timer rows above
all) are rebuilt by the shard's init reducer when it next opens, `Replicated` rows are the hub's
copies, and borrowed rows are rebuilt by a band reset. A shard holding nothing but its own timer
row reads as zero here, which is the honest answer.

`melange.cluster.shard.borrowed_rows` is the other half: how much of a neighbour's band this shard
is carrying. Together they separate "this shard is busy" from "this shard is watching something
busy".

`ClusterLoadView.ShardsHoldingNothing` narrows on the pair: shards reporting no authoritative rows,
not drain-quiesced, and heard from recently enough that a node cannot make its shards look empty by
going silent. **It is a narrowing, not a verdict.** Two conditions are deliberately absent — nothing
pinning the log, and unoccupied — because neither can be answered from a sample. Truncation floors
are evaluated only inside a truncation decision under the engine write lock (one of them writes a
file when evaluated, and all of them race a scrape), and sessions live on the gateway. A caller that
acts on the list re-checks both on the owning node, under the engine write lock; the list exists so
that check runs against a handful of shards rather than every shard the cluster has ever created.

**Both are advisory, and the row count is throttled.** `authoritative_rows` is computed in the same
throttled pass that samples resident bytes, so it can be as old as that interval — not one
heartbeat. It has to be: `SampleLoad` runs *inside* the interval its own utilization divides by, so
per-heartbeat work there inflates the denominator and makes shards report as less loaded than they
are, which suppresses scale-out. Both terms of the subtraction are read in that one pass, because
mixing a stale row total with a live borrowed count does not merely age the figure — it invents an
empty shard whenever a band lands.

`borrowed_rows` is read live, since nothing keys emptiness on it, so the two gauges can disagree by
one sampling interval. Anything that *acts* on emptiness — the shard reaper this pair exists to make
possible — must re-decide it **under the owning engine's write lock, in the same hold that stops
further writes**. Nothing weaker will do, and a fresher count is not the missing piece: any count is
stale the instant the lock is released, so the reaper counts and installs its refusal together
(`ShardRuntime.SealIfEmpty`). The gauges narrow the field; they never settle it.

### The four that actually matter

Most of the table is routine. These four are the ones this architecture specifically demands, because each
corresponds to a documented silent failure mode:

- **`melange.applier.lag`** — the whole two-tier design rests on appliers being allowed to lag. The dangerous
  failure is a *silently stalled* Postgres applier: writes keep succeeding while the relational backplane falls hours
  behind and nobody notices until an admin query returns stale data. This metric is that alarm.
- **`melange.store.resident_bytes`** — turns the residency budget from a startup log line into something
  continuously observable. "Does a 20km world fit in 8GB" becomes a dashboard rather than an argument.
- **`melange.scheduler.overruns`** — a tick overrunning its interval is how a simulation death-spirals under
  load. It needs to be visible before players feel it.
- **`melange.shard.span_violations`** — the one contract MelangeDB cannot verify statically: transactions the
  span check refused because their rows resolve to more than one shard. It counts only where the check runs
  (`Cluster:ShardSpanCheck`: Debug builds by default, or `Always`), and a counted transaction was refused, not
  committed. A Release build on the default records nothing here and commits such a transaction, so run a
  staging or canary deployment with `Always` to watch for them.
- **`melange.shard.band_overruns`** — an entity carried past its shard's border band before its handoff
  landed; the write was refused as transient and the caller's retry lands on the destination. A steady rate
  means handoffs are not keeping up with `Cluster:BorderBandChunks`.
- **`melange.log.pinned_records`** — the log is the system of record, so anything that still needs old records
  keeps them, and a holder that stops checkpointing fills a disk with a log that will not compact. Alert on
  this one number; drill into `melange.log.truncation_floor`'s `floor` tag for the name.

### The paged log, for MelangeLog

The `melange.store.*` instruments with a `space` dimension describe the paged tier's logs (`main`
for row records, `blob` for out-of-line bytes columns). MelangeLog, the paged store's only engine
since 0.6, reports them all (FASTER, before 0.6, reported `log_bytes` only). Read them in pairs:

- **`log_bytes` against `live_bytes`** is the garbage compaction has yet to reclaim. With the
  default `HotStore:Compaction:TriggerRatio` of 2 it settles near twice the live bytes, plus the
  in-memory ring and a few segments. A ratio that keeps climbing means compaction cannot keep up:
  check `compaction.lock_time`, and `MaxBytesPerSecond` if set.
- **`writes{mode=append}` against `writes{mode=in_place}`** is how much of the write rate makes
  garbage. Updates to rows still in memory rewrite in place; updates to rows that have left it append.
- **`compaction.lock_time` over `compaction.steps`** is the average time writers and readers waited
  behind one compaction step; `compaction.relocated_bytes` is its write cost.
- **`flush.lag_bytes` and `flush.stalls`**: a lag that sits at its ceiling, with stalls climbing,
  is a disk slower than the write rate.
- **`index.resizes`** each held the store lock while the index rehashed.
- **`integrity_failures`** should stay at zero; anything else is a bad disk or a bug, and the rows
  involved come back intact from the commit log on restart.

**Reading the two truncation gauges.** `melange.log.truncation_floor` reports, per named holder, the highest LSN
it permits compaction to remove — as of the last truncation *decision*, not as of the scrape. Floor providers
run under the engine write lock and one of them writes a file on evaluation (the cluster's borrowed-sidecar
refresh is registered as a floor precisely so it runs at that moment), so evaluating them per scrape would race
engine state and rewrite that sidecar continuously. `melange.log.pinned_records` pairs that cached floor with
the **live** head, which is exactly the number that grows while a stuck holder stands still. Neither series is
published at all until a decision has been made — snapshots off, `Snapshots:TruncateLog` off, or no snapshot
yet: an absent series says "never evaluated", where a zero would say "healthy". The floor names are a small
static set by construction (they name mechanisms, not instances), which is what keeps the `floor` tag on the
right side of the cardinality rule: `snapshot`, `resume-window`, `archive-retention`, `event-bus`, `backup-pin`,
`shard-freeze`, `shard-import`, `shard-sidecar`, `cluster-events`, one per applier name, and `unnamed` for a third-party floor
registered through the overload that takes no name.

## Logs

Structured through `ILogger` with stable `EventId`s so log-based alerts don't break on message rewording.
No parallel logging abstraction — the host's configured providers are the whole story.

Stable ids so far: `1001 TornRecordTruncated`, `1002 AppendRollbackFailed` (01);
`1007 GroupFlushFailed` — a group fsync failed, every commit it covered is failed and rolled back,
and the log rejects appends until restart; Critical, and the `melange-log` health check goes
unhealthy with it (road-to-0.2 phase 17); `1016 CompactionSwapFailed` — a log compaction's
rename was refused, so the log kept its old file: the truncation stands and the next compaction
removes the bytes; Warning, and the log stays writable. Windows renames with POSIX semantics, so
an open reader does not refuse it; on a filesystem without them (FAT), another handle open on the
log does, and one now and then is a race with a read. Every compaction failing means something
holds the file open without sharing delete. `1017 CompactionSwapPoisoned` — a compaction closed the log's file
and could not reopen it, or its rename happened but could not be made durable; Critical, the log
rejects appends until restart like `1007`, and `melange-log` goes unhealthy;
`1018 ShardLogShipFailed` — on shard storage that is not a filesystem (road-to-0.6 phase 39), the
storage did not accept appended records: another owner took the shard, or the storage did not
answer within the deadline. Critical; their outcome is unknown, and the log rejects appends like
`1007`; `1019 ShardStorageTruncationFailed`, Warning — the storage could not drop what a
truncation removed and keeps it until a later one; `1003 SlowReducer` —
also emitted as `SlowReducerDeferredFsync` when the fsync policy defers the flush, and
`SlowReducerAborted` when the transaction did not commit, both under the same id —
`1004 SnapshotIsolationUnavailable`, once per engine when a store offers no pinned reads,
`1101 MelangeStarted`, `1102 MelangeStopped` (02); `1005 CommitObserverFailed`,
`1006 ShapeMigrated` — an additive schema migration at boot: the changes, the rebuild, and the
marker LSN the new shape governs from; Warning-level because automatic must never mean silent
(road-to-0.2 phase 16, [MIGRATION.md](MIGRATION.md)) — `1009 ShapeTiersRecorded` — a boot that filled in each table's tier in a shape sidecar written before
tiers were recorded, taking it from the running code; Information, and once per data directory
(road-to-0.3 phase 25) — `1010 ShapeUniqueRecorded` — a boot that checked every `[Unique]` column
of a shape sidecar written before uniqueness was recorded against its existing rows, found no
duplicates, and recorded the columns in place; Information, and once per data directory
(road-to-0.4 phase 27; a boot that finds duplicates refuses instead, and logs nothing under this id)
— `1011 LogSegmentSealed` — a cluster shard's log opened under a higher ownership term than the
directory was at, so the previous owner's segment was sealed at its last valid record and the new
term appends to its own; Information, once per change of owner (road-to-0.4 phase 30, the storage
fence; anything written to the old segment after this line is not history)
— `1012 LogFollowerBootstrapped` — a shard replica's follower loaded the snapshot and began
following the owner's log from the LSN named; Information, once at start and again after each
`1013` — `1013 LogFollowerStartingOver` — the follower lost its place (a truncation passed its
cursor, or the record it expected was not where the log said) and starts again from the snapshot;
Warning, because a replica doing this repeatedly is a replica that is rarely warm (phase 30)
— `1014 EngineWarmStarted` — an engine took over a log from a replica's projection instead of
recovering from the snapshot, naming the replica's LSN and how many records it replayed past it;
Information, once per promotion (phase 30 step 2e)
— `1015 EngineWarmStartRefused` — a replica's projection was handed over but did not belong to the
log (another epoch or originator, a cursor below the log's base or past its head), so the engine
recovered cold; Warning, because the failover took the slow path it was meant to avoid
— `1008 ShapeAdopted` — a boot that *adopted*
the running code's schema as the meaning of records already on disk, because no shape sidecar
existed: the only possible reading of those bytes, correct only if the upgrade rule was followed,
and until it had an id the one step in this area that happened in silence. Warning, and only ever
over a non-empty directory: a new world naming its first shape reinterprets nothing and says
nothing. Seeing 1008 at all means `Schema:AllowAdoption` was turned on for that boot: it defaults
to `false`, which refuses instead of adopting — `1203 HeartbeatTimeout`,
`1204 ReducerCallFailed` (03); `1104 UnpolicedReducers` (04); `1205 LifecycleReducerFailed`,
`1301 SchedulerOverrun`, `1302 SchedulerTickFailed`, and `1313 SchedulerStopAbandonedFire` — a fire still running ten seconds after the scheduler was told to stop, abandoned rather than waited for; its commit is refused by the engine's drain gate rather than landing after the announced LSN (05); `1401 EventHandlerRetry`, `1402 EventDeadLettered`,
`1403 SubscriberCheckpointEvicted` — the loud eviction the expiry design promises — and
`1404 SubscriberLostPlace`, how a returning subscriber is told it starts from current state, and `1405 EventDispatchLoopsStillRunning` — the bus's stop timed out with loops alive, which used to be silent because the wait discarded its result; a handler still in flight redelivers from its checkpoint next start (06); `1406 EventCheckpointSaveFailed` — the subscriber checkpoints could not be saved, usually because another process holds `melange.events.json` without sharing delete (on Windows), and delivery carries on with them in memory; logged once when saving starts failing, with `1407 EventCheckpointSaveRecovered` when it works again — and `1408 EventDispatchLoopFailed`, a subscriber's dispatch loop failing outside any handler, which resumes from its checkpoint after a backoff instead of ending (#321);
`1501 ResidencyReport` — the startup residency report: per resident table row count and measured bytes, the
buffer-pool cap, and the total they sum to — `1502 SnapshotWritten`, `1503 LogTruncated` — since phase 18 it
names the *governing* floor rather than the anonymous LSN it respected: floor name, floor LSN, records still
pinned behind the head, and the log file's size in bytes — `1504 SnapshotFailed` (an automatic snapshot failing must not fail the committed transaction),
`1505 AutoResidencyDemoted` — an `Auto` table crossing its threshold is the cliff arriving, and it announces
itself — `1506 StaleSnapshotIgnored`, `1507 ResidencyChangeFailed`, `1508 ResidencyChanged` — the careful
per-table override being applied at runtime (07) — `1512 PagedEngine`, Information, once per store at construction: which engine holds the paged rows (`melangelog` since 0.6; before it, `HotStore:PagedEngine` chose) — `1521 LegacyFasterFilesRemoved`, Information, once at the first start of the paged store after a 0.5 process was killed: the count and bytes of the FASTER engine's `main.hlog.N` and `blob.hlog.N` files it deleted from `HotStore:Path`, and the directory. They were a stale projection and were never read; a start with none logs nothing (0.6, phase 33; removed in 0.7) — `1517 HotStoreApplyFailed`, Critical, from the engine, with the exception: applying a record to the hot store failed after the record was appended to the commit log (for MelangeLog, a failed disk write or a full disk). The store may hold part of that transaction, so the engine refuses every write from then on (callers get `TransientRejectionException`; the transaction that hit it gets `CommitOutcomeUnknownException`) and the `melange-log` health check reports unhealthy. Restart: the store rebuilds from the commit log — `1518 PagedDiskSpaceLow`, Warning, when the hot store's disk falls under `HotStore:Compaction:MinFreeDiskBytes` (every five minutes while it stays there; Information once it recovers): compaction runs flat out — `1519 PagedLogOverCap`, Warning, when the paged logs exceed `HotStore:Compaction:MaxLogBytes` (same cadence; Information once back under): compaction runs flat out, and if the live bytes alone exceed the cap it cannot get under it — `1520 MelangeLogPrefetchUnavailable`, Information, once: the platform has no prefetch hint (madvise or PrefetchVirtualMemory), so MelangeLog's scans fault their pages one at a time — `1514 PagedLogSpaceReclaimed`, Debug, each time compaction deletes log segments (`HotStore:Compaction:*`): the space and the bytes given back — `1515 PagedCompactionSkippedSegment`, Warning: compaction could not read a segment (a corrupt record header or checksum) and leaves it in place for good, since deleting it could lose a live row; its space comes back at the next restart, which rebuilds the store from the commit log — `1516 PagedCompactionStopped`, Error, with the exception: compaction failed outside a segment read (an I/O error, say) and has stopped for this store, which carries on with its disk growing until a restart — `1513`, retired in 0.5.0 with the Tsavorite engine (it was never in a release) — `1511 UnreadableRowSkipped` — Error-level, a paged row whose stored projection could not be read (its out-of-line blob payload disagreed with its main record, or a payload was missing) was skipped by a scan rather than throwing and taking the scanning connection down with it; the row is intact in the commit log, so a restart rebuilds it. Names the table, the key, and the reason so the one row can be found without bisecting the table. — `1509 SnapshotAlreadyRunning`, Debug-level, the
only signal that snapshots now write outside the write lock: an interval short enough for two to
overlap is a configuration to raise, not an error to chase; and `1510 LogTruncationPinned` — a truncation that
removed **nothing** because a floor pinned it, naming the holder, its LSN, the head, the pinned record count,
and the bytes they occupy. The same shape as 1503 on purpose: from silence an operator cannot tell a log that
is already compacted from one that has stopped compacting, and the second is the one that fills the disk
(road-to-0.2 phase 18); `1601 PostgresApplierStalled` — the loud stall the phase-08
risk register demands: first failure always, then every 30 seconds under `Diagnostics:ReportApplierLag` with
the growing lag — `1602 PostgresApplierRecovered`, `1603 PostgresSchemaMigrated` (the DDL AutoMigrate
applied — automatic must not mean silent), `1604 PostgresMigrationRefused` (carrying the exact pending DDL,
so the manual migration is a copy-paste), `1605 PostgresEpochMismatch` (since road-to-0.3 phase 25, only for
an epoch the restored log's lineage does not name — a restore of the projection's own world reconciles under
1613 instead; LSNs are meaningless across log
epochs; the applier stalls rather than guesses), `1606 PostgresTierBootstrapped` (a tier attached after log
truncation is rebuilt from the hot store at one consistent LSN), and `1607 RelationalTablesWithoutPostgres` —
tables declared `Tier = HotWithRelationalBackplane` in a deployment that configured no Postgres run fine in the hot store,
and are told what they are missing (08); `1609 PostgresTableCopied` — a table new to the relational
backplane (switched from `Hot`, or a table Postgres never held) was filled from the hot store at one
consistent LSN before the applier resumed, with its row count; Warning, because a whole table was replaced
automatically — and `1610 PostgresTableUnprojected` — a table left the backplane, and its Postgres table is
left as is and no longer maintained — and `1611 PostgresArchiveUnrecoverable` — the applier has no
checkpoint and the log is truncated while archive tables are declared, so it stalls rather than start an
archive with a hole: their rows below the truncation base exist only in a Postgres backup — and
`1612 PostgresArchiveRowDeadLettered` — an archive insert whose primary key Postgres already held was set
aside in `__melange_archive_dead_letter`, in the batch's own transaction, rather than overwrite the archived
row or stall the applier. Error, once per row, naming the table, key, LSN and reducer and never the row's
values; the dead-letter table holds those (as `row_values` jsonb), and `melange.archive.dead_lettered` counts
them. A collision is a bug in key allocation: find the source, fix it, then re-apply or delete each row
deliberately — the `melange-applier` check stays Degraded until the table is empty — and
`1613 PostgresRestoreReconciled` — after a restore, the projection's epoch was an ancestor in the
restored log's lineage, so the applier reconciled it: archive rows outside the restored history moved to
`__melange_archive_rewound` (not deleted), backplane tables that ran past the fork re-copied, the resume
LSN named; Warning, because rows moved automatically — and `1614 PostgresCloneArchiveEmpty` — a clone's
archive starts without the source's history (road-to-0.3 phase 25);
`1700 ClusterHubStarted` (naming the node-link listener's bound
port), `1701 ClusterNodeRegistered`, `1702 ClusterNodeSuspectedDead` — the failure-detection decision made
loud: how long the silence was and how many shards moved under bumped fencing tokens —
`1703 ClusterLinkAuthFailed` (a link that could not prove the cluster secret; a rogue dialer or a
misconfigured node, either way worth an alert), `1704 ForeignEventHandlerFailed` — a hub handler exhausted
its retries for a shard-forwarded event; foreign events have no dead-letter file, and the log says so
plainly — `1705 HandoffCompleted` and `1706 HandoffAborted` (the two ends every transfer saga reaches),
`1766 HandoffAbortedBeforeImport` (a transfer that failed before its import was sent: the origin refused the freeze, or the freeze or the destination could not be reached; nothing was imported, so the player stays on the origin, its freeze is dropped and its gateway stops holding its calls, [#320](https://github.com/tyler-loy/MelangeDB/issues/320)),
`1767 ShardTermRaised` (Warning: a shard's owner found its log at a higher ownership term than the membership store's token, so the store had forgotten a term it minted, as an in-memory store does across a hub restart or a store restored from an older backup; the token now passes the log's term and the node reopens the shard under it, once per affected shard, [#314](https://github.com/tyler-loy/MelangeDB/issues/314)), `1768 ShardTermRaiseFailed` (the store could not record that raise, usually a membership-store outage; the node reports again on its next heartbeat),
`1770 ShardOriginatorAdopted` (Warning: the membership store had forgotten the AutoInc originator it gave a shard, and now takes the one the shard's own directory records (or a fresh one, if another shard's directory records the one it held), from a node's registration or from an open the record refused, once per affected shard after a forget such as a cluster restored from an archive, [#335](https://github.com/tyler-loy/MelangeDB/issues/335)), `1771 ShardOriginatorContested` (Error: two shard directories record the same originator, so neither is adopted; their ids may already repeat each other's, and an operator has to decide which shard keeps it), `1772 ShardOriginatorAdoptFailed` (the store could not record an adoption, usually a membership-store outage; it is reported again), `1769 OriginatorInventoryFailed` (a node could not read the originator records under `Cluster:ShardDataPath`, or from the shard storage, and registered without them; each shard's open still checks its own),
`1773 HandoffSchedulerStalled` (Warning: every one of a hub's or node's handoff threads has been inside one saga step for over 2 s while more were queued, so the queued steps moved to the shared thread pool, the path they took before phase 36; logged once per stall. A step stuck that long is waiting on the write lock or the disk, or on an application callback, `IHandoffSet` on a node or `IShardTransferListener` on the hub),
`1774 NodeLinkFormatRefused` (Error, on the hub, once per node name per process: a node offered JSON-only node-link frames, so it is from before 0.5.0, and was refused at authentication before it was registered; the message names the node and the releases, and the node's own log repeats it each time it retries. Upgrade the node through 0.5.x; road-to-0.6 phase 34), `1775 HubLinkFormatRefused` (Error, on a shard node: its hub accepts only JSON node-link frames, so it is from before 0.5.0; the node stops connecting until it is restarted, rather than re-registering with a hub that would assign it shards it never serves. Upgrade the hub to 0.5.x first),
`1776 ShardStorageBeta` (Warning, on a shard node, once at startup: `Cluster:ShardStorage` selects storage whose driver is not shipped in this release, `AzureBlob` or `AzureFiles`, built from source; the name is kept so dashboards keyed on it carry over), `1782 NodeShardStorageRefused` (Error, on the hub: a node keeps its shards with another `Cluster:ShardStorage`, or in another account, container or prefix, so it was not registered, and the online backup is refused while it asks; once per node until it is accepted), `1783 HubShardStorageRefused` (Error, on that node: why the hub refused it; once per reason, and the node asks again every few seconds), `1784 ShardStorageIdentityUnread` (a node cannot read its storage's identity and does not register until it can; once), `1785 HubShardStorageUnread` (the hub cannot read it either, and compares nodes with one another meanwhile),
`1707 ShardOpened` (which node, how long recovery took, recovered to which LSN — reassignment is recovery, and this is its receipt; the duration is the part of a failover window that grows with the shard),
`1753 ShardOpenFailed` (an open that threw — the previous owner still holding the log, a damaged directory — retried on the next heartbeat; since #198 it no longer drops the hub link, so a recurring one is a stuck shard, not a flapping node), `1754 ShardOpenAbandoned` (a recovery that finished after the hub had moved the shard, or a drain, reap, or shutdown began — closed unused, expected under reassignment churn),
`1755 DeadNodeSweepFailed` (the failure detector's tick threw, usually a membership-store outage; no node was declared dead that tick and the next one retries, where it used to take the hub process down, [#217](https://github.com/tyler-loy/MelangeDB/issues/217)), `1756 ShardsParkedOnLeaseExpiry` (a node's lease lapsed without a hub heartbeat, so it closed its shard engines and released their logs for whichever node the hub names; registering again reopens any still assigned, [#216](https://github.com/tyler-loy/MelangeDB/issues/216)), `1757 FailureTimeoutMismatch` (a node configured with a different `Cluster:FailureTimeoutMs` from its hub; the lease follows the hub's, [#214](https://github.com/tyler-loy/MelangeDB/issues/214)), `1759 NodeLinkLostDeclaredDead` (with `Cluster:FastFailoverOnLinkLoss` on, a node whose link closed and stayed closed for a heartbeat interval was declared dead before its failure timeout, naming how long since its last heartbeat and how many shards moved; 1702 is the timeout path), `1761 ReplicaFollowFailed` (a replica's follower threw reading its shard's log; the next poll, 50 ms later, retries, and `melange.cluster.replica.lag` shows whether it is falling behind. On shard storage that is not a filesystem it also reports a copy that could not be refreshed from the storage, once until a refresh succeeds again), `1762 ShardPromoted` (a shard opened on its replica's node from the replica's projection rather than by recovery: 1707's counterpart on the fast path, naming the open time, the replica's LSN and the head it reached), `1758 UnownedSourceRefused` (the hub refused a border batch, border reset, or forwarded event from a node that no longer owns the source shard: a fenced node still publishing, [#218](https://github.com/tyler-loy/MelangeDB/issues/218)), `1763 ShardReplicaCaughtUp` (a shard being opened pulled its `Replicated` tables up to the hub's head before serving: how many records, the LSN range, and how long it took, which is how much the open waited for it, [#283](https://github.com/tyler-loy/MelangeDB/issues/283)), `1764`, retired in 0.6.0 (it was `ReplicaCatchUpUnsupported`, a hub too old to answer that pull; every hub a 0.6 node accepts answers it, so the id is not reused), `1765 ShardEngineFailed` (Error: a shard's engine closed itself to writes, its hot store having failed to apply a committed record (1517) or its commit log poisoned; the node closes the shard and reopens it on the next heartbeat, rebuilding it from its log. Repeating means the cause, usually a full or failing disk, is still there),
`1708 ShardReleased`, `1709 HubLinkLost` — the node's own view of a partition, ending in self-fencing if
`Cluster:FailureTimeoutMs` passes first — `1710 HandoffUnresolved` — an import request that timed out or lost
its link: the destination may or may not hold the import, so the player deliberately stays frozen until the
origin's reconciler learns the truth from the destination's log; unavailable beats duplicated — and
`1711 ReplicaStreamBootstrapped`: a node subscribed replication from below the hub log's truncation base, so
the gap could not be served from the log and the full Replicated state was sent as a reset instead of the
stream silently resuming past it (09); `1712 HandoffRequested` — an origin node's boundary monitor saw an
anchored entity cross past the margin and asked for a transfer — `1713 HandoffRateLimited` (Debug: a trigger
suppressed by `Cluster:HandoffMinIntervalMs`; hysteresis working as intended), `1714 HandoffResolvedRemotely`
— a node's reconciler resolved a saga the coordinator lost mid-flight, and the hub ran its session-map and
gateway notifications late but correctly — `1715 BorderStreamReset` — an owner shard could not serve an
observer's border cursor from its log (truncated past, another epoch, or a changed band depth), so the full
band went as a reset instead of the stream silently resuming past the gap — `1716 BorrowedRegistryRebuilt`
— a shard's borrowed-row sidecar was missing or unusable while its log is truncated, so the read-only
registry was rebuilt from row content: correct but a full scan, expected once when upgrading a pre-phase-10
shard directory — `1717 TransferListenerFailed`, an `IShardTransferListener` that threw: the transfer is
durable regardless, but the application's session map may lag until the idempotent listener runs again —
`1718 GatewaySwapCompleted` (Debug: a client's shard attachment swapped seamlessly — how many subscriptions
re-scoped and held calls flushed; the client observed nothing), `1719 GatewaySwapFailed` (the swap could not
complete; its held calls go to the shard's current owner and the client gets an `overflow_resync` error to
re-establish subscriptions), `1720 GatewayHandoffQueueOverflow` (a client queued more than the cap during
one transfer; further calls get a retryable `transient` error; logged once per transfer — sustained, it means
transfers are not ending),
`1721 GatewayPreopened` (Debug: a destination session opened on approach, so the swap is instant),
`1760 GatewayPreopenFailed` (Debug: that pre-open had failed, so the swap connected afresh), and
`1722 HandoffRequestStale` (Debug: a transfer request dropped because the sender is not the entity's current
owner — the fencing rule applied to triggers, and the guard that stops a stale origin from re-importing the
past over the present) (10).

Since 0.1.0: `1105 InitReducersFired` and `1106 InitReducerFailed` — a fresh engine's seeding, and a seed
that threw and therefore created nothing (if that was a scheduled table's timer rows, that engine will never
tick) — and `1723 ShardHasNoTimerRows`, a shard that opened holding no rows in **any** scheduled table. The
last one is worth an alert in a world whose shards are created by players arriving: the state it names is
otherwise completely silent, because a shard with no timers serves reads and writes perfectly and simply
never ticks.

Since phase 26: `1107 UnpolicedProducers`, the unpoliced report's producer half — producers with no
`[Producer(Policy = ...)]`, each an open read of whatever it returns. It is logged beside `1104` under the same
`Policies:UnpolicedReducerReport` setting, and `Fail` refuses to start naming reducers and producers together. `1207`, retired in 0.6.0
— it was `ParameterOutsideContract`, a Warning that a subscription bound a parameter outside the client
contract's value shapes ([CLIENT-CONFORMANCE.md](CLIENT-CONFORMANCE.md) C15.2) and was coerced. 0.6 refuses
such a subscription instead, with `invalid_args` to the client and `reason = invalid_args` on
`melange.subscription.rejected`, so there is nothing left to warn about; the id is not reused (road-to-0.4,
retired by road-to-0.6 phase 34). `1206 ProducerCallFailed`
is `1204`'s producer twin: a producer threw something other than a rejection, a timeout, or an oversized
result during a socket or HTTP call, and the caller was told only to see the logs.

Since road-to-0.4 phase 31: `1108 WorkstationGc`, a Warning at startup when the host runs workstation GC
on four or more logical processors. Subscription fan-out allocates per commit, and at 400 players in
the load test workstation GC spent 55% of the time paused (2% under Server GC), taking p99
call-to-delta from 0.27 s to 15 s ([LOAD-TESTING.md](LOAD-TESTING.md#after-the-gateway-fix-2026-11-22)).
A Web SDK host runs Server GC already; any other host sets `<ServerGarbageCollection>true</ServerGarbageCollection>`.
There is no setting to silence it: a host that chose workstation GC on purpose sees it once per start.

Since road-to-0.6 phase 33: `1103 FasterEngineAlias`, a Warning each time a hot store is created
under `HotStore:Engine = Faster`, the paged store's name before 0.6. It runs the paged store, as it
always did; the line exists so a configuration still using the old name is found before 0.7 stops
accepting it. Once per store, so a cluster node logs it per shard it opens, and a replica again
each time its follower starts over. Set `HotStore:Engine` to `Paged`, or remove it. The id fills a
gap in the startup range (11xx) that was never used.

Reaping a shard (issue #112) is the one cluster operation that destroys durable state, so both of its
receipts are warnings and the refusal is not: `1747 ShardReaped` (node-side — the shard held nothing of
its own, its engine closed and its directory was deleted), `1748 ShardReaped` (hub-side — the owner
confirmed and the assignment is forgotten; the originator is retired rather than reused), and
`1749 ShardReapRefused` at information, naming the condition that was not met. A refusal is the check
working: the caller asks from a sampled view and the owner settles it under the shard's own lock.

The planned drain (road-to-0.2 phase 13): `1724 ShardDrainCompleted` — the receipt, with the two step
durations that matter: quiesce (snapshot + close) and destination open (recovery) — `1725 ShardDrainFailed`
(the shard stayed with, or returned to, its origin; queued gateway calls flushed to the current owner),
`1726 ShardQuiesced` (node-side: the origin's half done, closed at which LSN), `1727 ShardDrainAborted`
(the hub abandoned a drain after quiesce; the origin reopens on its next heartbeat),
`1728 ShardDrainMarkExpired` — the self-healing bound for a hub that died between quiesce and reassign:
the origin's draining mark outlived `2 × Cluster:FailureTimeoutMs` and the shard reopened —
`1729 ShardDrainApplyPushFailed` (the fast-path assignments push to the destination failed; membership
already records the move, so the destination opens on its own next heartbeat), and
`1730 GatewayDrainQueueTimedOut`, a wedged drain's queue flushed after `Cluster:DrainQueueTimeoutMs` —
non-zero occurrences of this one mean drains are exceeding the deployment's stated patience and the cap or
the shard size needs a look.

The rebalance loop: `1731 RebalanceMoving` — the decision with its arithmetic: origin's sustained
utilization, the moving shard's own, the target's — `1732 RebalanceSingleShardHot` and
`1733 RebalanceNoFit`, the two ways a hot node the loop refuses to churn is reported (rate-limited to
`Cluster:ShardMoveMinIntervalMs`). **1732 is the granularity guardrail** and worth an alert: it names a
node whose whole load lives in one shard — the ceiling no cluster size changes, and the signal that the
strategy's split lines were drawn too coarse (docs/design/elastic-rebalancing.md). `1734
RebalanceEvaluationFailed` is a tick that threw and was skipped; recurring, it means the loop is
effectively off and nobody turned it off.

The capacity seam (phase 14): `1735 ProvisionTicketIssued` and `1736 ProvisionFulfilled` bracket a
normal scale-out, the latter carrying the provision latency the histogram records. `1737
ProvisionTicketExpired` is one strike; **`1738 ProvisionGaveUp` is the operator alert** — two
attempts failed or expired, the loop has deliberately stopped asking (money is involved), and the
`melange-capacity` health check goes unhealthy until a ticket-named node joins. `1739
ProvisionLateArrivalDecommissioned` / `1743 ProvisionLateArrivalKept` are the at-least-once
contract's two endings for a node that arrives after its ticket expired. `1740
ProvisionerCallFailed` is the seam's user code throwing (isolated — the fleet degrades to fixed,
never the hub to dead). `1741 ProvisionSkippedGranularity` is 1732's capacity-shaped sibling —
every node hot but shards no longer outnumber nodes, so a new node could receive nothing — and
`1742 ProvisionAtCeiling` is `Cluster:MaxNodes` doing its job while every node is hot: the two
rate-limited "provisioning will not help / is not allowed" reports, both worth an operator's eyes.

Scale-in: `1744 ScaleInStarting` carries the whole decision's arithmetic — the fleet's aggregate
sustained load, what it comes to per node on one node fewer, the cold threshold, and the victim
with its shard count. `1745 ScaleInDecommissioning` is the last-moment re-check passing — the node
owns nothing and the fleet is still cold — and `1746 ScaleInAborted` is any consolidation stopping
short (the fleet warmed, a drain failed, the re-check refused): the node stays and nothing was
lost, so an occasional 1746 is the hysteresis working, while a *recurring* one means the fleet
hovers at the cold boundary and the thresholds deserve a look.

The online backup (phase 15): `1801 BackupStreamStarted` and `1802 BackupStreamCompleted` (bytes,
duration, and the fenced LSN) bracket a normal stream; the duration doubles as the truncation
pin's hold time — `melange.backup.duration` is the same number as a histogram, and a growing one
means archives are outgrowing the window the snapshot interval leaves them. **`1803
BackupStreamAborted`** is the bound doing its job: a client stalled past
`Backup:StreamStallTimeoutMs` (or disconnected) and the connection was cut with the pin released —
a wedged backup client must not become a full disk. On the restore side, **`1608
PostgresCheckpointAhead`** joins 1605: the applier's checkpoint sits past the log's head within
one epoch — a data directory swapped for an older copy that kept its epoch — refused loudly with
the remediation in the message, exactly as the epoch-mismatch refusal (which is what an actual
`melange restore` produces, since restore always mints a fresh epoch). Both are the events an
operator greps for at 3 a.m. after a restore; both messages print the way out.

**`1804 CloneProvenance`** (phase 19) is the boot banner of a cloned world: the source epoch, the
captured head LSN, the archive it came from, and when it was captured and cloned — read back from
the `melange.provenance.json` sidecar `melange clone` leaves behind. Information rather than a
warning, because a clone is deliberate; unconditional, because "which world is this, and how
stale?" gets asked at the worst possible moment, and a server that answers in its own startup log
answers faster than any runbook. Its absence is equally informative: a world with no 1804 is not a
clone. The restore check's two rungs raise no EventId of their own — they are tools that return a
report or throw, and their verdict is the exit code a CI job alerts on.

The hub's `ClusterMetrics` also carries the handoff counters the phase-10 acceptance tests read:
`HandoffsStarted`, `HandoffsCompleted`, `HandoffsAborted`, `HandoffsUnresolved` (import fate unknowable when
the coordinator gave up; a reconciler resolves each later), `HandoffsRateLimited`, and the `HandoffsInFlight`
gauge. Handoff *rate* is the first counter over time; a growing `HandoffsUnresolved` with a flat
`HandoffsCompleted` means reconcilers cannot reach the truth — look at the node links.

Cluster link traffic is additionally counted per message type in `ClusterMetrics`, as messages **and payload
bytes** in each direction (phase 10 added the bytes). Border-band bandwidth is read straight off it: sum the
`border-apply` / `border-reset-part-apply` types received on a node to see what holding its neighbours' edges
costs, and the `border-batch` / `border-reset-part` types sent (a band reset travels in parts of at most about 16 MiB, so a large one is many frames; the single-frame `border-reset` and `border-reset-apply`, which only nodes from before 0.5.0 sent, are gone in 0.6) to see what serving its own edges costs.

The **shard ownership map** is a first-class query: `MelangeClusterCoordinator.OwnershipMap()` returns every
shard, its owning node, and its fencing term, straight from the membership store — the same truth the hub
routes by, so debugging "who owns this?" is one call, not a log archaeology session. **Per-shard transaction
rate and lag** come from the fact that a shard *is* an engine: each per-shard engine emits the standard
engine telemetry (transaction counters, applier lag, log head) under `Telemetry:*` exactly as a single node
does, and a shard's log head LSN over time is its transaction rate.

Azure Blob shard storage (`MelangeDB.Storage.Azure`, road-to-0.6 phase 39). **Not shipped in 0.6.0**:
the package is not published, so these EventIds and the `melange.storage.*` metrics only appear on a
cluster built with the driver from source ([CLUSTERING.md](CLUSTERING.md#shards-on-azure-blob-storage-not-shipped-in-060)).
They stay documented here, and their numbers stay reserved:
`1901 ShardStorageRetrying` (Debug: a request failed transiently and is retried until
`Cluster:FailureTimeoutMs`); `1902 ShardStorageFenced` (Warning: another owner has the shard, and this one
writes no more; the commits waiting report an unknown outcome and later ones are refused as transient);
`1903 ShardStorageOpened` (Information: a shard was taken from the account — term, LSN, segments, and how
long it took, the part of a failover window that grows with the shard); `1904 ShardStorageUploadFailed`
(Warning: a cursor, sidecar or dead letter could not be stored and is tried again; a new owner would read the
older version, which means redelivery or a re-subscribe); `1905 ShardStorageCleanupFailed` (Debug: a blob
nothing names could not be deleted); `1906 ShardStorageSegmentRolled` (Debug); `1907 ShardStorageRollFailed`
(Warning: the next log segment could not be prepared or the last sealed; tried again); `1909
ShardStorageCloseGaveUp` (Warning: a shard closed without waiting longer than 30 s for its next log segment
to be prepared; the preparation finishes or fails on its own, and the next owner's lease or condition fences
it either way).

Azure Files shard storage (the same package, beta, road-to-0.6 phase 40) logs the same events under the same
EventIds, naming Azure Files and files where the blob driver names Azure Blob storage and blobs, and one
more. `1908 ShardStorageLeaseBroken` (Warning): the lease on a shard's manifest was broken by a takeover that
then found a later term and stood down, so no other owner has the shard and this one can no longer change
it. The owner writes no more: its next commit fails with `ShardStorageUnavailableException`, and its node
closes the shard and hands it back (`1777`), so the hub gives it a new term. It is rare, and needs a
takeover paused between its first read of the manifest and taking the manifest's lease, for long enough
that the hub moved the shard on. A stream of them means two nodes keep taking the shard under terms the
hub has already passed, which the hub's own log explains. `1902 ShardStorageFenced` there means a write was
refused for its lease (412) because another owner took it.

With either driver, **a refusal's message carries what the service said**: `(403 AuthorizationFailure)`,
`(503 ServerBusy)` after the deadline, and so on, in the opening, identity, write and replica messages
that `1753 ShardOpenFailed`, `1777 ShardStorageUnreachable` and the replica's failure log. A full Azure
Files share is named outright: `the share '…' is full; raise its provisioned size (403
ShareSizeLimitReached)`. It is handed back like any refusal, every node finds the same, and the hub then
leaves the shard unserved (`1779`) until the share is raised.

**A shard whose storage stays out** past the deadline logs `1018 ShardLogShipFailed` and refuses writes.
Its node closes it and reports it with its next heartbeat (`1777 ShardStorageUnreachable`, Warning, also
when the account or this node's credential refused an open or an append), and the hub gives it to another
live node that has not said the same lately, its replica first (`1778 ShardMovedOffStorageFailure`,
Warning). With no such node the shard stays where it is, unserved, and its node goes on trying
(`1779 NoNodeForUnreachableShard`, Error: when every node logs it, the account itself is unreachable).
A node does not report a shard that is idle and has nothing to write, which needs nothing from the storage.
`1780 ShardCloseFailed` (closing a shard's runtime threw) and `1781 ShardStorageMoveFailed` (the hub could
not record the move; the node reports again) are both Warnings. The `melange-log` health check covers
these shard engines too (see [health checks](#health-checks)).

**Its metrics** are on the `MelangeDB` meter, from the `MelangeDB.Storage.Azure` package, and the
Azure Files driver records the same instruments: there an append is one write range to a log segment (a
record larger than 4 MiB takes several), the bill is the share's IOPS rather than requests, and the
`operation` tag also takes `lease`, `break`, `release`, `check` (whether a lease is still this owner's,
after an acquire whose reply was lost) and `grow` (a dead-letter file).
`melange.storage.append.duration` is what a commit waits for: from the first try of an append until the
account accepted it, retries and backoff included, to a shard's log or its dead letters.
`melange.storage.append.size` is the bytes of each accepted append, and its count is the number of appends,
which is most of the bill. `melange.storage.retries` counts requests that failed transiently and were
tried again, and `melange.storage.unavailable` those given up on at the deadline, both tagged with
`operation` (`append`, `read`, `write`, `create`, `seal`, `delete`, `upload`, `download`, `list`). A rising
retry rate with a steady append duration is throttling or a flaky path; `unavailable` above zero means a
shard was closed and reported.

## Health checks

Standard `IHealthCheck` registrations, since they're nearly free once the metrics exist. These require a DI
host to register into, so the first one landed with phase 02's host integration rather than phase 01.
`AddMelangeDb` registers each check automatically; the host only opts into health checks at all
(`AddHealthChecks()`).

| Check | Unhealthy when | Phase |
| --- | --- | --- |
| `melange-log` | The commit log is unwritable or out of disk — concretely, before startup opens it, or once a failed append has poisoned it (**shipped, 02**); or the hot store failed to apply a committed record, which closes the database to writes the same way (EventId 1517, 0.5.0). On a shard node with `Cluster:ShardStorage = AzureBlob` or `AzureFiles` (beta) it also covers the shard engines: unhealthy while a shard assigned to the node is not served because its log failed or the node cannot reach its storage, degraded for a while (six times the failure timeout, at least 30 s) after the node handed shards back for that reason (phase 39) | 02 |
| `melange-applier` | Any applier's lag exceeds `HealthChecks:ApplierLagThreshold` (**shipped, 08**) — the silent-stall alarm in health-endpoint form; `melange.applier.lag` is its metric form. **Degraded** while an applier reports a condition lag cannot show (`IApplierCondition`): the Postgres applier does so while `__melange_archive_dead_letter` holds rows, because a dead-lettered row leaves the checkpoint advancing and the lag at zero (road-to-0.3 phase 25) | 08 |
| `melange-shard` | This node's shard ownership is contested — its hub lease expired and it has self-fenced (**shipped, 09**). Degraded while registered but owning nothing; healthy on hubs and single-node deployments, where ownership is not a question. | 09 |
| `melange-capacity` | Two provision attempts failed or expired and the loop has stopped asking (**shipped, 14**) — EventId 1738 in health-endpoint form, cleared when a ticket-named node joins. Degraded while a ticket is outstanding; healthy off the hub or with no provisioner registered. | 14 |
| `melange-retention` | More records are pinned above the log's truncation floor than `HealthChecks:RetentionPinnedThreshold` allows (**shipped, 18**) — the disk-filling alarm, with the governing floor's name and LSN in the description. `melange.log.pinned_records` is its metric form. Healthy trivially when snapshots or truncation are not configured, and while no truncation has been decided yet. The applier check overlaps by one holder deliberately: an applier is one of seven, and it fires far earlier at its own threshold. | 18 |

## Runbook: the log is growing — who is holding it

The commit log is the system of record, so everything that still needs old records keeps them, and each of
those holders is a **truncation floor**. Every one of them is *supposed* to pin the log — briefly. The failure
is one of them pinning it for days: a crashed event subscriber that never checkpoints again, a stalled
applier, a handoff marker orphaned by a bug, a backup pin whose stream died. The symptom is always the same
disk. This is the sequence of looks that names the cause.

1. **Is anything holding it at all?** `melange.log.pinned_records`. Flat and small is a healthy log; a line
   climbing without ever falling back is a floor that has stopped moving. Note that it reaches one
   `Snapshots:IntervalTransactions` in normal operation — the head advances between snapshots — so the shape
   to react to is *never returning to the floor*, not the height alone.
2. **Which holder?** `melange.log.truncation_floor`, broken out by the `floor` tag. The lowest series is the
   one governing. `snapshot` being lowest means nothing is holding the log back at all; anything else names a
   mechanism: `event-bus` (the slowest live subscriber's checkpoint), an applier name such as `postgres`,
   `resume-window`, `archive-retention`, `backup-pin`, `shard-freeze` / `shard-import` (a handoff saga that never resolved),
   `cluster-events`, or `unnamed` for a floor some third-party code registered without naming. With
   `Cluster:ShardStorage = AzureBlob` or `AzureFiles`, `cluster-events` and `shard-sidecar` hold truncation to the copies
   stored in the account, which lag the local files by up to a few seconds.
3. **Confirm against the log line.** Every truncation decision says the same thing at Information level:
   `1503 LogTruncated` when records went, `1510 LogTruncationPinned` when the decision removed nothing because
   a floor pinned it. Both carry `FloorName`, `FloorLsn`, `PinnedRecords`, and `LogBytes`. A stream of 1510
   with one unchanging `FloorLsn` is the diagnosis; the byte figure is what to compare against the disk.
4. **Then work the named holder, not the log.** `event-bus` → a subscriber that never checkpoints, which the
   bus's own checkpoint expiry (EventId `1403 SubscriberCheckpointEvicted`) resolves on its own timescale; an
   applier name → `melange.applier.lag` and the `melange-applier` check, which say why that projection
   stopped; `backup-pin` → a backup stream that never finished (`Backup:StreamStallTimeoutMs`);
   `shard-freeze` / `shard-import` → an unresolved handoff saga, visible in the cluster events;
   `resume-window` → `Resume:RetentionWindowSeconds` is simply larger than the truncation interval, which is
   configuration rather than a fault; `archive-retention` → `Postgres:ArchiveLogRetentionHours` keeping the
   log long enough for a Postgres dump restore to catch up, also configuration — the one floor whose holder
   is an operator's backup schedule rather than a process.

`melange-retention` is the same finding as an alert: unhealthy once the pinned distance passes
`HealthChecks:RetentionPinnedThreshold`, with the governing floor named in its description. Truncation
floors are never evicted automatically — expiring an abandoned holder is policy the event bus owns for its
own checkpoints, and generalizing it would let observability grow teeth it deliberately does not have.

## Standing requirement

Every phase instruments what it adds. A phase is not done if its failure modes are invisible — which is why
several phases' done-criteria name specific metrics rather than saying "add telemetry."
