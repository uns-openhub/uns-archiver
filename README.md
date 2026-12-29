# UNS Archiver

UNS Archiver is a [UNS OpenHub](https://github.com/uns-openhub) add-on that persists
UNS data and table packets to QuestDB. It discovers active topics through the
controller, subscribes to configured MQTT topic filters, and publishes the resulting
QuestDB table mappings back to the UNS infrastructure.

## Deduplicate a family of event tables

Set this field once inside `questdb` to cover all matching storage routes, including new lines:

```json
{
  "deduplicateTableGroups": ["*_mes_trace"]
}
```

The example profiles include this setting. Existing configurations without the field keep their current behavior. Use an exact group name or a leading `*_` followed by a literal suffix. Matching is case-sensitive and requires a nonempty prefix. For example, `line1_mes_trace` matches, while `line1_mes_trace_backup` does not. This rule affects table packets only. It overrides a route-wide append default and preserves explicit group modes and window replacement.

Use the HTTP QuestDB writer. The first matching packet creates a WAL table with designated timestamp `time` and deduplication keys `time, topic, attribute, asset, objectType, objectId, eventId`. Retries must keep the original timestamp and event ID. Give each revision a distinct event ID. Check existing tables before enabling this rule: it does not migrate a table created with another clock or key set.

## Store changes and periodic confirmations

Omitting `archive` keeps every reading. To reduce history volume without changing the publisher, configure a narrow gauge route in `questdb.dataStorage` like this one. Preserve the existing topic, prefix and ingestion mode when editing an existing route.

```json
{
  "topic": "example/plant/line/drive/motor/01/current",
  "tablePrefix": "demo",
  "ingestMode": "append",
  "archive": { "mode": "onChange", "heartbeatSeconds": 300 }
}
```

For mixed telemetry, apply the policy to one group. For example, the following route accepts `data.archive` only on trusted gauges. The [UNS Kit example](https://github.com/uns-openhub/uns-kit/tree/master/examples/archive-on-change) shows how the publisher can request `onChange` for one reading or a complete MQTT output.

```json
{
  "topic": "example/plant/#",
  "tablePrefix": "demo",
  "archive": { "mode": "always" },
  "dataGroups": [
    { "name": "gauges", "ingestMode": "append", "archive": { "mode": "publisher" } }
  ]
}
```

- A group overrides the route. Only `publisher` consults the packet. A missing or invalid request keeps every sample. Route and group defaults never require a publisher upgrade.
- The first scalar point for each table and topic is stored. Changes to value, type, unit or identity are stored immediately. Each write resets the interval. Use whole seconds from 1 to 86400. Only a real reading with a source time at or beyond the interval confirms an unchanged value. No timer creates rows during an outage.
- Every reading is still delivered over MQTT. The writer waits for the anchor to flush before it can skip a repeat. Restarts and cache eviction can add an extra initial measurement. Equal and out-of-order timestamps are retained and reset comparison. Late corrections cannot recreate samples already omitted.
- Windows, intervals, explicit clears and foreign event keys keep their normal behavior. An event ID alone does not distinguish an event from a periodic gauge reading. Keep events, counters, billing, exact sample averages and dense profile inputs on `always`. Avoid combining a reduced series with a consumer that requires complete fixed-rate data.
- Table telemetry requires a named append group with its own archive rule. A broad route alone keeps every table row. A group can set onChange directly or trust the publisher's table.archive. Example entry for dataGroups
  ```json
  { "name": "telemetry", "ingestMode": "append", "archive": { "mode": "publisher" } }
  ```
  A change in any cell, including product ID, type, unit or column membership, saves the entire row. Column order does not matter. Values are compared exactly. Keep the source time in table.time. Timestamp columns and changing sequence numbers cause a write every time. Tables with event IDs, deduplication or replacement windows are always written.
- In Explore use **Last** and **Step** for a held value. With a compatible Controller, Explore gets the current heartbeat for each signal from the live QuestDB mapping. For example, a 500 ms gauge with a 300 s heartbeat can remain flat for five minutes without a gap. A missed heartbeat beyond the sampling tolerance breaks only that signal's line. Hollow circles mark the last and next observations. Hover inside the gap to see **No data**. The current policy cannot reconstruct a different historical policy.
- A local interval override takes precedence. Choose a smaller chart bucket to inspect short transitions. The average of stored samples is not a time-weighted average.

## Features

- Archives scalar data and table packets to QuestDB.
- Supports `append`, `dedup`, and soft-delete `window_replace` ingestion modes.
- Derives stable QuestDB identities from UNS topic metadata.
- Buffers early or transiently failed events on disk and retries them.
- Publishes QuestDB mapping and dependency-health metadata.
- Reports durable ingest backlog through controller service health, so delayed history is visible even when QuestDB itself is reachable.
- Exposes authenticated control endpoints for status, pause, resume, and topics.

## Requirements

- Node.js 22.13 or newer (Runtime Node.js 24 is recommended)
- pnpm 10
- A running UNS OpenHub controller and MQTT broker
- QuestDB with HTTP line protocol enabled

## Configuration profiles

The service ships three topology-specific profiles. They contain no deployment
credentials or customer endpoints.

| Profile                          | Use it when                                                  | MQTT and QuestDB                            | Service credential                          |
| -------------------------------- | ------------------------------------------------------------ | ------------------------------------------- | ------------------------------------------- |
| `config-development-host.json`   | Running the service directly with `pnpm run dev` on the host | `localhost`                                 | `UNS_SERVICE_TOKEN` from untracked `.env`   |
| `config-development-podman.json` | Deploying through a local Podman OpenHub controller          | Compose DNS: `mosquitto`, `questdb`         | Controller-managed `UNS_SERVICE_TOKEN_FILE` |
| `config-production.json`         | Creating a production controller instance                    | Compose/Runtime DNS: `mosquitto`, `questdb` | Controller-managed `/run` token file        |

The Podman and production profiles intentionally share their internal network
names: in both cases the RTT process runs alongside the controller. The
production profile sets `uns.env` to `prod` and is only a safe starting point;
the controller copies it into a per-instance configuration that is retained
across add-on releases.

## Direct host development

```bash
pnpm install
cp config-development-host.json config.json
cp .env.example .env
# Set UNS_SERVICE_TOKEN in .env to a development machine token.
pnpm run dev
```

For a controller-managed local Podman or production installation, deploy the
add-on from **Micro services** and select the matching profile. Do not copy the
repository `.env` into that instance. `input` inherits the full MQTT connection
from `infra`, so it is unnecessary unless it intentionally overrides a broker
setting.

Controller authentication resolves in this order: the controller-managed
`UNS_SERVICE_TOKEN_FILE`, direct-development `UNS_SERVICE_TOKEN`, `uns.token`, then
the legacy `uns.email`/`uns.password` fallback. The first three options avoid storing
a user password in `config.json`; use the legacy fallback only to bootstrap or replace
a development machine token. None of the committed profiles requires an email or
password.

When the controller starts an RTT instance, its injected
`UNS_CONTROLLER_PUBLIC_BASE` overrides the static `uns.rest` and `uns.graphql`
host for controller calls. This keeps one portable instance configuration usable
on every cluster member and ensures service registration is sent to the controller
that issued the instance credential. Direct repository starts continue to use the
configured URLs.

The control API must use either `uns.jwksWellKnownUrl` or `UNS_API_JWT_SECRET`.
JWKS is preferred when the archiver runs alongside UNS OpenHub.

### Ingest backpressure

`archiver.ingestQueueMaxEvents` (default `512`) and
`archiver.ingestQueueMaxBytes` (default `16777216`, 16 MiB) bound live MQTT
payloads while QuestDB is slow. Excess messages are synchronously persisted to
`./event_storage` and replayed in bounded fair batches while reserving 25% of
the live queue for MQTT traffic; they are not kept in an unbounded in-memory
promise backlog. `archiver.ingestConcurrency` defaults to `512`. Each live
worker waits until its QuestDB batch is flushed before taking another event,
so a single worker with a one-second flush interval can process only about
one event per second. Keep the queue and concurrency bounded, then measure
QuestDB throughput and process memory when tuning for a particular workload.

The active-topic registry is a separate history-eligibility gate. Packets for a
topic that is not yet active are held in memory only for
`archiver.inactiveBufferMaxAgeMs` and up to `archiver.inactiveBufferMax` events
to cover a short metadata race. If the topic is still inactive, the packet is
discarded rather than added to `event_storage`; a broad MQTT filter must not
turn unrelated infrastructure telemetry into an endless durable backlog.
Eligible buffered packets are handed to the same bounded ingest queue as live
traffic, so they share QuestDB batches and overflow uses the existing spool.
Registry refresh never waits for one database flush per buffered packet. Unknown
packets request a coalesced registry refresh (at most once every five seconds,
never overlapping); the normal 30-second poll remains the fallback. Unregistered
packets still have the same in-memory count/age limits and are not made durable.
This bridges startup registration races; it does not guarantee history before the
archiver has subscribed or through a prolonged registry outage.

Legacy spool entries marked `inactive_expired` or `inactive_overflow` are
acknowledged while replaying for the same reason.

`archiver.storedReplayBatchSize` defaults to `256`, and
`archiver.storedReplayIntervalMs` defaults to 500 ms. A pass processes
up to that many files concurrently so their
writes share the existing QuestDB ILP batcher. With single-row events and no
live traffic joining the same sender, this is roughly one flush per 64 replayed
events instead of one flush per event; table shape, live traffic, and
`questdb.batch.maxRows` determine the actual ratio. Replay concurrency is
derived from live capacity (up to one eighth of `ingestQueueMaxEvents`) and
never starts while the live queue has consumed its 25% reserve.

### Responsive spool status and recovery

Concurrent target-journal operations share bounded SQLite transactions (up to
128 operations per commit). Admission, write-start markers, confirmations and
live receipt cleanup remain `synchronous=FULL`: no operation is acknowledged
before its transaction commits. This avoids several separate disk flushes per
sample during sustained traffic. Pause and shutdown still wait for admitted work;
an interrupted or failed commit is retained or rejected for retry, never reported
as a completed write. Existing journal files and retained-store formats are
unchanged.

The local regression benchmark uses real isolated SQLite files with a synthetic
downstream writer. It measures transaction overhead, not QuestDB or production
throughput. The separate integration checks cover database readback and recovery.

MQTT startup and control responses do not wait for a full directory count or
orphan recovery. Inventory and stale `.processing` recovery run in the background;
replay, inventory and recovery each retain their own streaming directory cursor
between passes. Each pass visits at most **512 entries** (including nonmatching
names and directories) and checks a **25 ms work budget** before the next read.
The current filesystem operation cannot be forcibly cancelled, so a stalled read
can exceed that budget; it still does not block a cached HTTP status response.
Only the selected replay batch is retained in memory. All cursors close on normal
archiver shutdown. Restart begins a fresh background traversal; there is no
portable, persisted filesystem cursor in this release.

Maintenance continues incomplete scans every 100 ms. After a complete traversal,
inventory waits 5 seconds and recovery 30 seconds before starting another sweep.
This prevents every health poll or API caller from reopening a large directory.
The current instance's PID locks and live PIDs remain protected during automatic
recovery; PID reuse is not resolved by this change. Conflicting `.event` and
`.processing` files are preserved for inspection rather than silently discarding
one. Legacy-directory import and the candidate MQTT handover drain hook are
described below; the hook requires the new SDK and separate release acceptance.

Authenticated `/control` status, pause and resume return immediately from cached
inspection. Resume schedules replay without waiting for QuestDB to flush. Pause
keeps its existing ingestion semantics: new live events go to durable storage and
new replay work is stopped; it is not a separate legacy-import pause. A running
writer may still finish after the acknowledgement.

Both `/control` and `/topics` include:

- `queuedEvents`: cached observed count or lower bound; `null` when unavailable,
  or when a partial scan has found zero (which cannot prove an empty queue).
- `queuedEventsCountKind`: `unknown`, `lower-bound`, or `observed`.
- `queueInspection`: separate `queuedEvents`, `processingFiles`, `unresolvedProcessingFiles`, `otherEntries`,
  `entriesVisited`, `scanComplete`, `startedAt`, `capturedAt`, and sanitized
  `lastError` fields.
- `/topics` also includes `storedReplay.queueInspection` and
  `storedReplay.processingRecovery`, with existing replay/writer counters.

`observed` means a traversal reached its end, **not** an atomic count: writes,
recovery and replay can change the directory during the scan. A lower bound is
also an observation over the stated scan window, not a guaranteed current depth
once those files have been replayed. Use timestamps and inspection progress when
interpreting counts. An inaccessible or missing directory is `unknown`, never a
successful empty scan. A zero `.event` count does not cover `.processing` or other
unfinished files. Event contents, names and owner PIDs are not exposed in status.

The controller ingest-health signal uses this cached inspection every 30 seconds.
A backlog at or above 1,000 observed queued files, incomplete/stale inspection,
or unresolved processing files reports unconfirmed/degraded archive freshness.
Processing files currently owned by this replay's active batch do not degrade
health on their own. Other processing files may belong to another process or
interrupted replay; the signal asks the operator to inspect that distinction
instead of declaring the disk queue empty. A healthy
QuestDB connection alone does not prove recent history has been archived.

The `config-development-podman.json` profile is tuned for the bundled local
Podman runtime: it uses a 1024-event/32 MiB live queue, 128 concurrent ingest
operations, and a 250 ms QuestDB batch flush. Its replay pass handles up to
256 durable events every 500 ms while preserving live-queue headroom. The
host and production profiles use the measured 512-worker, 512-row batch
combination. Existing controller instances retain their own copied config
across releases, so review and update that instance config when upgrading
from an older profile.

### Import history from a database

The opt-in [historical database import](docs/historical-database-import.md)
reads a reviewed QuestDB source profile and archives historical scalar or
table rows through the retained writer. It exposes preview, start and status
through the Archiver API and declared operator operations.

### Import a sealed legacy spool after an upgrade

The new instance continues MQTT capture into its own `event_storage`. Importing
the old instance's queue is a **separate, explicitly started job**. It does not
move the entire queue into the live spool or change `/control` semantics.

For a synchronized cluster instance, provision **`legacy-import-sources.json`**
in that instance's working directory before starting it. It contains only the
local allowlist:

```json
[
  {
    "id": "retired-instance",
    "directory": "/srv/openhub/retired/archiver/event_storage"
  }
]
```

This optional startup file is limited to 64 KiB and 16 unique source IDs. Symlinks,
hardlinks, invalid JSON and unknown fields are rejected. Invalid local provisioning
stops startup; it never silently enables a different source. It is not a declared
portable runtime file and must be provisioned separately on the owning node.
No controller is required to read it. Changing it requires an archiver restart.

A standalone, unsynchronized instance may alternatively keep the allowlist in
its local startup configuration:

```json
{
  "archiver": {
    "legacySources": [
      {
        "id": "retired-instance",
        "directory": "/srv/openhub/retired/archiver/event_storage"
      }
    ],
    "legacyImport": {
      "batchSize": 256,
      "concurrency": 64,
      "maxFileBytes": 1048576,
      "maxBatchBytes": 16777216,
      "intervalMs": 100
    }
  }
}
```

Source IDs are unique; paths must be absolute canonical directories without
symlinks and cannot overlap the current live spool or another source. At most
16 sources are allowed. This allowlist and the import limits are read at startup:
restart the archiver after changing them. The service does not publish these
physical paths over MQTT. Keep them out of portable/shared configuration
templates. The companion controller portability guard rejects nonempty `legacySources` in synchronized
profiles, including provider references. Do not configure both this field and the
local provisioning file. The source and job must remain on the same host during
recovery. Older controllers do not enforce this explicit field restriction.

After the old MQTT/replay process has exited, use its preserved source ID:

- `GET /<processName>/api/system/archiver/service/<processName>/imports` returns
  cached source inspection, job counters, local ownership, quarantine presence,
  measured drain rates and the oldest event time **seen**, not an exact oldest
  queued event or ETA.
- `GET .../imports?action=inspect&sourceId=retired-instance` schedules a background
  inspection. Counts are `unknown`, `lower-bound`, or `observed`, with scan progress
  and capture time; an unavailable directory is never an empty queue.
- `POST .../import-control` accepts the following JSON body. Change `action` to
  `pause`, `resume`, or `cancel` and use the current job revision for subsequent
  commands. Start/resume require `confirmSourceClosed: true`.

```json
{
  "action": "start",
  "sourceId": "retired-instance",
  "requestId": "import-request-001",
  "expectedRevision": 0,
  "confirmSourceClosed": true
}
```

Both endpoints use the configured JWT/JWKS verification and token path grants.
`/topics` also includes cached legacy import status. Configured unfinished recovery
is published as a separate degraded dependency signal, so an empty new live spool
does not hide an old backlog in the controller's service health. No configured
legacy sources means this extra dependency signal is absent.

Starting with 5.2.22, the dependency includes an additive `recoveryState`:
`running`, `paused`, `pending`, `blocked`, or `completed`. Unfinished recovery
remains degraded; running or paused historical replay does not mean the live
MQTT writer has stopped. Errors, quarantine and deferred files still require
review. Controller 2.1.150 displays these distinctions; older controllers still
understand the existing `healthy`/`state` fields. Publication is periodic (30
seconds), so a status view may briefly lag a pause, resume or completion.

For a subsequent version upgrade, pause legacy replay, wait for in-flight writes
to finish, then preserve its original source and checkpoint. Provision the same
node-local `legacy-import-sources.json` in the stopped target instance explicitly;
it is not synchronized portable config. After reviewed handover and clean source
exit, verify target live ingestion, inspect the same paused job, and resume using
the new owner/current revision. Retain old instance spools until reviewed recovery
is complete. See [5.2.22 acceptance](docs/release-5.2.22.md).
The mutation endpoint has a separate path: permission to read `imports` does
not permit `import-control`. API commands reject extra fields and arbitrary paths.
The same most recent request ID and identical body are idempotent; changed reuse
or a stale revision returns `409`. Revisions describe operator commands, while
progress counters update independently.

**Closure confirmation is an operator attestation**, not an automatic check of
the old process or a handover receipt. Never start import while the old process
can still write/replay the source. The source-local filesystem claim excludes
other importers; it cannot fence a legacy binary that does not understand it.
Ownership records use a random token and runtime instance identity. A dead owner
can be reclaimed only on explicit start/resume on the same hostname, after a
process liveness check. Live/reused PIDs and foreign-container owners block takeover
and require local review; there is no API force-unlock. Incomplete/corrupt claim
metadata also requires local review.

Import cursors visit at most 512 entries per pass and check a 25 ms work budget;
selected events and bytes are bounded separately. Default concurrency is capped
at one eighth of live queue capacity. Live headroom is checked before each write
chunk; a pending chunk may finish. Writer deferral backs off for at least five
seconds and resumes scanning beyond that file. The existing QuestDB sender is
shared with live ingestion. Pause acknowledges local state without waiting for a
pending database write, but it does persist a small checkpoint. Cancel and normal
shutdown wait for pending writes; they preserve unacknowledged files. Cancel does
not roll back rows already written and permits a later explicit restart of the job.

`.event` and recognized `.event.<pid>.<time>.processing` entries are read in place
after source closure. A source file is unlinked only after a confirmed shared ILP
flush or a known identical event already confirmed by this import runtime under
the same storage policy. The cache is bounded and not durable. Original event
time, data groups and supported 1.x/2.0 packet shapes are retained. Current active
topic membership is **not** used to discard valid historical events. Import still
requires a matching storage rule. Effective `window_replace` is deferred for
review because historical replay must not soft-delete newer data. If optional
identity enrichment cannot reach the controller, the persisted job start time
bounds the retry grace period; it does not restart on each file read.

Malformed/unsupported/oversized packets, unmatched storage and regular `.tmp` /
`.updated` / unknown files are preserved under the source-local
`.uns-archiver-import/quarantine/` with a reason. An unchanged real empty `failed/` directory created by old archivers is
tolerated without deletion. Nonempty or linked `failed/`, symlinks, hard links
and unexpected subdirectories remain untouched for review. Source contents, file names, paths,
owner PIDs, payloads and credentials are not returned by the import API.

Checkpoints and claims live in `.uns-archiver-import` inside the old source, using
atomic writes and filesystem sync, without a PostgreSQL registry or a per-event
database ledger. A fresh non-mutating verification traversal is required before
completion. Preserved quarantine prevents `completed`, even if a crash lost the
last counter update. After restart, jobs require explicit resume; traversal starts
again in bounded background passes. Interrupted DB acknowledgements may produce
duplicates, and counters can lag an interrupted batch. This is not exactly-once
delivery. A filesystem read in progress cannot be forcibly cancelled, so the
25 ms budget is not a hard IO deadline.

Do not uninstall the old version or remove its source volume until import has
finished and preserved files have been reviewed. Controller UI integration,
automatic handover receipt verification, migration/uninstall guards and a real
Runtime/QuestDB upgrade drill remain separate acceptance work.

For a neutral local file test with the real importer and QuestDB writer but a
synthetic sender, run `node --import ./node_modules/tsx/dist/loader.mjs
scripts/inspect-legacy-import.mts 20000`. It creates and deletes only its own
temporary fixture. Its results are not a production database throughput estimate.

For opt-in acceptance against a **disposable local QuestDB at 127.0.0.1:9000**:

```sh
pnpm -s exec tsx scripts/accept-real-questdb-import.mts 20000 /tmp/import-20000.json
# Bounded larger fixture, maximum 100,000 files:
pnpm -s exec tsx scripts/accept-real-questdb-import.mts 100000 /tmp/import-100000.json
```

The runner uses the production importer and writer with real HTTP ILP, a local
fault proxy, a randomly named fixture table with the existing `time` column
contract, and synthetic `.event` / abandoned `.processing` files. It checks pause
during a slow flush, rejected database writes, explicit resume after restart,
and every final database row's identity and original timestamp. ILP acknowledgement
and query visibility are measured separately. Status timings cover the cached
helper, not an authenticated API or browser. It removes its own table/files;
it does not exercise MQTT handover or the full 5.2.17 upgrade and must not be
reported as production throughput or exactly-once delivery.

## Configuration

The complete configuration contract is documented in
[`config.schema.json`](./config.schema.json). A storage rule maps a topic filter to a
QuestDB table prefix:

```json
{
  "tablePrefix": "uns_enterprise",
  "topic": "enterprise/#",
  "ingestMode": "dedup"
}
```

Existing installations may keep `questdb.configurationString`. New production
instances should use separate `questdb.url`, `questdb.username`, and
`questdb.password` values so credentials can be resolved independently from a
secret manager. The Archiver builds the QuestDB ILP connection in memory and
publishes only the credential-free endpoint in its table-mapping metadata.

### QuestDB ILP batching

The Archiver owns QuestDB ILP transaction boundaries and forces the underlying
sender to `auto_flush=off`. This avoids a separate HTTP/WAL transaction for
each archived row while keeping every `writeUnsPacket()` promise pending until
the batch containing that row has successfully flushed.

The committed profiles start with this bounded configuration:

```json
"batch": {
  "flushIntervalMs": 1000,
  "maxRows": 256,
  "maxPendingRows": 2048
}
```

At the observed steady rate of about 78 rows/s, a one-second interval normally
reduces roughly 6.77 million daily row-level transactions to about 86,400 batch
transactions (about 98.7% fewer). Traffic bursts flush at `maxRows`; a full
`maxPendingRows` queue rejects the write so the existing archiver error path
persists the event to `event_storage` rather than growing memory or marking it
archived. These values should be measured before increasing them.

`config.json`, `.env`, the event queue, and active-topic cache are intentionally
ignored by Git.

### Configuration review with a retained queue

The stopped-owner declaration permits an existing `logging.level` to switch
between `warn` and `info`. The logger reads the threshold at startup. The
configured logging host and the archive policy must remain the same. A
compatible Controller can review the change after a confirmed stop and apply
it for the next start. This declaration supports stopped activation only.

Changes to topic filters, rule order, groups, destinations or ingest modes are
outside this declaration. Live ingest, stored-event replay and legacy import
select the current storage rule and per-kind ingest mode. Removing even a
redundant group override changes the full storage policy digest used to resume
an existing legacy import.

## Development

```bash
pnpm run verify
```

This runs the unit tests, TypeScript typecheck, and clean production build.

Run `pnpm run test:retained-store-configuration` with
`UNS_RETAINED_CONFIGURATION_SDK_MODULE` set to the absolute path of the built
candidate SDK's `dist/runtime/retained-store.js` to verify the declaration with
its host-side reviewer during SDK development.

The retained configuration canary also exercises the Controller host against
a local Archiver tarball and a real Archiver restart. Install both checkouts'
dependencies, link the built candidate `@uns-kit/core` in the Controller
checkout, and make Mosquitto available on `PATH` or set `MOSQUITTO_BIN`.
Run from the Archiver checkout with an absolute Controller checkout path.

```bash
archiver_checkout="$PWD"
controller_checkout=/absolute/path/to/controller-checkout
pack_dir="$(mktemp -d)"
pnpm run build
pnpm pack --pack-destination "$pack_dir"
cd "$controller_checkout"
node --import tsx "$archiver_checkout/scripts/accept-retained-configuration.mjs" \
  "$controller_checkout" "$pack_dir"/uns-archiver-*.tgz
```

The canary uses the packed declaration and schema, the compiled Archiver,
the Controller configuration transaction, SDK storage leases, and a local
Mosquitto broker. It checks a clean stop, the new startup log threshold,
both binding copies, a refused group removal, and an unchanged pending file
through apply and restart. It resumes replay through Archiver's replay control
and checks the marked line at a fixture ILP endpoint. The canary supplies
Controller process inventory, authority, provenance, and outer lock adapters,
plus a local GraphQL discovery fixture. The ILP response tests client delivery
and acknowledgement. The canary leaves logs and `acceptance.json` in its
printed temporary directory.

Additional scripts:

```bash
pnpm run generate-config-schema
pnpm run generate-codegen
pnpm run refresh-uns
```

The generated `UnsTopics` and `UnsTags` types are intentionally generic in this
repository. Run `refresh-uns` only against an environment whose topic and tag
metadata you are comfortable writing into your working tree.

## Releases

The package version is the source of truth. A release tag must be exactly
`v<package.json version>`; the release workflow validates the tag and runs the full
verification suite. This repository does not publish a package automatically.

## Security

Do not commit deployment configurations, credentials, generated environment
metadata, or buffered events. See [SECURITY.md](./SECURITY.md) for reporting
vulnerabilities.

## License

[MIT](./LICENSE) © Aljoša Vister.

### Application drain and migration (5.2.29)

Archiver 5.2.29 uses published UNS Kit 3.0.41. Managed installation requires
Controller 2.2.61 or later in the 2.x line, whose generic migration preview
supports optional runtime state and blocks retained migration restrictions.
For state-preserving handover, configure `uns.handoverProtocol` as
`correlated-v2` on both placements and use the normal reviewed Controller flow.
Package capability declarations alone do not prove a ready runtime.

The SDK freezes source input before the application drains accepted ingestion,
durable replay/import work and the QuestDB writer. Its control connection stays
open until the successor acknowledges the exact final state. One SDK owner also
controls API activation and route publication, so a passive successor cannot
accept control writes or advertise an active service route. Global or selective
pause blocks migration; resume every rule first. SQLite queues are not copied.

The application drain deadline is 30 seconds. A timeout or missing receipt is
an unconfirmed operation, never proof of empty queues or a successful transfer.
Keep both owners, their fences and all pending data for reconciliation. Ordinary
SIGINT/SIGTERM still use full idempotent cleanup. SDK cooperative Stop additionally
stops application maintenance timers and exits naturally after confirmed cleanup.

These changes do not repair an older running source retroactively. Upgrade it
through the existing reviewed lifecycle before relying on the new capability.
Confirm actual source exit before resuming import from its old spool. Database
commit acknowledgement loss can still produce append duplicates.

### Durable MQTT input (QoS 1)

For a new logical archive consumer, configure its dedicated telemetry subscriber:

```json
{
  "archiver": {
    "qos1Input": { "clientId": "history-line-a", "sessionExpirySeconds": 86400 }
  },
  "uns": { "handover": false }
}
```

Merge these fields into the instance configuration. Choose a client ID unique to the
logical archive subscription and use it on both sides of an ordered handover.
Choose the ingestion mode per mapping or data group. Append mode works with
durable MQTT input and can persist duplicates after a redelivery or an ambiguous
write acknowledgement. For streams that require deduplication, use
`ingestMode: "dedup"` and an HTTP QuestDB endpoint. The writer checks the
existing table's keys using its designated timestamp column. Distinct observations
with identical topic, dimensions and timestamp need distinct stable `eventId`
values. Retries must keep the original identity, timestamp and destination to
converge to the same row.

Publish measurements with QoS 1 and configure a persistent MQTT 5 broker with
sufficient offline queue capacity and session lifetime. A matching UNS data or
table packet is synced to the Archiver event journal and its directory before
the subscriber acknowledges it. QoS 0 publications still have their original
offline-delivery limitations. Exclusions and non-measurement packets retain their
normal admission policy. QuestDB can be offline throughout admission.

The source disconnects without unsubscribing. The held target resumes the same
broker session and syncs incoming measurements to its own store, including
measurements published in the interval between owners. Its writer waits for the
source to drain and exit. Matching broker identity, filters and session settings
are required. The local session checkpoint also makes a missing session visible
after an ordinary restart. Keep the two instance stores independent. The usual
control and API MQTT connections keep their generated IDs and clean sessions.

For the local outage drill, use a disposable MQTT 5 broker and a disposable
QuestDB container named `oh-qos1-fixture-db`. Bind their ports to loopback.
Set `ARCHIVER_TEST_MQTT` and `ARCHIVER_TEST_QUESTDB` to those local URLs, then run:

```bash
pnpm run build
ARCHIVER_TEST_NODE_CONTAINERS=1 ARCHIVER_TEST_STOP_QUESTDB=oh-qos1-fixture-db \
  node --import tsx --test tests/archiver-qos0-handover.integration.test.ts
```

The test checks the database port mapping before stopping the container.
It uses two disposable Node 22 containers with separate stores. The package
directory and test temp directory must be mountable by Podman; select a shared
`TMPDIR` when running Podman in a VM.

### Queued handover over MQTT

Use a Controller with peer MQTT handover support and UNS Kit 3.0.71 on
both peers. The same protocol works on one Controller and across Controllers.
Each instance needs its own retained store. Controller approves both launches,
then the Archivers exchange signed receipts through the broker.

For QoS 1 → 1 keep the same persistent client ID and subscriptions. For
0 → 1 choose a fresh session ID. An existing session is rejected to avoid
mixing old queued messages into the new stream. For 1 → 0, messages still
queued at the broker may be left behind. Every transition involving QoS 0
requires explicit acceptance of the possible gap.

The report has independent counts for live
ingestion, events awaiting topic metadata, file replay, target journal and
durable transactions, legacy and historical imports, and QuestDB batches.
Counts from different stages can describe the same packet. A partial file scan
reports the positive lower bound seen during its inspection window, with its
capture time. A partial scan with zero matches, stale evidence and an
unconfirmed legacy import report an unknown count.

Without `archiver.qos1Input`, the MQTT input subscribes at QoS 0. Review and explicitly accept the
`mqtt-qos0-gap-v1` boundary in Controller for each cutover. Messages published
between source closure and target subscription acknowledgement can be lost.
The broker has no replay cursor for this input, so the elapsed gap is
measurable but the number of missed messages is unknown.

The source persists waiting input and lets its live handlers finish their
existing journal work before confirming closure. The independently prepared target durably captures input
after its broker subscription is acknowledged. Its writes, replay and imports
remain held until the source has drained with its prior configuration and
the source has fenced its writes and signed the drain receipt. Sealed legacy directories and reviewed
finite historical imports report their own work independently. Normal
steady-state input retains its existing buffering behavior, so a source
crash before the durable closure receipt can still lose work held in memory.
Uncertain QuestDB append acknowledgements can still produce duplicates on
retry. A capture storage failure blocks a clean handover receipt.

Use independent stores, generated MQTT client IDs, and clean MQTT sessions
without expiry. After release, a verified empty target's automatic initial
adoption pause is lifted. Existing operator pauses and pauses on previously
used stores still require the usual operator workflow.

To exercise separate Archiver file and target queues against a disposable
loopback QuestDB, including a held receiver reopened before release:

```bash
ARCHIVER_TEST_QUESTDB=http://127.0.0.1:19000 node --import tsx --test tests/archiver-queued-handover.test.ts
```

This local drill uses the Archiver spool, replay, journal and ILP writer.
Its synthetic admission boundary isolates queue and write ordering from
MQTT and Controller orchestration.

The built-process drill uses a compatible local SDK, a disposable loopback
MQTT broker, and an isolated loopback QuestDB. Build Archiver first and run:

```bash
ARCHIVER_TEST_MQTT=mqtt://127.0.0.1:18883 ARCHIVER_TEST_QUESTDB=http://127.0.0.1:19000 \
  node --import tsx --test tests/archiver-qos0-handover.integration.test.ts
```

### Operator import status

Authenticated `imports?format=operator` returns protocol 1, a nonsecret launch
identity, runtime selectors and cached source status. The controller import dialog
compares these selectors with the selected instance and sends `expectedOwnerId`
on commands and explicit inspection requests. A move/restart rejects stale
commands; released runtimes reject import control. Scripts may still use the
original array status and command contract. `expectedRevision` and `requestId`
remain required. Source closure remains an operator review, not a historical
MQTT acknowledgement. No source path or credential is returned in this status.

### Large directory acceptance and limits

The [local handover/import drill](docs/archiver-handover-import-acceptance.md)
uses actual 5.2.17 and candidate runtimes, real MQTT/QuestDB, authenticated
API/UI controls and an independent timestamp/ID oracle. Production upgrade
and 50-million-real-file acceptance remain open.

For scanner-only algorithm bounds, run:

```sh
node --import ./node_modules/tsx/dist/loader.mjs scripts/accept-large-directory-scan.mts 50000000 /tmp/scanner-50m.json
```

This generates names lazily, without physical files or database writes. Its
runtime cannot estimate physical spool import duration. A 25 ms scan budget
is cooperative; an individual disk operation may take longer.

### Bounded legacy import throughput

Legacy writes request a 25 ms maximum queue wait for their shared partial ILP
batch. The normal live `questdb.batch` configuration remains in effect, and the
hint only shortens a deadline: a slow in-flight flush can still delay the next
one. Row promises resolve after a real flush acknowledgement, not after the
timer fires. Default legacy pass spacing is 100 ms; explicit startup settings
remain authoritative. File/byte/concurrency bounds, live headroom and all source
ownership/checkpoint checks remain active.

Import status includes bounded runtime-only `performance` aggregates for scan,
read/parse, write/ACK, finalization and checkpoints. Concurrent per-file durations
overlap and cannot be summed into wall time. Writer diagnostics include
enqueue-to-batch-selection `queueWait` and `totalFlushDurationMs`; these do not
measure database WAL apply delay. Metrics reset on restart and contain no source
paths or payloads. Persisted job counters remain the import progress authority.

The [throughput acceptance](docs/archiver-import-throughput-acceptance.md) records
local comparison and limitations. Reproduce against disposable local QuestDB:

```sh
node --import ./node_modules/tsx/dist/loader.mjs scripts/compare-legacy-import-throughput.mts 4096 baseline /tmp/import-baseline.json
node --import ./node_modules/tsx/dist/loader.mjs scripts/compare-legacy-import-throughput.mts 4096 bounded-fast /tmp/import-fast.json
node --import ./node_modules/tsx/dist/loader.mjs scripts/accept-real-questdb-import.mts 2000 /tmp/import-faults.json import-hint
```

These runners create/drop only their own synthetic tables and temporary spools
on `127.0.0.1:9000`; they do not accept a production address. Normal live batching
and the existing stored-event replay path receive no new wait hint.

### Preparation during a legacy write

The importer prepares at most one following writer chunk while the current
chunk waits for its database acknowledgement. Both chunks belong to the same
bounded source pass: at most `min(batchSize, 2 * concurrency)` resident envelopes,
and their combined original file sizes stay within `maxBatchBytes`. This limits
source payload admission, not total Node RSS: decoded JSON, read buffers, the
writer queue and the SDK also consume memory. No whole-directory list is loaded.

Preparation does not accept an event into the writer. Pause, shutdown, lost live
headroom or database unavailability stop new writes; prepared files remain on
disk and are read again after reviewed resume. File identity and storage policy
are rechecked before writing, and source ownership is rechecked for each chunk
and after ACK before removing a file. Already accepted writes can finish during
pause/shutdown. Neither prefetch nor a successful HTTP response promises exactly
once delivery after a crash.

`performance.pipeline` reports bounded runtime aggregates: `readAheadChunks` and
maximum admitted file count/combined source size for the current and following
chunk. These are conservative admission bounds, not a heap measurement. Metrics
reset on restart and contain no file names, paths or contents.

See [pipeline acceptance](docs/archiver-import-pipeline-acceptance.md). On the
measured local disk, the gain over the previous fast importer was below 2%; the
pipeline should not be presented as another large throughput improvement.
Run slow-ACK, outage, pause and restart acceptance with actual read-ahead:

```sh
node --import ./node_modules/tsx/dist/loader.mjs scripts/accept-real-questdb-import.mts 2000 /tmp/import-pipeline-faults.json import-hint pipeline
```

### Sizing a legacy import

Default import passes now select up to **256 files**, with 64 writers, 16 MiB
combined source size and 100-ms spacing. Explicit `batchSize` and `intervalMs`
settings are preserved. Reading ahead still retains only the current and next
writer chunk. Larger passes reduce scheduling/checkpoint overhead; they do not
increase default live queue size or writer concurrency.

Import status includes `settings`, the effective startup limits. Requested
concurrency is capped at `max(1, floor(ingestQueueMaxEvents / 8))`; for example,
requesting 128 with the default 512-event live capacity still yields 64. These
limits reset only on restart, and changing startup config requires restart.

An **opt-in** measured profile uses 256 files/pass and 128 writers:

```json
{
  "archiver": {
    "ingestQueueMaxEvents": 1024,
    "legacyImport": { "batchSize": 256, "concurrency": 128, "intervalMs": 100 }
  }
}
```

The larger live event capacity allows the existing one-eighth concurrency cap;
it also raises the potential live event count in memory. The live payload byte
limit and legacy byte limit remain separate. Start with the default profile and
observe workload-specific memory/DB pressure before choosing this profile. A
small `questdb.batch.maxRows` still splits accepted work into smaller ILP batches:
merely increasing that threshold cannot create rows that have not been admitted.

The [batch sizing acceptance](docs/archiver-import-batch-sizing-acceptance.md)
compares the separate effects of pass size and actual ILP batch size. Local
20k-file results: about 30.6 seconds at 128/64, 21.0 seconds at 256/64 and
17.0 seconds at 256/128. These synthetic append-mode results do not forecast a
50M-file production import, mixed table packets or many-table/dedup workloads.

```sh
node --import ./node_modules/tsx/dist/loader.mjs scripts/compare-legacy-import-throughput.mts 20000 larger-pass /tmp/import-larger-pass.json
node --import ./node_modules/tsx/dist/loader.mjs scripts/compare-legacy-import-throughput.mts 20000 larger-both /tmp/import-larger-both.json reverse-days
node --import ./node_modules/tsx/dist/loader.mjs scripts/accept-real-questdb-import.mts 2000 /tmp/import-large-faults.json import-hint pipeline-large
```

### Shorter healthy import pacing (opt-in)

The default `archiver.legacyImport.intervalMs` remains **100 ms**. An explicit
value of **10 ms** is now accepted for a prepared backlog on a healthy database.
It only shortens the delay between successful bounded passes and the background
scheduler tick. The existing **5-second failure backoff**, file identity checks,
source ownership, checkpoint fsync and ACK-before-unlink remain in place.
Changing startup configuration requires a service restart.

For the measured 256-file/128-writer profile above, set `intervalMs` to `10`.
Keep monitoring live traffic, memory and database pressure; a shorter healthy
pause does not raise any queue, file or byte bound. The local 20k-file comparison
was 16.89 seconds at 100 ms and 9.09 seconds at 10 ms; the 100k-file short-pacing
run took 46.65 seconds. These are synthetic local fixtures, not a production
50-million-file capacity estimate.

```sh
pnpm exec tsx scripts/compare-legacy-import-throughput.mts 20000 short-pacing /tmp/import-short-pacing.json
pnpm exec tsx scripts/accept-real-questdb-import.mts 2000 /tmp/import-short-faults.json import-hint pipeline-large short-pacing
```


### 5.2.24 compatibility update

This release updates the shared UNS Kit API/core runtime to 3.0.25, the corrected
SDK release used in the joint local demo/API/archiver validation. It changes no
archiver storage layout, import-source path, queue migration or deletion policy.
Existing spool and instance storage must be preserved through the usual reviewed
upgrade/handover procedure. No new ingestion or exactly-once guarantees are claimed.

## Archive write progress

The existing service metadata dependency channel reports a bounded runtime
observation (`archiver-write-flow`), and the authenticated topics/status response
also includes `archiveWriteHealth`. The Controller can display it in its existing
service and instance diagnostics: memory events, queued/in-flight rows, oldest
pending write age, last successful write acknowledgement, disk inspection snapshot,
and process-lifetime retry/failure counters. These contain no source payloads.

A write waiting at least the greater of five seconds or three configured batch
intervals needs attention. A failed write remains unconfirmed until a subsequent
successful write; resetting/retrying the batch does not clear that state. An
operator pause is explicit. Idle time since the last successful write alone is
not an outage. Older Controllers can ignore the added dependency details; older
archivers do not provide this progress evidence.

Pending write age uses a monotonic process clock and includes in-flight work.
It measures acknowledgement delay inside this writer, not measurement age or
end-to-end database visibility. Retry counters count attempts, not unique lost
events. Disk counts are existing background observations, may be lower bounds,
and are not a fresh full directory count on each health read. Legacy import
progress remains separate. A write acknowledgement is not proof of complete
history or read-replica visibility.

### Input readiness is separate from process Start

The existing service diagnostics and authenticated topics/status response include
`archiver-input-readiness` / `inputReadiness`. Wait for **Ready to receive** before
starting a source. A running process or successful Start request alone does not
confirm MQTT subscriptions. Non-retained publications sent before the subscriber
exists cannot be recovered by a later database batch flush.

Broker-confirmed readiness requires UNS Kit3.0.26 or newer. The runtime additionally
checks its installed input handler, authoritative active-topic registry, current
subscription observation, ingestion pause and shutdown state. Missing/old signals
stay unconfirmed; disconnect/reconnect requires a new confirmation. Readiness is
reported through the same bounded service metadata channel, without source topics,
payloads or credentials. Readiness does not certify durable admission, database
write ACK, complete history or replica visibility; those remain separate checks.


## Selective target control (5.2.28)

This API controls writes owned by this Archiver instance. It does not lock QuestDB,
stop another microservice, or cover clients that write directly to the database.
The existing global `/control?action=...` API remains separate: a global resume
never clears a selective pause.

The new endpoints are registered under the service API's normal prefix:

- `GET .../targets`: current policy revision, pause rules, flush boundary,
  per-table queued/in-flight/retrying counts, oldest age and disk budget.
- `POST .../target-control`: `preview`, `pause` or `resume`.

Both endpoints require the SDK's verified JWT and matching API path grant. The
caller must also have `admin` or `operator` role and an identified subject. Never
put a bearer token in a URL. Use the registered endpoint from the route catalog;
its controller/proxy prefix can differ between deployments.

Example request bodies (the table names below are synthetic):

```json
{"action":"preview","selector":{"topicFilter":"example/line/#"}}
```

```json
{"action":"pause","selector":{"tables":["example_measurements_data"]},"requestId":"10000000-0000-4000-8000-000000000001","expectedRevision":0,"reason":"Reviewed table maintenance"}
```

```json
{"action":"resume","pauseId":"10000000-0000-4000-8000-000000000001","requestId":"10000000-0000-4000-8000-000000000002","expectedRevision":1,"reason":"Database visibility checked; maintenance finished"}
```

Read the current revision before a change. Retrying an identical request with the
same `requestId` returns the recorded operation, including after a lost response
or restart. Reusing its ID for different input/actor or submitting a stale
revision returns `409`. Overlapping pause rules remain independent: resuming one
does not release a table still held by another rule.

Mutating commands require the active Archiver owner; a passive or stopping instance
returns `409`. Status and preview remain available to authorized operators. When
no selective rules remain, the boundary reports `running` rather than `paused`.

A branch preview uses the writer's actual resolved final tables. Data destinations
are `tablePrefix[_dataGroup]_data`; table packets use `_table`. A mixed packet is
split at those destinations. A branch rule also pauses newly observed matching
dataGroups. Once a final table is affected, **all** Archiver writes to that table
are gated, including topics outside the selected branch. Preview can only list
observed destinations; it does not assert that unseen dataGroups do not exist.

Pause closes new table submissions before waiting for the admitted writer work.
Check `boundary.phase`: `draining` still has in-flight work; `paused` means the
Archiver flush promises have settled. `write-outcome-uncertain` retains a failed
write whose database outcome may be unknown. Reconcile database visibility before
resuming that case; the explicit resume field `confirmUnknownWriteOutcome: true`
acknowledges the uncertainty. An HTTP response, ILP flush ACK, or empty local queue
alone does not prove WAL application, replica visibility or exclusion of external
writers. Query the database before destructive maintenance.

### Topic exclusions (local candidate)

To keep a broad storage rule while skipping new input from one branch:

```json
{
  "questdb": {
    "dataStorage": [{ "topic": "example/#", "tablePrefix": "plant" }],
    "excludeTopics": ["example/maintenance/#"]
  }
}
```

Keep the existing QuestDB connection settings alongside these fields. Use ordinary
MQTT filters, without `!` or an extra leading `/`: `example/maintenance/#` excludes that root
and every child; `example/+/reading` matches one level; a filter without wildcards
matches exactly that topic. Exclusions win over every inclusion rule. Omitted or
empty `excludeTopics` preserves current behavior. The existing configuration
editor/schema exposes the field; changes take effect at the normal configuration
refresh (currently 45 seconds), or after ordinary startup. Inspect `/topics` →
`topicAdmission.excludeTopics` and `excludedEvents` for the effective filters and
process-lifetime excluded-message count. Removing the filter permits future input;
events deliberately excluded earlier cannot be recovered by clearing the filter.

MQTT subscriptions may stay broad because the broker cannot subtract an exclusion
from `#`. Excluded occurrences are rejected before the Archiver accepts them into
RAM/disk queues. This applies to both data and table messages for that topic.
Already accepted files/journal records and legacy imports still follow their
existing replay policy; existing database history is retained. This setting is
not a maintenance pause. Use target pause when pending writes must also stop.

## Independent pause and database failure

Eligible parsed packet parts enter `event_storage/targets/queue.sqlite` before
writing, using SQLite WAL with `synchronous=FULL`. Repeated equal MQTT payloads
receive separate occurrence IDs. On database failure, **every** destination keeps
its pending parts, even if another table is deliberately paused. Restarting while
the database is down does not require successful protocol negotiation. Unpaused
queues resume automatically with bounded batches/backoff; paused queues require
an explicit resume. Healthy tables continue while another is paused.

Live overflow and earlier file-spooled events still use `event_storage/*.event`.
Those files are fsynced before acceptance. Stored replay removes its original only
after the target journal accepts it durably. Legacy import retains the original
source file while any part is paused or unacknowledged; persistent per-file/part
receipts prevent repeating an already confirmed healthy part. Equal-content
legacy files are distinct source occurrences.

The startup-only `archiver.targetJournal` settings default to a 1 GiB SQLite
page budget, a conservative half-budget for retained payloads/metadata overhead,
64 MiB free-space reserve, and one million pending parts per target. In-flight
journal replay is capped at 512 parts and 16 MiB. Status uses indexed per-target
counters, not a scan through millions of queued files. The older overflow-file
queue is reported separately and is not included in the SQLite page budget.
A disk/quota failure fails acceptance and reports degraded storage health. It
must not be bypassed by an unbounded fallback. No local disk policy can guarantee
retention after disk exhaustion, corruption, or delivery that MQTT did not replay.

Since 5.2.32, receipt maintenance uses an index containing only confirmed live
receipt IDs. It retains the newest 10,000 live receipts without scanning the
pending payload backlog after a long pause. Pending/retrying rows and legacy
source receipts retain their existing lifecycle. An existing version-1 journal
gains this additive index on open; SQLite FULL durability, queue budgets and
replay batch limits are unchanged. This reduces maintenance work, not a promise
of a fixed end-to-end replay rate.

`archiver-target-policy.json` contains bounded operator state, never payloads or
connection credentials. The generic `runtime-state.manifest.json` declares this
optional file; the canonical policy, revision and command receipts remain in
SQLite. **Since 5.2.29:** the derived file exists while a global
or selective pause blocks migration and is removed automatically after every
pause is resumed. Operators must not delete it to bypass a pause. An unpaused
policy revision moves through the existing SDK application-state contract.

A global archiving pause or any target-pause rule blocks migration, including
an empty queue or a rule for a topic not observed yet. A retained pause at the
destination or an older peer's incoming paused policy is also rejected. Resume
all pauses and let retained writes finish before migration. The source checks
this application-owned condition before giving up ownership and validates its
final drained state again. Healthy live writes already in progress may finish
inside that drain; retries and the older file queue must be cleared first.
Ordinary stop/start preserves the selective policy and queued data. The legacy
global pause remains process-local and resets on restart as before.

The [local acceptance](docs/pause-migration-acceptance.md) records an
accompanying generic Controller correction: matching optional file descriptors
with absent snapshots may use SDK handover; any retained file blocks this path,
including a cold-mode request. This capability requires Controller 2.2.61+. Neither contract copies a SQLite queue to another host: drain it
first or retain/review the source queue separately. Backup tools must use a
consistent SQLite snapshot or a stopped writer, including any WAL; copying only
the live main database file is unsafe. Spool-excluding backups omit this queue too.

Delivery is **not exactly-once**: a database may commit before its acknowledgement
is lost, or before the local receipt is committed. Such rows stay for retry and
may repeat in append mode. Preserve producer event IDs and use reviewed database
deduplication where that guarantee is needed. These controls do not change topic
paths, units, timestamps or ingestion mode.

### Local verification

```bash
pnpm verify
# Optional real-row read-back; only a disposable loopback QuestDB is accepted:
ARCHIVER_TEST_QUESTDB=http://127.0.0.1:19000 node --import tsx --test tests/target-questdb.integration.test.ts

# Actual built Archiver with a disposable MQTT broker and QuestDB:
pnpm build
ARCHIVER_TEST_QUESTDB=http://127.0.0.1:19000 ARCHIVER_TEST_MQTT=mqtt://127.0.0.1:18830 node --import tsx --test tests/archiver-process.integration.test.ts
```

The process test uses real MQTT, the built `dist/index.js`, SDK JWKS verification,
registered service endpoint discovery, a lost HTTP response, a process restart,
and launch-bound cooperative Stop without a forced signal.
Its authenticated GraphQL discovery service is a scoped fixture, not a full
Controller-managed installation or Controller proxy test. Setting
`ARCHIVER_TEST_QDB_CONTAINER` to an owned disposable container named
`openhub-archiver-e2e-qdb-YYYYMMDD` enables an actual local database stop/start;
otherwise database failure is injected at the local HTTP transport. Use
`--test-concurrency=1` for the combined suite on memory-constrained machines.

The local acceptance scope and release gates are recorded in
[the target-control acceptance report](docs/target-control-acceptance.md).

Before production activation, measure ingress and free disk space, review queue
capacity and the unlock procedure, publish a reviewed release, and explicitly
approve deployment. Publishing this release does not activate a production pause.

## Registered operator operations

Since 5.2.30, the Archiver opts its existing target-control endpoints into the shared SDK
operator contract: `targets.status`, `targets.preview`, `targets.pause`, and
`targets.resume`. After the corresponding SDK/Controller/application releases,
Controller MCP clients can discover/read/review/confirm these operations without
receiving an operator JWT or sending arbitrary HTTP requests. Application-owned
revision checks, durable receipts, pause boundaries and queue retention remain
unchanged. Old MCP tokens gain no grant automatically; execution requires an
explicitly granted write tool and exact reviewed payload.

Prepared 5.2.31 adopts SDK 3.0.43, whose API publisher registers the route for the
actual managed launch automatically. It requires the corresponding generic host
bootstrap in Controller 2.2.66 for normal managed operator discovery. Updating
only the Controller cannot add launch metadata to an already running Archiver;
use the application's ordinary guarded upgrade/Start after the host update.
Retain the reviewed service identity and `read:uns` scope; adding operator scopes
to that identity does not repair a missing route receipt. Operator workload
grants remain a separate caller policy. Ordinary archiving and standalone/native
operator access retain their existing compatibility boundary.

See [operator and exclusion acceptance](docs/operator-api-acceptance.md) and
[the prepared managed-route release](docs/release-5.2.31.md). Source publication,
registry installation and production availability must be verified separately.

Version 5.2.32 adopts published UNS Kit 3.0.44 for bounded recovery from transient
operator JWKS transport failures. A persistent key-service outage remains
unavailable, and revoked or insufficient caller authority remains denied.
Only the JWKS lookup can be retried; application operations are not replayed.
See [the release scope and verification](docs/release-5.2.32.md).

For durable operator pause/resume of all queue replay during same-host
maintenance, see [Replay maintenance](docs/replay-maintenance.md). This preserves
the existing SQLite and file queues and uses the declared MCP operator workflow.

### Five-minute historian views

In Explore → History sources, open Source details for a mapped numeric signal.
An administrator can check the table, review its name and enable five-minute
history for all supported signals in that physical table. The archiver creates
an incremental QuestDB view named `<table>_5m` for tables whose designated
timestamp column is `time` or `timestamp`. Repeating the request checks
the existing definition. New views also store the sum and count of non-null measurements
for weighted averages. Existing views remain usable for Last, Min and Max. The view and its data belong to the QuestDB destination
and survive archiver restarts and handovers to the same database.

To provision a view from deployment configuration as well, add its exact physical
table name to `questdb.dataStorage[].fiveMinuteTables` on the matching topic
rule. For example, a rule with prefix `enterprise` can list
`["enterprise_furnace_data"]`. The active archiver checks configured tables
after observing their actual MQTT data groups and recreates a missing view.
Explore saves interactive selections in the destination QuestDB table
`uns_archiver_historian_policy_v1`. Its keys identify the topic filter, table
prefix and physical table. The running instance retains its approved
configuration checksum. A successor with the same database and matching storage
rule reads the selection and retries view creation after observing the mapping.
Include this metadata table in the QuestDB backup. The Controller archive carries
any selections declared in `config.json`.

#### Reconciling an existing 5.2.39 retained-store preparation

Use this procedure for a locally prepared 5.2.39 source whose historian action
already appended table names to its approved configuration. Prepare an independent
successor with the full current QuestDB settings first. On the owning Controller,
pause concurrent configuration editing, historian enable requests and lifecycle
changes for these two instances throughout the review and apply. Ingestion may
continue. Run the new script using the candidate Archiver dependencies:

```sh
node scripts/reconcile-historian-5.2.39.mjs "$SOURCE_INSTANCE" "$SUCCESSOR_INSTANCE"
node scripts/reconcile-historian-5.2.39.mjs "$SOURCE_INSTANCE" "$SUCCESSOR_INSTANCE" --apply "$REVIEW_SHA256"
```

The preview checks both original preparation records, the current store owners,
the entire approved source configuration and the successor's exact selection.
Apply restores only the appended source settings to their approved values and
rereads the result. The successor retains the selected tables. Retry after an
interruption starts with a new preview. Review the normal handover in Controller
afterward. A running source that was launched without `correlated-v2` requires
its supported queued handover procedure or a separately planned restart to adopt
the new launch protocol.
