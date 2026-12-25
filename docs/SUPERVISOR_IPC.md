# Supervisor IPC v1, v2 and v3

The local service belongs to one trusted OS user. Its private directory/socket
permissions are the access boundary; it is not a remote or multiuser API.
`orchestration.ipc.Client` connects to a selected state directory.
`orchestration.supervisor.ensure_running` additionally launches a detached service
and waits for readiness. Neither function signals persisted process IDs.

Each frame is a four-byte unsigned big-endian byte length followed by UTF-8 JSON.
The limit is 256 KiB per frame. Duplicate keys, non-finite numbers, invalid UTF-8,
and excessive nesting are rejected. Once a frame begins, its remaining bytes
must arrive within five seconds. Idle connections are allowed; at most 32 are
admitted. Writes must drain within five seconds. Malformed framing disconnects;
validly framed invalid requests receive a fixed error without reflecting content.

Requests have exactly these fields:

```json
{"version":1,"id":"68319cc3-c6b8-474a-ae1d-4c5df8932181","method":"status","params":{}}
```

IDs are canonical UUID strings. Responses contain `version`, the same `id`, and
one of `result` or a fixed `error` code. Invalid IDs/envelopes receive a fresh ID;
clients must not treat them as a successful response. Requests on one connection
are sequential. A subscription takes over that connection until disconnect;
use another connection for commands. `Client.request()` bounds reply waits;
a timed-out start may still execute and must be retried with the original ID.

| Method | Exact parameters | Result |
|---|---|---|
| `status` | `{}` | Service instance/config digest, configured/effective capacity, reservation state counts, live/occupied sessions and cleanup/reconciliation/stopping flags |
| `start` | `{"spec": TASK_SPEC}` | Version 1: launched `run_id`/`attempt_id`; versions 2/3: durable graph admission |
| `list` | `{"after": ""}` or last run UUID | At most 64 run records with `counts.tasks`/`counts.sessions` by state, additionally bounded by frame size; ordered by UUID |
| `inspect` | `{"run_id": UUID}` | Run plus bounded task, attempt, session, artifact, and input records |
| `subscribe` | `{"run_id": UUID, "after": EVENT_ID}` | Subscription acknowledgement, then one committed event per response frame |
| `claim` | `{"run_id": UUID, "request_id": UUID}` | Acknowledgement; input owner belongs to this connection |
| `respond` | Same plus `"content": TEXT` | Delivery acknowledgement after the adapter's confirmed input acknowledgement |
| `release` | `{"run_id": UUID, "request_id": UUID}` | Claim released; pending request remains |
| `cancel` | `{"run_id": UUID}` | Cancellation acknowledged separately from cleanup confirmation |
| `stop` | `{}` | Shutdown requested; cleanup must complete before service exit |

Task/run specs use versions 1, 2 or 3, with a 128 KiB encoded limit.
Version-2/3 `start` returns `run_id`, `admitted: true`, `launched: false`;
this acknowledges admission and does not assert a launch. Tasks within that run
queue under its session limit (default two). Another nonterminal run returns
`busy` before workspace allocation. The CLI accepts all three specification versions.
Resolve repository paths before sending; relative paths use the service's config
base directory. List/inspect use the existing versioned persisted record format.
Inspect also includes profiles, latest cleanup events, validation event/report
references, and `last_event_id` from the same committed snapshot.
Graph inspection adds stable task keys, declared dependencies/bindings/checks,
readiness and wait reasons, capacity, dispatch reservations, handoff snapshots and
deliveries, coordinator requests, integration steps/unapplied bundles, combined
check definitions/evidence and digest-bound report references. Private clarification
answers and answer paths are excluded; answers remain private launch context.
Inspection also includes `startup_retries`: the saved owner, failed attempt, fresh
dispatch/attempt/workspace/session IDs, carried active seconds,
authorization/consumption timestamps and `authorized`, `consumed` or `abandoned`
state. These are additive result fields; IPC versions are unchanged. See
[startup retry policy](ARCHITECTURE.md#startup-retries) for eligibility and recovery
semantics.
Inspection also includes `active_time` (at most 128 attempts), with
`last_confirmed_active_seconds`, `checkpoint_event_id`, `stopped` and
`unmeasured_interval`. `usage_summary` covers every persisted attempt, independently
of collection truncation: `source=client_reported`, `attempts`, null `cost`, and
`counters` keyed by token field. Each counter has nullable `known_total`,
`known_attempts`, `missing_attempts` and `complete`; partial totals are not complete
run usage. These fields also appear in run reports and offline inspection.

Version-3 graphs add optional ordered `client_candidates` and `requirements.usage`.
Omitting `client_profile` opts into capability selection. Explicit pins remain
pinned, capacity does not affect routing, and no eligible profile rejects admission
before workspace/client allocation. Inspect adds bounded `client_selections`,
including normalized requirements, eligible profiles, the selected profile/adapter/
version and reason, and separate declared/protocol/containment evidence. Reusing a
start ID cannot reroute an admitted task. Runtime drift fails the selected attempt.
Older spec versions continue rejecting these fields. See
[normalization and inheritance](../DEVELOPMENT.md#deterministic-client-assignment).
These are additive result fields under IPC envelope version 1; unsupported envelope
versions and unknown parameters still fail. `capacity` remains the effective limit
alias: it reports the admitted graph limit when a coordinator is present, otherwise
the legacy single-session limit.
`configured_capacity` reports the configuration default. `occupied_sessions` includes
preparation reservations, task validation and cleanup waits; `live_sessions` counts persisted starting
or running processes, including clients whose attempts are waiting for input.
Schema-10 startup adds `recovery` and `recovery_hold_count` to `status`.
`recovery` contains at most 64 records within a 128 KiB record budget, `has_more`,
`next_cursor`, and the global `hold_count`. It includes orphan resources without
a run binding. Run inspection and offline history include the same `recovery`
shape filtered to that run. IPC v3 adds paginated recovery inspection and explicit
resolution; earlier envelopes reject these operations.
Records include stable recovery/resource identity, supervisor identity, prior
coordinator owner when known, affected entity IDs, last durable phase, submission
state, cleanup evidence, revision, outcome, reason and hold. An `interrupted`
recovery outcome supplements the original lifecycle record. Original success,
failure, checkpoints and input history remain intact. Intent/decision events are
stored in increasing SQLite order. Schema 11 adds per-decision cleanup/Git audit
evidence. After inventory the supervisor owner can clean exactly verified
abandoned containers and separately inspect retained Git effects. A verified
container record reports `cleanup=confirmed` and `hold=false` without rewriting its
original recovery outcome. Other uncertain resources keep their own holds.
Inspection remains read-only and never invokes cleanup or engines. Unresolved
recovery holds fence launch.
For list pagination, supply the last returned `record.id` as `after`; an empty
page ends pagination. Graph admission bounds tasks to 64, with at most two attempts
per task. Inspection retains up to 128 attempt/session/reservation records within
the response byte budget; other collection limits vary by record type. Raw
transcripts and reports remain private file references. `inspect` adds
`transcript_retention` for at most 128 sessions, subject to the response budget.
Each entry identifies the session and its version-1 manifest evidence, with status
`closed`, `open_or_interrupted`, `incomplete` or `legacy_or_unavailable`. Manifest
observations are read separately from the SQLite snapshot and can race live
rotation; they do not certify task completion. `omitted.transcript_retention`
reports entries dropped by the response budget.

Output events use logical raw offsets and the existing session `raw.bin` reference,
which can outlive that file. Resolve retained ranges through `retention.json`;
missing ranges must be shown as gaps. Inspection cursors remain event IDs even
when display content rotates out. Offline replay supports older sessions without
a manifest and escapes terminal content. See
[retention and failure semantics](ARCHITECTURE.md#transcript-retention-and-replay).
List/inspect presentation budgets are 240 KiB, leaving room for the IPC envelope.
If inspection needs further reduction, `omitted` records how many trailing entries
were removed from each collection. Reports and retained transcript ranges use
private references; offline inspection uses the same bounds without migrations.

Subscribe cursors are nonnegative integers (zero replays all). Frames carry
`result.event` in the existing event schema. Every subsequent query selects
committed IDs greater than the last sent ID. No event is lost between replay and
follow; gaps in global IDs are allowed. A slow reader disconnects without
blocking the worker and reconnects with its last fully received ID. Use
`receive(reader, idle=True)` when waiting indefinitely for subscription events.

Reuse the same start UUID after an ambiguous/lost reply. SQLite records the spec
fingerprint and outcome. Conflicting spec reuse returns `request_id_conflict`;
occupied capacity returns `busy`; an unfinished reservation or lost-owner history
returns `reconciliation_required`. Persisted rejection remains a rejection for
that ID. No input response text enters this deduplication table.

Input responses are at most 4096 UTF-8 bytes. Claims require a supported live
input capability and current ownership of the run/attempt. Another connection
cannot respond or release them. EOF releases a pending claim after any in-flight
delivery has resolved; uncertain delivery is never resent. Unknown requests and
unsupported Codex exec input cannot write to the PTY.
The same exact `run_id`/`request_id` selectors route coordinator clarification:
these requests have task ownership without an attempt, and acknowledgement means
private context was saved for dispatch. Live acknowledgement still means confirmed
adapter delivery. EOF releases only claims held by that connection. The CLI uses
`--task KEY_OR_UUID` for local event/input filtering and `--request UUID` to select
one pending request. Foreign, stale, mismatched and ambiguous selectors fail before
reading a response. With multiple pending requests, unselected `--input` is rejected.
Task-filtered attachments still consume the globally ordered stream and retain
run-scoped events, so terminal state and cancellation remain visible.

Cancellation/stop acknowledgement does not imply verified cleanup or task success.
Observe persisted lifecycle, cleanup, and validation events. A graceful stop
cancels live work and waits for cleanup while keeping status, inspection and
subscriptions available. A shutdown attempt is bounded to 60 seconds; on expiry,
`shutdown_cleanup_unresolved` is recorded and owned cleanup continues. If cleanup
remains uncertain, shutdown is refused (`cleanup_unresolved` for a later stop),
the service keeps inspection
available, and new execution is blocked. Restart never adopts persisted PIDs or
replaces nonterminal work. Verified container cleanup is automatic during startup;
explicit recovery resolution and lost-request restoration are described below.
See [cancellation and shutdown bounds](ARCHITECTURE.md#process-ownership-cancellation-and-recovery).
The [CLI](../DEVELOPMENT.md#run-commands-and-controlled-attachment) exposes these
operations and uses the same read-only history snapshot for offline inspection.

## Recovery controls (IPC v3)

| Method | Exact parameters | Result |
|---|---|---|
| `recovery_inspect` | `{"run_id": null, "after": ""}`; optionally an exact run UUID and last recovery UUID | Version-1 bounded recovery page, including orphan records, revisions, stale claims, delivery uncertainty, next actions and up to eight recent audit events per record |
| `recovery_reconcile` | `{"recovery_id": UUID, "expected_revision": INTEGER}` | Version-1 result containing the saved record and current launch-fence flag |

`recovery inspect [--run UUID] [--after UUID]` uses the existing supervisor or
read-only offline SQLite history. It does not start a service, migrate the database,
discover clients or contact engines. `recovery reconcile UUID --expected-revision N`
requires an existing supervisor owner and refuses admission or execution in progress.
Stale revisions and insufficient evidence return `cleanup_unresolved`; malformed
parameters return `request_rejected`. Repeating a successful ID/revision returns
its saved record without repeating cleanup or appending another resolution.

Startup adds durable request-loss overlays to pending client input, inspection and
coordinator clarification records, and to unacknowledged input deliveries. Original
prompts, claim owners, decisions, inspected cursors and delivery rows remain history.
Request collections expose `live_route_available=false`, an unavailable reason and
the exact recovery ID. Historical claims cannot claim, release, reply or control a
live session. Pending intervention counts and attachment selection omit lost routes.
`started` and `uncertain` deliveries report `delivery_uncertain_never_replay`;
acknowledgements remain recorded acknowledgements. No response content is restored.
Observer EOF on a surviving supervisor still releases the connection's claim and
leaves the same live request and capacity reservation intact.

Reconciliation releases only the selected record after policy verification. Lost
requests can be retained as non-actionable history independently of process holds.
An exact container record may retry ownership-verified cleanup with the current
registration. Attempt/session/reservation release requires durable cleanup or
verified container absence; retained workspaces additionally require current Git
ownership verification. Logical task/run/coordinator records release after their
operation holds. A run with no remaining holds is retired as interrupted; previous
terminal outcomes, artifacts and checkpoints remain intact. An unfinished admission
without an admitted graph receives a durable rejection for its original start ID.

Missing/contradictory ownership, native descendant uncertainty, unfinished native
checks, and unreleased coordinator operations remain held. There is no force or
acknowledgement override, native PID signalling, check rerun, graph resume or input
replay. A new run requires an explicit submission through normal admission checks.

## Graph capacity and results

The effective limit includes preparation, task validation, running/input-waiting clients,
cancellation and unconfirmed cleanup. An uncertain cleanup observation blocks all
fresh launches even when another slot is free. The verified capacity is two;
larger limits require separate acceptance. Coordinator context
and live responses remain bounded to 4096 UTF-8 bytes with exact request ownership;
Codex exec live input/resume remain unsupported.

For review, inspect `integrations`, `integration_steps`, `unapplied_bundles`,
`combined_check_results` and `run_reports`. Report paths are relative to private
state; integration workspace paths identify separate run-owned repositories.
Accepted tasks may coexist with failed aggregate integration/checks. Inspection
and offline replay never resolve a conflict, retry work or clear ownership holds.
Cancellation acknowledgement must be followed by independent cleanup evidence
for every attempt.

## Inspection controls (v2)

Existing v1 methods retain their acknowledgement meanings. V2 supports the same
methods plus the following controls; select it with `Client.request(..., version=2)`.
Responses and subscription frames use the requested supported version. A v1
inspection operation receives `unsupported_operation`; an unknown version receives
`unsupported_version`. Unknown methods receive `unsupported_operation`. No error
reflects input content, and no input operation is automatically retried.

Every operation below requires canonical `run_id` and `request_id` UUIDs. The
supervisor resolves the request's exact task, attempt and session against its owned
handle. Claims belong to the connection and survive neither release nor EOF.

| Method | Additional exact parameters | Result |
|---|---|---|
| `inspection_claim` | None | `{"accepted":true}` after exclusive claim |
| `inspection_release` | None | `{"accepted":true}`; no cancellation or input replay |
| `inspection_action` | `cursor` session event ID, `action`: `wait` or `continue` | `{"accepted":true}` after durable decision |
| `manual_input` | `cursor`, `content` (at most 4096 UTF-8 bytes) | `{"accepted":true,"delivery":"uncertain"}`; no consumption acknowledgement |
| `confirm_completion` | `cursor` | `{"accepted":true}` for completion intent only |

Decision/input operations require the current claim owner and a cursor belonging
to the session, between request evidence and latest committed session evidence.
A stale request, foreign run/session, competing owner, invalid cursor, unsupported
mode/action or repeated input fails without sending bytes. Completion intent does
not establish artifact/check/cleanup success. Manual delivery intent is persisted
before writing; lost replies or disconnects never permit replay.

`inspect` adds `clients`, `client_selections`, `inspection_requests`,
`input_deliveries`, `pending_interventions` and `limitations` when available.
`clients` includes task/attempt/session, stored profile/adapter/version, verified
manual-mode flags and declared capabilities. Historical runtime evidence may be
unavailable; null versions do not imply verification. Selection evidence separately
retains effective verified capabilities and routing reasons.
`list` adds client labels and pending intervention counts. `status` adds
`waiting_sessions` by attempt state; occupied capacity and cleanup holds retain
existing semantics. Subscription results add a `client` label beside `event`,
leaving the version-1 durable event schema unchanged. A supervisor-owned
`client_identity` diagnostic records the selected runtime identity before spawn.

Inspection/IPC collections are bounded and disclose omitted inspection/delivery
records, including SQL page limits. New run report JSON uses schema version 2;
stored report-reference envelopes and preexisting report files retain version 1.
Response text is absent from inspection/delivery journals and control events.
Client output may echo values and is retained privately; escaped output is not
redacted. Offline inspection and read-only replay require no executable discovery,
service start or schema writes. Current production Codex exec/Claude print modes
continue to reject manual input and resume.

CLI presentation separates each transcript span from the following JSON event
with a newline, including spans ending mid-line. Transcript text can itself be
partial JSON. Acceptance replay selects versioned event envelopes rather than
treating every JSON-looking output line as an event; IPC event schemas are unchanged.

See the [mixed-client acceptance procedure](CLI_ACCEPTANCE.md#mixed-client-acceptance)
for production-path verification.

### Supervised terminal views and staged completion

The `claude-interactive` adapter adds client-scoped `manual_control_observed`
events with `stage`, `fingerprint` and bounded named `actions`. This is terminal
inspection evidence, not a recognized approval or completion acknowledgement.
Consumers must understand this added event kind to use this mode; older readers
reject unknown payload kinds explicitly. Existing methods and recognized-input
acknowledgements retain their versions and meanings.

`inspect`/schema-2 reports add bounded `manual_controls` (latest view per session)
and append-only `manual_completion_intents`, with omission counts. No additional
schema migration or runtime discovery is needed to read old history. The latter
records operator identity and inspected cursor, independent of later redraws or
claim release; terminal-view changes are attributed to the engine, not an operator.

For this mode, actions require a cursor covering the current view. A new view
resolves the earlier uncertain inspection and opens a fresh request; it never
fabricates input consumption. Unknown views cannot pause active execution.
Delivery resumes active timing until another supported wait is confirmed.

`confirm_completion` records intent while retaining the pending idle request.
A separate, claimed `manual_input` action named `exit` ends the client. A second
client exit prompt gets its own request and once-only delivery. Clean exit,
cleanup and independent validation remain mandatory. Denial and parser faults
stop the supervised attempt; intent cannot bypass them. See the
[mode's exact limits](CLAUDE_INTERACTIVE.md).
