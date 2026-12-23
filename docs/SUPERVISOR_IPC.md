# Supervisor IPC v1 and v2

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
Version-3 graphs add optional ordered `client_candidates` and `requirements.usage`.
Omitting `client_profile` opts into capability selection. Explicit pins remain
pinned, capacity does not affect routing, and no eligible profile rejects admission
before workspace/client allocation. Inspect adds bounded `client_selections`,
including normalized requirements, eligible profiles, the selected profile/adapter/
version and reason, and separate declared/protocol/containment evidence. Reusing a
start ID cannot reroute an admitted task. Runtime drift fails the selected attempt.
Older spec versions continue rejecting these fields. See
[normalization and inheritance](../DEVELOPMENT.md#deterministic-client-assignment-phase-4-step-4).
These are additive result fields under IPC envelope version 1; unsupported envelope
versions and unknown parameters still fail. `capacity` remains the effective limit
alias: it reports the admitted graph limit when a coordinator is present, otherwise
the legacy single-session limit.
`configured_capacity` reports the configuration default. `occupied_sessions` includes
preparation reservations and cleanup waits; `live_sessions` counts persisted starting
or running processes, including clients whose attempts are waiting for input.
For list pagination, supply the last returned `record.id` as `after`; an empty
page ends pagination. Inspect collections currently cap at 64 records; graph admission bounds tasks
to that limit and dispatch creates at most one attempt per task. Raw transcripts and reports remain private file
references. Output events identify committed transcript offsets, not terminal
commands to execute. Consumers must escape displayed terminal content.
List/inspect presentation budgets are 240 KiB, leaving room for the IPC envelope.
If inspection needs further reduction, `omitted` records how many trailing entries
were removed from each collection. Saved reports/transcripts remain available by
private reference; offline inspection uses the same bounds without migrations.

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
cancels live work and waits for cleanup. If cleanup remains uncertain, shutdown
is refused (`cleanup_unresolved` for a later stop), the service keeps inspection
available, and new execution is blocked. Restart never adopts persisted PIDs or
replaces nonterminal work. Full reconciliation remains future work.
The [CLI](../DEVELOPMENT.md#run-commands-and-controlled-attachment) exposes these
operations and uses the same read-only history snapshot for offline inspection.

## Production graph acceptance

The [Phase 3 procedure](CLI_ACCEPTANCE.md#phase-3-opt-in-graph-acceptance) proves
concurrent real sessions and live replay through this IPC, including identical
supervisor/attempt/session/container ownership after an observer disconnect.
Start still acknowledges durable admission. Dependencies wait for accepted results
and verified snapshots; every attempt starts at the same recorded source commit.
Only declared artifacts are copied to reserved consumer input paths.

The effective limit includes preparation, running/input-waiting clients,
cancellation and unconfirmed cleanup. An uncertain cleanup observation blocks all
fresh launches even when another slot is free. Real acceptance verifies capacity
two; larger configured limits are not advertised as tested. Coordinator context
and live responses remain bounded to 4096 UTF-8 bytes with exact request ownership;
Codex exec live input/resume remain unsupported.

For review, inspect `integrations`, `integration_steps`, `unapplied_bundles`,
`combined_check_results` and `run_reports`. Report paths are relative to private
state; integration workspace paths identify separate run-owned repositories.
Accepted tasks may coexist with failed aggregate integration/checks. Inspection
and offline replay never resolve a conflict, retry work or clear ownership holds.
A cancellation acknowledgement is followed by independent cleanup evidence for
every attempt; the two-session production case verified that distinction.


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

Phase 4 step 7's mixed acceptance driver uses these existing production methods
for start, inspect, subscribe, cancel and supervisor shutdown; it adds no control
operation or acknowledgement semantics. Real manual-input acceptance remains
blocked until an independently verified mode supplies it. Fixture inspection
claims and uncertain-delivery tests do not enable current Codex/Claude input.
See [the opt-in evidence procedure](CLI_ACCEPTANCE.md#phase-4-opt-in-mixed-client-acceptance).
