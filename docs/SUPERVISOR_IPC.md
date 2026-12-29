# Supervisor IPC v1–v4

A private Unix socket serves one trusted OS user. `ipc.Client.connect(state)`
connects; `supervisor.ensure_running(...)` can also start the detached owner.
Filesystem permissions are the access boundary. Neither API signals persisted PIDs.
See [CLI commands](CLI.md) and [lifecycle rules](ARCHITECTURE.md).

## Framing and versions

Frames are a four-byte unsigned big-endian length followed by UTF-8 JSON.

```json
{"version":1,"id":"68319cc5-c6b8-474a-ae1d-4c5df8932181","method":"status","params":{}}
```

| Rule | Contract |
|---|---|
| Envelope | Exactly `version`, canonical UUID `id`, `method`, `params` |
| Response | Requested supported `version`, matching `id`, and `result` or fixed `error`; invalid IDs/envelopes get a fresh ID |
| Bounds | 256 KiB/frame; 32 connections; five seconds to finish a started frame or drain a write; idle connections allowed |
| Validation | Reject duplicate keys, non-finite numbers, invalid UTF-8, excessive nesting and unknown parameters |
| Failure | Malformed framing disconnects; valid requests get fixed errors without reflecting input |
| Ordering | Sequential requests per connection; subscription takes over until disconnect |
| Versions | v1 base operations; v2 adds inspection; v3 adds recovery; v4 adds goals and proposal review. Unknown methods/unsupported versions return `unsupported_operation`/`unsupported_version`. |

`Client.request()` bounds reply waits. A timed-out start may execute: reuse the
original UUID and normalized spec. Changed content yields `request_id_conflict`;
persisted rejection remains rejected. Occupancy returns `busy`; unresolved startup
ownership/reservations return `reconciliation_required`. No automatic resubmission
or response-content logging occurs.

## Base methods

| Method | Exact parameters | Result |
|---|---|---|
| `status` | `{}` | Owner/config identity, capacity, occupied/live work, wait counts and cleanup/reconciliation/stopping flags |
| `start` | `{"spec": SPEC}` | v1 spec: launched `run_id`/`attempt_id`; graph spec: `run_id`, `admitted:true`, `launched:false` |
| `list` | `{"after":""}` or last run UUID in `after` | UUID-ordered records with task/session state counts and client/intervention labels |
| `inspect` | `{"run_id":UUID}` | Bounded committed run snapshot and private evidence references |
| `subscribe` | `{"run_id":UUID,"after":EVENT_ID}` | Acknowledgement, then committed event frames |
| `claim` | `{"run_id":UUID,"request_id":UUID}` | Exclusive connection-owned recognized input/clarification claim |
| `respond` | Same plus `"content":TEXT` | Recognized client acknowledgement, or privately saved coordinator context |
| `release` | `{"run_id":UUID,"request_id":UUID}` | Release own claim without cancellation/input replay |
| `cancel` | `{"run_id":UUID}` | Durable dispatch/cleanup request acknowledgement |
| `stop` | `{}` | Shutdown request acknowledgement, independently of cleanup |

Specs support versions 1–3, plus opt-in version-4 goals over IPC v4, within
128 KiB; graph admission precedes allocation.
Resolve repository paths before sending; remaining relative paths use the service
configuration base. Version-3 [selection/inheritance](CONFIGURATION.md#client-selection)
fields do not change IPC envelopes. A start identity cannot reroute an admitted task.

`list` accepts an empty cursor initially, then the last `record.id`; an empty page
ends pagination. It returns at most 64 records, further limited by bytes.
`capacity` is the effective graph/legacy limit; `configured_capacity` is the
configuration default. `occupied_sessions` includes preparation, validation,
waits and cleanup; `live_sessions` counts starting/running processes independently
of attempt waits. `waiting_sessions` groups input/inspection waits.

Input text is bounded to 4096 UTF-8 bytes. Claims require current supported
ownership; foreign/stale requests and competing owners cannot write or release.
EOF releases only that connection's claims after in-flight delivery resolves.
Uncertain delivery is never replayed. Clarifications have task ownership without
an attempt; their acknowledgement is saved dispatch context, not client delivery.
Cancellation/stop acknowledgements never establish cleanup or success. Shutdown
keeps observation available; see [bounds and unresolved outcomes](ARCHITECTURE.md#process-ownership-cancellation-and-recovery).

## Inspection payloads and replay

List/inspect snapshots are bounded to 240 KiB before the frame envelope. Collection
tails removed for size/page limits appear in `omitted`; raw output/reports remain
private references. Task graphs have at most 64 tasks and two attempts/task;
attempt/session/reservation collections retain at most 128 entries subject to bytes.
Offline history uses these bounds without migration or executable discovery.

| Field/group | Contents |
|---|---|
| Core snapshot | Versioned run/task/attempt/session/artifact/input records, profiles, latest cleanup/validation/report references, committed `last_event_id` |
| Graph | Stable keys, dependencies/checks/bindings, readiness, reservations, handoffs, coordinator requests, integration/steps, `unapplied_bundles`, `combined_check_results`, `run_reports` |
| `client_selections` | Requirements, candidate/eligible order, selected profile/adapter/version/reason; declared, protocol and containment evidence remain distinct |
| `clients` | Task/attempt/session scope, stored runtime labels and verified manual-mode/capability flags; missing versions stay null |
| Interventions | `inspection_requests`, `input_deliveries`, `pending_interventions`, `limitations`; no response text, clarification answers or answer paths |
| `startup_retries` | Owner, failed/fresh identities, carried active seconds, authorization/consumption times and `authorized`/`consumed`/`abandoned` state |
| `active_time` | Up to 128 attempts: `last_confirmed_active_seconds`, `checkpoint_event_id`, `stopped`, `unmeasured_interval` |
| `usage_summary` | All attempts, `source=client_reported`, null `cost`, counters with nullable `known_total`, `known_attempts`, `missing_attempts`, `complete` |
| `recovery` | v1 page: up to 64 records/128 KiB, `has_more`, `next_cursor`, global `hold_count`; status also exposes `recovery_hold_count`; run inspection filters by run |
| `transcript_retention` | Up to 128 sessions: manifest evidence and `closed`, `open_or_interrupted`, `incomplete` or `legacy_or_unavailable`; omissions in `omitted.transcript_retention` |
| Manual views | Latest `manual_controls` per session and append-only `manual_completion_intents`, with omission counts |

Retention observations occur outside the SQLite snapshot and can race rotation;
they cannot certify completion. Resolve logical raw offsets through the
[retention manifest](ARCHITECTURE.md#transcript-retention-and-replay), show gaps
and escape controls. Event/inspection cursors survive content eviction.

Subscription `after` is a nonnegative event ID; zero replays all. Frames carry
`result.event` and, when available, a client label. Queries select committed IDs
strictly greater than the cursor; global gaps are allowed. Slow readers disconnect
without blocking workers and reconnect after their last fully received ID. Use
`receive(reader, idle=True)` for indefinite subscription waits. CLI transcript spans
are separate from event envelopes; JSON-looking client output is not a cursor.

Events retain durable schema v1. Run-report JSON uses schema 2; stored report
references and older files retain version 1. New event kinds require reader
support; unknown payloads are rejected explicitly. Runtime labels derive from
engine-owned launch evidence, not client prose.

## Proposal review (IPC v4)

| Method | Exact parameters | Result |
|---|---|---|
| `plan` | `{"run_id":UUID}` | Saved proposal/graph, validation, authority, selections, phase and decision |
| `plan_accept` / `plan_reject` | `{"run_id":UUID,"proposal_id":UUID,"revision":N,"digest":SHA256}` | Exact durable decision acknowledgement |

Goals use `start` with specification version 4. Earlier IPC versions explicitly
reject goal starts/review operations. Review uses the fixed `local_operator`
identity, independently of connection claims or client input. Exact repeats return
the saved decision across lost replies; changed targets/decisions fail. Only the
live admitted owner can make a new decision; restart never resumes workers.
Saved review remains readable after observers disconnect; reconnecting never
authorizes acceptance. Snapshots expose `planning`, `role_executions`, `role_usage`
and synthesis evidence.
Unknown counters remain null. Large plan sections are explicitly listed in
`omitted` and remain available through export. All displayed text is escaped.

## Recovery controls (IPC v3)

| Method | Exact parameters | Result |
|---|---|---|
| `recovery_inspect` | `{"run_id":null,"after":""}`; substitute exact run/last recovery UUIDs as needed | v1 bounded page with next actions and up to eight recent audits/record |
| `recovery_reconcile` | `{"recovery_id":UUID,"expected_revision":INTEGER}` | v1 saved resolution and current launch-fence flag |

Records identify resource/recovery ID, current/prior owner, affected entities,
last phase, submission state, cleanup evidence, revision, outcome, reason and hold.
Decisions append evidence without rewriting original results or checkpoints.
Inspection invokes no engines or cleanup. Resolution requires the current owner
and no active admission/execution; malformed requests yield `request_rejected`,
stale/insufficient evidence `cleanup_unresolved`. Successful ID/revision repeats
return the saved result without another mutation.

Lost requests expose `live_route_available=false`, reason and recovery ID; original
prompts, claims, decisions, cursors and acknowledgements remain history. Historical
claims cannot act. Unacknowledged `started`/`uncertain` deliveries report
`delivery_uncertain_never_replay`; pending counts/selectors omit lost routes.
No response content or PTY route is restored.

Only verified resource/operation holds release; a container cleanup cannot waive
other holds. Fully resolved runs retire as interrupted, and unfinished unadmitted
starts retain a durable rejection. Missing/contradictory ownership, native descendant
uncertainty and incomplete native/check/coordinator operations remain held without
force-clear, signalling saved PIDs, check rerun or graph resume. See
[recovery policy](ARCHITECTURE.md#startup-recovery-inventory) and [commands](CLI.md#recovery).

## Inspection controls (v2)

Select v2 or v4 explicitly. Every method requires canonical `run_id` and
`request_id`; the supervisor binds them to its current task/attempt/session.

| Method | Additional exact parameters | Result |
|---|---|---|
| `inspection_claim` | None | `{"accepted":true}` |
| `inspection_release` | None | `{"accepted":true}`; no replay/cancellation |
| `inspection_action` | `cursor`: session event ID; `action`: `wait` or `continue` | `{"accepted":true}` after durable decision |
| `manual_input` | `cursor`, `content`: at most 4096 UTF-8 bytes | `{"accepted":true,"delivery":"uncertain"}` |
| `confirm_completion` | `cursor` | `{"accepted":true}` for intent only |

Actions require the current exclusive claimant and a session cursor between the
request evidence and latest committed evidence. Stale/foreign selectors, invalid
cursors, unsupported actions/modes and repeated input fail before writing. Delivery
intent commits before bytes; lost replies/disconnects cannot authorize replay.
Manual writes do not fabricate recognized-input acknowledgements. Completion
intent cannot override live writers, denial, failed checks or unknown cleanup.

### Supervised terminal views and staged completion

`manual_control_observed` contains `stage`, `fingerprint` and bounded named
`actions`, not approval/completion acknowledgement. Actions need a cursor covering
the current view. Changed views replace requests without confirming consumption;
unknown views cannot pause time. Delivery resumes timing until a supported wait.
`manual_completion_intents` retain operator/cursor independently of redraws and
claim release; engine-attributed view changes are not operator decisions.

`confirm_completion` retains the idle request; a separately claimed `exit` input
ends the client. A second exit prompt gets a fresh once-only request. Clean exit,
cleanup and independent validation remain mandatory. See [supported views and CLI
sequence](CLAUDE_INTERACTIVE.md). Codex exec/Claude print reject manual input and
resume. Client output can echo secrets; escaping does not redact it.

## Graph capacity and results

Use [execution contracts](EXECUTION.md) for acceptance/integration and
[operating limits](ARCHITECTURE.md#capacity-and-admission) for occupied slots and
unknown usage. Inspect task outcomes independently of integration, combined checks
and aggregate reports. Read-only inspection/replay never repairs conflicts or
clears holds. New hosts/images/policies and higher capacities need separate
[acceptance](CLI_ACCEPTANCE.md).
