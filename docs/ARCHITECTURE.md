# Architecture

AI Orchestrator executes coding task graphs through supervised CLI clients,
with optional bounded planning and synthesis roles. See
[configuration](CONFIGURATION.md), [commands](CLI.md),
[execution contracts](EXECUTION.md) and [development setup](../DEVELOPMENT.md).

## Scope and defaults

| Area | Contract |
|---|---|
| Runtime | Python 3.12+; asynchronous supervision with thread-owned PTY/SQLite work |
| Platforms | Production clients: macOS 26.3 arm64 with registered Linux containers. Linux 6.8 aarch64 has fixture/check/containment coverage but no registered client. Windows is unsupported. |
| Deployment | Local, single user, one execution owner per state directory |
| Work | Git coding tasks and text artifacts; explicit or reviewed generated graphs, fresh sessions per attempt |
| Defaults | Two sessions, 1800 active seconds per task, 100 MiB retained transcripts per session |
| Persistence | SQLite metadata/events; private files for workspaces, artifacts and transcripts |
| Clients | Separately registered [Codex exec](CODEX_COMPATIBILITY.md), [Claude print](CLAUDE_COMPATIBILITY.md) and [supervised Claude](CLAUDE_INTERACTIVE.md) |

Clients own authentication and tool execution. Workers cannot spawn workers,
instruct peers or mutate scheduler state. Planner and synthesis roles share the
same permissions, validation and session capacity. Direct provider APIs, dashboards,
plugins, hosted/multiuser execution and recursive delegation remain outside scope.
Real goal-workflow acceptance is tracked separately in the
[runbook](CLI_ACCEPTANCE.md#planning-and-synthesis-acceptance).

## Components and data flow

```mermaid
flowchart LR
    CLI <--> IPC[Private Unix socket]
    IPC <--> S[Supervisor / coordinator / scheduler]
    S --> A[Client adapters]
    A <--> P[Owned PTYs and clients]
    S <--> D[SQLite / private files]
    S --> V[Validation / integration]
    V <--> D
```

| Owner | Responsibility |
|---|---|
| CLI / IPC | Submission, observation and exclusive supported input; no client ownership |
| Coordinator / scheduler | Admission, dependencies, selection, reservations and aggregate outcome |
| Supervisor / backend | PTY lifetime, timing, cancellation, input delivery and persistence |
| Adapter | Registered invocation, incremental protocol interpretation and capability gates |
| Transport | Explicit argv/cwd, terminal I/O, retained output and protected process/scope cleanup |
| Validation / integration | Independent artifacts/checks, immutable handoffs, serialized changes and reports |
| Storage | Transactional state/event provenance and owned file references |

### Shared terminal transport

`transport/pty.py` receives argument-list invocations and sends every drained
byte to the adapter before retention, including cleanup reads. Synchronous output
observers queue work rather than blocking or writing input reentrantly. Client
parsing stays in adapters. `transport/_pty_child.py` reserves the owned process
group and reaps the direct client; its anchor is not the client identity. Native
groups do not contain escaped tools; registered clients additionally require the
[container boundary](PROCESS_CONTAINMENT.md).

### Implemented domain and execution contracts

Domain records are immutable, validated values: UUID ownership, relative POSIX
artifact paths and UTC history timestamps. Value validation does not establish
file existence or OS isolation. `Attempt.accept_result` and `Task.accept_attempt`
require matching independent execution/artifact/check evidence; terminal states
cannot be revived by late output.

Adapters emit client-sourced `Observation` values bound to the prepared session.
Storage assigns ordered event IDs; only engine observations can change lifecycle
state or resolve input. Required capabilities reject both unknown and unsupported
support. See [library interfaces](EXECUTION.md) and [wire schemas](SUPERVISOR_IPC.md).

## Execution lifecycle and acceptance

Runs own graphs; attempts own sessions, workspaces, results and timing. Task
states include `pending`, `ready`, `running`, `waiting_for_input`,
`waiting_for_inspection`, `succeeded`, `failed`, `cancelled`, `blocked` and
`interrupted`. Process health, turn completion, task acceptance and aggregate
success remain separate. Silence, exit zero, a file or answer text cannot prove
success; acceptance requires stopped writers, successful protocol/process evidence,
cleanup, declared artifacts and independent checks. Integration/check failure can
preserve accepted tasks while failing the run.

## Process ownership, cancellation, and recovery

The supervisor holds exclusive state-directory ownership and the PTY masters.
Observer detach releases claims while execution continues. Supervisor loss does
not permit PTY adoption, PID-based signalling or graph resume. Live protected
handles authorize signalling; saved identities are diagnostics only.

Cancellation commits the dispatch fence before acknowledgement, wakes retry
backoff, rejects late admission/preparation and stops owned clients/checks.
Accepted artifacts/checkpoints survive. Capacity releases only after confirmed
cleanup. Shutdown retains status, inspection and subscriptions while joining work:
its 60-second bound records `shutdown_cleanup_unresolved` and leaves cleanup
running under the same owner. Uncertainty blocks admission and can refuse later
stop requests. See [boundary deadlines](PROCESS_CONTAINMENT.md#owned-container-boundary)
and [check cleanup](CHECK_EXECUTION.md).

### Startup recovery inventory

Under the owner lock, `reconciliation.py` inventories admissions, tasks,
reservations, coordinator work, attempts/sessions, workspaces, requests/deliveries,
integration, checks and all container journals, including orphan/probe resources.
External reads occur outside write transactions. Stable resource IDs, separate
intent/compare-and-set decisions and ordered audits make repeated startup converge
without replay. Inspection/status are bounded, read-only and available offline.
Inventory/inspection launches no clients, Git, checks or engine commands.

| Evidence | Decision |
|---|---|
| Terminal outcome plus confirmed cleanup | Preserve result and release only proven resources |
| Lost/incomplete operation | Append interrupted/uncertain recovery evidence; retain original phase, outcome, requests, output and checkpoint |
| Confirmed submission | Preserve submitted status; otherwise use unknown, including legacy `not_submitted` observations |
| Missing, contradictory or unverifiable ownership/absence | Retain launch hold across backend, coordinator and validation |
| Saved completed resolution | Return it without repeating mutations |

A separate owner-only pass can remove [verified abandoned containers](PROCESS_CONTAINMENT.md#owned-container-boundary).
A read-only Git pass validates setup/metadata, refs, commits, step ancestry and
tracked changes without resetting files, accepting results or rerunning checks.
Container removal releases only its own verified hold.

Lost requests retain prompts, decisions, cursors and delivery history but invalidate
claims/live routes; uncertain input is never replayed. Explicit reconciliation
uses an exact ID/revision. Once all operation/resource holds resolve, the run
retires as interrupted and a new explicit submission may proceed. Some lost native,
integration or check operations cannot prove cleanup: that state stays fenced,
readable and exportable; new work needs another state directory after independent
leftover-process inspection. There is no force override. See
[recovery controls](SUPERVISOR_IPC.md#recovery-controls-ipc-v3).

### Startup retries

The live graph owner permits at most one retry for `EAGAIN`, `ENOMEM` or
`ETIMEDOUT` during boundary preparation/transport allocation **before submission
intent**, with confirmed cleanup, stopped timing and remaining budget. Policy,
version, adapter, input, cancellation, deadline and task/check failures are
ineligible. Intent/uncertainty commit before launch; missing acknowledgement
cannot prove non-submission.

Authorization/consumption are durable. A cancellable 100 ms backoff precedes new
capacity/ownership checks and fresh dispatch/attempt/workspace/session identities
at the same base. Profile/version, permissions, criteria and inputs are rechecked;
failed-attempt active time carries forward, startup timing stays per attempt.
Restart abandons unused authorization and fences consumed reservations. No fallback
client or deferred retry launches.

## Persistent records and files

SQLite stores runs, tasks, attempts, profiles, sessions, workspaces, events,
artifacts and requests with relational ownership and validated versioned payloads.
Connections stay on their creating thread. State/events commit together using
short transactions, nested savepoints and stale-record checks; external I/O stays
outside write transactions. Returned IDs are durable only after the outer commit.
Attempt/workspace/session creation and request/wait transitions are atomic.
Storage records delivery decisions but does not send input or resume execution.

State directories/files use 0700/0600; existing permissive or foreign paths are
rejected, not silently chmodded. Versioned migrations are transactional; newer
schemas are rejected before writable opening. Offline history needs no migration
or executable discovery. Artifact contents remain files, not SQLite blobs.

`UserInput` excludes content from representations/events and must not be serialized
or logged. Clarification context has separate private storage. Output can echo
secrets despite best-effort redaction; transcripts and exports stay sensitive.
Never interpret captured controls, commands or prose as executable instructions.

### Transcript retention and replay

The per-session cap covers **combined raw and escaped UTF-8 display file lengths**,
not allocation blocks, manifest or auxiliary metadata. Escaping reduces retained
raw history. Zero retains no content while parsing, logical offsets and lifecycle
persistence continue. Legacy raw-prefix files remain readable without rewriting.

| Item | Bound / meaning |
|---|---|
| Segment pairs | At most 16; `raw.bin`/`display.txt`, then `raw-N.bin`/`display-N.txt`; target cap/16 per pair |
| Eviction | Old pairs removed before new content; oversized reads keep a fitting suffix; tiny caps may retain no character |
| `retention.json` v1 | Ordered IDs, logical starts, raw/display lengths, configured/retained/observed/dropped bytes, rotations, truncation, failure and close state |
| Manifest publication | Content synced before atomic manifest replacement and directory sync; manifest/temp each at most 16 KiB |
| Replay | At most 64 KiB per read; escape controls, show missing/unsafe/unreadable ranges as gaps, reset UTF-8 decoding at gaps |
| Output metadata | At most 4096 ordinary events; control-associated and final snapshots remain; ranges use logical offsets independent of eviction |
| Auxiliary PTY metadata | At most 4096 entries or 1 MiB; not authoritative control history |
| Check / probe output | Separate combined prefix caps of 1 MiB / 4096 bytes, reserving worst-case escaping |
| Supervisor log | Separate 1 MiB cap; collector keeps draining after cap/write failure; existing oversized files receive no appends |

Events keep their logical `transcripts/SESSION_ID/raw.bin` reference even after
that file rotates out. Readers resolve ranges through the manifest, never arbitrary
manifest paths. Segment boundaries preserve UTF-8 state; split boundary characters
may display replacements. Event IDs, inspection cursors, completion intents,
lifecycle records and artifacts survive rotation.

Capture faults stop capture and conservatively interrupt execution while preserving
owned cleanup. Unpersistable control records fence replacement. Partial files or
length mismatches report `incomplete`; an unclosed manifest reports
`open_or_interrupted`. Surviving files never prove complete capture, and startup
neither repairs bytes nor replays output.

### Portable export

`run export` reads one consistent SQLite backup/cursor, then observes allowlisted
files; active runs are `partial`, and live files may change after the snapshot.
The temporary backup is removed before publication because it contains other runs.
No client, login, original session, import or execution is required.

A version-1 `manifest.json` records cursor, file sizes/digests, retention and missing
content. `history.json`, run-scoped table JSON, verified artifacts, handoffs,
reports and patches are included; transcripts require explicit selection. Reports,
handoffs and bundle manifests must match durable digests or receive
`recorded_digest_mismatch`. Clarification answers, launch/credential fields,
configuration, `.git` and dispatch context are excluded; symlink/hard-link/foreign/
special files are not copied. Content is **not redacted** and can include local paths.

Export requires a new private destination outside state. Descriptor-relative
publication prevents pathname redirection; `COMPLETE` is written last with the
manifest digest, then directory/parent sync. `inspect-export` verifies every digest.
Bounds: 8192 files, 128 MiB/file, 1 GiB total, five minutes. It contains no Git
objects and cannot restore a repository.

### Explicit cleanup

Preview is side-effect free; execution requires the supervisor stopped and exact
resource IDs. Select transcripts, artifacts, attempt/integration workspaces,
run-owned refs or unreferenced handoffs. Any active run, unresolved cleanup/ownership
or referenced handoff blocks deletion. Workspace removal requires explicit selection
of its artifacts. Export/admission/recovery and cleanup are serialized.

All selections validate before intent commits; identities, hashes and Git bindings
are rechecked at deletion. Linked worktrees use exact registration and expected-head
ref deletion; portable removal resumes against its saved inode after partial deletion.
A missing linked `.git` file can be restored atomically/exclusively only after
rechecking source/metadata inodes, backlink, registration and unchanged branch.
Older intents lacking that evidence require an intact link. Changed bindings retain
the hold; no broad prune, reset, clean or force override exists.

An unfinished intent blocks supervisor startup; repeat the same IDs to resume.
Source files/index/unrelated refs remain untouched. Records/events and deletion
tombstones remain; surviving history marks removed content unavailable.

## Workspaces, integration, and permissions

[Execution](EXECUTION.md) owns recorded-base workspaces, independent acceptance,
immutable handoffs and serialized integration. Source dirty files are excluded;
including them requires explicit snapshot selection. No automatic source merge,
push, publishing or deployment occurs. Worktrees/groups are not security boundaries:
requested restrictions must map to supported client/OS enforcement or be rejected.
Routine isolated work is preauthorized; destructive operations, broader access,
installs, messages and external writes require action-specific approval. Never
copy login material into briefs or automatically approve unknown prompts.

## Capacity and admission

One nonterminal run is admitted per state directory; two sessions are the default
verified capacity. Preparation, validation, input/inspection waits, cancellation
and uncertain cleanup retain slots. Any cleanup uncertainty fences new launches.
A detached observer releases its claim without releasing the session.

Task execution/checks and consumed retries share active time. Only confirmed
client waits or explicit supported inspection waits pause the monotonic clock.
One validation worker and one Git worker serialize their operations. Integration
has a separate budget of the run active limit capped at 300 seconds; combined
checks have a separate one-hour cap, including setup/probes and each declared
timeout. Late success cannot override cancellation or expiry.

History reports last confirmed elapsed time and unmeasured lost-owner intervals;
monotonic timestamps never cross processes/boots, and unknown gaps never become
zero. Usage is client-sourced, with per-counter known/missing attempt counts and
completeness. Entirely unknown counters and monetary cost remain null; no monetary
enforcement is inferred from time, output or incomplete totals.

## Validation and evolution

Keep [fixture tests](../tests/fixtures/README.md), [real-client acceptance](CLI_ACCEPTANCE.md),
[containment](PROCESS_CONTAINMENT.md) and [check enforcement](CHECK_EXECUTION.md)
evidence distinct. New hosts, builds, images, policies or interrupted-session resume
require separate implementation and verification.
