# Architecture

AI Orchestrator is a local Python application that coordinates AI command-line
clients through owned pseudoterminals (PTYs). A user supplies a goal and an
explicit task graph; the application schedules bounded attempts, collects their
artifacts, and validates the combined result.

This document is the reference for lasting architecture decisions. It describes
the target design and identifies what exists today. Development commands belong
in [DEVELOPMENT.md](../DEVELOPMENT.md); tested client behavior belongs in the
[Codex compatibility report](CODEX_COMPATIBILITY.md). Implementation sequencing
and working drafts can remain in the local `plans/` directory.

## Current implementation

The application CLI supports run and supervisor commands through private IPC. Development
scripts provide a PTY harness and an opt-in real Codex compatibility probe. A
deterministic fake client and automated tests exercise terminal behavior and
process lifecycle scenarios.

Typed domain records, lifecycle/acceptance rules, normalized event schemas,
execution/adapter protocols, configuration, and SQLite storage are implemented.
The shared POSIX PTY transport and owned-process helpers are also implemented;
the spike console and integrated fixture checks use that same implementation.
The detached supervisor, graph scheduling and reservation-driven pool are implemented.
Verified artifact handoffs, complete change bundles and serial integration in a
private run-owned repository, combined validation and durable reports are
implemented. Graph CLI submission, inspection, filtered replay and exact request
selection use the same supervisor and read-only history snapshots. Phase 3 real
concurrent/dependent execution, reconnect, combined validation, conflict reporting
and two-session cancellation passed on 2026-12-21 for the registered container
image on macOS 26.3 arm64. See [the exact evidence](CLI_ACCEPTANCE.md#verified-phase-3-production-results-2026-12-21).
The development harness still cancels its client when it closes; background
execution and reconnect use the supervisor service.

Phase 2 now has an evidence-bound Codex exec preflight in
`adapters/codex_profile.py`. It validates policy/capability requirements and the
actual executable version before preparing the fixed invocation. Configuration
cannot enable unobserved capabilities. Invocations carry explicit environment
overrides through the shared transport; the tested exec profile selects
`TERM=dumb`. Native forced cleanup remains unknown and required by default.
The separate Linux profile registers one verified image/version and requires an
independently owned container boundary for tool cleanup. See the
[preflight development notes](../DEVELOPMENT.md#phase-2-codex-execution-preflight).

Single-task specification parsing and isolated workspace preparation are also
implemented in `orchestration/submission.py` and `orchestration/workspaces.py`.
Preparation validates the requested profile, creates a uniquely branched workspace
from a recorded commit (linked worktree for native clients, independent Git
repository for container clients), composes a focused brief, and persists fresh execution
records in one transaction. Source working changes are excluded and preserved.
Private specification/setup metadata lives beside the worktree; failed setup
has no runnable database records and retains nonempty workspaces for inspection.
No client or project check is launched. The forced-cleanup requirement remains
enabled by default and blocks unsupported configurations before allocation.
See [task preparation](../DEVELOPMENT.md#single-task-specifications-and-workspace-preparation).

`adapters/codex.py` implements the incremental Codex exec adapter. It prepares
invocations through preflight and interprets bounded JSONL streams into typed
client observations. It validates session/turn/item ordering and command outcomes,
preserves reported usage, and confirms a turn only after a valid marker and EOF.
Failed commands remain independent failure evidence, and malformed/unknown
protocol data cannot become success. Raw terminal output remains in transport
transcripts. The adapter does not modify persistence, run checks, or accept tasks;
the backend requires process exit while the separate result validator verifies
artifacts/checks. See [stream interpretation](../DEVELOPMENT.md#codex-exec-stream-adapter).

`orchestration/backend.py` now connects those contracts through one dedicated
PTY/adapter/SQLite owner thread per execution. Version-2 graphs use a bounded
session pool (default two) within one admitted run; version-1 behavior is retained. It persists lifecycle changes before event replay, accounts for active
time, handles acknowledged input delivery, and separates cancellation requests
from verified cleanup. Event consumers replay bounded pages from SQLite without
per-subscriber output queues. Unknown cleanup or missing finalization evidence
blocks replacement even through a new backend instance. Healthy execution results
remain unaccepted until independent validation; the backend does not mark tasks
successful; supervisor detach/reconnect lives in the service. See the
[backend reference](../DEVELOPMENT.md#asynchronous-execution-backend).

`orchestration/validation.py` performs independent artifact/content verification,
authorized bounded project checks, and final transactional acceptance. Prepared
specifications are bound to immutable task metadata; final-message text cannot
add commands or claim verification. The production check runner is a verified
read-only, single-process macOS sandbox with no unrestricted fallback. Review
metadata includes a binary patch, untracked inventory, source base/branch,
artifact/check evidence, and limitations. Once-only validation reservations
prevent duplicate checks after interruption. See
[result validation](../DEVELOPMENT.md#result-validation-and-review) and
[check policy evidence](CHECK_EXECUTION.md).

`orchestration/supervisor.py` owns one detached service per state directory with
an OS-held lock, private Unix-domain IPC, bounded readiness, and durable start
request deduplication (forward SQLite migration 002). It coordinates preparation,
execution, and independent validation. Event subscribers replay committed rows
by cursor without an in-memory handoff. Disconnect releases input claims while
execution continues; shutdown waits for owned cleanup or refuses to exit.
Lost-owner nonterminal records block fresh work pending manual reconciliation.
Step 7 exposes run submission/history/attachment/cancellation and supervisor
lifecycle through `cli.py`. Read-only SQLite snapshots support offline history
without initializing/migrating state. Attachment escapes terminal output and uses
connection-owned, capability-gated input only when explicitly enabled; Ctrl-C
detaches. See [command behavior](../DEVELOPMENT.md#run-commands-and-controlled-attachment)
and [the protocol](SUPERVISOR_IPC.md).

Phase 1's six foundation steps are complete. Integration checks run a fixture
adapter through the shared transport, persist lifecycle/input events, verify
artifacts, and collect results. They cover cancellation, ambiguous completion,
and interruption without automatically rerunning uncertain work. The fixture
adapter and driver are test code, not a production Codex adapter or scheduler.

The Codex spike validated one-shot `exec --json` tasks under a PTY for the tested
build/configuration. It also established two limits that later components must
preserve: live human approval is unavailable in that exec configuration, and
tool processes can create sessions outside the PTY's process group. Graceful
cancellation succeeded in the observed case; forced cleanup of arbitrary tool
processes remains unresolved for the native profile. The container boundary now
has separate real forced-death evidence. The compatibility report contains the
historical native evidence and version-specific details.

Step 8 has a [real acceptance procedure](CLI_ACCEPTANCE.md), private disposable
fixtures, and a production-CLI rejection audit. Real coding/detach/cancellation
acceptance passed for the registered Linux container profile on the tested macOS
host. Phase 2 is complete for that configuration. Phase 3 steps 1–7 add graph
admission, scheduling, concurrent backend ownership, verified handoffs and serial
integration with durable application intents and verified checkpoints.
Fake-backed tests cover session isolation, deadlines, cancellation, replay,
change capture, conflicts, interrupted integration, combined validation and graph
CLI control. Phase 3 step 8 adds explicit opt-in fixture preparation/production CLI
execution and retained real acceptance evidence for the registered configuration.
Higher capacities and other host/image configurations require separate acceptance. See
[graph CLI scope](../DEVELOPMENT.md#phase-3-graph-cli-observation-and-control-step-7). Exact prepared invocation
metadata is retained privately before spawn and must be correlated with durable
launch evidence; preparation does not imply submission or acceptance.

The selected [container boundary](PROCESS_CONTAINMENT.md) adds per-attempt Linux
process ownership independent of the PTY attachment. Cleanup verifies full
container removal on the same local engine; failed verification blocks new work.
Client protocol support remains separate: the exact Linux Codex image/version gate
registers only the observed image/version; native macOS cleanup remains unknown.

## Scope and defaults

| Area | Decision and reason |
|---|---|
| Runtime | Python 3.12+ with type annotations; async handles use a dedicated owner thread for the synchronous PTY transport and a separate SQLite connection per execution. |
| Platforms | Verified macOS host with the registered Linux container client. Native Linux host check isolation and Windows support require separate work. |
| Deployment | Local, single-user operation with one execution owner per state directory. Distributed or shared execution is deferred. |
| Interface | CLI first, separate from the engine so scheduling does not depend on a terminal UI. |
| Client connection | Owned PTYs, with client-specific structured output when verified under that transport. Clients manage their own authentication and service connections. |
| Client order | Codex first; Claude after the execution interface is reliable. Every client/version needs its own compatibility evidence. |
| Workload | Coding tasks in existing Git repositories and text artifacts. Arbitrary desktop automation is outside the initial scope. |
| Planning | Explicit task graphs first. Optional AI planning comes later through the same supervised execution path. |
| Concurrency | Two concurrent AI sessions by default, configurable per run. Planner and reviewer sessions consume the same capacity. |
| Session lifetime | One fresh client session per task attempt. Resume only an explicit continuation supported and tested by the adapter. |
| Persistence | SQLite for transactional state and event metadata; local files for transcripts and artifacts. |
| Limits | Default 30 minutes of active execution per task and a 100 MiB transcript cap per session. Record usage only when reliably reported. |

There are no direct provider API adapters, API credential settings, or model API
requests in the initial design. A future execution backend should reuse the
execution semantics without adding API scaffolding now. A dashboard, plugin
infrastructure, hosted operation, and recursive worker delegation are deferred.

## Components and data flow

The following diagram shows the target components; the current scripts only
exercise parts of the transport and client protocol.

```mermaid
flowchart TD
    CLI[User CLI] <--> IPC[Local Unix-domain socket]
    IPC <--> ENGINE[Coordinator and scheduler]
    ENGINE --> SUP[Background supervisor]
    SUP --> ADAPTER[Client adapters]
    ADAPTER --> PTY[Shared PTY transport]
    PTY <--> CLIENT[Owned client processes]
    ADAPTER --> EVENTS[Normalized events and results]
    EVENTS --> ENGINE
    SUP --> DB[SQLite state and event metadata]
    SUP --> FILES[Workspaces, artifacts, transcripts]
    ENGINE --> INTEGRATE[Serialized integration and validation]
    INTEGRATE --> FILES
```

| Component | Responsibility |
|---|---|
| CLI | Submit work, inspect progress, attach for supported input, cancel attempts, and present results. It does not own client processes. |
| Coordinator | Accept task graphs, prepare focused briefs, route clarification and artifacts, and combine results. Workers communicate through it rather than instructing each other directly. |
| Scheduler | Validate dependencies, select ready tasks, and enforce capacity. Failed dependencies block downstream work unless an explicit partial-results policy applies. |
| Supervisor | Own PTY descriptors and process identities, enforce execution limits, persist lifecycle changes, and control input ownership and cancellation. |
| Execution interface | Start an attempt, stream normalized events, submit supported input, request cancellation, and collect a result. Keep this contract independent of the UI and client protocol. |
| Client adapter | Prepare invocation/task input, validate client compatibility, interpret output and prompts, and declare capabilities such as completion, input, resume, and usage reporting. |
| PTY transport | Allocate and size terminals, launch explicit executables and argument lists without a shell, stream bytes, write input, signal owned processes, and close resources. It does not interpret task success. |
| Storage | Persist state and event provenance transactionally, with references to owned filesystem data. |
| Integration | Capture attempt diffs, apply them serially in a run-owned workspace, surface conflicts, and validate combined changes. |

Workers use the selected client's own tools. The orchestrator does not provide a
second generic tool executor. Workers cannot spawn workers or modify scheduler
state. Any later AI planner or synthesizer is another capacity-limited client
session whose proposed artifacts must be validated by the application.

The source packages reflect these boundaries: `domain`, `orchestration`,
`adapters`, `transport`, and `storage`. `cli.py` is the user entry point;
`scripts/` contains development probes, not the production engine.

### Shared terminal transport

`transport/pty.py` owns PTY allocation, terminal dimensions, bounded capture,
input writes, and lifecycle cleanup. `PtyConfig.from_invocation` accepts an
adapter's argument-list invocation. Raw bytes and escaped display output are
separate. The optional output observer receives every chunk, even after file
capture is truncated and while cleanup drains remaining output. This prevents
capture limits from silently discarding the adapter's completion evidence.
Observers are synchronous and should queue work rather than block or write input
reentrantly. No client-specific prompt or completion parsing lives in transport.

`transport/process.py` keeps the live process-group ownership handle; the private
`transport/_pty_child.py` reserves the group until cleanup and reaps the direct
client. A recorded process identity is metadata, not authority to signal a PID.
The spike console subclasses the shared transport only to add operator observation
commands. There is no second PTY implementation in `scripts/`.

Cleanup remains limited to the direct client and descendants in its owned group.
The real Codex tool-session limitation in the compatibility report is unresolved;
passing fixture cleanup checks does not prove cleanup for arbitrary AI tool trees.

### Implemented domain and execution contracts

Domain records are immutable dataclasses validated at construction. IDs use
UUIDs; artifact criteria use relative POSIX paths; history timestamps must be UTC.
These checks validate record values, not filesystem existence. Storage checks
artifact references against the owned state/workspace paths, including existing
symlink escapes. Workspace creation and runtime client isolation remain separate
responsibilities.

`Attempt.accept_result` checks confirmed submission/completion, process evidence,
required artifact verification metadata, and named check results before allowing
success. `Task.accept_attempt` requires the matching successful attempt. Artifact
verification and check execution happen outside the domain; their evidence must
be supplied by the engine. Terminal attempts cannot be revived by late output.
An input wait remembers whether it interrupted startup or active execution and
returns to that state only after a matching response is resolved.

In `domain/events.py`, adapters emit typed `Observation` values. Storage assigns
durable IDs to produce `Event` records within transactions. Events have versioned
serialization, provenance, and strict payload
validation. Only engine-sourced observations may declare task/attempt/process
state changes, and clients cannot resolve their own input requests. Replay uses
increasing event IDs rather than sorting by timestamps.

`execution.py` defines `ExecutionRequest`, `ExecutionBackend`, and
`ExecutionHandle`. Requests validate ownership, fresh attempt/session state,
tested client versions, and required capabilities. `Support.UNKNOWN` and
`Support.UNSUPPORTED` both reject a required capability. Live input, continuation,
and forced cleanup must be requested and supported explicitly; no client-specific
behavior is assumed by these interfaces. `adapters/base.py` defines argument-list
invocations and incremental client interpretation through `ClientAdapter`.
The adapter-observation validator enforces the prepared session's provenance,
client source, and absence of adapter-assigned durable IDs before persistence.

Input request records carry ownership and resolution metadata. `UserInput` is an
ephemeral value with its content excluded from its representation and from event
schemas; it must never be serialized or logged. Claim/resolution operations return
new request records. Storage transactions enforce single-owner claims and reject
stale or duplicate resolutions across connections; the domain value methods
alone are not cross-process locks. `ActiveClock`
snapshots account for monotonic elapsed time and exclude only confirmed input
waits. Unknown prompts and suspected stalls do not pause active time.

## Execution lifecycle and acceptance

A run owns tasks and their dependency graph. Each execution creates an attempt
with a client profile, session, workspace, timing, artifacts, and outcome. A retry
creates another attempt and preserves the earlier evidence.

Task states include `pending`, `ready`, `running`, `waiting_for_input`,
`succeeded`, `failed`, `cancelled`, `blocked`, and `interrupted`. Task state is
separate from attempt state and process health. Interrupted work carries no
assumption about whether side effects occurred.

An attempt becomes eligible for success only after validated client completion,
the required artifacts, and applicable task checks agree. Silence, an artifact
file, a successful process exit, or an answer claiming success is insufficient.
For the tested one-shot Codex mode, acceptance also waits for process exit after
the structured turn-completion event. Persistent interactive modes need their
own verified turn-boundary protocol.

Client-specific interpretation belongs in the adapter. Completion-like or
prompt-like answer text must remain content. Unknown terminal state requires
inspection; it must not be guessed into success, failure, or an approval action.

Known input requests pause only the affected work and persist their status and
resolution metadata. The supervisor allows one active input owner and rejects
stale responses. Active execution time excludes confirmed input waits; suspected
stalls remain active and generate a notification. Users can cancel waiting work.
Adapters that cannot support an input path must declare that limitation, and the
engine must reject workflows depending on it.

## Process ownership, cancellation, and recovery

A per-user background supervisor owns the PTY master descriptors. A user-only
Unix-domain socket connects the CLI to it. Only one supervisor may own a state
directory. Closing the CLI detaches while execution continues.

Supervisor failure is different from CLI detachment: lost PTY descriptors may
make a session impossible to reattach. Reconcile persisted attempts on startup
and mark uncertain outcomes interrupted before allowing replacement work.

Track live process identity beyond a saved PID to avoid signalling a reused PID.
Use owned process groups for cleanup, bounded signal escalation, child reaping,
and descriptor closure. Verify tool descendants separately when a client places
them in other groups or sessions. The spike's anchor helper reserves its PTY
group identity; it is not the target background supervisor and does not solve
arbitrary descendant ownership.

Allow at most one automatic retry for a confirmed failure before task submission.
After submission, uncertain effects require intervention rather than an automatic
rerun. Cancellation blocks downstream scheduling. Preserve artifacts and partial
evidence even when an attempt fails or is interrupted.

## Persistent records and files

`config.py` reads an explicitly supplied TOML file or provides defaults without
reading user-home configuration. Relative paths are based on the configuration
file's directory. Client selection resolves an executable at runtime and rejects
required capabilities or permission combinations that the profile cannot support.
Client declarations do not replace version-specific compatibility evidence.

`storage/database.py` opens a private `state.sqlite3` in the chosen state directory.
The initial SQL migration and its version record commit together. Newer schema
versions are rejected through a read-only check before opening the file for writes.
Existing application data must already have private permissions; initialization
does not silently chmod arbitrary existing directories or files.

`storage/repositories.py` combines relational identity/state columns and foreign
keys with versioned, validated JSON metadata. Artifact and transcript contents
remain in files. Repositories atomically record lifecycle changes and their events,
use compare-and-swap updates to reject stale snapshots, and support an outer
transaction for related operations through nested savepoints. Returned changes
and event IDs become durable only when the outermost transaction commits.

Creating an attempt persists its matching workspace and session in one transaction.
Opening an input request persists the request and waiting attempt together.
Resolving input stores only resolution metadata; it does not send bytes or resume
execution. The backend must separately confirm delivery/resumption. Pending input
must be resolved before the attempt can finish or be cancelled. No restoration,
retry, process signalling, or supervisor ownership is performed by storage.

| Record | Purpose |
|---|---|
| Run | Goal, run limits, overall state, and final output |
| Task | Inputs, dependencies, expected artifacts, and completion criteria |
| Attempt | One execution, including assignment, timing, outcome, and failure details |
| Client profile | Executable path, tested versions, launch settings, capabilities, and permissions |
| Session | PTY/process identity, terminal dimensions, adapter state, and optional client session ID |
| Workspace | Owned directory/worktree, recorded base revision, changes, and integration status |
| Event | Ordered lifecycle/output metadata with run/task/attempt/session provenance |
| Artifact | Produced file/result, ownership, and references |
| Input request | Pending clarification/approval and resolution metadata |

Use versioned SQLite migrations. Persist state transitions and their associated
events in one transaction. Ordered event identifiers establish history order;
UTC timestamps support inspection, and monotonic clocks measure active time.
Database connections are used by their creating thread; avoid awaiting while a
transaction holds a write lock. This is local persistence, not distributed ownership.

Keep large transcripts and artifact contents outside SQLite with owned references
in the database. Apply restrictive local permissions. Retain artifacts until
explicit cleanup; bound and rotate transcripts while preserving lifecycle events
when output is truncated. Allow history/artifact export without a live client.

Preserve raw terminal bytes for diagnosis and derive an escaped display stream
separately. Handle partial reads, split Unicode, terminal redraws, control
sequences, and output backpressure. Never replay raw controls or interpret output
as shell commands or orchestrator instructions. Do not persist user keystrokes
in plaintext input logs. Best-effort secret redaction cannot prevent a client
from echoing sensitive output, so transcripts remain sensitive data.

The spike currently caps capture without rotation and uses a wall-clock deadline
including input waits. Its behavior does not implement the production retention
or active-time policies described here.

## Workspaces, integration, and permissions

Start each editing attempt from a recorded clean Git base in its own worktree and
branch. Non-Git inputs use separate directories. Do not automatically reset,
clean, stash, or commit the user's existing changes. Incorporating those changes
requires an explicit snapshot selection.

Workers leave changes in their owned workspaces. Integrate attempt diffs serially
in a separate run-owned worktree and branch. Report conflicts and failed combined
checks, and present the resulting artifacts for review. The initial policy never
automatically merges into the user's branch, pushes, or deploys.

Preauthorize routine repository reads, isolated edits, and project checks.
Destructive operations, broader access, publishing, messages, installs, and
external writes need action-specific approval. Preserve client approval controls;
never automatically accept unknown prompts. Existing login setup stays with the
client, without copying credentials into task briefs or application configuration.

A worktree or process group does not enforce filesystem or network restrictions.
Map requested policy to supported client controls and OS isolation. If a required
restriction cannot be enforced, block the configuration or obtain an explicit
policy revision. Client protocol availability and permission enforcement must
both be established before declaring a workflow supported.

## Validation and evolution

Phase 2 Step 8 passed real-client acceptance through the run CLI, background
supervisor, adapter/backend, result validation and isolated preparation for the
registered Linux container profile on macOS. See [the acceptance evidence](CLI_ACCEPTANCE.md).
Live Codex input, resume, native out-of-group cleanup and additional permission
policies remain unsupported or blocked. Other Linux images/versions and other
host check runners require separate compatibility evidence. See [the client handoff](CODEX_COMPATIBILITY.md#phase-2-handoff).

Use deterministic fake clients for repeatable lifecycle, output, input, and
cancellation checks. Keep real-client compatibility probes opt-in, versioned,
and confined to disposable repositories. Validate dependency scheduling,
detach/reconnect, supervisor crash recovery, integration conflicts, preservation
of user changes, and uncertain effects as those components are implemented.

Keep terminal mechanics in transport, protocol interpretation in adapters,
scheduling independent of presentation, and policy in configuration. This makes
another CLI client or UI a contained change. Native Windows support, distributed
ownership, and stricter OS isolation require separate architectural work.


## Deterministic capability assignment

Version-3 graphs opt into routing by omitting a profile pin and optionally naming
an ordered `client_candidates` allowlist. `adapters/selection.py` filters resolved
profiles through registered adapter preflight, required protocol capabilities and
verified execution-boundary guarantees, then chooses the first eligible profile.
An explicit profile stays pinned. Capacity remains a dispatch gate and does not
participate in selection. Version-1 tasks and version-2 graphs keep their existing
pinned policy and fingerprint normalization.

Admission persists selection evidence with the graph in one transaction, before
attempts, sessions or workspaces exist. Declared capabilities, effective protocol
support and containment evidence remain distinct. Preparation reads the selected
profile from that record and rejects configuration changes; the execution backend
checks the admitted identity and revalidates runtime version at launch. Missing or
changed runtimes fail without a new selection. Start deduplication happens before
runtime discovery, so repeated identities return the original durable decision.
Migration 008 preserves existing submissions and adds selection records. Offline
history reads those records when present without discovering clients or migrating.


## Inspection presentation and control

The backend owns inspection state and input delivery; CLI attachments remain
observers with optional exclusive, session-bound claims through the supervisor.
IPC v2 separates inspection decisions, manual writes and completion confirmation
from v1's acknowledged recognized input. EOF releases claims while once-only
input delivery intent remains durable. A manual write reports uncertain client
consumption and cannot be replayed by a reconnecting attachment.

The supervisor continues draining output and cancellation while a CLI reads hidden
input. Waiting attempts retain capacity and cleanup fences. Operator completion
intent cannot accept artifacts or override checks, denial, live writers or unknown
cleanup. Current production adapters do not enable manual control.

Read-only history supplies client/profile/version labels, routing and capabilities,
inspection/delivery/operator evidence and bounded omission metadata to CLI/IPC and
schema-2 run reports. Runtime labels come from engine-owned launch evidence;
historical missing versions remain unknown. Durable event schema v1 is unchanged.
Offline history requires neither runtime discovery nor schema writes. See
[IPC schemas](SUPERVISOR_IPC.md#inspection-controls-v2).

## Mixed-client acceptance boundary

Phase 4 step 7's opt-in mixed fixtures use the same production CLI driver,
supervisor, registry, PTY backend, snapshot/integration and independent checks.
Pinned and ordered-candidate cases verify actual launched identities against
durable selection evidence. Overlap requires two submitted client sessions and
one engine response showing distinct running containers with their own image,
owner label and workspace mount. This observation does not grant Claude shell
tools or establish manual-input support. Reconnect requires unchanged live
attempt/session/client/workspace/container identities.

Conflicts retain accepted task evidence; cancellation retains cleanup fences.
Source snapshots cover branch/HEAD, index, diffs and tracked/untracked bytes,
including dirty sources. Retained evidence is private and opt-in execution is
separate from test discovery. Real pinned/routed, conflict and cancellation graphs
and separate Claude real-tool cleanup diagnostics passed on 2026-12-23. A separate
interactive approval probe does not register a production manual mode. Missing
real supervisor/CLI manual-attachment acceptance leaves Phase 4 open; Phase 5 recovery remains deferred. See
[acceptance gates](CLI_ACCEPTANCE.md#phase-4-opt-in-mixed-client-acceptance).
