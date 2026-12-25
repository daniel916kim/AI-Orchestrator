# Architecture

AI Orchestrator coordinates explicit coding task graphs through owned CLI client
sessions. The production path includes scheduling, isolated workspaces, artifact
handoffs, serialized integration, independent validation and durable inspection.
See [acceptance procedures](CLI_ACCEPTANCE.md) for the registered configuration
scope and [development setup](../DEVELOPMENT.md) for commands.

## Scope and defaults

| Area | Decision and reason |
|---|---|
| Runtime | Python 3.12+ with type annotations; async handles use a dedicated owner thread for the synchronous PTY transport and a separate SQLite connection per execution. |
| Platforms | The first release targets macOS. Registered clients require a macOS 26.3 arm64 host running their Linux containers. On Linux 6.8 aarch64, supervision, storage, project checks and container cleanup are verified with fixtures, but no client profile is registered. Windows is unsupported. |
| Deployment | Local, single-user operation with one execution owner per state directory. Distributed or shared execution is deferred. |
| Interface | CLI first, separate from the engine so scheduling does not depend on a terminal UI. |
| Client connection | Owned PTYs, with client-specific structured output when verified under that transport. Clients manage their own authentication and service connections. |
| Clients | Codex exec, Claude print and supervised Claude use separately registered protocols and compatibility evidence. |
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

### Startup recovery inventory

Before accepting work, the supervisor inventories durable state under the exclusive
state-directory lock. Recovery state stores supervisor instances, typed recovery
records and ordered intent/decision events. Earlier schemas remain readable offline
without migration.

`orchestration/reconciliation.py` inventories unfinished admission, tasks,
reservations, coordinator work, attempts, sessions, workspace preparation,
input/inspection requests and uncertain deliveries, integration checkpoints,
combined checks, unfinished task validation, and container journals including probe
scopes. Orphan workspace directories and scope files without database bindings are
included. Unreadable or unsafe paths retain a hold. Filesystem reads happen outside
write transactions; journal contents grant no authority to signal or delete.

Recovery decisions supplement original lifecycle records. Lost work receives an
`interrupted` recovery outcome while retaining its last phase, result, requests,
checkpoint and output. The original lifecycle state can still say `running`.
Legacy `not_submitted` observations cannot prove a crash preceded submission, so
recovery uses `unknown` unless submission was confirmed. Terminal outcomes with
confirmed cleanup are preserved; a terminal task alone never proves cleanup.
Uncertain ownership and incomplete operations retain launch holds enforced by the
backend, coordinator, task validation and combined validation.

Each resource has a stable recovery identity. Inventory commits intent before a
separate compare-and-set decision; restart completes surviving intents and returns
saved decisions without repeating mutations. Status includes a bounded recovery
page and global hold count, including unbound resources. Run inspection adds a
bounded recovery page, also available offline. No inventory or inspection starts
clients, Git, project checks or container commands.

A separate owner-only cleanup pass follows inventory. The recovery audit retains
per-decision evidence and original outcomes. Current configuration must resolve to
the saved profile.
Version-2 scope journals bind the private scope directory, workspace, engine socket,
image and credential policy. Cleanup validates those against database session,
attempt and workspace bindings, checks the same engine identity and exact owner,
ID, name and execution constraints, then rechecks before stop/removal. Each engine
command remains bounded. Inspection and offline reads do not invoke this pass.

Cleanup intent and discovered immutable IDs are committed before destructive I/O.
After removal, exact ID/name lookups on the same engine must verify absence.
Restart can finish an intent after removal without repeating deletion. An absent
name with no saved/discovered ID cannot rule out a pending create and keeps its
hold. Legacy, orphan, changed, foreign, malformed or unavailable evidence also
keeps its hold. Journals remain unchanged; cleanup evidence and ordered decisions
are durable in SQLite. Only the verified container journal hold is released, once;
other affected resources retain their independent holds and original outcomes.

Native identity records add optional host, boot and process-start diagnostics.
Persisted identities never reconstruct a protected handle or authorize signalling.
A missing/reused PID cannot prove all native descendants absent, so that uncertainty
requires independent verification and remains held. No force override exists.

A separate read-only Git pass verifies owned workspace/setup bindings, Git metadata,
refs, base/checkpoint commits, recorded step ancestry and current tracked changes.
It retains partial work, accepted producer artifacts and completed checkpoints.
It records unverified or unrecorded effects without resetting workspaces, accepting
results or rerunning checks. Every changed observation is retained in the recovery
audit. Unverifiable legacy worktrees remain held.

Lost request claims and live routes become non-actionable through durable recovery
overlays. Original prompts, decisions, inspection cursors and delivery evidence
remain available; unacknowledged input is never replayed. Observer disconnect from
a surviving supervisor preserves the live request and occupied capacity.

Explicit reconciliation verifies one recovery ID and revision, then appends an
idempotent resolution. Verified records release the corresponding capacity holds;
fully resolved runs retire as interrupted. The old graph cannot resume, and fresh
work requires explicit submission. See the [recovery controls](SUPERVISOR_IPC.md#recovery-controls-ipc-v3)
for the protocol, cleanup requirements and remaining holds.

Some holds cannot be cleared: a lost native attempt, or an interrupted
integration or check operation, has no verifiable cleanup evidence. That state
directory stays fenced for new runs. It remains available for inspection and
export, and new work needs a different state directory after you have checked
for leftover processes yourself.

### Execution components

The production CLI and execution engine share these components:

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

Native group cleanup covers only the direct client and descendants in that group.
Registered container attempts additionally require [boundary cleanup](PROCESS_CONTAINMENT.md),
including tools that escape the client group. Native arbitrary-tool cleanup remains
unverified and blocked by the default requirement.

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
with a client profile, session, workspace, timing, artifacts, and outcome. Automatic retries are disabled; earlier evidence is preserved.

Task states include `pending`, `ready`, `running`, `waiting_for_input`,
`succeeded`, `failed`, `cancelled`, `blocked`, and `interrupted`. Task state is
separate from attempt state and process health. Interrupted work carries no
assumption about whether side effects occurred.

An attempt becomes eligible for success only after validated client completion,
the required artifacts, and applicable task checks agree. Silence, an artifact
file, a successful process exit, or an answer claiming success is insufficient.
For the tested one-shot Codex mode, acceptance also waits for process exit after
the structured turn-completion event. Supervised Claude requires explicit completion intent followed by a separate
exit action, clean exit, cleanup and independent checks.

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
make a session impossible to reattach. Startup inventories lost work and blocks
replacement execution while ownership or cleanup remains unresolved. See
[startup recovery](#startup-recovery-inventory) for verified cleanup and explicit
reconciliation. Interrupted graphs are never resumed automatically.

Track live process identity beyond a saved PID to avoid signalling a reused PID.
Use owned process groups for cleanup, bounded signal escalation, child reaping,
and descriptor closure. Verify tool descendants separately when a client places
them in other groups or sessions. The PTY anchor reserves its group identity. The supervisor also requires
container-boundary cleanup for registered client tools outside that group.

Cancellation commits the coordinator fence before acknowledgement, wakes retry
backoff, and prevents dependent dispatch and late preparation/admission results
from launching. Live owned clients and checks stop through their protected handles.
Accepted task artifacts and integration checkpoints survive cancellation; they do
not imply aggregate success. Acknowledgement remains separate from verified cleanup.

Shutdown keeps IPC status, inspection, cancellation and subscriptions available
while owned work joins. A shutdown attempt waits at most 60 seconds; exceeding that
deadline records `shutdown_cleanup_unresolved`, blocks admission and leaves cleanup
running under the same owner. The service remains available for inspection and a
later stop request. An unresolved cleanup cannot release capacity. PTY escalation
defaults to 1.5 seconds per stage; project checks use 0.3 seconds. Engine commands
have individual deadlines (normally 10 seconds, stop/removal 5 seconds) and up to
2 seconds for direct engine-CLI reaping. Engine loss retains the cleanup hold.
Live container startup and its version probe share the remaining startup/task
budget and poll cancellation within 100 ms; cleanup retains independent command
deadlines. An interrupted create/start command records daemon-effect uncertainty
even when its host CLI was reaped, so a late engine mutation cannot authorize reuse.
Integration and validation Git commands poll cancellation within 100 ms and allow
up to 2 seconds for direct child reaping. Post-cancellation integration evidence
reads retain independent five-second deadlines. Forced Git termination cannot
prove helper absence and retains an unresolved cleanup hold; persisted process
IDs cannot resolve it.

### Startup retries

The live graph owner permits one automatic retry for a classified transient failure
before submission intent, with confirmed cleanup, stopped timing and remaining
active budget. The allowlist is `EAGAIN`, `ENOMEM` and `ETIMEDOUT` during boundary
preparation or transport allocation. Adapter errors, policy/version rejection,
input waits, deadlines, cancellation and task/check failures are ineligible.
Submission intent and uncertainty commit before client launch; silence or missing
acknowledgements cannot prove that submission did not occur.

Retry authorization and consumption are durable. A cancellable 100 ms backoff
precedes fresh capacity and ownership checks. The retry retains the failed attempt,
uses new dispatch/attempt/workspace/session identities at the recorded base, and
revalidates the selected profile/version, permissions, criteria and input bindings.
Failed-attempt active time reduces the remaining task budget, including validation;
the startup window is per attempt. Restart abandons unused authorizations and
fences consumed reservations without replay. Client fallback remains unsupported.
See [inspection fields](SUPERVISOR_IPC.md) for retry history.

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

Keep transcripts and artifact contents outside SQLite with owned references
in the database and restrictive local permissions. Transcript rotation retains
lifecycle events and artifacts for offline inspection; artifact deletion requires
explicit cleanup.

Preserve raw terminal bytes for diagnosis and derive an escaped display stream
separately. Handle partial reads, split Unicode, terminal redraws, control
sequences, and output backpressure. Never replay raw controls or interpret output
as shell commands or orchestrator instructions. Do not persist user keystrokes
in plaintext input logs. Best-effort secret redaction cannot prevent a client
from echoing sensitive output, so transcripts remain sensitive data.

### Transcript retention and replay

For new sessions, `limits.transcript_bytes_per_session` defaults to 104857600
(100 MiB). It caps
**the sum of raw and UTF-8 escaped display file lengths across all retained
segments**, rather than the former raw-prefix-only allowance. Escaped controls
and invalid UTF-8 consume additional display bytes, reducing raw history retained.
Filesystem allocation blocks, the manifest and auxiliary metadata are separate
from this content-byte cap. A zero cap retains no transcript content; parsing,
logical output offsets and lifecycle evidence continue.

The PTY writer keeps at most 16 ordered segment pairs. The first pair is
`raw.bin` / `display.txt`; subsequent pairs use `raw-N.bin` / `display-N.txt`.
The target pair size is one sixteenth of the cap; a bounded PTY read can exceed
that target. Old pairs are evicted before allocating replacement content. If a
single read exceeds the cap, only a suffix fitting both representations is kept.
Tiny caps can therefore retain no bytes for a particular character. The cap is a
ceiling, not a promise to fill every byte. Unlisted or surviving partial files
are not evidence of complete capture.

Private `retention.json` records version 1, the configured cap, total observed
logical raw bytes, retained content bytes, dropped raw bytes, truncation and
rotation count, capture failure,
close state, and ordered segment IDs with logical raw starts and raw/display
lengths. Writes flush and sync content before atomically replacing and syncing
the manifest. The manifest and its temporary replacement are each bounded to
16 KiB for supported histories. Files use mode 0600 within a mode-0700 session
directory. The reader never treats manifest text as an arbitrary file path.

Output events retain the logical `transcripts/SESSION_ID/raw.bin` reference even
when that first segment has rotated out. Offsets count every observed raw byte;
readers resolve them through the manifest, read at most 64 KiB at a time, escape
terminal controls, and display explicit gaps for evicted, missing, unsafe or
unreadable ranges. Legacy sessions without a manifest still use their original
raw file and offsets; existing files are not rewritten to the new budget.
UTF-8 decoding continues across retained segment boundaries;
a gap resets decoding, and a split character at a replay boundary can appear as
a replacement character. Saved event IDs, inspection cursors, completion intents
and control records keep their meaning independently of retained display bytes.

Output metadata is coalesced by elapsed time or byte volume. Ordinary range
updates stop after 4096 output events per session; control-associated snapshots
and the final range remain available. Continuous noisy output therefore cannot
create a per-byte event stream, while input and inspection keep their evidence
snapshots. A range can cover an arbitrarily long logical interval; replay reads
only its retained segments.
Authoritative lifecycle, request, submission, cancellation and cleanup evidence
remains in SQLite and is never removed by transcript rotation. The auxiliary
PTY `events.jsonl` and its in-memory list stop at 4096 records or 1 MiB, whichever
comes first; they are not substitutes for SQLite control history.

The adapter receives every drained byte before retention, including bytes that
will be evicted. Retention failure stops further capture, records incomplete
capture where storage permits, fails the attempt conservatively, and preserves
owned process cleanup. Failure to persist required control records stops the
worker, attempts cleanup, and leaves replacement execution fenced for recovery;
it cannot establish a successful outcome. A crash between file and manifest
writes can leave missing pairs or length mismatches. Read-only inspection reports
`incomplete`; an unclosed manifest reports `open_or_interrupted` rather than
claiming complete capture. Startup does not replay output or repair missing bytes.

Project checks have a separate raw-plus-display prefix budget (default 1 MiB;
isolation probes use 4096 bytes) and retain stable check file references. Their
prefix allowance reserves worst-case escaping overhead. The detached supervisor
uses a separate log collector that caps `supervisor.log` at 1 MiB and keeps
draining after that limit or a log write failure, including after observer exit.
Existing oversized logs are preserved without further appends. These auxiliary
limits do not evict artifacts or alter permission and cleanup requirements.

### Portable export

`run export` writes one run's evidence to a new private directory. It reads
records from a temporary SQLite backup, so they share one event cursor, and it
needs no client executables, credentials or sessions. The backup is deleted
before publication because it also holds other runs. Files referenced by those
records are read afterwards and can differ from the snapshot; a non-terminal run
is marked `partial`.

`manifest.json` (version 1) records the cursor, a size and SHA-256 per file,
transcript retention ranges, and missing content with a reason. `history.json`
and per-table JSON files hold the run-scoped records. Content files cover
recorded artifacts, handoff snapshots, reports and patches; transcripts are
included only on request. `COMPLETE` is written last and holds the manifest
digest. `run inspect-export` verifies all digests before returning the history,
and never imports or executes anything.

Stored clarification answers, client launch and credential fields, `.git`,
client configuration and dispatch context directories are omitted. Symlinks,
hard-linked, foreign and special files are not followed or copied. Content is
**not redacted**: output, artifacts, patches and event text can contain secrets,
and records include local paths. Export is limited to 8192 files, 128 MiB per
file, 1 GiB in total and a five-minute deadline. It contains no Git objects and
is not a repository backup.

### Explicit cleanup

`cleanup preview` lists exact resource IDs for a run's transcripts, artifacts,
attempt workspaces, integration workspace, handoff snapshots and run-owned refs.
It changes nothing. `cleanup execute` removes only the selected IDs, and only
with the supervisor stopped. It refuses while any run in the state directory is
unfinished or holds unresolved ownership or cleanup, when process cleanup is
unverified for the selected run, and for a handoff that was delivered to a
consumer. A workspace can be selected only together with the artifacts inside it.

All selections are validated before any deletion. File identity, content and Git
bindings are checked again at removal; linked worktrees are removed through
their registration, and the run branch is deleted only if it still has the
expected head. The source checkout, index and other refs are left alone, and no
prune, reset or clean is run.

Intent is committed before deletion. While any intent is unfinished, the
supervisor refuses to start; rerunning `execute` with the same IDs resumes it.
If a resource no longer matches its recorded identity, or a worktree removal
stopped partway, the command keeps refusing and needs manual inspection; there
is no force override. Records and events remain, and history marks deleted
content as unavailable through `content_deletions`.

## Workspaces, integration, and permissions

Start each editing attempt from a recorded Git base. Native attempts use linked
worktrees; container attempts use self-contained checkouts without host gitdir
references or shared source object storage. Do not automatically reset,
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

Keep deterministic fixture tests separate from opt-in real-client acceptance.
Require independent evidence for client protocol support, containment and host
check execution. See the [acceptance runbook](CLI_ACCEPTANCE.md) and
[check policy](CHECK_EXECUTION.md). Resume, automatic crash recovery, further
host configurations and broader permission policies require separate
implementation and verification.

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
cleanup. Codex exec and Claude print disable manual control; the separately registered
[supervised Claude adapter](CLAUDE_INTERACTIVE.md) provides bounded named actions.

Read-only history supplies client/profile/version labels, routing and capabilities,
inspection/delivery/operator evidence and bounded omission metadata to CLI/IPC and
schema-2 run reports. Runtime labels come from engine-owned launch evidence;
historical missing versions remain unknown. Durable event schema v1 is unchanged.
Offline history requires neither runtime discovery nor schema writes. See
[IPC schemas](SUPERVISOR_IPC.md#inspection-controls-v2).

## Capacity and admission

Only one nonterminal run is admitted per state directory. The default session
limit is two. Preparation, task validation, input/inspection waits, cancellation
and unconfirmed cleanup retain capacity. Uncertain cleanup fences all new launches even when a
slot appears free. Detaching an observer releases its input claim while the
session and reservation remain owned.

Task execution and independent validation share the task's active-time budget,
including consumed startup retries. Only confirmed actionable input waits pause
the live monotonic clock. Task checks retain the session reservation until validation
joins; one validation worker and one Git worker serialize these operations.
Integration runs after sessions and task validation settle, with a separate budget
of the run's active-seconds limit capped at 300 seconds. Combined validation has
a separate budget capped at one hour, including checkpoint inspection and isolation
probes; each check also retains its declared timeout. Late check success cannot
override cancellation or an expired budget.

History exposes the last confirmed active seconds and checkpoint event per attempt.
Lost ownership leaves an explicit unmeasured interval when timing was not stopped
or validation continued after the last checkpoint. Saved monotonic timestamps are
never subtracted across processes, and unknown intervals are never filled with zero.
Run inspection and reports summarize client-reported token counters across every
attempt, with known totals, known/missing attempt counts and per-counter completeness.
An entirely unavailable counter and monetary cost remain null. No cost enforcement
is inferred from time, output size or incomplete client usage.

Version-1 specs submit a single task; version-2 graphs use pinned profiles;
version-3 graphs additionally support deterministic capability selection.
Graph admission precedes launch. Workers receive only verified declared artifact
snapshots from accepted dependencies, rather than another worker's source edits.
Integration applies accepted changes serially in a run-owned repository and
checks the exact final commit. Conflicts preserve task results and unapplied
bundles, and prevent aggregate success. No user-branch merge or publishing occurs.
