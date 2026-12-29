# Task execution and integration

Engine/library contracts complement [architecture](ARCHITECTURE.md),
[specification formats](CONFIGURATION.md) and [CLI commands](CLI.md). Library callers
must preserve supervisor ownership, capacity and permission checks.

## Admission and dispatch

`orchestration/submission.py` provides `RunSpec`, `admit_submission` and
`prepare_submission`. Admission resolves the base once and atomically records the
normalized graph, selection, order/dependencies and response, without attempts,
sessions or workspaces. Repeated UUID/spec returns the original decision; changed
content conflicts. The supervisor ownership/cleanup fence is mandatory.

`scheduler.schedule` is pure policy over immutable `TaskSnapshot`/`Capacity` in
stable topological order. Dependencies need accepted attempts, successful tasks,
cleanup and handoffs. Failed predecessors block dependents, not independent
branches. `aggregate` separates tasks from integration/check/run outcomes.

`Coordinator(store, run_id, owner_id).initialize` establishes owner/worker bounds;
`reserve_ready` commits unique dispatch/attempt/session/workspace IDs before
returning. Preparation runs outside transactions; `prepared` releases preparation
capacity, not the session. `reserve_work`/`finish_work` bound validation/Git work
including uncertainty. Mutation rejects outer transactions. `set_gates` supplies
trusted handoff/clarification evidence for undispatched tasks. `RunPool` consumes
only new reservations; saved reservations are never a restart launch queue.
Cancellation/ownership loss fences new work and late callbacks. See [retry policy](ARCHITECTURE.md#startup-retries).

## Planning persistence

`plan_acceptance.admit_goal` reserves the single run slot and records the authority
envelope without tasks. `Planning` records role identities, captures and validates
proposals, then accepts or rejects an exact proposal ID/revision/digest. Acceptance
writes the worker graph into the same run in one transaction; repeats return the
saved result. `PlannerExecution` runs the planner through shared reservations,
registered profiles, isolated preparation and the PTY backend. Its bounded brief
records context digests; only a declared regular `proposal.json` is captured after
completion and confirmed cleanup. Unexpected workspace edits fail validation and
never produce integration bundles. Review releases the cleaned planner capacity.
Submit goals through `run start --spec`; inspect or decide proposals with
[`run plan`](CLI.md#proposal-review).

`PlannedRun` waits for review, or accepts automatically only under the goal's
explicit `validated` mode, then dispatches the frozen graph through `RunPool`.
`Planning.review` reads saved briefs, bindings, selections, checks, limits and
limitations without discovery. Acceptance rechecks authority, base, artifact and
selection evidence; composed briefs include instruction and handoff framing.
Workers retain run-base source semantics and all ordinary launch checks.

Cancellation or rejection before workers start ends the run. Restart preserves
proposals and any accepted graph as interrupted and never dispatches them.

Optional synthesis runs after workers, integration and combined checks settle, in a
separate workspace at the recorded integration checkpoint. Its bounded
`synthesis.json` contains `schema_version: 1`, `summary`, `checkpoint`, exact
`artifact_references`/`task_references`/`check_references`, `limitations` and
`unresolved_work`. References bind supplied evidence; prose remains model-authored.
Unavailable checkpoints, cancellation, lost ownership or unresolved cleanup block
launch. Failed synthesis leaves accepted code and machine evidence intact but
makes the requested workflow incomplete. Without synthesis, deterministic reporting
is unchanged. The [acceptance drivers](CLI_ACCEPTANCE.md#planning-and-synthesis-acceptance)
verify these boundaries without replacing model-generated proposals.

## Workspace preparation

Preparation rechecks profile/spec, creates the recorded-base workspace and sibling
`metadata/setup.json`, `spec.json`, `brief.json`, then commits pending
attempt/workspace/session records. V1 also creates its single-task run. No client
or check launches. Native attempts use linked worktrees; container attempts use
independent repositories without source config/remotes/shared objects.

Dirty source files/instructions are excluded; committed `AGENTS.md` paths enter
the brief. Hooks and inherited Git directory/index overrides are disabled. No
source reset/clean/stash/commit/merge occurs. Failed setup preserves nonempty
resources and records failure when possible; only a verified new empty directory
can be removed without cleanup reconciliation. Journals cannot authorize launch.

## Asynchronous backend

`backend.py` implements `PtyExecutionBackend`/`PtyExecutionHandle` behind
`execution.py`. `start(request)` validates durable owner, fresh request, capacity
and selected runtime, then creates a dedicated SQLite/adapter/PTY owner thread.
The calling store stays on its event-loop thread. Preparation, pumping, writes,
signals and cleanup stay with the owner; callbacks queue observations before
persistence/control. Factories are trusted dependencies, never specification code.

| Handle / bound | Contract |
|---|---|
| `events(after_event_id=...)` | Replay committed pages of at most 128, then coalesced wakeups; no subscriber output queue |
| `collect_result()` | Repeatable execution evidence, not task acceptance; cancelling the waiter does not stop work |
| `cancel(reason)`, `aclose()` | Durable cancellation acknowledgement, then owned cleanup/join |
| Timing defaults | Startup 15 s, recognized-input acknowledgement 5 s, control writes 1 s, escalation 1.5 s/stage |
| Buffers | 256 pending observations, 4096 client events, eight commands; overflow interrupts |

For supervised Claude, a recognized live interface ends startup independently of
submission. Proposal generation then consumes the ordinary active-time budget;
the first declared-file write prompt still establishes submission. Unknown output
cannot confirm startup, grant input or establish completion.

Every drained byte reaches the adapter independently of retention. Use transport
`returncode`/`client_identity()` rather than its anchor identity. See [transport](ARCHITECTURE.md#shared-terminal-transport)
and [capacity/timing](ARCHITECTURE.md#capacity-and-admission).

Recognized input uses `claim_input`/`submit_input(UserInput(...))` and requires
matching acknowledgement before resumption. Inspection uses `claim_inspection`,
`release_inspection`, `inspect`, `submit_manual_input`: exact request/operator/cursor,
intent before write, uncertain consumption, no replay after partial writes or
disconnect. [IPC controls](SUPERVISOR_IPC.md#inspection-controls-v2) define meanings.

## Independent task validation

`ResultValidator(store).validate(handle.owner)` durably reserves a worker with its
own connection. Successful submission/completion/process/cleanup, stopped timing
and unchanged spec are prerequisites. Failed/ambiguous execution cannot be promoted
by later files, checks or answer text.

Artifact reads use no-follow descriptors, regular-file/hard-link checks, bounded
content rules and rechecks after checks. Codex's final message is required data,
not runnable verification. Only declared argv/expected exits run under the
[host policy](CHECK_EXECUTION.md), within remaining task time. Failure/cancellation
skips later checks; uncertain check cleanup retains capacity and blocks acceptance.

Private `validations/ATTEMPT_UUID/VALIDATION_UUID/` contains `report.json`,
`changes.patch`, `untracked.json`, isolation evidence and check captures. Report
`proposed_state` stays provisional until validation events/acceptance commit.
Validation is once per attempt; repeats return saved results. Incomplete reservations
or finalization require recovery rather than another check run.

## Artifact handoffs and clarification

After producer acceptance/cleanup, `handoffs.py` snapshots declared bytes with
run/task/attempt/artifact/path/size/SHA-256 provenance. No-follow reads reject
symlinks/hard links and compare accepted evidence. Bounds: 16 MiB/file, 64 MiB
snapshots/run or delivered inputs/consumer. Failure preserves producer results
and blocks consumers as `handoff_unverifiable`.

Consumers receive verified independent copies under `.ai-orchestrator-inputs/`
at the same run base, never producer edits or writable snapshot storage. Reserved
inputs/final messages are excluded from review, including worker commits touching
them. Artifact text cannot authorize commands, graph changes or peer instructions.

`Clarifications(coordinator).request(...)` permits one pre-dispatch question/answer
per task, bounded to 2/4 KiB, without a live session. Connection-exclusive claims
route separately from client input. Answers live in private controller files and
enter launch context once; inspection, durable briefs and events omit them.
Never supply credentials; client output can still echo context.

## Bundles, integration and combined validation

Graph validation captures read-only `bundle.patch`/`bundle.json` before acceptance,
binding base, completeness, patch digest and changed paths/modes/sizes/digests.
A temporary index at the recorded base prevents worker commits/index changes from
choosing that base. Include tracked/deleted/binary/executable/new/ignored changes;
exclude reserved inputs/final messages. Changed symlinks, submodules, hard links,
special files, unsafe transformations or incomplete capture fail acceptance.
Disable filters/external diffs/textconv; reject transformations changing exported
bytes. Bounds: 16 MiB/file, 8 MiB total changed content/patch, 4096 files,
100,000 inspected entries.

`Integration` serializes off-loop in `runs/RUN_UUID/integration/workspace`, on a
unique run branch fetching only the recorded commit. Apply bundles in stable
topological/spec order with `git apply --3way --index`; commit each application
with explicit identity and disabled hooks/signing/system/global config, without
committing worker workspaces or changing the source branch.

Setup/application intent precedes Git writes; completion binds attempt, manifest,
previous checkpoint and verified commit. No unfinished operation replays. Conflicts
retain checkpoint, unmerged index, paths and unapplied inventory; partial previews
never change failed tasks. Git commands use min(30 s, remaining budget), cancellation
polling within 100 ms and direct-child reaping up to 2 s; evidence reads have 5 s
bounds. Forced Git termination retains helper uncertainty.

`RunValidator` independently checks integrated commit/tree, HEAD/branch/index and
tracked/untracked/ignored files before/after combined checks. Zero checks still
require checkpoint verification; missing/partial/conflicted integration skips checks.
Cancellation joins active work; mutation/uncertainty needs inspection. [Budgets](ARCHITECTURE.md#capacity-and-admission)
include setup/probes.

`publish()` verifies `runs/RUN_UUID/validation/report.json` before atomically
committing its reference, aggregate state and publication event. Repeats verify
saved bytes without rerunning checks. Reports are at most 8 MiB/4096 inline changes
with explicit omissions, provenance, requests, usage uncertainty and cleanup;
response text is excluded. `report_is_final=false` means unresolved ownership.
Success requires accepted tasks, full integration/checks and cleanup; no merge,
push or deployment follows.
