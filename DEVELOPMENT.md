# Development

See [Architecture](docs/ARCHITECTURE.md) for component responsibilities, execution
semantics, and the distinction between the target design and current probes.

Use Python 3.12 or newer on macOS or Linux. The `.python-version` file selects
3.12 for tools that support it; pip does not install Python or read that file.

Run these commands from the repository root:

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
ai-orchestrator --help
```

The requirements file installs the local package in editable mode, so source
changes are immediately available without reinstalling it. The CLI now supports run submission, history, attachment, cancellation, and
supervisor lifecycle commands. Execution belongs to the detached supervisor.

`pyproject.toml` contains package metadata, runtime dependency declarations, the
build configuration, and tool settings. `requirements.txt` installs the project
and pins the development tools. Build and transitive dependencies are not fully
locked by this file.

When adding a runtime dependency, declare it in `pyproject.toml`. When adding or
updating a development tool, edit `requirements.txt`. Then rerun the install
command and appropriate checks.

```sh
python -m unittest discover -s tests -v
ruff check --no-cache .
ruff format --check --no-cache .
mypy --cache-dir=/dev/null
python -m pip check
python -m ai_orchestrator --version
```

These check commands avoid creating Ruff and mypy cache folders. Automated
behavior tests use a deterministic fake terminal client with temporary artifact
directories and bounded execution; no AI clients or credentials are required.
See [the fixture protocol and scenarios](tests/fixtures/README.md). Tests cover
both pipe-based fixture behavior and actual PTY mechanics on macOS: terminal
sizing, input waits, output capture, backpressure, cancellation, and cleanup.
Domain tests additionally cover acceptance rules, ownership, capability checks,
input resolution, active-time accounting, and strict event serialization without
running clients or touching application state. Linux is not yet verified.

To type-check the fixture and tests as well as application code:

```sh
mypy --cache-dir=/dev/null src/ai_orchestrator tests scripts
```

## Configuration and local storage

The application CLI selects configuration and state explicitly. See [the example TOML](examples/orchestrator.toml) for accepted
settings. All settings are optional except the required fields of an explicitly
configured client. Defaults are two sessions, 1800 active seconds per task, and
100 MiB of transcripts per session, defined in `config.py`.

`load_config()` reads no configuration file, creates no state, and returns no
configured clients. `load_config(Path("orchestrator.toml"))` reads only that file;
relative paths use its parent directory. Unknown keys, malformed values, invalid
limits, and unsupported policy names are rejected. No API credentials are loaded.
Bare executable names are resolved on the search path only when selecting a client.

```python
from pathlib import Path

from ai_orchestrator.config import load_config
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store

config = load_config(Path("orchestrator.toml"))
profile = config.select_client("codex", needs_write=True)
with Database(config.state_dir) as database:
    store = Store(database)
    # Explicit repository calls create records; no clients are launched here.
```

Selecting a profile checks required capabilities (completion by default) and
write/approval needs. Unknown support fails a required capability check. The
example reflects the specific Codex build in the compatibility report; the
execution request must still verify the observed version before launching it.

The default state directory is `.ai-orchestrator/`. Database initialization creates
private directories (0700) and `state.sqlite3` (0600), subject to stricter umask
settings. Existing state must be private and owned by the current user. Keep it
out of Git. Reopening preserves records and event IDs; newer schema versions are
rejected without migrating or rewriting them. Migration SQL ships with the package.

Repository writes use transactions with foreign keys enabled. `database.transaction()`
can group calls; nested calls use savepoints. Record/event changes roll back together.
Keep transactions short and use one SQLite connection per thread. Do not await
or perform client execution while holding a write transaction.

Workspaces must be below the owned state directory. Artifact paths are relative
to their owning workspace, and transcript references are relative to the state
directory. Path checks reject traversal and existing symlink escapes; they are
not an OS sandbox or protection against malicious concurrent filesystem changes.
Verified artifacts must exist as files; content/check verification remains the
engine's responsibility. SQLite stores artifact references, not their contents.

`store.inputs.open()` records a request and waiting attempt atomically. Claims
and resolutions reject competing owners and duplicate/stale responses. A resolution
contains no response text and does not resume the client. After confirmed delivery,
the backend can persist `attempt.resume(resolved_request)` through the attempts
repository, optionally in the same outer transaction as resolution. Resolve a
pending request before cancelling its waiting attempt. No process recovery or
automatic retries are implemented by these repositories.

Automated configuration/storage tests use temporary directories and exercise
reopen, rollback, foreign keys, event order, concurrent claims, permissions, and
artifact containment. They never read client login configuration or launch AI
sessions. Both the database and output files can still contain sensitive task or
client text; permissions do not make them safe to publish.

## PTY development spike

The console in `scripts/codex_pty_spike.py` uses the shared implementation in
`src/ai_orchestrator/transport/pty.py` and process helpers in `transport/process.py`.
It adds operator commands, not a separate launch or cleanup path. The transport
is synchronous; the execution backend integrates it through an owner thread.

The harness launches one explicitly configured client with an argument
list and no shell. It gives the client a controlling terminal, configurable size,
and the inherited environment/login setup. Initially, input echo and output
newline translation are disabled; canonical input remains enabled. A client can
subsequently change its terminal settings. The application CLI uses the detached supervisor; spike commands are development tools.

For a fake-client smoke check, activate the development environment and run from
the repository root:

```sh
spike_dir=$(mktemp -d)
python scripts/codex_pty_spike.py \
  --executable "$VIRTUAL_ENV/bin/python" \
  --cwd "$spike_dir" --output-dir "$spike_dir/logs" \
  --rows 24 --columns 80 --timeout 60 --transcript-cap 1048576 \
  -- "$PWD/tests/fixtures/fake_terminal_client.py" \
  --scenario input-wait --artifact-dir "$spike_dir/artifacts"
```

The output directory must be new and its parent must exist. At `ready`, enter
`/submit TASK example task`. At `input_request`, enter `/observe input-wait`,
then `RESPOND example answer`. The fixture writes its artifact, emits completion,
and exits. Use `--scenario persistent` to inspect a live session after turn
completion; enter `QUIT` to exit that fixture normally.

| Operator command | Action |
|---|---|
| `/submit TEXT` | Send `TEXT` plus newline; record submission sent without content |
| `/observe NAME` | Record an explicit operator observation |
| `/resize ROWS COLS` | Change terminal size |
| `/cancel` or `/quit` | Cancel and clean up the owned group |
| Any other line | Send to the client without logging input content |

Observation names are `submission`, `input-wait`, `turn-complete`, and
`artifact-validated`. These are operator attestations. Inspect artifacts and
applicable checks before recording validation. The harness does not parse client
prompts or infer task success from silence, process exit, or artifact existence.
The timeout is total wall-clock time, including input waits; active-time
accounting comes later. Operator input is line based, limited to 4095 bytes per
line. Input EOF stops forwarding input while capture continues to the deadline.

The harness creates a private directory (0700) and files (0600), possibly further
restricted by umask:

- `raw.bin`: Original PTY bytes, capped by `--transcript-cap` (default 100 MiB).
  After truncation the harness continues draining output to avoid blocking clients.
- `display.txt`: Incrementally decoded text with terminal controls escaped, also
  used for console display. Its size is bounded by ten times the raw cap plus a
  decoder tail. Never replay `raw.bin` directly to a terminal.
- `events.jsonl`: Ordered lifecycle/process metadata, signal actions, truncation,
  and operator observations. Lifecycle events survive output truncation.

Input content is not logged. A client can change terminal echo or print secrets
into its output, so treat all transcripts as sensitive. Full transcript rotation
is deferred.

Cleanup sends SIGINT then SIGTERM with bounded waits (`--grace`, default 1.5
seconds per stage), force-kills/reaps the direct client if necessary, and kills
the remaining owned group. A small group-leader helper reserves the group identity
until cleanup, and the harness reaps it before closing descriptors. Descendants
that deliberately move to another process group/session are outside this spike's
cleanup guarantee. The process group is not a filesystem or network sandbox.
Closing the harness cancels work; detach/reconnect belongs to Phase 2.

Exit codes: 124 for deadline expiry, 130 for operator cancellation or Ctrl-C, 127
for a reported client launch failure, and 2 for harness configuration/input errors.
Otherwise the harness returns the client process status, which does not establish
task acceptance.

The [Codex compatibility report](docs/CODEX_COMPATIBILITY.md) records the Step 3
real-client findings, supported invocation, evidence, and open capability limits.
The tested exec mode provides structured completion under the PTY, but rejects
human approval requests; full interactive input and forced tool-process cleanup
remain unresolved. The production stream adapter is now implemented; the
execution backend now connects it to durable lifecycle records.

To explicitly repeat the bounded real-client artifact checks:

```sh
python -m scripts.probe_codex_compatibility \
  --executable "$(command -v codex)" \
  --output-dir /private/tmp/my-new-codex-probe --repeat 3 --timeout 90
```

Choose a new evidence directory. This uses the existing client login and service
connection and creates disposable repositories under that directory. It preserves
on-request approvals and workspace-write sandboxing, does not answer prompts, and
stops on the first failed case without retrying. Real probes are opt-in and never
run as part of automated tests. The surrounding execution environment must permit
the client to initialize its own runtime and connect to its service. Keep raw
evidence outside Git and follow the report's limitations before using another
client version or policy.

## Phase 2 Codex execution preflight

`adapters/codex_profile.py` adds the evidence-bound launch gate for the
production adapter. This module does not start tasks or interpret streaming output;
the [Codex adapter](#codex-exec-stream-adapter) implements that interpretation.
`prepare_invocation()` validates the profile and requirements, checks the host
and actual executable version, and returns the tested argument-list invocation.
The initial host gate is macOS 26.3/arm64 and the recorded Codex build; changing
either requires new compatibility evidence. No editor-extension path is embedded.

Configuration cannot expand this support boundary. Extra arguments are rejected
until specifically validated, including model/config overrides and alternate
subcommands. The profile requires `on-request` approvals, the selected read-only
or workspace-write sandbox, and observed completion support. Editing requires
workspace-write. Live input, resume, repository-only reads, and network-denial
requirements are blocked. The fixed invocation uses ephemeral exec with subagents
disabled, JSON output, a multiline prompt argument, and a new final-message file
directly inside the workspace. Prompts are capped at 32 KiB without stdin fallback.

`CodexRequirements()` requires forced cleanup by default, so it currently blocks
tool-executing production configurations. Configuration cannot mark that
capability supported. Explicitly bounded configurations can request
`forced_cleanup=False`; that removes a requirement and does not prove cleanup or
authorize arbitrary tools. The backend applies this gate immediately
before launch rather than trust a caller-supplied version string.

Invocations now carry validated environment overrides through the shared PTY
transport. Codex fixes `TERM=dumb` while inheriting the client's runtime/login
environment. Environment values and input content are not added to event logs.

To explicitly collect another bounded graceful-cancellation observation:

```sh
python -m scripts.probe_codex_compatibility \
  --executable "$(command -v codex)" \
  --output-dir /private/tmp/my-new-codex-cancellation-probe \
  --case cancellation --timeout 60
```

This launches a real client in a private disposable repository. The requested
tool records its identity and sleeps for at most 15 seconds; the harness requests
cancellation once that identity is observed. Evidence includes whether the tool
used a separate group/session and whether its reported PID was absent immediately
after cleanup. Recorded PIDs are never used to send signals. A passing observation
does not enable forced cleanup. `--case cancellation-forced` is rejected before
launch or state creation because safe out-of-group ownership/containment is still
unresolved. The artifact probe remains the default; cancellation runs once and
does not retry uncertain work.

Run the focused preflight tests without launching real AI clients:

```sh
python -m unittest discover -s tests -p test_codex_profile.py -v
```

## Single-task specifications and workspace preparation

`orchestration/submission.py` implements schema-version-1 JSON specifications,
focused briefs, and the `prepare_submission(spec, config, store)` library entry
point. [The example task](examples/task.json) documents the input shape. This is
preparation only: no client or check is started by preparation. The stream adapter and execution backend are implemented;
the background supervisor now coordinates preparation, execution, and validation.

Load and validate a specification without creating workspaces:

```python
from pathlib import Path
from ai_orchestrator.orchestration.submission import TaskSpec

spec = TaskSpec.load(Path("examples/task.json"))
```

Repository paths are relative to the specification file. `repository` must name
an existing Git worktree root, and `base_revision` selects a commit. Bare/non-Git
repositories and subdirectory inputs are rejected. `artifact_paths` are relative
workspace files. Each check declares a unique name, argument array, workspace
directory (`.` by default), positive deadline, and expected exit code (default
0). Checks are stored for later independent validation; result text cannot add
checks. Optional limits override active seconds/transcript bytes while preserving
the configured session count. Unknown fields, duplicate JSON keys, unsupported
versions, unsafe/reserved paths, and malformed values are rejected. Specification
files are bounded to 128 KiB and the fully composed brief to the shared 32 KiB
argument-framing limit.

Optional `artifact_rules` bind a declared path to `expected_text` (exact UTF-8
bytes), `expected_sha256` (lowercase SHA-256 hex), and/or `max_bytes` (default
16 MiB). Rules must uniquely reference declared artifacts. Without content
criteria, verification establishes only regular-file presence/type/size; use a
rule or an appropriate named check for meaningful content acceptance. Prepared
tasks record a canonical specification digest in SQLite, so changing a stored
command, rule, or permission request cannot authorize different work. Spec files
must be regular files; symlinks and FIFOs are rejected without blocking reads.

Editing specifications require workspace-write. `requirements` can request live
input, resume, forced cleanup, repository-only reads, or network denial. The
example retains the default forced-cleanup requirement and is currently blocked
by that capability gate before any worktree allocation. Tests explicitly use a
bounded fixture configuration with `forced_cleanup=false`; this does not resolve
the real cleanup limitation. Preparation checks declared policy/capability
support; the actual client version/host is checked immediately before execution
launch. No preparation call launches a version probe or AI task.

For an accepted configuration, preparation resolves the revision to a full commit
ID and creates a unique branch/worktree from that snapshot. Staged, unstaged, and
untracked source changes are excluded. Dirty inputs produce a warning in the
returned result and private brief metadata. The source index, checked-out branch,
and working files are preserved; worktree creation adds Git's normal shared
worktree/branch metadata. Setup disables repository hooks and inherited Git
directory/index overrides. It does not stash, reset, clean, commit, or merge.
Committed `AGENTS.md` paths are referenced in the brief; dirty source instructions
are not copied into the new workspace.

Files are arranged under the owned state directory:

```text
state.sqlite3
runs/<run-id>/attempts/<attempt-id>/
  metadata/setup.json
  metadata/spec.json
  metadata/brief.json
  workspace/                 # Git worktree; client-produced artifacts go here
```

The final-message path `.ai-orchestrator-final.txt` is reserved inside the
workspace for the Codex adapter. Declared artifacts/check directories cannot
target Git internals or application metadata, traverse out of the workspace, or
escape through existing symlinks. Sibling metadata separates application records
from declared task outputs; it is not an OS access boundary.

Profile/run/task/attempt/workspace/session persistence uses one transaction after
filesystem preparation. The task becomes ready; the attempt remains pending and
unsubmitted, and its process remains unstarted. Existing identical profile IDs
are reused; changed profile settings require a new ID. Durable named checks and
limits can be read from `metadata/spec.json`, and the workspace record retains
the resolved commit. The supervisor reserves capacity before calling
preparation; this function does not schedule or dispatch work.

Failed setup leaves no runnable database records. `setup.json` records failure
when writable; only a verified, newly created, still-empty workspace directory
can be removed. Nonempty worktrees, new branches, and partial metadata are kept
for inspection. If failure recording itself is prevented by a filesystem error,
the original exception and absence of committed execution records remain
authoritative. Filesystem journals alone never authorize execution or automatic
retries. Cleanup/reconciliation remains deferred.

The focused suite uses disposable repositories and verifies source preservation,
explicit base selection, ownership/persistence, path checks, and partial failures:

```sh
python -m unittest discover -s tests -p test_submission.py -v
```

## Codex exec stream adapter

`adapters/codex.py` implements `ClientAdapter` for the tested one-shot exec
configuration. Construct one adapter per attempt, passing the accepted task
specification's `CodexRequirements`. The default still requires forced cleanup
and the native profile is blocked by its unresolved capability gate. The separate
Linux adapter admits only the registered image/version and enforced container boundary. `prepare(request)` delegates
to the existing evidence-bound preflight, checks requested capabilities and
terminal dimensions, and returns an invocation. It launches only the bounded
version inspection, not an AI task. Input encoding and continuations are rejected.

`feed(bytes, observed_at=..., eof=...)` handles arbitrary byte boundaries,
split UTF-8, CRLF, and a complete final JSON record without a trailing newline.
It interprets only complete top-level JSON records. Raw bytes, message text,
command text/output, and terminal diagnostics remain in the transport transcript;
the adapter emits metadata, not another copy of the transcript. Normal non-JSON
diagnostics produce one fixed diagnostic notification per stream and never
trigger input requests or completion by substring matching.

The supported sequence is one `thread.started`, one `turn.started`, item events,
and one `turn.completed`. Supported item types are `agent_message`, `tool_call`,
and `command_execution`. Updates require an active matching item; completed-only
agent messages are supported as observed in the Phase 1 evidence. Tool/command
items require start/completion pairing. Unfinished items block turn completion.
Known command statuses/exit codes are validated, and failed commands produce
failure evidence even when the turn subsequently completes normally.

Unknown fields on recognized records are extension metadata; explicitly
error-bearing fields cannot silently pass. Unknown top-level event or item types
are not allowlisted and make completion ambiguous. Duplicate keys, malformed
records/counters, invalid ordering, unfinished/truncated records, and oversized
lines also make the stream permanently ambiguous. No success can follow that
protocol failure. Retained lines are capped at 1 MiB, tracked item IDs at 4096,
and identifiers at 256 characters. After a fatal protocol error the adapter
discards subsequent input without buffering; the transport must keep draining
and capturing bytes independently.

A valid turn marker remains provisional until EOF so late duplicates, conflicting
events, and corrupt final records cannot follow an already-confirmed observation.
EOF alone never establishes completion. Initial output/EOF without a turn-start
record reports unknown submission, since the prompt was supplied at process
launch. The backend must also mark that uncertain launch boundary immediately;
an absent client confirmation is not proof of safe pre-submission failure.

Observations are client-sourced and bound to the prepared run/task/attempt/session.
New typed payloads preserve client session IDs, command outcomes, and failures;
they use the existing event serialization/storage layout without changing tables.
Usage preserves only reported counters, leaving unavailable fields unknown.
The adapter never allocates durable event IDs, modifies engine records, verifies
artifacts, or executes project checks. A confirmed turn can coexist with a
reported command failure. The backend must carry that failure into acceptance
and independently require successful process exit, artifacts, and checks.

No task-level approval/clarification signal is validated for this profile. A
denied command stays failure evidence; answer text asking a question does not
create a live input channel. An unknown structured input event fails conservatively
rather than sending a response or pausing the active clock.

Run the deterministic parser suite without real client sessions:

```sh
python -m unittest discover -s tests -p test_codex_adapter.py -v
```

The sanitized fixtures preserve the observed event/item shapes with synthetic
identifiers, commands, text, and usage values. Additional synthetic cases cover
protocol corruption and unsupported behavior. Local replay of the retained Phase 1
captures confirms three successful artifact streams, the denied-command stream,
and ambiguous startup/cancellation streams; this replay creates no new client
compatibility evidence or cleanup guarantee.

## Asynchronous execution backend

`orchestration/backend.py` implements `ExecutionBackend` and `ExecutionHandle` as
`PtyExecutionBackend` and `PtyExecutionHandle`. The default adapter factory reads
the owned prepared specification and creates a fresh Codex adapter with its
accepted requirements. The Codex version/policy gate remains enforced. Adapter
factories can be injected as trusted test/implementation dependencies; task JSON
cannot supply executable Python code or factories.

Construct the backend with a `Store` owned by the calling event-loop thread.
`await backend.start(request)` verifies that the request matches fresh durable
records and reserves one execution transactionally. It rejects dependencies,
stale requests, escaped workspaces, and occupied/unresolved capacity. The supervisor holds exclusive state-directory ownership and reserves
capacity before workspace preparation; direct library callers must provide those guarantees.

Each execution uses a dedicated thread with its own SQLite connection, adapter,
and PTY. Invocation preparation/version inspection, pumping, writes, signals,
and closure run there. Adapter invocation paths/dimensions must match the
requested client/workspace/session. No SQLite connection moves between threads,
and blocking PTY cleanup does not run on the event loop. Transport callbacks
queue validated observations; lifecycle/persistence work happens after the
callback returns. State changes and corresponding observations commit together.

`handle.events(after_event_id=...)` replays committed attempt/session history in
pages of at most 128 records and then follows changes. Wakeups are coalesced;
subscribers have no output queue. A slow, disconnected, or cancelled subscriber
does not stop capture or execution. `collect_result()` is repeatable, and
cancelling a result waiter does not cancel the client. Explicit `cancel(reason)`
acknowledges the durable request before cleanup completes. `backend.aclose()`
cancels and joins its current owner thread; it is an explicit shutdown action.

Run limits supply the active deadline and transcript cap, including the default
30 minutes and 100 MiB. Confirmed input waits pause `ActiveClock`; unknown prompts
and silence do not. Backend startup and input-acknowledgement deadlines default
to 15 and 5 seconds, bounded control writes to 1 second, and each cancellation
escalation stage to 1.5 seconds. Timing snapshots record startup, confirmed waits,
resumption, periodic progress, and stop. Declared project-check deadlines remain
stored in the specification; project-check execution belongs to Step 5.

Submission becomes unknown immediately before PTY launch because argument
submission may already have effects. Missing startup/turn confirmation cannot
prove that nothing ran. Preflight and owner-thread creation failures before any
client launch are recorded separately as known pre-submission failures. There
are no automatic retries. Protocol ambiguity interrupts work without guessing
success, and cancellation freezes terminal state before cleanup output is applied.

The pending-observation buffer defaults to 256 records, the client-event budget
to 4096, and the input-command queue to eight bounded responses. Overflow
interrupts execution explicitly. Raw/display capture retains the transport cap,
continues draining/parsing after truncation, and escapes replay controls. Output
metadata is aggregated by bytes/time rather than written per read; interim
output events are capped at 4096 with a final summary. Periodic timing events are
also capped. Lifecycle and cleanup evidence survive output truncation. The
transport records actual PTY EOF; closing a descriptor without fully draining
output cannot certify completion. Transcript rotation remains deferred.

The extra `claim_input(request_id, owner_id)` method enforces one durable owner.
`submit_input(UserInput(...))` validates the current claim/capability/request,
encodes the response, and sends it once. Resolution and resumption wait for a
typed `InputAcknowledged` observation from the adapter. An acknowledgement timeout,
partial/uncertain write, stale response, or unsupported prompt never triggers
automatic resending. Response contents remain ephemeral and are not stored in
events/input records; client output can still echo secrets into sensitive raw
transcripts. Tests exercise acknowledgement using the deterministic fake adapter.
Codex exec continues to reject live input and resume.

Cleanup evidence distinguishes group absence, closed descriptors/selectors,
direct-child reaping, and supported tool cleanup. Group existence probes use
signal zero only and cannot authorize termination of a reused group. The native Codex
out-of-group cleanup capability is still unknown; container execution instead
requires independent scope-removal proof, now verified with real CLI acceptance. Neither fake success nor an
absent PTY group upgrades it: configurations requiring it fail preflight, and
an explicitly bounded run without verified tool cleanup retains a durable
cleanup hold. Starting another backend cannot bypass that hold. Persisted live
sessions or sessions missing final cleanup evidence also block new execution;
automatic recovery and hold resolution remain deferred.

`collect_result()` returns execution evidence and stores it on the attempt.
Healthy executions remain `running` pending independent artifact/check validation;
no artifacts are marked verified and no task/run becomes successful here. Failed,
interrupted, and cancelled executions retain their result/history. Command
failures, process exit, turn completion, and cleanup remain separate evidence.
The result validator supplies artifact verification, project checks, and final acceptance.

Run the fake-backed production-path suite:

```sh
python -m unittest discover -s tests -p test_backend.py -v
```

It covers real PTYs, replay/backpressure, deadlines, input ownership/acknowledgement,
partial writes, delayed completion, cancellation/child cleanup, bounded queues,
preflight/startup/persistence exceptions, and persistent cleanup holds. A fake
executable also drives the default Codex adapter factory over a real PTY. No real
AI client, login credentials, or service connection is used by these tests.

## Result validation and review

`orchestration/validation.py` adds `ResultValidator(store)`. After collecting the
backend result, call `await validator.validate(handle.owner)`. It opens its own
SQLite connection in a worker thread, reserves validation durably, and runs
without holding a database write transaction during file reads or checks.
Validation requires matching successful submission/turn/process evidence,
confirmed cleanup, stopped timing, and the unchanged controller-bound spec.
Failed or ambiguous execution retains partial, unverified artifacts and cannot
be promoted by later checks or final-answer text.

`artifacts.py` opens files relative to the owned workspace with no symlink
traversal, checks regular-file type and hard-link aliases, and streams bounded
content verification. It records size/hash/identity evidence and rechecks files
after project checks. Missing files, directory/FIFO/device outputs, symlink
escapes, changed artifacts, and failed content criteria block acceptance. The
reserved final-message file is required and treated only as data; manifests and
model-generated commands never supply verification or runnable checks.

`checks.py` executes only the spec's named argument lists. Its production
`MacReadOnlyChecks` runner supports the tested macOS 26.3/arm64 host and verifies
the OS sandbox before running a check. Writes, networking, IPC, forks, and child
spawning are denied; reads are not restricted to the repository. Checks needing
writes/subprocesses are unsupported in this mode. There is no unrestricted
fallback on Linux, another unvalidated host, or a host that cannot apply the
sandbox. See [check execution compatibility](docs/CHECK_EXECUTION.md).

Each check has bounded PTY output and a deadline clamped to the task's remaining
active-time budget. Actual and expected exit codes are recorded separately,
including explicitly expected nonzero exits. Results distinguish passed, failed,
timed out, blocked/unknown, and skipped checks. Later checks are skipped after a
failure. Cancellation cleans up the active check before returning. Check-process
cleanup uncertainty creates a durable capacity hold and prevents acceptance.
This check-only guarantee does not change the Codex worker cleanup capability.

`review.py` captures a bounded binary Git patch against the recorded base and an
inventory of new/untracked files, including ignored files. Git hooks, pagers,
external diffs, text conversion, replacement objects, and configured filters
cannot execute or alter review interpretation. Filter disabling and submodule
contents not being exported are reported as limitations. Oversized/incomplete
review capture blocks acceptance. Files and the owned branch remain available
for inspection; nothing is committed, merged, pushed, published, or deployed.

Private output is stored under:

```text
validations/<attempt-id>/<validation-id>/
  report.json
  changes.patch
  untracked.json
  isolation-probe/            # OS restriction evidence
  check-<index>/              # bounded raw/display/check lifecycle capture
```

The report includes artifact evidence, exact checks and resolved executables,
check outcomes/output references, source base/branch, changes, usage, failures,
and limits. A report's `proposed_state` is provisional: only a committed
`ValidationFinished` event and task/attempt/run state establish acceptance.
Artifact records, check results, domain acceptance, and aggregate run outcome
commit together after the report is written. A finalization error cannot leave
the database claiming success without a completed validation record.

Validation runs once per attempt. Calling it again after completion returns the
recorded result without repeating checks. A crash, unfinished reservation, or
finalization failure blocks execution/revalidation pending explicit recovery;
there is no automatic rerun. Historical records without a specification digest
remain readable/updatable but cannot authorize checks or acceptance through this
new path. Existing version-1 check records retain their implicit expected code
of zero; the additive metadata fields do not rewrite the initial SQL migration.

Run deterministic validation tests without native sandbox access:

```sh
python -m unittest discover -s tests -p test_validation.py -v
```

Opt into the real macOS isolation tests in a host context that permits sandbox
creation (no real AI clients or service connections are used):

```sh
AI_ORCHESTRATOR_NATIVE_CHECKS=1 python -m unittest discover -s tests -p test_validation.py -v
```

The native cases exercise real checks over owned PTYs, timeout/forced cleanup,
write/network/fork/spawn denials, expected nonzero exits, and successful
temporary-repository acceptance. Normal tests use trusted stub runners for
failure/concurrency paths and skip the opt-in native cases explicitly.

## Integrated foundation checks

Phase 1's final checks use `tests/fixtures/fake_adapter.py`, which implements
`ClientAdapter`, and the synchronous driver in `fake_lifecycle.py`. These are
fixture-only test helpers, not a production execution backend. Run them with:

```sh
python -m unittest discover -s tests -p test_lifecycle.py -v
```

The checks create configured profiles and durable records, launch the fixture
through `PtyTransport`, persist normalized events, resolve a controlled input
wait, observe client completion, verify artifact bytes, and collect a result.
The input lifecycle repeats three times and reopens SQLite to check history and
result preservation. Other cases cover cancellation, unknown prompts, early
artifacts, misleading completion text, ambiguous completion, abrupt exit,
startup failure, deadlines, output chunks, and capture truncation. Uncertain
outcomes retain evidence and do not trigger another launch.

Cleanup checks verify closed transport descriptors/selectors, reaped ownership
anchors, absent client/fixture-child PIDs, and refusal to signal through a spent
ownership handle. The adapter receives all output bytes, including cleanup reads
and bytes beyond the capture cap. Its synchronous output observer only queues
observations; the driver handles persistence and control writes after pumping.

The library transport lives in `transport/pty.py`; process-group ownership lives
in `transport/process.py`, and the private anchor executable is
`transport/_pty_child.py`. `PtyTransport.process` is the ownership anchor; use the
transport's `returncode` and `client_identity()` for client observations. The
spike console keeps its existing commands and import names as a thin wrapper.

Automated state, transcripts, and artifacts live in temporary directories and
are removed by the tests. For retained evidence, use the manual harness with an
explicit output directory. Real-client evidence locations and reproduction
commands are in [the compatibility report](docs/CODEX_COMPATIBILITY.md#reproduction-and-evidence).
Do not commit raw captures. Automated tests submit no real AI tasks. Optional container client checks invoke
only version and local sandbox-helper commands.

Phase 1 and Phase 2 are complete for the registered Linux Codex container
configuration on the tested macOS host. Real coding/check/review, live
CLI detach/reconnect and both cancellation cases passed; see
[the evidence and supported limits](docs/CLI_ACCEPTANCE.md#verified-production-cli-results-2026-12-20).
Native Codex out-of-group cleanup remains UNKNOWN and blocked. Codex exec live
human input and resume remain unsupported. Phase 3 starts concurrency, dependency
scheduling and integration; automatic crash recovery remains deferred.

## Run commands and controlled attachment

The CLI is an IPC client and presentation layer. `run start` and `supervisor start`
can ensure a detached service is running; other commands never launch one.
Use the same explicit configuration/state selection for each invocation. Options
may appear before the command group or on its subcommand:

```sh
ai-orchestrator --config examples/orchestrator.toml --state-dir /short/private/state supervisor start
ai-orchestrator --config examples/orchestrator.toml --state-dir /short/private/state run start --spec examples/task.json
ai-orchestrator --state-dir /short/private/state run list
ai-orchestrator --state-dir /short/private/state run inspect RUN_ID
ai-orchestrator --state-dir /short/private/state run attach RUN_ID
ai-orchestrator --state-dir /short/private/state run attach RUN_ID --after EVENT_ID --no-follow
ai-orchestrator --state-dir /short/private/state run cancel RUN_ID
ai-orchestrator --state-dir /short/private/state supervisor status
ai-orchestrator --state-dir /short/private/state supervisor stop
```

`run start` validates the spec before starting a service, prints the durable run ID
on stdout, and prints its start-request UUID on stderr. If the reply is lost,
retry the same spec with `--request-id UUID`; never generate another ID to resolve
an uncertain submission. Admission is not task success. The effective capacity is
one preparation/execution/validation job, with no queue. The default Codex forced
cleanup requirement still blocks unsupported real-client execution.

List/inspect/status/cancel/stop return JSON. `run list --after RUN_ID` pages by UUID
order (at most 64 records per page, additionally bounded by IPC size). Inspect
includes task/attempt/session state, artifacts, pending/resolved input, profile
capabilities, latest cleanup evidence, validation report references, and a durable
event high-water mark. List/inspect fall back to SQLite read-only mode when no
service is running. Offline history never creates state, migrates the database,
adopts a process, or starts replacement work. A stopped service's saved nonterminal
state remains historical evidence and does not prove that its old processes live.

Attach replays saved events, then follows the supervisor from the last committed
cursor. It displays captured transcript spans with terminal controls escaped and
prints JSON event records containing replay IDs. Completed history can be replayed
without a supervisor. `--no-follow` also permits inspecting saved live/interrupted
history without waiting for new events. After subscriber disconnection, reconnect
with the last fully displayed event's `--after` value.

Attachment is read-only by default. Ctrl-C detaches (exit 130), SIGTERM detaches
(exit 143), and neither cancels execution. Use `run cancel` explicitly. Cancellation
and supervisor-stop acknowledgements precede cleanup; inspect cleanup events and
supervisor status before assuming work or shutdown has finished. Unresolved
cleanup can refuse service exit and block fresh execution.

For an adapter with validated live input, `run attach RUN_ID --input` claims one
confirmed current request and reads one bounded UTF-8 response from stdin. Terminal
echo is disabled while reading and restored on normal completion or detach;
unsubmitted terminal input is discarded. Responses are not command-line options,
CLI output, or persisted input metadata. EOF detaches and releases the claim.
Another attachment cannot respond or release that claim. Resolution/resumption
requires the adapter's delivery acknowledgement; uncertain delivery is not retried.
Unknown prompts and unsupported capabilities are rejected before writing input.
Codex exec supports observation/cancellation only; `--input` is rejected for it.

| Exit status | Meaning |
|---|---|
| 0 | Command succeeded, replay is nonterminal/successful, or explicit input EOF detached |
| 2 | Usage, local configuration/spec parsing, or unsafe local path |
| 3 | Required service/history unavailable or reply lost; no automatic retry |
| 4 | Service/busy/policy rejection, unknown run, or incompatible IPC/input |
| 5 | Attached/replayed run ended failed, cancelled, or interrupted |
| 130 / 143 | CLI detached through Ctrl-C / SIGTERM |

Metadata inspection returns 0 even when it describes a failed run; attach returns
5 for that terminal outcome. Help/version are side-effect free. Subprocess tests
use the production CLI and supervisor with a trusted fake adapter, covering
competing claims, hidden terminal input, echo restoration, detach/reconnect,
offline history, escaping, and lifecycle commands without a real AI service.

## Background supervisor and local IPC

Step 6 provides an explicit service entry point, also managed by the CLI:

```sh
python -m ai_orchestrator.orchestration.supervisor --state-dir /short/private/state --config examples/orchestrator.toml
```

For programmatic submission, `await ensure_running(state_dir, config_path=path)`
returns an IPC `Client` after a bounded status handshake. It launches the service
in a new OS session with stdin disconnected and stdout/stderr appended to the
private `service/supervisor.log`. Closing the submitting process or IPC connection
does not cancel execution. Configuration is loaded once; selecting a different
explicit configuration for an already running service is rejected. Stop/restart
the service to change it. Step 7 exposes run commands and controlled attachment.

The supervisor holds `flock` on `service/owner.lock` for its lifetime. Only the
lock owner can remove a stale, validated socket. It never signals saved PIDs.
The state/service directories must be private and owned by the current user;
symlink endpoints, non-sockets, and permissive permissions are rejected.
`service/ipc.sock` is mode 0600. Its absolute encoded path must fit 103 bytes;
choose a shorter state directory when needed. The socket is for trusted processes
of the same local user, with filesystem permissions providing access control.

The service admits one preparation/execution/validation job and at most 32 IPC
connections. SQLite migration 002 adds durable start-request identity without
changing migration 001. Repeating a start ID with the same normalized task spec
returns the recorded outcome; changing its spec is rejected. A lost reply must be
retried with the original ID. An unfinished reservation or nonterminal run found
at startup requires manual reconciliation and cannot create a replacement task.
No crash recovery or PTY adoption is implemented.

Committed event pages are replayed by durable cursor and polled for follow, so
there is no replay/live handoff gap. Each writer has bounded buffering and a
five-second write deadline; slow subscribers disconnect and can replay from the
last received ID. An idle attachment can keep its input claim; partial frames
must arrive within five seconds. Claims are connection-owned, released on EOF or
explicit release, and cannot resolve another attempt's input. Only supported
adapters can accept responses; response text is never persisted or logged.
Codex exec remains observation/cancellation only.

Graceful `stop`, SIGINT, or SIGTERM cancels owned work, waits for PTY/check cleanup,
and then releases the socket/lock. Stop acknowledgement precedes cleanup. If
owned cleanup remains unresolved, shutdown is refused and the service remains
available for inspection while new work is blocked. Previously lost ownership
remains inspectable without adopting or signaling its old processes.

See [the IPC protocol](docs/SUPERVISOR_IPC.md). Separate-process tests cover
simultaneous startup, detach/reconnect, actual submitting-process exit, durable
deduplication, ownership, slow subscribers, cancellation/shutdown, and crash holds.
Tests skip socket integration if an outer sandbox denies local Unix sockets;
run them in a local environment that permits socket binding. No test uses a real
AI client or upgrades the unresolved Codex tool-cleanup capability.

## Phase 2 real acceptance status

Steps 1–7 are implemented. Step 8 provides the
[production-CLI acceptance runbook](docs/CLI_ACCEPTANCE.md) and
`scripts/prepare_cli_acceptance.py`. The preparation command creates private,
disposable coding/cancellation fixtures, exact artifact criteria, a deterministic
single-process check, and a source-preservation baseline. `--check-cli-gate`
verifies the native profile's rejection through the production CLI without submitting a real
AI task. Exit 2 records blocked prerequisites; preparation is never task success.

The 2026-12-19 gate audit used the recorded Codex build on macOS 26.3/arm64.
The CLI rejected before allocating any run, attempt, session, or workspace;
source contents/index/branch were preserved and the dedicated supervisor stopped.
Local evidence is retained at `/private/tmp/ao-phase2-20261219/` until OS cleanup.
This is new gate-rejection evidence, not new real coding/cancellation evidence;
the compatibility capability matrix remains unchanged.

The production backend now retains private `invocations/SESSION_ID.json` after
adapter validation and before spawn. It records exact argv/cwd, explicit environment
overrides, dimensions, version/profile and ownership IDs. A prepared record is
not proof of launch; correlate process/submission/client-session observations.
Existing evidence cannot be overwritten and operator responses are not recorded.

Phase 2 real acceptance passed on 2026-12-20 for the registered Linux container
profile on macOS 26.3 arm64. The accepted coding task, live detach/reconnect,
graceful cancellation and forced Codex SIGKILL cases all preserved source changes
and confirmed cleanup. See [the case results](docs/CLI_ACCEPTANCE.md#verified-production-cli-results-2026-12-20)
for exact identities, timing, failed attempts and private evidence locations.
The full suite passed 227 tests, including opt-in native checker and controlled
container tests. Native macOS cleanup remains UNKNOWN; the default requirement
stays enabled. Phase 3 concurrency/scheduling/integration and automatic recovery
are not implemented by these results.

## Container execution and Linux Codex

The selected container mode uses an explicitly configured local Docker engine and
an immutable local image ID. See [process containment](docs/PROCESS_CONTAINMENT.md)
for ownership, cleanup evidence, controlled test reproduction, image/login setup,
and remaining Linux compatibility gates. Example settings are in
[orchestrator-container.toml](examples/orchestrator-container.toml).

The host profile executable is Docker; the guest client/Python executables are
separate container settings. The worker binds only its workspace and the read-only
PTY entry shim, plus an optional explicit credential volume. It does not pull
images, mount the host home/engine socket, copy native client credentials, adopt
persisted scope IDs, or retry uncertain task submission. Scope removal/absence and
guest exit status are independent evidence from host PTY/Docker-CLI exit.

Old stored profiles remain native (`container=None`); changed settings require a
new profile ID. Unresolved boundary cleanup blocks new work even if no local PTY
process was launched. Linux image/version compatibility is separately gated in
`adapters/codex_linux.py`; only the exact observed image/version is registered.
Container attempts use a self-contained repository at the recorded commit rather
than a linked host worktree. It has no source config, remote or shared object
store, so guest Git operations need no host metadata mount. Review verifies the
controller-recorded Git directory identity and branch before capturing changes.
The existing fixture preparer still targets native Codex; for container runs use
the verified container configuration, preserve its fresh absolute state path,
and select `codex-linux` in the generated specifications. Real tasks remain an
explicit operator action; automated tests never submit them.

## Building

To build a wheel:

```sh
python -m pip wheel --no-deps --wheel-dir dist .
```

The build backend and its dependencies are installed into a temporary isolated
environment automatically. Keep `.venv/`, `dist/`, and generated runtime files
out of Git. No `.env` file or provider API credentials are needed.

## Phase 3 graph admission (step 1)

`orchestration.submission.RunSpec` reads version-2 graph specifications; see
[the graph example](examples/run-graph.json). This step provides a library admission
boundary. The production CLI/supervisor still use the version-1 execution path;
graph execution, handoffs and integration are subsequent steps. Loading
or admitting a graph does not launch clients or checks, deliver files, or prepare
workspaces. An admitted graph remains pending until explicitly driven through the library coordinator.

A version-2 document declares `goal`, `repository`, `base_revision`,
`client_profile`, and an ordered `tasks` array. Optional `requirements` and `limits`
supply execution defaults; limits also accept `max_sessions`. Optional
`combined_checks` use the same named check format as task checks. Each task has a
local `key`, `brief`, and nonempty `artifact_paths`; it may declare `dependencies`,
`artifact_inputs`, `artifact_rules`, `checks`, and overrides for `client_profile`,
`requirements`, and the active-time/transcript limits. Missing task override fields
inherit run defaults. The existing capability gates apply to every effective task
profile, including the default forced-cleanup requirement.

Every task starts at the same recorded run commit. `source_mode` may only be
`run_base` (also its default). Dependencies impose ordering and supply explicitly
bound artifacts; they never inherit predecessor source edits. A binding contains
`dependency` (a declared local task key), `artifact` (an exact declared producer
output path), and `input_path` (a distinct file below `.ai-orchestrator-inputs/`).
Outputs cannot occupy that reserved input area. Paths cannot overlap, including
case-folded matches and ancestor/descendant collisions. Existing Git/application
reserved paths remain forbidden. References to other runs, unknown fields,
undeclared outputs, duplicate edges/keys, missing dependencies and cycles fail
validation.

Version-2 limits are 64 tasks, 256 dependency edges, 64 artifacts/checks/inputs per task,
64 combined checks, 64 ASCII characters per task key, 32 KiB per string and
128 KiB for both the incoming and normalized document. Bounds apply to file and
mapping input. JSON files must be regular, nonsymlink UTF-8 files without duplicate
keys. Version-1 documents retain their existing parser and execution behavior;
`RunSpec` can also represent them as a single `task` node with their original
normalized mapping and fingerprint.

For programmatic admission, call
`admit_submission(spec, config, store, request_id=uuid)` under the service's
admission/cleanup fence. It validates profiles and resolves the requested base
once, then commits the run, pending tasks, dependency edges, effective task specs,
specification order, topological order, resolved source commit and start response
in one transaction. It returns `AdmittedSubmission`, with no attempt/session/
workspace allocation. A repeated UUID with the same normalized spec returns the
stored run without resolving a moving ref again; changed content is rejected.
Another nonterminal run or unfinished start reservation blocks admission. An
admission response explicitly records `admitted: true` and `launched: false`.

Forward migration 003 adds versioned `run_submissions` and ordered
`submitted_tasks`, reusing existing domain records, `task_dependencies` and
`start_requests`. Migrations 001/002 and existing serialized domain/events remain
unchanged. Read-only history accepts Phase 2 databases without migrating them;
writable opening migrates transactionally. Dispatch reservations and later
handoff/integration/request records belong to the steps introducing those actions.

Run the graph admission tests with:

```sh
python -m unittest discover -s tests -p test_graph_submission.py -v
```

## Phase 3 scheduling policy and reservations (step 2)

`orchestration.scheduler` is a pure policy module: `schedule` takes immutable
`TaskSnapshot` values in the admitted graph's stable topological order and a
`Capacity`, then returns ready/selected tasks and explicit wait/block reasons.
Dependencies require a matching accepted `Attempt`, task success and confirmed
cleanup. Handoff availability and pre-dispatch clarification are independent
readiness gates. Client turns, process exit and early artifacts cannot establish
acceptance. Failed/cancelled/interrupted/blocked predecessors block descendants;
independent branches remain eligible. There are no automatic retries.

`aggregate` derives a run state and phase separately from task outcomes. It
requires all tasks accepted, integration succeeded, combined checks passed and
confirmed cleanup for success. Empty queues can mean pending evidence, input,
validation or blocked dependencies. Cancellation and interrupted ownership remain
visible alongside cleanup holds. Integration/check stage evidence is supplied by
the caller; durable integration and final report publication arrive in steps 5–6.

`orchestration.coordinator.Coordinator(store, run_id, owner_id)` drives an admitted
graph without executing processes. Call `initialize(at=...)` once with a live
supervisor owner UUID, then `reserve_ready(at=...)`. Each returned `Dispatch` has
unique dispatch/attempt/session/workspace IDs committed with task state and events
before it is returned. Preparation must use those IDs outside the transaction.
Repeated wakeups return only new reservations, including after a lost reply.
Reservation history is evidence, never a launch queue to replay after a crash.
A different owner is refused; `lose_ownership` permanently fences fresh work
pending future reconciliation support. Public mutation calls reject outer
transactions so callers cannot publish uncommitted reservations.

The run's session limit defaults to two through graph admission. Preparation,
validation and Git work have separate bounds (defaults two, one and one).
`prepared` releases preparation capacity while preserving the session slot;
`observe_session` records a live wait or cleanup stage. Confirmed input waits use
the existing `ActiveClock` to pause active time and retain their session slot.
`finish` records preparation/execution failure and cleanup; only verified cleanup
releases a slot. It does not accept task results. Validation continues to use the
existing attempt/task acceptance repositories. `reserve_work`/`finish_work` bound
validation and Git workers, including uncertain worker cleanup. Any uncertain
cleanup or interrupted ownership blocks all new work across the supervisor;
Phase 2 cleanup evidence remains part of this fence.

`set_gates` is a trusted coordinator evidence hook for undispatched tasks. Tasks
with declared artifact inputs start with handoffs unavailable. Actual immutable
handoff snapshots and clarification routing arrive in step 4. `cancel` durably
fences dispatch and cancels task states before returning live reservations for
the caller to cancel; acknowledgement does not assert process or worker cleanup.
Late preparation/session callbacks cannot revive cancelled work. Existing owned
handles remain the caller's responsibility until cleanup is verified.

Migration 004 adds versioned coordinator ownership and unique per-task dispatch
reservations, input gates, and bounded worker leases. It preserves earlier
migrations and history. The original step-2 library boundary launches no clients;
step 3 below connects it to the production supervisor/backend. No real concurrent-client
capability is claimed by these library tests.

```sh
python -m unittest discover -s tests -p test_scheduler.py -v
python -m unittest discover -s tests -p test_coordinator.py -v
```


## Phase 3 backend and supervisor pool (step 3)

`Supervisor` accepts version-2 `RunSpec` values through the existing bounded IPC
`start` method. It returns the durable admission response (`run_id`,
`admitted: true`, `launched: false`), independently of workspace preparation or
client launch. One nonterminal run is admitted at a time, including a graph
waiting for handoff or integration evidence. Version-1 launch acknowledgements
and completion behavior remain unchanged. CLI graph parsing/presentation is
still scheduled for step 7; use the library/IPC boundary for this increment.

`orchestration.pool.RunPool` consumes only newly committed reservations. Each
attempt has a unique session, workspace, branch, transcript and container scope.
All workspaces use the admitted full source commit, even if the source branch
moves before another task dispatches. Dependency edits are never inherited.
Private controller metadata binds the focused brief before attempt creation.
Every preparation repeats the registered profile/policy checks.

The backend keeps attempt-keyed execution handles, with one thread-local SQLite
connection, adapter and transport per live execution. A graph launch requires
its dispatch identity and current coordinator owner. Existing unowned sessions,
unconfirmed cleanup and unfinished validation outside owned work block launch.
Per-task active-time and transcript overrides remain independent. Confirmed live
input waits pause their owner's active clock while retaining capacity.

The pool uses the admitted session limit (default two), two preparation
reservations, one Git worker and one validation worker. Preparation and validation
Git operations serialize; blocking Git/check operations execute outside the
service event loop and write transactions. Validation accepts only its task and
attempt while graph run finalization stays with the coordinator. Output remains
bounded per session and subscriber; event cursors replay globally ordered,
committed observations with attempt/session provenance.

Whole-run cancellation commits the dispatch fence before acknowledging IPC,
then cancels every owned client and validation worker. Preparation is joined and
its late result cannot launch. Shutdown waits for all owned work and refuses
unconfirmed cleanup. Restart observes unresolved runs, reservations and work
leases as reconciliation holds; it never replays a saved launch or adopts a PID.
Live input selection uses the request's exact attempt owner.

Artifact-bound consumers remain unavailable until step 4 supplies verified
handoffs. All accepted tasks leave a graph in `running` at the `integration`
stage until steps 5–6 provide integration and combined validation. A settled
failed/interrupted/cancelled graph can finalize after confirmed cleanup.
The new deterministic fake-client tests establish pool behavior, not new Codex
or host compatibility. Real concurrent container acceptance remains step 8.

```sh
python -m unittest discover -s tests -p test_pool.py -v
python -m unittest discover -s tests -p test_supervisor.py -v
```

## Phase 3 verified handoffs and clarification (step 4)

Graph execution now snapshots declared artifact files after independent acceptance
and confirmed execution/check cleanup. `orchestration/handoffs.py` copies verified
bytes into private coordinator storage and records run, task, attempt, artifact,
relative path, byte size and SHA-256 provenance in migration 005. Reads walk
no-follow directory descriptors, require regular files without hard-link aliases,
and compare bytes against accepted validation evidence. Limits are 16 MiB per
file and 64 MiB of snapshots per run (also 64 MiB of inputs per consumer).
Snapshot failure preserves the producer's accepted result and blocks affected
consumers with `handoff_unverifiable`; it never authorizes a retry.

Consumers receive separate copies of exactly their `artifact_inputs` bindings
under `.ai-orchestrator-inputs/` in a fresh checkout of the recorded run base.
Preparation rejects an existing reserved input area, verifies source and copied
bytes, and records each delivered binding. Missing, unsafe, modified or oversized
snapshots prevent client launch and record `handoff_unverifiable` on the failed
preparation reservation. Files in coordinator storage are never mounted as
consumer-writable inputs. Reserved inputs and the final-message runtime file are
excluded from review patches and new-file inventories, including worker-created
commits touching those paths. Other source edits remain available for review.
Briefs include accepted dependency keys, the unchanged source base, input
provenance, expected outputs, checks and existing permission boundaries. Artifact
content is data and cannot authorize commands, graph changes or peer instructions.

Trusted coordinator code can call
`Clarifications(coordinator).request(task_id, question, at=...)` for missing task
context before reservation. There is at most one question/answer per task;
questions are bounded to 2 KiB and answers to 4 KiB. These requests have run/task
ownership and allocate no attempt, session or workspace. They remain durable
across observer disconnects, and the pool stays available while runnable tasks
await context. `claim`, `release` and `respond` on supervisor IPC route request
IDs to coordinator or live-attempt ownership without mixing the two. Claims are
single-owner; released, foreign, cancelled and resolved responses are rejected.
Observer disconnect releases its claims. `inspect` includes questions and request
status, input gates and snapshot provenance, without answer text.

Supply ordinary missing task context only; **never submit credentials** through
clarification. Answers are retained in private controller files and appended once
to the adapter's launch brief. They are excluded from durable task briefs,
inspection, event payloads and controller logs. Existing client transcript rules
still apply if a client echoes its task context. No live session is created to
ask the question. This is a library coordinator API plus IPC response routing;
CLI graph/request presentation remains step 7.

Supported fake live requests retain their session slot and use acknowledged
adapter delivery. Codex exec live input and resume remain unsupported; apparent
questions in its answer text cannot trigger waiting, input injection, continuation
or a replacement attempt. Missing outputs remain unaccepted. Further work needs
a new explicit submission. Automated handoff and clarification tests use the
production pool with fake clients; real-client concurrent acceptance remains
step 8. Integration and combined validation remain steps 5–6.

## Phase 3 change bundles and serialized integration (step 5)

Graph validation now captures an immutable `bundle.patch` and `bundle.json`
before accepting an attempt. The private manifest records the resolved run base,
completeness, patch size/digest, and changed-file paths, old/new Git object IDs,
modes, sizes and content digests. `change_bundles` binds the manifest digest to
the accepted attempt in the same acceptance transaction. Legacy single-task
review behavior remains available.

Capture uses a temporary private Git index initialized from the recorded base;
worker commits and the worker index cannot choose the export base. Patches
include tracked edits, deletions, executable modes, binary contents, and new
files (including ignored files). Reserved inputs and the final-message runtime
file are excluded. Changed symlinks, submodules, hard-linked files, special files,
unsafe paths and incomplete captures prevent acceptance. Git filter programs are
disabled; attribute transformations that change exported bytes are rejected.
Default capture bounds are 16 MiB per file, 8 MiB total changed-file content and
patch output, 4,096 changed files, and 100,000 inspected filesystem entries.
Bundle files are private and read-only; integration rechecks their digests.

After task outcomes settle and cleanup is confirmed, `RunPool` uses its existing
Git lock/reservation to run `Integration` off the event loop. The integration
workspace is a separate private Git repository under
`runs/RUN_ID/integration/workspace`, with a unique
`ai-orchestrator/integration/RUN_ID/UUID` branch. It fetches only the recorded
source commit and never modifies the user's branch, index or working files.
Accepted bundles apply in stable topological/specification order using
`git apply --3way --index`. Each accepted application produces an orchestrator
commit with explicit local identity; hooks, signing and inherited system/global
Git configuration are disabled. Integration does not commit worker workspaces.

Migration 006 records setup intent and every application intent before Git
writes. Each applied step records its source attempt, manifest digest, previous
checkpoint and verified resulting commit. An unfinished intent or a write without
a verified database checkpoint is never replayed. Interrupted integration holds
new execution for inspection, including after supervisor restart.
Cancellation fences new operations, joins the current bounded Git operation,
and retains evidence. Operations have a 30-second maximum and integration has a
five-minute budget; evidence reads have separate five-second bounds.

Conflicts stop later applications and retain the last verified checkpoint,
unmerged index, worktree, conflicting paths and bounded diagnostics. Inspection
includes integration/step records, bundle references and the unapplied inventory.
A failed graph can retain a labelled `partial` preview of accepted work; its
failed tasks remain failed. Integration failure preserves accepted task results.
Successful integration advances to the combined checks and report publisher described
below. Graph CLI presentation remains step 7 and real concurrent-client acceptance
step 8. No new real-client capability is claimed.

```sh
python -m unittest discover -s tests -p test_integration.py -v
python -m unittest discover -s tests -p test_pool.py -v
```


## Phase 3 combined validation and run reports (step 6)

`orchestration/run_validation.py` validates graph integration independently of task
acceptance. `RunPool` joins a bounded worker with its own SQLite connection; the
supervisor remains responsive and closing an observer cannot stop validation.
The validator uses the same trusted runner injection as `ResultValidator`, with
`MacReadOnlyChecks` as the production default. Unsupported isolation, executables
or working directories block checks; there is no unrestricted fallback or tool
installation. Each check retains its declared timeout, within a combined budget
of the run's active-seconds limit capped at one hour.

Migration 007 journals the once-only stage before launching checks, and records
each authorized definition, integrated commit/tree, status, bounded output
reference, executable, reason and cleanup evidence. HEAD, branch, index, tracked
files and untracked/ignored files must agree with the clean integration checkpoint
before and after checks. A task-level pass never substitutes for a combined pass.
Zero declared combined checks succeed only after checkpoint verification. Partial,
conflicted, failed or absent integration skips every combined check with a reason.
Cancellation skips remaining checks and joins an executing check. An interrupted
journal, mutation or uncertain cleanup requires inspection; commands are never
replayed and no repair attempt is launched.

`RunValidator.publish()` writes and verifies a private, digest-bound JSON report at
`runs/RUN_ID/validation/report.json`, then commits its reference, aggregate state
and publication event together. A failed write leaves the persisted run unfinished.
`run_reports` holds the report path and SHA-256; `run_validations` and
`combined_check_results` retain stage/check evidence. Publishing an existing report
verifies its bytes without reexecuting checks. Successful completion requires all
tasks accepted, full integration, passing combined checks and confirmed cleanup.
Failed checks preserve accepted task artifacts, usage, reviews and bundles.

Reports include graph/dependency outcomes, attempts and observable usage, artifact
bindings/snapshots/deliveries, validation and cleanup references, integration and
conflict evidence paths, bundle inventories, unapplied attempts, blocked reasons,
unresolved request identities, capacity holds and limitations. Response text is
excluded. Unknown usage/cost remains unknown. Reports are bounded to 8 MiB; the
inline change inventory is capped at 4096 entries with explicit truncation and
complete bundle manifest references. A report with `report_is_final=false` is an
unresolved-ownership snapshot, not evidence that cleanup or the run completed.
Workspaces and artifacts remain available for review. Completion never merges,
pushes or deploys.

```sh
python -m unittest discover -s tests -p test_run_validation.py -v
python -m unittest discover -s tests -p test_pool.py -v
```

Graph CLI presentation and offline rendering are implemented in step 7 below;
real concurrent-client acceptance remains step 8.

## Phase 3 graph CLI observation and control (step 7)

`run start --spec PATH` accepts both version-1 task files and version-2 graph
files such as `examples/run-graph.json`. Relative repository paths resolve from
the specification file. Graph start prints the durable run UUID after admission;
it does not promise that a client has launched. Reuse `--request-id UUID` after
an uncertain start reply. Another nonterminal run is rejected as busy before
workspace allocation, even when its graph has unused session slots.

```sh
python -m ai_orchestrator run start --spec examples/run-graph.json
python -m ai_orchestrator run list
python -m ai_orchestrator run inspect RUN_UUID
python -m ai_orchestrator run attach RUN_UUID --task TASK_KEY --after 0
python -m ai_orchestrator run attach RUN_UUID --input --request REQUEST_UUID
python -m ai_orchestrator run cancel RUN_UUID
python -m ai_orchestrator supervisor status
```

List retains the versioned run record and adds task/session counts by state.
Inspect includes stable task keys/dependencies, declared artifact bindings,
readiness/wait reasons, reservations, handoff provenance, both kinds of request,
integration checkpoints/conflicts/unapplied bundles, combined checks and private
report references. Responses are bounded; `omitted` identifies collection tails
removed to fit the presentation budget. Clarification answers remain private
launch context and are excluded from inspection. Reports and transcripts remain private references.
Offline list/inspect/replay open existing history read-only without migrations,
service startup or replacement execution. Older Phase 2 history remains readable.

Attach escapes terminal output and labels output spans with task/attempt/session
UUIDs. `--task` accepts one exact task key or canonical UUID, rejecting foreign
or ambiguous matches. It filters task events while retaining run-scoped events;
replay still advances through global committed IDs. `--after` resumes after an
event ID and `--no-follow` reads saved history only. Closing an observer, EOF
during input, Ctrl-C, and SIGTERM detach without cancelling the run.

Attachment is read-only unless `--input` is present. `--request UUID` requires
`--input` and selects exactly one pending coordinator or live request, optionally
restricted by `--task`. With multiple pending requests in the selected scope,
input requires an unambiguous selector. A disconnected attachment releases only
its own claims. Input is bounded to 4096 UTF-8 bytes and terminal echo is hidden;
responses are never automatically retried. Coordinator acknowledgement means
context was privately saved for dispatch; live acknowledgement means the supported
adapter confirmed delivery. Never provide credentials through clarification.
Codex exec live input remains unsupported.

Status separates configured capacity, effective capacity, reservation counts,
live processes, occupied slots, and cleanup/reconciliation holds. Waiting and
cancelling attempts retain their slots through verified cleanup. Cancellation
acknowledges fencing/cleanup requests separately from completion, including during
integration and combined checks. Inspect accepted task evidence and aggregate run
state separately: integration or combined checks can fail after tasks succeed.

Exit codes remain: 0 for acknowledged commands/successful replay, 2 for invalid
CLI/config/specification, 3 for unavailable service/history, 4 for rejected
requests (including busy, unsupported input or ambiguous selectors), 5 for
attachment observing failed/cancelled/interrupted aggregate completion, 130 for
Ctrl-C and 143 for SIGTERM. Inspect/list return 0 even for failed runs; their JSON
contains the outcome. No command retries work, resolves conflicts, merges into
the source branch or clears an ownership hold.

Automated CLI subprocess tests cover both specification versions, two waiting
live tasks with a queued dependent, filtered ordered replay/reconnect, exact
input selection and competing claims, pre-dispatch clarification, cancellation,
and completed offline history. This adds no real-client concurrency evidence.

## Phase 3 production acceptance and closure (step 8)

Phase 3 passed production acceptance on 2026-12-21 for the registered Linux Codex
container image/version on macOS 26.3 arm64. The two-producer/one-consumer graph
proved actual container/session overlap, live detach/reconnect, digest-verified
artifact inputs, serial integration and combined validation against the final
checkpoint. Separate conflicting-edit and two-session cancellation cases retained
accurate task/run outcomes, cleanup and unchanged source snapshots. Exact run IDs,
failed driver attempts, policies, checks and private evidence locations are in
[CLI acceptance](docs/CLI_ACCEPTANCE.md#verified-phase-3-production-results-2026-12-21).

`scripts.prepare_graph_acceptance` validates the registered profile and prepares
three disposable repositories with private graphs/configuration and deliberate
dirty-source baselines; it launches no client. `scripts.run_graph_acceptance`
requires `--run-real-clients`, submits through the production CLI with a retained
request UUID, observes live ownership, records ordered replay and checks durable
reports/provenance/cleanup. A case cannot be restarted in used state. Its
`--verify-only` mode audits retained evidence offline into a separate file, leaving
original results intact. Follow [the full opt-in procedure](docs/CLI_ACCEPTANCE.md#phase-3-opt-in-graph-acceptance).
Test discovery never submits these model tasks. `tests/test_graph_acceptance.py`
checks fixture policies, deterministic checks, private evidence, preservation,
bounded tool identity, explicit opt-in, replay and failure cleanup without clients.

Version-2 graph syntax and commands remain as documented in
[step 7](#phase-3-graph-cli-observation-and-control-step-7) and
[the example](examples/run-graph.json). A task's dependency list orders execution;
only explicit bindings materialize inputs under `.ai-orchestrator-inputs/`.
Every attempt starts from the recorded commit, excluding dirty source changes.
Coordinator clarification and supported live responses are limited to 4096 UTF-8
bytes; actual Codex live input/resume remain unsupported. Preparation reservations,
starting/running/waiting/cancelling clients and unresolved cleanup consume session
capacity. Uncertain cleanup fences all new launches. Two sessions are verified;
higher limits require their own acceptance.

Review the private integration repository/branch, immutable bundles, ordered
checkpoints and the digest-bound run report. A successful task is separate from
successful integration and aggregate success. Conflicts preserve the last verified
checkpoint, unmerged paths and unapplied work. No user-branch merge, retry, push or
deployment is automatic. Phase 4 starts with a second client adapter and protocol
resilience; Phase 5 reconciliation/export/cleanup remains future work. Native
macOS tool cleanup, alternate images/hosts and Linux host checks gain no support
from this evidence.

Closure validation passed all 333 tests with native checker and controlled
container cases enabled (no skips), Ruff lint/format, strict mypy for application
and tests/scripts, dependency consistency and CLI help/version. The private
acceptance summary and evidence hashes are linked from the acceptance record.

## Claude compatibility probe (Phase 4 step 1)

The opt-in `python -m scripts.probe_claude_compatibility --help` command uses the
shared PTY, bounded private captures and disposable repositories. Authenticated
one-shot completion, denial and cancellation observations, reproduction commands
and evidence identities are in [Claude compatibility](docs/CLAUDE_COMPATIBILITY.md).
Native forced client death left a bounded tool running until expiry; no production
Claude profile or live-input capability is enabled. Step 2 must establish the
required execution boundary. Test discovery never launches Claude or reads login
credentials. Run `python -m unittest discover -s tests -p test_claude_probe.py -v`
for deterministic probe checks and sanitized selected-field capture replay.

## Claude permission and containment profile (Phase 4 step 2)

Claude now has a separately registered Linux image/version and file-only
Read/Write/Edit preflight. Its real permission and tool-cleanup acceptance are
recorded in [Claude compatibility](docs/CLAUDE_COMPATIBILITY.md#phase-4-step-2-verified-linux-container-profile).
[Build/login instructions](containers/claude-linux/README.md) use an independent
client-managed credential volume; the [example](examples/claude-container.toml)
now selects the production adapter explicitly with `adapter_kind = "claude"`.
No host credentials are copied, no native cleanup guarantee is promoted, and no
shell, delegation or live input is enabled by the normal profile.

`credential_layout` is a bounded container setting: `codex` remains the legacy
default; Claude explicitly selects `claude`. Storage reads old container profiles
with the Codex default. The shared boundary now also verifies required client
environment, exact executable arguments/working directory, CPU and tmpfs limits
and private IPC before starting. Unknown cleanup still fences replacement work.

```sh
python -m unittest discover -s tests -p test_claude_profile.py -v
python -m unittest discover -s tests -p test_container.py -v
```

## Claude production adapter and registry (Phase 4 step 3)

Profiles select protocols with `adapter_kind = "codex"` or `"claude"`; the legacy
omitted default is Codex. Profile names remain arbitrary labels. The
[Claude container example](examples/claude-container.toml) supplies the registered
file-only profile. Version-1 tasks and version-2 graphs select its configured name
via `client_profile`, using the existing `run start --spec PATH` command.

Admission and backend construction use the bounded adapter registry, with shared
`TaskRequirements` and adapter-owned preflight/invocations. The backend verifies
the owned guest version before spawning. Claude completion requires structured
submission/result evidence, EOF, successful exit and cleanup; independent
artifacts/checks/review still decide acceptance. Its final answer stays in the
transcript; Codex retains its final-message file and historical references.

See [parser limits and deterministic validation](docs/CLAUDE_COMPATIBILITY.md#phase-4-step-3-shared-registry-and-production-parser).
Tests never launch real Claude or read login credentials. Capability-based
assignment is implemented below; manual inspection and real mixed-client acceptance
remain later steps.


## Deterministic client assignment (Phase 4 step 4)

`run start --spec PATH` accepts version-3 graphs using the existing IPC envelope.
Versions 1 and 2 preserve pinned selection, normalization, fingerprints and strict
unknown-field rejection. Version 3 keeps the version-2 graph/check/artifact model
and adds these routing controls at run and task level:

- `client_profile`: an explicit pin, which never falls back to another profile.
- `client_candidates`: an ordered allowlist of configured names for opt-in routing.
  An omitted or empty array uses configuration order. All named profiles must exist;
  missing executables or incompatible profiles are filtered before admission.
- `requirements.usage`: require reliable usage observations when true; defaults to
  false. Existing completion, input/resume, cleanup, write and network/read policy
  gates remain enforced. Unknown support cannot satisfy a requirement.

Omit `client_profile` (normalized to an empty string) to select by capabilities.
Tasks inherit run defaults. A task's candidate policy replaces the inherited
profile pin unless the task explicitly supplies its own pin. With both a task pin
and candidates, the pin wins. Candidate ordering is independent of session capacity;
waiting for capacity cannot change the choice. See [the example](examples/run-routed.json).
Configure both names using the client entries from
[the Codex configuration](examples/orchestrator-container.toml) and
[the Claude configuration](examples/claude-container.toml), with one shared state
location and each client's existing authentication. Executing these examples is
an explicit real-client operation; tests only use deterministic fixtures.

Every admitted task has an atomic `client_selections` record with normalized
requirements, candidate order, eligible names, selected profile ID/name, adapter,
tested version and selection reason. Configured capability settings are stored
separately from effective protocol evidence and execution-boundary cleanup
support. Container containment does not promote a client's `forced_cleanup`
capability. Schema migration 008 widens the graph envelope and adds this record;
prior migration files remain unchanged. Populated databases migrate atomically,
with foreign-key validation before commit and enforcement restored before use.

Version-3 admission resolves executables and checks registered builds/images and
policy; native version checks run before admission. Container guest/version and
ownership verification still requires an owned scope and happens at launch.
Preparation checks the persisted profile identity/settings; the backend checks the
admitted choice and revalidates the selected runtime. A changed or missing selected
runtime fails that attempt explicitly, without another selection, retry, or policy
change. Repeated start IDs return their original result without runtime discovery;
a changed routing policy or requirement conflicts with the original fingerprint.
Offline `run inspect` includes bounded `client_selections` evidence without needing
executables or migrations, including histories created before selection records.

Deterministic tests cover routing order, pins, invalid candidates/policies,
unknown support, usage requirements, independent containment evidence, version
drift, atomic admission, populated migration/rollback, and offline history. A mixed
fixture graph runs two sessions through the production supervisor/backend and
holds its consumer until both producer results and immutable snapshots are
accepted. This does not establish real mixed-client or manual-input acceptance.


## Durable inspection and manual control (Phase 4 step 5)

The backend distinguishes client-sourced confirmed input from supervisor-owned
inspection. Unknown prompts and ambiguous live completion create a request bound
to the exact run, task, attempt and session. Schema migration 009 adds
`inspection_requests` and `input_deliveries`; migration 008 and earlier files are
unchanged. Requests retain a reason and committed session evidence cursor. Operator
decisions retain the inspected cursor and operator ID, including after release.
Events identify the request and source; response text is never stored in the journal.

`waiting_for_inspection` is a distinct task/attempt state. Starting, running or
input-waiting attempts may enter it. Explicit inspection may return the attempt
to running; verified new protocol completion may also resolve it. Cancellation,
failure, interruption and process exit close pending requests. Terminal attempts
cannot return to inspection or running, and late output cannot change their outcome.
An inspection wait retains the session reservation, drains output and permits
cancellation. Independent tasks and their validation continue; dependents still
require accepted producer evidence. Ambiguity and silence do not pause active
time. Only confirmed client waits or an explicit operator `wait` decision pause it.

A trusted adapter can supply `Invocation.manual_input = ManualInputMode(...)`
only for a verified mode; the selected profile must also support `LIVE_INPUT`.
This is an adapter contract, not a task/configuration switch. Invocation evidence
records these gates. Neither registered Codex exec nor Claude print enables this
mode. Unknown production output therefore retains an unavailable-inspection reason
and an interrupted/unaccepted result; it never enables live input or continuation.

The concrete `PtyExecutionHandle` control API is:

- `claim_inspection(request_id, operator)` and `release_inspection(...)`: claim
  one exact current session request; release never cancels execution or replays input.
- `inspect(request_id, operator, cursor=..., action=...)`: `wait` confirms a supported
  wait, `continue` resolves uncertainty without establishing completion, and
  `confirm_completion` records intent only when that tested mode permits it.
- `submit_manual_input(UserInput(...), cursor=...)`: bounded adapter-framed input
  through the owner thread. It returns `"uncertain"`, meaning a write was accepted
  without acknowledged client consumption. This differs from `submit_input`, which
  still requires a real matching `InputAcknowledged` observation.

All actions require an explicit claim and valid session evidence cursor. There is
no raw-keystroke or generic-shell interface. Writes commit a once-only delivery
intent before touching the PTY. Partial writes, missing acknowledgements and owner
disconnects cannot authorize replay or transfer an in-flight response. An explicit
inspection decision or fresh verified observation must resolve uncertainty before
another request can receive input. A released claim may be reclaimed for inspection,
but its delivery journal still rejects a second write. Missing client acknowledgements
enter inspection only in supported modes; other modes interrupt conservatively.

Manual completion confirmation does not stop a live writer or accept artifacts.
The backend continues observing until exit, requires exit status zero and verified
cleanup, and preserves client failures and permission denials. Artifact capture,
project checks and final acceptance still run through independent validation.
Step 6 exposes these backend APIs through versioned IPC and attachment controls;
attachment remains read-only by default and retains its input gates.

Production-backend fixture tests use real local PTYs, without invoking an AI client.
They cover unknown live prompts, genuine input, competing claims, stale ownership,
uncertain delivery, disconnect during a write, journal/write faults, explicit time
pausing, late completion after cancellation, process exit during inspection, and
manual completion with failed cleanup. Pool tests retain an inspection session's
slot while an independent producer finishes and its consumer remains blocked.
Populated version-8 migration, rollback, older history and foreign keys are checked.
These fixtures establish no real-client manual-input compatibility claim.


## Inspection CLI, IPC and reports (Phase 4 step 6)

`run start --spec PATH` retains pinned clients and version-3 capability routing.
`run list` adds client profile/adapter labels and pending counts for recognized
input, inspection and coordinator clarification. `run inspect RUN_ID` includes
stored client identities/versions, declared capabilities, routing evidence,
inspection reasons/claims/decisions/cursors, input-delivery states and limitations.
Missing historical runtime versions remain null. Neither offline inspection nor
saved replay discovers executables or migrates the database.

`run attach RUN_ID` follows escaped output, with profile, adapter, version and
run/task/attempt/session event scope. `--task KEY_OR_UUID` filters one task;
`--after EVENT_ID` reconnects using globally ordered committed history.
`--no-follow` replays saved evidence. Closing an observer detaches and leaves
execution, pending requests and capacity reservations intact.

Recognized client input still uses `--input --request REQUEST_ID`; responses are
hidden and acknowledgement requires the adapter's matching client observation.
Coordinator clarification acknowledgements mean context was saved for dispatch.
Inspection actions use a distinct flag and must select an exact current request
and the session evidence cursor the operator inspected:

```sh
ai-orchestrator run inspect RUN_ID
ai-orchestrator run attach RUN_ID --request REQUEST_ID --evidence-cursor EVENT_ID --inspection-action wait
ai-orchestrator run attach RUN_ID --request REQUEST_ID --evidence-cursor EVENT_ID --inspection-action continue
ai-orchestrator run attach RUN_ID --request REQUEST_ID --evidence-cursor EVENT_ID --inspection-action input
ai-orchestrator run attach RUN_ID --request REQUEST_ID --evidence-cursor EVENT_ID --inspection-action confirm_completion
```

These are controls for an adapter-verified manual mode. Current registered Codex
exec and Claude print modes do not enable them. Unsupported/unknown live output
retains an unavailable-inspection record and an interrupted result. Configuration
cannot turn that record into a live terminal or enable continuation.

`wait` records a confirmed wait; `continue` clears ambiguity without establishing
completion. `input` claims the request before reading one bounded hidden line and
uses adapter framing. Its reply says client consumption is **uncertain**; the
once-only delivery journal prevents replay after disconnect or claim transfer.
`confirm_completion` is a separate operation, conditional on verified mode support;
it records intent and still requires stopped writers, successful exit, verified
cleanup, artifacts, checks and review. Selectors and cursors are validated before
sensitive input is read. No response content enters control events or delivery
records. Client output can echo sensitive values; escaped replay does not redact it.

IPC v1 recognized-input acknowledgement semantics remain unchanged. Inspection
controls require IPC v2; older operations/unsupported versions receive fixed
explicit errors. Connection EOF releases its claims, including resolved inspection
claims, without cancelling work or transferring an in-flight write. Output and
cancellation continue while an attachment waits for hidden input.

`supervisor status` reports occupied sessions, counts of input/inspection waits,
and cleanup holds. `run cancel` uses the existing fences for every owned worker,
including claimed/waiting sessions. It cannot clear unresolved ownership or cleanup.
New report JSON uses schema version 2 and includes bounded client/selection,
session, inspection, delivery and cleanup evidence, with explicit omission counts.
The database's report-reference envelope remains version 1; existing report files
are preserved. History/IPC snapshots remain under 240 KiB before their envelope,
and report files retain the existing 8 MiB limit.

Deterministic subprocess tests use real local PTYs and Unix sockets with trusted
fixture adapters. They cover distinct client labels, exact request routing,
competing/stale claims, hidden input, uncertain delivery without replay,
wait/completion decisions, ordered reconnect, offline reads, controlled-session
cancellation and retained capacity. These tests establish no new real-client
compatibility. Step 7's real mixed-client/manual-input gates remain outstanding.

Validation: the full unittest suite passed (399 tests, 7 opt-in checks skipped).
Focused supervisor and mixed-client CLI reruns passed after final protocol and
presentation changes. Ruff lint/format, strict mypy for application/tests/scripts,
dependency consistency and CLI help/version checks passed.

## Mixed-client acceptance (Phase 4 step 7)

`scripts.prepare_mixed_acceptance` prepares four private disposable cases without
launching clients, inspecting an engine or reading credentials. Supply one TOML
configuration with the `[[clients]]` entries from
[`orchestrator-container.toml`](examples/orchestrator-container.toml) and
[`claude-container.toml`](examples/claude-container.toml), one top-level `state_dir`,
the same local engine/socket, and your existing separate client login volumes.
Profile names may differ; pass `--codex NAME --claude NAME` to the preparer.
Both profiles must pass their own registered host/image/version/policy gates.
No installation, image pull, login or model task runs during preparation/discovery.

See [the opt-in commands](docs/CLI_ACCEPTANCE.md#phase-4-opt-in-mixed-client-acceptance).
The mixed driver reuses the production graph CLI driver and validation path. It
adds actual mixed-container overlap observations and verifies stored routing,
launched versions, producer/artifact/input bindings and workspace bases. Claude
uses only its registered Read/Edit/Write mode; the fixture does not grant Bash
to create an observation window. A client finishing before overlap or reconnect
is observed makes the case inconclusive, never successful by inference.

Each result keeps `phase4_complete: false`, including a passing individual case.
Manual attachment is `blocked`: neither registered mode can demonstrate the real
approval/wait/input gate. Forced Claude tool cleanup is a separate explicit
diagnostic, never inferred from this file-only production graph. Deterministic
inspection/unknown-prompt fixtures remain separately labelled in the backend,
supervisor and CLI suites. They cannot replace missing real-input evidence.
The new offline verifier reads retained evidence without loading configuration,
discovering executables, migrating state or launching a supervisor. It writes a
separate verification record and leaves original failures intact.

Step 7 validation: 407 automated tests ran successfully, with 44 opt-in checks
skipped; all eight new acceptance-driver tests passed. Ruff lint/format, strict
mypy for application and application/tests/scripts, dependency consistency,
application and acceptance-script CLI help, version and diff checks passed.
Real client acceptance, native sandbox and container opt-in checks were not run
for that initial implementation validation.

On 2026-12-23 all four real mixed graphs and both separate Claude cleanup
diagnostics passed; all four offline audits passed too. A real interactive
candidate also completed one explicitly approved file write, but production
manual-mode registration and supervisor/CLI wait acceptance remain outstanding.
See [the exact results and private evidence locations](docs/CLI_ACCEPTANCE.md#verified-phase-4-partial-results-2026-12-23).
The updated suite ran 409 tests successfully (seven opt-in checks skipped).
Attachment displays each committed transcript span separately from its versioned
event record; client JSON fragments are not acceptance replay cursors. The mixed
verifier reads workspace bases from run-scoped database records, since CLI
inspection deliberately omits that collection.
