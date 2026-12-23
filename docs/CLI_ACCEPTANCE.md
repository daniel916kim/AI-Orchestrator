# Production CLI acceptance (Phases 2 and 3)

Phase 2 real acceptance passed on 2026-12-20 for the registered Linux Codex
container image on the tested macOS host. The results below cover the production
CLI, real coding/check/review, live detach/reconnect, graceful cancellation, and
forced-client-death cleanup. Native macOS Codex tool cleanup remains UNKNOWN;
the default cleanup requirement stays enabled and the native gate stays blocked.

The exact image/version and enforced process boundary are documented in
[process containment](PROCESS_CONTAINMENT.md). The original
[native compatibility observations](CODEX_COMPATIBILITY.md) remain historical
native evidence, not Linux capability declarations. The fixture preparer below
still prepares the native profile and can audit that profile's unchanged rejection.
It does not automatically submit real tasks or certify container acceptance.

## Prepare disposable fixtures and audit the block

From the repository root, using the activated development environment:

```sh
python -m scripts.prepare_cli_acceptance \
  --executable "$(command -v codex)" \
  --output-dir /private/tmp/my-phase2-acceptance \
  --check-cli-gate
```

Choose a fresh, short absolute path outside every Git worktree, with an existing
parent. Socket paths must fit 103 bytes. The command creates a private directory,
a fresh committed Git repository, deliberate staged/unstaged/untracked source
changes, explicit Codex TOML, and two bounded task specifications. It verifies only
`codex --version`, without reading credentials or submitting a real AI task.

The optional `--check-cli-gate` starts a dedicated production supervisor and runs
`python -m ai_orchestrator ... run start` with the unchanged cleanup-required spec.
It is available only for the current UNKNOWN cleanup capability and expects exit
4 before allocation. It records CLI output, durable record counts, source
preservation, and supervisor shutdown. It never uses the spike harness, changes
approval policy, lowers requirements, retries a submission, or signals saved PIDs.
Omit the option to prepare fixtures without starting a supervisor.

Exit 2 means the real acceptance prerequisites are blocked; 1 means preparation or
the negative audit failed. Exit 0 would mean ready for manual acceptance, **not**
Phase 2 passed. Every preparation report sets `phase2_complete` and
`real_acceptance_run` to false and records real cases as `not_run`.

| Retained file | Purpose |
|---|---|
| `preflight.json`, `result.json` | Exact verified build/host, requested policy, blockers, and accurate case status |
| `config.toml` | Explicit executable and evidence-bound capabilities; no copied login material |
| `source/`, `source-before.json` | Base commit plus source branch/index/working/untracked preservation baseline |
| `coding-task.json` | Fix integer addition, create exact Unicode output, and run an independent single-process check |
| `cancellation-task.json` | Run one identity-recording tool that self-expires after twenty seconds |
| `cli-gate.json`, `cli-start.*`, `cli-stop.*` | Optional negative production-CLI audit and cleanup status |

`source_snapshot(Path(...))` in the preparation module reproduces the preservation
baseline. Compare its entire result after the real cases, including staged and
working diffs, HEAD/branch, and file contents. A retained CLI request UUID is the
only submission identity to retry after a lost reply.

## Prerequisites for real runs

Keep real tasks a deliberate manual action using existing Codex authentication.
Before running the following procedure, establish tool ownership/containment that
covers out-of-group sessions and survives forced client death. Verify that its
lifetime is independent of the PTY leader, that shutdown removes owned tools, and
that an unrelated control process remains untouched. Changes to the capability
matrix require reviewed real evidence and corresponding production enforcement.
Do not merely change UNKNOWN to SUPPORTED. The container boundary now supports controlled forced-death cleanup tests.
The registered Linux image/profile and real forced-death results are recorded
below; the native PTY path remains blocked.

Use the exact evidence-backed client/host, workspace-write and on-request policy,
24×80 PTY, and TERM=dumb. Live input, implicit continuation, repository-only reads,
and tool network-denial claims stay disabled. The supported project checker is the
separately verified read-only/no-fork macOS runner; unavailable native isolation
must fail closed. A repository and a prompt are not isolation mechanisms.

Use separate fresh state for coding and cancellation, and retain raw captures
outside Git. Do not reuse an interrupted/uncertain attempt or adopt saved PIDs.
A supervisor that refuses shutdown because cleanup is unknown is a blocked result,
not permission to kill recorded processes or launch a replacement.

## Real coding and live detach/reconnect

After those prerequisites have been resolved, prepare fresh evidence again,
without the negative-audit option. In a shell with `umask 077`, select the generated
configuration and submit only through the production CLI:

```sh
umask 077
python -m ai_orchestrator --config /private/tmp/my-phase2-acceptance/config.toml \
  run start --spec /private/tmp/my-phase2-acceptance/coding-task.json
```

Capture stdout (run UUID) and stderr (start-request UUID). Admission is not success.
Do not resubmit under a different request ID after a timeout or lost reply.

1. Inspect the run and capture supervisor status. The first tool records `tool.json`
   in the attempt workspace and runs for twenty seconds so live observation can be
   established. Read workspace/session IDs from inspection and private metadata.
   Record the durable client-session observation, attempt/session IDs, and actual
   process state. If the task finishes before a live checkpoint, mark this case
   inconclusive; completed-history replay alone is not live detach evidence.
2. Attach in another terminal with `run attach RUN_ID` using the same config.
   While execution is observably live, record the last displayed durable event ID,
   then close the submitting CLI and detach the attachment with Ctrl-C. Do not use
   `run cancel`. The submitting CLI normally exits immediately after admission.
3. Launch new CLI processes for `supervisor status`, `run inspect RUN_ID`, and
   `run attach RUN_ID --after EVENT_ID`. Retain their outputs. Require the same
   supervisor instance, run, attempt, PTY session, and client-session ID, with
   strictly increasing replay IDs and subsequent live progress. Final IDs matching
   without a live checkpoint do not prove session continuity.
4. Follow to completion. Require run/task/attempt success, client exit 0, validated
   completion, independently verified artifacts, the declared check PASSED with
   its actual expected exit code, and confirmed cleanup. Preserve the validation
   report, binary patch, untracked inventory, final-message file, and raw/display
   transcripts. Neither agent prose nor a completion marker is acceptance.
5. Compare `calculator.py` and `result.txt` in the owned workspace to the declared
   exact contents. Compare the source snapshot to `source-before.json`; staged,
   unstaged, and untracked changes must survive. Review the patch against the
   recorded base; do not commit, merge, push, or deploy worker edits.

The engine records exact prepared executable/argv/cwd, dimensions, explicit
environment overrides, version/profile binding, and ownership IDs at
`state/invocations/SESSION_ID.json`. This is a **prepared-before-spawn** record;
correlate it with durable process-start/submission/client-session observations to
prove a launch. It is not a copy of the inherited environment or credentials, and
it never records later operator responses. Older attempts may lack this file;
missing launch evidence cannot be invented retrospectively.

## Separate real cancellation and forced-death cases

Use a fresh state directory override with the same config and cancellation spec.
Capture run/attempt/client-session and supervisor identity before cancelling. Wait
until the current attempt's `tool.json` contains the fixture token and the tool
is observably active. Record PID/group/session identities and compare the tool's
group/session with the PTY anchor; if no out-of-group tool is observed, that part
of the test is inconclusive. Do not infer the launch state from a stale file.

Request `run cancel RUN_ID` while the tool is active. An acknowledgement is not
cleanup. Capture subsequent lifecycle/cleanup events and inspect the final result.
Require cancellation/interruption with no late success, closed descriptors, reaped
client/anchor, and verified absence of every owned tool. Retain partial artifacts
and uncertainty. If disappearance is observed only after the tool's twenty-second
self-expiry, it does not prove cancellation removed it. Saved PID existence checks
are passive observations; PID reuse makes a present PID uncertain, not a target
for signalling.

A separate forced-client-death run must use the new ownership/containment mechanism
and an unrelated-process control. The current CLI has no safe force-kill command
for escaped tools. Do not substitute `kill` on an inspected PID or the existing
spike's graceful cancellation. Record how the owned client was forcibly terminated,
why signalling authority was valid, how escaped tools were removed, and that the
control process remained alive. For the selected container path, use the scope's full container identity and
ownership checks; never use a saved PID. Controlled fixture proof is implemented,
and the real Linux Codex result is recorded below. The deliberate fault injection
verified the live engine, full container ID, owner label, image and workspace,
then opened a process handle inside that exact private PID namespace. It did not
adopt the recorded scope for cleanup; the live production backend retained that
authority throughout.

## Acceptance evidence to retain

Retain exact version, host, policy, prepared invocation and observed launch, base
revision, before/detached/reconnected checkpoints, ordered events, artifact/check
reports, diffs, source preservation, cancellation timing, and process/descriptor
cleanup evidence. Record failed, blocked, and inconclusive cases explicitly. A
changed binary/host requires new compatibility evidence.

Phase 2 closes only after real coding/checks, live detach/reconnect, graceful
cancellation, and out-of-group forced-death cleanup all pass. Until then, keep the
phase incomplete and defer Phase 3 concurrency/integration. Automated fake-client
and native checker success verifies implementation paths, not these real gates.

## Verified production CLI results, 2026-12-20

Private evidence is retained at `/private/tmp/ao-cli-20261220/` until OS cleanup.
`acceptance-summary.json` closes the overall checklist; `evidence-sha256.json`
records hashes of the retained specifications, results, transcripts and reviews.
Each case used a fresh source repository, state directory and request UUID.
`production-config.toml` and `production-task.json` are the actual accepted Linux
configuration/specification; the original native preparer's `preflight.json` and
`config.toml` remain historical preparation records and were not used to launch
these runs. The private `run_case.py`, `force_owned_client.py` and source fixtures
retain the exact operator procedure. Raw transcripts and credentials are not
committed to this repository.

| Case | Evidence directory | Durable run ID | Result |
|---|---|---|---|
| Coding, independent check and review | `coding5/` | `78b77769-123e-4c9c-91b6-2beb3c614207` | Succeeded, guest exit 0 |
| Live detach/reconnect | `coding5/` | Same coding run | Same live supervisor/attempt/PTY/client; ordered replay |
| Graceful cancellation | `graceful/` | `7cbaa620-582b-464e-bbd5-865854368d69` | Cancelled, cleanup confirmed |
| Forced Codex death | `forced/` | `fecac40d-0735-45d3-9ecc-4b99522db1b3` | Interrupted, guest exit 137, cleanup confirmed |

All used `codex-cli 0.179.0-alpha.5.1` in image
`sha256:7f96df7a00fe7258f919fe345cf880fc52160271ebf0d8c69e9923b56482184f`,
macOS 26.3 arm64, Python 3.12.13, Docker Desktop's Linux 29.9.2 engine with
cgroup v2, and the fixed 24×80/TERM=dumb/on-request/workspace-write invocation.
No required cleanup capability or sandbox policy was weakened.

Coding verified the exact two-line addition fix and nine-byte `42\ncafé\n`
result independently. The read-only native `addition-and-result` check returned
its expected exit 0. The accepted validation report retains the binary tracked
patch, hashed untracked inventory, final message, usage and cleanup proof. Review
confirmed only the requested tracked addition change. Native source branch,
HEAD, staged/unstaged diffs and untracked files were preserved in every passed case.

During the twenty-second live tool, attachment was interrupted with Ctrl-C and a
new CLI reconnected after event 25. Replay continued at 26 through 57, with no
repeated/out-of-order IDs and subsequent tool/validation progress. Supervisor
`a8a4ba0c-791c-4a5a-a691-564cc240e1fc`, attempt
`640c6eec-1c9a-4360-aa15-1a94143d8e7b`, PTY session
`86068943-9491-4de6-be78-ea59e23b82b6` and Codex session
`01a295bb-e2fe-7333-b13e-75ec702d2aa7` matched before detach, while reconnected
and after completion. Reissuing the completed start request UUID also returned
the same run with one attempt/session and no new events or model task.

Both cancellation fixtures created a `setsid()` child in a different group/session
from its parent, ignored INT/TERM/HUP, wrote live heartbeats and self-expired after
twenty seconds. Host and guest monotonic clocks were treated as separate clock
domains. Graceful cancellation reached terminal state in about 0.23 seconds;
forced death in about 0.64 seconds. Both stopped heartbeats before self-expiry,
removed the exact owned container, closed descriptors and reaped the local
client/anchor group. Separate unrelated live control processes survived. All
dedicated supervisors subsequently stopped and removed their sockets.

The forced-death operator helper verified the current engine and container
identity against the live attempt's invocation, owner label, image and mount.
Inside the private container PID namespace it opened a pidfd for the unique
matching Codex exec process, rechecked process incarnation/executable, and sent
SIGKILL through that handle. The tool still had approximately 19.48 seconds
before self-expiry. Saved numeric PIDs were not signalling authority. The
production backend performed cleanup and recorded interruption, with no late
success.

Earlier attempts remain failed: `coding/` had a cross-clock driver assertion;
`coding2/` had an incorrect inspection-field lookup; `coding3/` proved live
continuity but failed because linked-worktree Git metadata was inaccessible in
the guest; `coding4/` passed artifacts/checks but review rejected its independent
Git metadata. Their supervisors were stopped before fresh attempts. The two
production defects were fixed with portable container checkouts and review of
the controller-recorded Git directory identity, then covered by regression tests.
Failed attempts were not relabelled or automatically resumed.

- [x] Register the exact verified Linux image/version.
- [x] Complete real coding with artifacts, independent checks, review and source preservation.
- [x] Prove live detach/reconnect with unchanged identities and ordered progress.
- [x] Verify graceful cancellation and forced-death cleanup with unrelated controls.
- [x] Retain passing and failed evidence and distinguish native limitations.

These close the real-client exit gates for this configuration. Live Codex input,
resume, native macOS out-of-group cleanup, network-denial/repository-only-read
claims, automatic crash recovery, concurrency and integration remain unsupported
or deferred. Phase 3 starts with dependency scheduling and integration; it does
not inherit support for these unverified capabilities.

Regression validation: all 227 tests passed with native checker and real controlled
container checks enabled. Ruff lint/format, strict mypy, dependency consistency,
CLI help/version and `git diff --check` also passed. Automated tests submitted no
model tasks. The retained full-suite log is `full-checks.log` in the evidence root.

## Phase 3 step 7 automated CLI scope

Graph CLI submission, inspection, filtered attachment, exact request selection,
run cancellation and supervisor capacity reporting are implemented. Subprocess
fixtures exercise two live tasks plus a queued dependent, competing input claims,
pre-dispatch clarification, ordered replay, cancellation during execution and
integration, and offline report inspection. See
[graph commands and exit behavior](../DEVELOPMENT.md#phase-3-graph-cli-observation-and-control-step-7).
These deterministic fake-client results add no real Codex capability evidence.
Step 8 subsequently proved these real-client gates for the registered configuration;
see [the Phase 3 results](#verified-phase-3-production-results-2026-12-21).

## Phase 3 opt-in graph acceptance

The fixture preparer and driver exercise the production CLI, supervisor, pool,
backend, handoffs, integration and check runner. They require the registered
container profile, an already installed image, an explicit local Docker socket,
and an existing client-managed login volume. They neither install tools nor copy
login material. Checks use the supported macOS read-only/no-fork runner; a Linux
guest does not establish support for a Linux host check runner.

From an activated development environment, choose a fresh, short absolute path
outside all Git worktrees. The configuration must select the registered container
profile; [the example](../examples/orchestrator-container.toml) documents its fields.
Set its `credential_volume` to your existing client login volume when required.

```sh
umask 077
python -m scripts.prepare_graph_acceptance \
  --config /private/path/registered-container.toml \
  --output-dir /private/tmp/ao-phase3
python -m scripts.run_graph_acceptance \
  --case-dir /private/tmp/ao-phase3/concurrent --run-real-clients
python -m scripts.run_graph_acceptance \
  --case-dir /private/tmp/ao-phase3/conflict --run-real-clients
python -m scripts.run_graph_acceptance \
  --case-dir /private/tmp/ao-phase3/cancellation --run-real-clients
```

Preparation launches no AI client, creates no supervisor, and reports only
`prepared_only`, with every case `not_run`. Each case has a fresh source repository,
state/configuration, graph, request UUID, token and preservation baseline. The
concurrent and cancellation sources contain deliberate staged, unstaged and
untracked changes; the conflict source is clean. Every graph requires confirmed
forced cleanup, two sessions, 180 active seconds per task and a 2 MiB transcript
cap. Exact artifact contents and ten-second checks are declared before admission.

`--run-real-clients` is required to submit model tasks. The driver refuses existing
state or a previously started case. Exit 0 means that individual case passed;
exit 1 means failed or inconclusive evidence. Each case retains
`phase3_complete: false`: no individual case certifies the whole phase. Retain
failures and prepare fresh state for another execution. An ambiguous start keeps
its original request UUID; the driver requests supervisor shutdown rather than
resubmitting. A refused shutdown/uncertain cleanup remains a blocked gate. Do not
signal journal PIDs, adopt scopes or clear ownership holds.

The driver performs these observations:

1. Both producers synchronously run a bounded identity/heartbeat tool in a separate
   process session. It observes two distinct attempts, PTYs, Codex sessions,
   workspaces and full container IDs, then inspects both containers in one engine
   response while both are running. Configured capacity and mixed logs are
   insufficient proof. Tool timestamps remain in the guest clock domain.
2. During the concurrent case, it closes an owned observer with Ctrl-C, reconnects
   from its last durable event ID, and verifies unchanged live identities and
   supervisor instance. Replay IDs must increase and subsequent progress must be
   observed. The submitting CLI has already exited after durable admission.
3. Producers make disjoint `left.py`/`right.py` edits and exact `19\n`/`23\n` text
   outputs. A consumer receives only the two declared copies under
   `.ai-orchestrator-inputs/`, producing `19 + 23 = 42\ncafé\n`. Acceptance and
   snapshot events must precede its launch; copied bytes must match snapshot
   digests. All attempts begin at the recorded source commit, including the
   consumer. Dependencies never inherit source edits.
4. Integration applies left, right, then summary serially. Combined checks verify
   both edits and the Unicode result against the exact final commit/tree. The
   report and all accepted attempts, artifacts, bundles and checkpoints remain
   available for review in private state. No merge, push or deployment occurs.
5. The conflict case accepts two different edits of `shared.txt`, preserves both
   task results, stops integration on conflict, inventories unapplied bundles and
   skips combined checks with the reason. Aggregate success is forbidden.
6. Cancellation waits for both live tool handshakes, cancels the whole graph and
   requires terminal cancellation within twelve seconds, before tool self-expiry.
   Per-attempt cleanup must confirm local group absence, closed descriptors and
   removed tool containers. An unrelated live control must survive. Dedicated
   supervisors must stop and remove their sockets. Source snapshots compare HEAD,
   branch, index entries, staged/working diffs and every fixture file's bytes.

Retained `overlap-containers.json`, invocation records, raw/display transcripts,
CLI captures, final inspection, SQLite events, report hashes and source baselines
are sensitive evidence outside Git. `--verify-only` audits retained final evidence
without starting execution and writes a separate `verification.json`; it never
relabels or replaces an earlier `result.json`. Missing evidence remains a failure.
The deterministic uncertain-cleanup gate is separately exercised by
`PoolTests.test_uncertain_cleanup_blocks_ready_task_with_a_free_slot` and
lost-owner tests in the full suite. Those fixtures establish refusal behavior,
not additional real Codex capabilities.

## Verified Phase 3 production results, 2026-12-21

Real acceptance passed for the same registered image
`sha256:7f96df7a00fe7258f919fe345cf880fc52160271ebf0d8c69e9923b56482184f`,
`codex-cli 0.179.0-alpha.5.1`, macOS 26.3 arm64, Python 3.12.13 and local Docker
Linux engine 29.9.2 with cgroup v2. Invocation remained 24×80, TERM=dumb,
workspace-write/on-request, one fresh ephemeral session per attempt and no
subagents. No required cleanup guarantee or permission policy was lowered.

| Case | Private evidence directory | Durable run ID | Result |
|---|---|---|---|
| Concurrent producers, live reconnect, artifact consumer, combined checks | `/private/tmp/ao-p3b-20261221/concurrent/` | `93c9ab23-e070-4b19-b213-5ee5626c0270` | Succeeded |
| Conflicting edits | `/private/tmp/ao-p3-20261221/conflict/` | `f64ce071-9da8-4f65-99c8-fc448f1068eb` | Both tasks succeeded; integration conflicted; run failed |
| Two-session cancellation | `/private/tmp/ao-p3-20261221/cancellation/` | `4e221d43-1e07-4719-a1b0-ccb607f696bb` | Cancelled; all cleanup confirmed |

The concurrent graph identity is
`8e701fc48e2d856c97a495363cfb46f4681d9aa06d48c8f13f6b20b9966a19ca`,
base `3ca3f6a6b3e593c71b97780fff8e07caca39f33a`. The two live PTYs
`c844c6ef-9965-4a87-ae01-99c73fdff02a` and
`025db7ca-a2cb-43e9-8e26-cf611dcb72bf` retained their respective attempts,
Codex sessions and full container identities across reconnect. Supervisor
`30b29c09-d9ac-4a40-873d-1e2c3f877bcb` stayed unchanged. Attachment detached
after event 62 and replayed 63 through 207 with no repeated/out-of-order IDs.

Right acceptance/snapshots were events 100/103–104; left acceptance/snapshots
were 125/128–129. Consumer dispatch was event 135. Its two copies matched the
three-byte producer snapshot digests; the final Unicode artifact was nineteen
bytes. Integration followed specification order even though right finished first:
`9f114b5994eb66d0150cb68b96270608bbade6f3`,
`01dbdf01724a949f1e2a3ee76c78a841ac5ca146`, then
`4b8caeccfeb85f4a238812c9a511cde2b470c6b4`. The combined check passed with
exit 0 against that last checkpoint and tree
`a5e478f356d7ad83c73612686fbaf286452a0699`.

Conflict graph identity
`310ed70add8c250d6e569a465828b1b563e6b3b84b7527d5f9750ea26bef577e`
and cancellation identity
`490c2d2ee502e3ec68bd9d84bd05ee94f8df185e1e0b997b4058ba92c134533a`
used base `c9ad6a4032f074050efe184701609f50aedf1a86`. Conflict preserved the
left checkpoint `438c43fca0b60190594f6267399dd25541c55a93`, the unmerged
`shared.txt` evidence and the unapplied right bundle. Both accepted task results
remain reviewable and the required combined check records `integration_conflicted`.
Cancellation completed in approximately 0.93 seconds, with almost sixty seconds
remaining on both tools at observation. Both containers were removed, local
client/anchor groups reaped and descriptors closed; the unrelated control survived.
Every source baseline was preserved, including the dirty concurrent/cancellation
sources. All dedicated supervisors stopped and removed their sockets.

Two acceptance-driver defects were retained accurately. The first concurrent run
`0b992300-3d77-4b4a-b7c0-bea51547fa94` stopped after a duplicate capture filename;
it was cancelled/cleaned and remains failed. The conflict driver completed its
real graph but misresolved a state-relative report path. Its original driver result
remains failed; a separate offline `verification.json` confirms the retained real
conflict evidence after correcting the verifier. No model task was resumed or
rerun for that audit. These were capture/verifier fixes; production code and the
registered capability matrix were unchanged.

These results close Phase 3 for this configuration. Higher session limits,
native macOS Codex tool cleanup, live Codex input, resume, alternate images/hosts,
Linux host checks and automatic reconciliation remain unverified or deferred.
Phase 4 begins with the second client adapter; Phase 5 recovery/export/cleanup
work remains open. Evidence under `/private/tmp` is retained only until OS cleanup.

Final regression validation passed all 333 tests with native macOS checker and
controlled container checks enabled, with no skips or model submissions. This
includes the deterministic uncertain-cleanup/lost-ownership refusal cases. Ruff
lint/format, strict mypy for application and application/tests/scripts, dependency
consistency, CLI help/version and `git diff --check` passed. The retained log is
`/private/tmp/ao-p3-20261221/final-full-checks.log`; `acceptance-summary.json`
records scoped closure and `evidence-sha256.json` hashes the retained evidence
across both roots. A final engine query found no remaining orchestrator-owned
containers.

## Phase 4 opt-in mixed-client acceptance

The step 7 harness is implemented; **all four real graph cases and both separate
Claude cleanup diagnostics passed on 2026-12-23**. See the retained results below.
Phase 4 remains incomplete. Neither registered Codex exec nor Claude
print mode supports live input, so genuine approval, reconnect during a supported
wait, and controlled manual attachment are blocked required gates. The driver
records that limitation even when an individual graph case passes. Deterministic
backend/supervisor/CLI inspection tests cannot close it.

Prepare a configuration containing both independently registered profiles, as
described in [development setup](../DEVELOPMENT.md#mixed-client-acceptance-phase-4-step-7).
Use the tested macOS host, already installed immutable images, one explicit local
engine/socket and existing separate client-managed login volumes. No installation,
authentication or client execution is implicit in preparation. Choose a fresh,
short absolute evidence path outside Git with an existing parent:

```sh
umask 077
python -m scripts.prepare_mixed_acceptance \
  --config /private/path/mixed.toml --output-dir /private/tmp/ao-p4
python -m scripts.run_mixed_acceptance \
  --case-dir /private/tmp/ao-p4/concurrent --run-real-clients
python -m scripts.run_mixed_acceptance \
  --case-dir /private/tmp/ao-p4/routing --run-real-clients
python -m scripts.run_mixed_acceptance \
  --case-dir /private/tmp/ao-p4/conflict --run-real-clients
python -m scripts.run_mixed_acceptance \
  --case-dir /private/tmp/ao-p4/cancellation --run-real-clients
```

`concurrent` pins the left producer to Codex and right producer to Claude, with
disjoint edits, exact `19\n`/`23\n` artifacts and independent checks. The dependent
Codex consumer receives only declared immutable inputs and creates the Unicode
summary. `routing` repeats that graph with task-level ordered candidate lists,
alternating first preference so both adapters execute. The verifier requires both
candidates eligible, the first selected, matching launched profile/adapter/version
and recorded reasons; it does not infer routing from output labels.

Both cases require submitted live client sessions, distinct attempts/workspaces/
containers, matching image and owner labels, and one engine response showing both
containers running. Engine identity/version and host details are retained. The
observer detaches and reconnects with increasing event IDs while the same live
identities continue. Claude uses Read/Edit/Write only, with no policy widening or
shell probe. If it finishes too early for overlap/reconnect observation, the case
is inconclusive and fails; capacity settings alone never prove overlap. Codex's
bounded probe supplies an observation window without granting Claude new tools.

Producer acceptance and snapshot events must precede consumer launch. The driver
verifies exact producer/artifact/input bindings, snapshot/copied bytes, recorded
workspace bases, serialized integration order and combined checks at the final
integrated checkpoint. `conflict` instead accepts both different `shared.txt`
edits, retains both task results, reports conflicted integration/unapplied bundles
and skipped combined checks. `cancellation` observes both live clients before
cancelling and requires terminal state within twelve seconds with confirmed
per-attempt cleanup and removed containers. Claude's file-only graph establishes
container cleanup, not survival/removal of a shell-created tool. An unrelated
host control must survive, dedicated supervisors stop, and branch/HEAD/index/
diff/file snapshots must match. Concurrent, routing and cancellation sources
include staged, unstaged and untracked operator changes.

Run Claude's separate bounded real-tool diagnostics explicitly with fresh private
directories. These use the previously documented diagnostic Bash variant, not a
new production shell profile:

```sh
python -m scripts.probe_container_claude --config /private/path/mixed.toml \
  --case cancellation --output-dir /private/tmp/ao-p4-claude-cancel --run-real
python -m scripts.probe_container_claude --config /private/path/mixed.toml \
  --case forced --output-dir /private/tmp/ao-p4-claude-forced --run-real
```

Retain real client/tool identities, forced live-child death, continuing heartbeat
before scope removal, bounded cleanup and surviving unrelated host/container
controls. These observations must pass separately; graph cancellation does not
stand in for forced-client-death evidence.

Every case has fresh state, request identity and private captures; a previously
attempted case is refused. Failures retain evidence and request production-owned
cancellation/shutdown. No saved PID is signalling authority and unresolved cleanup
holds cannot be cleared by the driver. Exit 0 means only that individual case
passed; `phase4_complete` stays false, manual attachment stays blocked and the
separate forced-cleanup diagnostic stays `not_run` in graph results. Do not
relabel failures or automatically retry inconclusive work.

Audit retained evidence without configuration/executable discovery or service
startup using a separate record:

```sh
python -m scripts.run_mixed_acceptance \
  --case-dir /private/tmp/ao-p4/concurrent --verify-only
```

Keep raw transcripts, SQLite state, engine/container records, exact invocations,
source baselines, routing, handoffs, integration/check reports and results outside
Git. Output can contain sensitive account information. Missing required evidence
is failure, and an offline audit never overwrites the original result. Before
Phase 4 closure, retain passing evidence for all four graphs, both Claude cleanup
diagnostics and a newly verified real manual mode with explicit operator input,
single ownership, same-session wait reconnect, capacity retention, independent
progress and cancellation. Phase 5 recovery and broader platform support remain
deferred. No Codex compatibility claim changes with this harness.

### Verified Phase 4 partial results (2026-12-23)

The production CLI passed these cases on macOS 26.3 arm64, Python 3.12.13,
Docker 29.9.2, engine `588d4f8c-754f-430f-bdc2-91fdf5ec0dd8`, with the exact
Codex and Claude image/version registrations above. Existing, separate
client-managed login volumes were used; no credentials were copied.

| Case | Result | Private evidence directory |
|---|---|---|
| Pinned mixed graph | Passed: overlap, same-session observer reconnect, handoffs, integration and combined checks | `/private/tmp/ao-p4-1223b/concurrent` |
| Ordered capability routing | Passed: both eligible, first candidate selected, actual launches match persisted decisions | `/private/tmp/ao-p4-1223b/routing` |
| Conflicting edits | Passed: both task results accepted, integration conflict retained, combined checks skipped | `/private/tmp/ao-p4-1223/conflict` |
| Two-client cancellation | Passed in 0.829 seconds, with confirmed cleanup | `/private/tmp/ao-p4-1223/cancellation` |
| Claude real-tool cancellation | Passed: heartbeat stopped, removal in 0.520 seconds | `/private/tmp/ao-p4-20261223/claude-cancellation` |
| Claude forced client death | Passed: surviving tool removed in 0.814 seconds | `/private/tmp/ao-p4-20261223/claude-forced` |

All four graphs preserved source branch/HEAD, index and file snapshots, retained
the unrelated control and stopped their dedicated supervisor. Separate host and
container controls survived both Claude diagnostics. All four graph results also
passed executable-free `--verify-only` audits. Each original result still says
`phase4_complete: false`; separate diagnostic evidence does not rewrite graph
results' `forced_cleanup: not_run` fields.

Two earlier case attempts remain failed, with evidence preserved: the first
concurrent attempt encountered transcript JSON fragments joined to event records;
the first routing attempt exposed a verifier assumption that CLI inspection
included workspace records. Attachment now separates spans from event metadata,
the replay reader selects versioned event envelopes, and workspace verification
reads exact run-scoped records from the retained database. Fresh cases passed
after these corrections; original failed results were not relabelled.

A separate interactive Claude candidate displayed a real file-write approval.
After explicit operator workspace trust and one-file approval, `result.txt`
contained exactly `manual probe\n`; the owned container was removed. This is
protocol research, not production acceptance: onboarding, full-screen redraws,
exclusive supervisor claims, wait reconnect, capacity retention, independent
progress and cancellation during that wait are not yet verified together.
Neither registered production mode gains live input from this observation.
Private captures and operator decisions are under
`/private/tmp/ao-p4-20261223/interactive-container-manual`.

Validation: 409 automated tests ran successfully, with seven opt-in checks skipped;
all 19 CLI subprocess tests ran and passed with PTY/socket access. Ruff lint/format,
strict application/test/script mypy, dependency consistency, CLI help/version and
diff checks passed. A private acceptance manifest and evidence archive are retained
under `.ai-orchestrator/compatibility/phase4-20261223/`, outside tracked Git content.
Phase 4 remains open for the production manual-mode implementation and its real
supervisor/CLI acceptance; Phase 5 recovery remains deferred.
