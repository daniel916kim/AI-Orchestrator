# Phase 2 production-CLI acceptance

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
Phase 3 step 8 still requires opt-in concurrent real clients, verified dependent
artifact consumption, combined checks, conflict reporting and two-session cleanup
on the registered container configuration before Phase 3 can close.
