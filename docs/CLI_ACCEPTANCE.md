# Production CLI acceptance

This runbook covers opt-in acceptance through the production CLI, supervisor,
client adapters, PTY transport, artifact handoffs, integration and independent
checks for the registered macOS 26.3 arm64/container configurations.
See [recovery semantics](ARCHITECTURE.md#startup-recovery-inventory) for restart
behavior and remaining cleanup limits. Other platforms require separate verification.

See [process containment](PROCESS_CONTAINMENT.md) and the
[Codex](CODEX_COMPATIBILITY.md), [Claude print](CLAUDE_COMPATIBILITY.md) and
[supervised Claude](CLAUDE_INTERACTIVE.md) references for exact compatibility gates.
Codex exec and Claude print do not support live input or resume. Native tool
cleanup remains unverified and blocked by the default cleanup requirement.

## Evidence storage

Keep raw transcripts, databases, result files, dated run narratives and session
summaries outside Git. The ignored `.ai-orchestrator/compatibility/` directory is
available for local evidence; use short private temporary paths when Unix socket
length limits require them. These files may contain account details or secrets.
Sanitized protocol fixtures and reusable procedures belong in Git.

Each case must retain exact runtime identity, invocation, source-preservation
baseline, event cursors, cleanup evidence, artifact/check reports and original
results. Preserve failed or inconclusive attempts. Offline verification writes a
separate receipt and must not replace the original result. One passing case does
not certify the entire acceptance set.

## Native-profile rejection audit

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
the negative audit failed. Exit 0 means preparation succeeded, **not** real
acceptance passed. Every preparation report sets `phase2_complete` and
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

## Graph acceptance

The fixture preparer and driver exercise the production CLI, supervisor, pool,
backend, handoffs, integration and check runner. They require the registered
container profile, an already installed image, an explicit local Docker socket,
and an existing client-managed login volume. They neither install tools nor copy
login material. Checks use the [host check runner](CHECK_EXECUTION.md); a Linux
container guest does not establish Linux-host behavior.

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

## Mixed-client acceptance

Prepare a configuration containing both independently registered profiles, as
described in [development setup](../DEVELOPMENT.md#mixed-client-acceptance).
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
is failure, and an offline audit never overwrites the original result. To verify the complete scope, retain passing evidence for all four graphs, both Claude cleanup
diagnostics and a newly verified real manual mode with explicit operator input,
single ownership, same-session wait reconnect, capacity retention, independent
progress and cancellation. Recovery behavior is documented separately in
[architecture](ARCHITECTURE.md#startup-recovery-inventory); these cases do not
establish support for additional platforms.

## Supervised acceptance

The production `claude-interactive` adapter completes the controlled-attachment
work through the existing registry, supervisor, IPC v2, PTY owner and independent
validation path. Its [protocol limits](CLAUDE_INTERACTIVE.md) are separate from
Claude print and Codex exec, which continue to disable input.

Use one private configuration containing the registered `codex-linux`,
`claude-linux` and `claude-supervised` profiles, their exact existing images,
one explicit local engine and separate existing login volumes. Preparation submits
no tasks, performs no authentication and grants no permissions:

```sh
umask 077
python -m scripts.prepare_manual_acceptance --config /PRIVATE/mixed.toml \
  --output-dir /private/tmp/ao-manual-new
python -m scripts.run_manual_acceptance \
  --case-dir /private/tmp/ao-manual-new/concurrent --run-real-clients
python -m scripts.run_manual_acceptance \
  --case-dir /private/tmp/ao-manual-new/cancellation --run-real-clients
```

The completion case pins an independent producer to Codex, a supervised producer
to Claude, and a dependent consumer to Codex. Checks are declared before start.
While Claude waits at its real file approval, an exclusive input attachment holds
the claim; a competitor must be rejected without echo or delivery. Disconnect
releases the claim without cancelling the attempt. Observer detach/reconnect
must retain the same pending request/session and increasing event IDs. The wait
retains capacity while the independent task completes; dependents stay blocked.

The driver publishes the exact live request in private `awaiting-operator.json`.
After inspecting it and the actual terminal view, supply a mode-0600 regular
`operator.json` in that case directory, with only these keys:

```json
{"request":"EXACT_CURRENT_REQUEST_UUID","action":"approve-once"}
```

For a workspace trust view, use `trust-workspace` or `deny`; at the idle completed
turn, use `confirm_completion`. These are explicit operator decisions, not
automatic client approval. Each file is consumed once before attempting delivery.
Do not recreate it after lost acknowledgement or uncertain consumption. Symlinks,
public/oversized files, stale selectors and unknown actions are rejected.

After explicit completion intent, a separate claimed `exit` action is sent.
A client second-exit prompt is a new request, not replay. Acceptance requires
clean exit zero, confirmed scope removal, exact independent artifact checks,
verified dependent handoff and combined checks at the integrated checkpoint.
The cancellation case grants no file approval: it cancels while an input
attachment still owns the live request, then verifies bounded cleanup.

All cases compare the source branch/HEAD, index, tracked/dirty/untracked bytes,
retain unrelated controls and stop dedicated supervisors. Failed attempts stay
failed with private evidence; there is no automatic retry or scope adoption.
The `phase4_complete` field is false for individual cases: assessing the complete
scope requires the full mixed/manual/cleanup evidence set and regressions.

Audit saved manual cases without configuration/client discovery or service start:

```sh
python -m scripts.run_manual_acceptance \
  --case-dir /private/tmp/ao-manual-new/concurrent --verify-only
```

The audit writes a separate receipt, preserving original results and SQLite state.
These acceptance cases do not establish recovery, resume, native cleanup or
additional platform guarantees.

## Crash recovery acceptance

These cases run the production supervisor, IPC and storage with a deterministic
fixture client, in private temporary state and repositories. They `SIGKILL` the
supervisor during admission, submitted execution, a claimed input wait,
integration and combined checks, then restart it:

```sh
python -m unittest discover -s tests -p test_recovery_acceptance.py -v
```

Each case requires that nothing is relaunched or replayed, the source checkout is
unchanged and an unrelated process survives. Only the admission crash reconciles
completely and accepts a new explicit run; the others
[stay fenced](ARCHITECTURE.md#startup-recovery-inventory). Set
`AI_ORCHESTRATOR_NATIVE_CHECKS=1` to add a case that kills the supervisor while a
real sandboxed check is running.

With the [containment test variables](PROCESS_CONTAINMENT.md#verification) set,
a further case crashes during execution in a real owned container, then requires
every hold to clear and a new explicit run to succeed. These are injected faults,
not real-client evidence.

## Release acceptance

The first release targets the registered macOS configurations. These cases use
the production CLI and supervisor with a real registered container client, and
consume model usage. Prepare one directory per client, with a configuration that
names each profile's image and login volume:

```sh
python -m scripts.prepare_release_acceptance \
  --config /private/path/config.toml --client codex-linux \
  --output-dir /private/tmp/ao-rel-codex
python -m scripts.run_release_acceptance \
  --case-dir /private/tmp/ao-rel-codex/crash --run-real-clients
python -m scripts.run_release_acceptance \
  --case-dir /private/tmp/ao-rel-codex/crash --verify-only
```

Repeat for the `limit` and `maintenance` cases, then for `claude-linux`. No
operator input is needed.

| Case | Passes when |
|---|---|
| `crash` | The driver kills its supervisor after submission; restart removes the container, replays nothing, clears every hold, reports the run `interrupted`, and a new explicit run succeeds |
| `limit` | A 30-second active limit interrupts the run with `active_deadline`, without retry or a surviving container |
| `maintenance` | A 512-byte transcript cap rotates while the run succeeds; replay, both exports, preview and explicit cleanup behave as documented |

Every case preserves a dirty source checkout. A case runs once: a failed or
inconclusive one (for example a task finishing before it can be interrupted)
needs a freshly prepared directory. If `result.json` reports
`supervisor_left_running`, stop it with that case's configuration.

Rehearse the driver with a scripted client, without logins or model usage:

```sh
python -m unittest discover -s tests -p test_release_acceptance.py -v
```

### First-release scenario coverage

| Scenario | Real-client procedure |
|---|---|
| Mixed overlap, dependent handoff, observer reconnect | [Mixed-client](#mixed-client-acceptance) |
| Conflicting edits, combined checks, cancellation and tool cleanup | [Mixed-client](#mixed-client-acceptance), [graph](#graph-acceptance) and Claude containment probe |
| Genuine approval, manual control, claimed wait | [Supervised](#supervised-acceptance) |
| Rejected permission policies | [Native-profile audit](#native-profile-rejection-audit) |
| Supervisor crash, uncertain effects, limits, rotation, export, cleanup | Release acceptance above |
| Unknown prompt, ambiguous completion, output backpressure, disk faults | Deterministic injection only (`tests/test_backend.py`, `tests/test_pool.py`, `tests/test_transcript_retention.py`); they cannot be produced reliably with a real client |

## Operator timing

The supervised driver defaults to a two-hour operator window. Override it with
`--operator-timeout-seconds` (60–43200). This window leaves active-task execution
and control-I/O limits in force. Quiet reconnect is handshaken with an explicit
wait decision. File approval is presented only after independent progress during
the wait has been verified.

## Acceptance scope

The complete evidence set includes the graph concurrency/conflict/cancellation
cases, four mixed-client cases, separate Claude real-tool cancellation and
forced-death diagnostics, and supervised completion/cancellation. Supervised
completion must prove exclusive input, same-session reconnect during a wait,
capacity retention, independent progress, durable operator/cursor intent,
verified dependent handoff and final integrated checks.

Automated fixtures establish deterministic refusal and lifecycle behavior; they
do not replace real permission, containment or live-session evidence. New hosts,
images, versions or policies require separate verification before registration.
