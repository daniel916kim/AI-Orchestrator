# Production CLI acceptance

These deliberate procedures verify the production CLI, supervisor, PTY adapters,
handoffs, integration and checks for registered macOS 26.3 arm64/container profiles.
Use the [client references](CONFIGURATION.md#client-profiles),
[containment policy](PROCESS_CONTAINMENT.md) and [host checker](CHECK_EXECUTION.md).
A Linux guest does not establish Linux-host support; native arbitrary-tool cleanup
remains blocked by the default requirement.

## Evidence storage

Activate the development environment. Supply an existing immutable local image,
explicit Unix engine socket and existing separate client login volumes. Combine
profiles as described in [configuration](CONFIGURATION.md#client-profiles).
Preparation performs no installation, image pull, authentication or model task.
Execution flags below deliberately consume model usage.

Use `umask 077` and a fresh short absolute output directory outside every Git
worktree, with an existing parent; the case socket must fit 103 bytes. Each case
gets independent source/state/configuration, graph, request UUID and preservation
baseline. Previously attempted state is refused. Failed, inconclusive or
short-running cases require a freshly prepared directory, never automatic retry.
A lost start reply retains its original request UUID.

Keep raw transcripts, databases, invocations, host/engine identities, cursors,
source snapshots, artifact/provenance/check reports and original results outside
Git; output can expose account details. The ignored `.ai-orchestrator/compatibility/`
directory is suitable. Commit only reusable procedures and sanitized fixtures.

All cases must preserve source branch/HEAD, index, staged/working/untracked bytes,
retain applicable unrelated process/container controls and stop their supervisors.
Cleanup uncertainty is a blocked gate: never signal journal PIDs, adopt scopes,
waive holds or relabel failures. Inspect any `supervisor_left_running` result and
request stop with that case's configuration.

For graph, mixed, manual, release and planning drivers, replace
`--run-real-clients` with `--verify-only` to audit saved evidence without starting a supervisor/client/engine.
Audits write separate receipts and preserve original results. Exit 0 establishes
only that case; missing evidence fails. Legacy per-case `phase*_complete` flags
remain false and do not certify the full acceptance set.

## Native-profile rejection audit

```sh
python -m scripts.prepare_cli_acceptance \
  --executable "$(command -v codex)" \
  --output-dir /private/tmp/ao-native --check-cli-gate
```

This creates a disposable dirty repository, explicit profile and coding/cancellation
specifications; only `codex --version` runs. `--check-cli-gate` additionally starts
a production supervisor and requires exit 4 before allocating runs, attempts,
sessions or workspaces under the unchanged default cleanup requirement.
It records CLI output, counts, source preservation and shutdown. Omitting the flag
only prepares fixtures. Preparer exits: 1 failure, 2 blocked prerequisites, 0
preparation success; none alone establishes real execution acceptance.

Retain `preflight.json`, `result.json`, `config.toml`, `source-before.json`, source,
specifications and optional `cli-gate.json`/CLI captures. `source_snapshot` in the
preparer reproduces the complete preservation baseline.

## Graph acceptance

```sh
umask 077
python -m scripts.prepare_graph_acceptance \
  --config /private/path/codex.toml --output-dir /private/tmp/ao-graph
python -m scripts.run_graph_acceptance \
  --case-dir /private/tmp/ao-graph/concurrent --run-real-clients
```

Repeat execution and offline audit for `concurrent`, `conflict` and `cancellation`.
Graphs require verified cleanup, two sessions, 180 active seconds/task, a 2 MiB
transcript cap and predefined exact artifact rules/ten-second checks. Concurrent
and cancellation sources are dirty; conflict starts clean.

| Case | Required evidence |
|---|---|
| `concurrent` | Two distinct attempts/PTYs/client sessions/workspaces/containers and live identity/heartbeat tools in separate process sessions; both containers running in one engine response; observer detach/reconnect with increasing cursors, unchanged identities and later progress |
| Handoff/integration | Disjoint `left.py`/`right.py` edits and exact `19\n`/`23\n` outputs; consumer receives only declared digest-matching snapshots after producer acceptance and emits `19 + 23 = 42\ncafé\n`; every workspace uses the run base; serial left/right/summary integration and combined checks verify the final commit/tree |
| `conflict` | Both different `shared.txt` edits accepted; conflict preserves task results/checkpoint/unmerged state and unapplied inventory; combined checks skipped and aggregate success forbidden |
| `cancellation` | Both live tool handshakes precede cancellation; terminal within twelve seconds, before tool expiry; per-attempt group/descriptor/container cleanup verified |

Capacity settings or mixed logs cannot prove overlap. Guest tool timestamps stay
in their own clock domain. Retain `overlap-containers.json`, invocations, transcripts,
CLI captures, final inspection, SQLite state, reports and baselines. The deterministic
uncertain-cleanup pool tests establish refusal behavior separately from real tool
cleanup.

## Mixed-client acceptance

Use one configuration containing the registered Codex/Claude print profiles,
one engine/socket and separate existing login volumes. Default profile names are
`codex-linux`/`claude-linux`; override the preparer's `--codex`/`--claude` as needed.

```sh
python -m scripts.prepare_mixed_acceptance \
  --config /private/path/mixed.toml --output-dir /private/tmp/ao-mixed
python -m scripts.run_mixed_acceptance \
  --case-dir /private/tmp/ao-mixed/concurrent --run-real-clients
```

Run/audit `concurrent`, `routing`, `conflict` and `cancellation`. The graph criteria
above apply, with these distinctions:

- `concurrent` pins Codex left, Claude right and Codex consumer. Claude uses only
  Read/Edit/Write; Codex's bounded tool provides the observation window.
- `routing` alternates first-preferred candidates and requires both eligible,
  first selected, matching launched adapter/profile/version and recorded reasons.
- Overlap requires submitted live sessions, exact images/owner labels/mounts and
  one engine response showing both running. Early completion before overlap or
  reconnect is inconclusive. Record host/engine identity, bases, routing and exact
  producer/artifact/input bindings. Concurrent/routing/cancellation preserve dirty
  source state; cancellation must complete within twelve seconds.

File-only Claude graph cancellation does not prove shell-tool cleanup. Run both
separate diagnostic Bash variants, each with fresh state:

```sh
python -m scripts.probe_container_claude --config /private/path/mixed.toml \
  --case cancellation --output-dir /private/tmp/ao-claude-cancel --run-real
python -m scripts.probe_container_claude --config /private/path/mixed.toml \
  --case forced --output-dir /private/tmp/ao-claude-forced --run-real
```

Require live client/tool identities, forced live-child death through its protected
handle, heartbeat continuing before scope removal and stopped afterward, bounded
removal/engine-confirmed absence, and surviving unrelated host/container controls.
Client exit, expired tools and graph success cannot substitute for those proofs.

## Supervised acceptance

Combine `codex-linux`, `claude-linux` and `claude-supervised` profiles in one private
configuration. See the [mode's limits](CLAUDE_INTERACTIVE.md).

```sh
python -m scripts.prepare_manual_acceptance --config /private/path/mixed.toml \
  --output-dir /private/tmp/ao-manual
python -m scripts.run_manual_acceptance \
  --case-dir /private/tmp/ao-manual/concurrent --run-real-clients
```

Run/audit `concurrent` and `cancellation`. Completion must prove exclusive input
ownership (competitor rejected without echo/delivery), claim release on disconnect,
same pending request/session after observer reconnect, increasing cursors, retained
capacity, independent Codex completion during the wait and blocked dependents.
The final artifact, dependent handoff and combined result are independently checked.

After inspecting the live terminal and private `awaiting-operator.json`, provide
a regular mode-0600 `operator.json` containing only the exact request/action:

```json
{"request":"EXACT_CURRENT_REQUEST_UUID","action":"approve-once"}
```

Use `trust-workspace`/`deny` for trust views and `confirm_completion` for the idle
turn. No trust/write approval is automatic. The file is consumed once before
delivery; never recreate it after uncertainty. Symlinks, public/oversized files,
stale selectors and unknown actions fail. Informational screens grant no tools.

Completion intent precedes a separate claimed `exit`; a second exit prompt gets
a new request. Require clean exit zero, stopped writer, removed scope, exact
artifact/check/handoff evidence and durable operator/cursor history. Cancellation
grants no file approval: cancel with an input attachment still claiming the request
and verify bounded cleanup.

The operator window defaults to two hours; `--operator-timeout-seconds` accepts
60–43200 seconds without changing task/control-I/O limits. Quiet reconnect uses a
durable `wait` observation without client input; write approval is presented only
after independent progress is verified. These cases establish neither resume nor
native cleanup/recovery on additional platforms.

## Crash recovery acceptance

```sh
python -m unittest discover -s tests -p test_recovery_acceptance.py -v
```

Fixture cases kill a real supervisor during admission, submitted execution, claimed
input, integration and combined checks, then restart it. Require no relaunch/input
replay, unchanged source and a surviving unrelated process. Admission can reconcile
and accept a fresh explicit run; lost native/check/integration cases
[remain fenced](ARCHITECTURE.md#startup-recovery-inventory).
`AI_ORCHESTRATOR_NATIVE_CHECKS=1` adds death during a real sandboxed check.
[Container test variables](PROCESS_CONTAINMENT.md#verification) add a real-engine
case requiring all holds cleared and fresh submission success. These are fault
injections with fixture clients, not model/protocol evidence.

## Release acceptance

Prepare a directory for each registered client (`codex-linux`, `claude-linux`):

```sh
python -m scripts.prepare_release_acceptance --config /private/path/mixed.toml \
  --client codex-linux --output-dir /private/tmp/ao-release
python -m scripts.run_release_acceptance \
  --case-dir /private/tmp/ao-release/crash --run-real-clients
```

Run/audit `crash`, `limit` and `maintenance` per client; no operator input is needed.

| Case | Pass criterion |
|---|---|
| `crash` | Kill supervisor after submission; restart removes exact container, replays nothing, clears holds, marks lost run interrupted and permits a successful fresh explicit run |
| `limit` | 30-second active deadline interrupts once with `active_deadline`, no retry or surviving container; Codex runs a synchronous 60-second Python sleep, Claude uses separate file writes |
| `maintenance` | Successful run rotates under a 512-byte cap; safe replay, plain/transcript exports, preview and explicit cleanup verify |

Rehearse the driver without model usage or logins using real-engine fixture opt-ins:

```sh
python -m unittest discover -s tests -p test_release_acceptance.py -v
```

## Planning and synthesis acceptance

Use one registered container profile per preparation, repeating for each configuration:

```sh
python -m scripts.prepare_planning_acceptance --config /private/path/mixed.toml \
  --client codex-linux --output-dir /private/tmp/ao-planning
python -m scripts.run_planning_acceptance \
  --case-dir /private/tmp/ao-planning/review --run-real-clients
```

Run/audit `review`, `validated`, `reject`, `cancel-planner`, `cancel-synthesis`,
`partial` and `graph`. Preparation launches no clients and writes no accepted
proposal. The planner chooses task keys; the driver checks two independent outputs
and a consumer with exact bindings before deciding the saved ID/revision/digest.
`validated` alone authorizes automatic acceptance in the original goal.

Require live planner detach, saved-review reconnect, two observed worker containers,
digest-matching handoffs, integrated exact outputs, combined checks and synthesis
citing the final checkpoint. `reject` launches no workers; role cancellations must
settle within twelve seconds. `partial` uses a user-defined failing worker check
and requires failed execution with labelled partial synthesis. `graph` invokes no
AI roles. Missing observation windows are inconclusive and require fresh cases.

Retain original proposals, inspections, invocations, engine observations, role
provenance, budgets, usage availability and result/audit receipts privately.
Source preservation, removed owned containers and surviving unrelated process and
container controls are mandatory. Offline `--verify-only` checks saved evidence
without launching a service, model or engine; it never upgrades a failed result.

`test_planning_acceptance.py` rehearses the driver with opt-in scripted containers.
Malformed/authority attacks and crash windows use `test_planning_persistence.py`,
`test_planner_execution.py`, `test_planned_run.py`, `test_planning_cli.py` and
`test_synthesis.py`. These are deterministic injection, separate from real-client
proof. Goal acceptance covers registered Codex exec, Claude print and supervised
Claude roles. Supervised roles use the operator-gated procedure:

```sh
python -m scripts.prepare_supervised_planning_acceptance \
  --config /private/path/mixed.toml --output-dir /private/tmp/ao-role-manual
python -m scripts.run_supervised_planning_acceptance \
  --case-dir /private/tmp/ao-role-manual/review --run-real-clients
```

These cases use Codex workers with supervised Claude planner/synthesis roles.
Use the exact private `operator.json` decisions described above; no trust/write
approval or completion intent is automatic. `awaiting-operator.json` identifies
its role, session, request and declared artifact. `--verify-only` audits saved
operator receipts and the ordinary planning evidence without launching clients.

## Acceptance scope

The complete set includes all graph, mixed, supervised, release, planning and
separate Claude-tool cases, the native refusal audit and deterministic regressions.
Each new host, image, build or policy needs its own evidence before registration.

| Scenario | Procedure |
|---|---|
| Overlap, handoffs, observer reconnect | Graph, mixed and planning |
| Conflicts, combined checks, cancellation/tools | Graph, mixed and Claude diagnostics |
| Approval, manual control, claimed waits | Supervised |
| Unsupported policies | Native refusal plus independent profile/check-policy tests |
| Supervisor crash, uncertain effects, limits, retention, export/cleanup | Release and injected recovery |
| Goal review, validated acceptance, role cancellation, partial synthesis | Planning |
| Unknown prompts, ambiguous completion, backpressure, disk faults | Deterministic backend/pool/retention injection; not reliably inducible with real clients |

Fixture results never replace real permission, containment or live-session proof.
