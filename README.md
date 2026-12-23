# AI Orchestrator

AI Orchestrator is designed to coordinate multiple AI command-line agents from a
single local interface. Give it a goal, and a coordinator breaks the work into
tasks, assigns agents, manages dependencies, and brings their results together.

Agents connect through pseudoterminals (PTYs), allowing the orchestrator to work
with CLI clients such as Codex and Claude. Independent tasks run concurrently,
while tasks that depend on earlier results wait for those results to become
available. Each agent receives a focused brief and relevant files and artifacts.

For coding work, agents operate in separate Git worktrees. The coordinator
integrates their changes, surfaces conflicts, and checks the combined result
before presenting it for review.

Users can follow progress, inspect terminal output, respond to clarification or
approval requests, and cancel tasks. A background supervisor keeps sessions
running when the interface closes, while persistent history records task
outcomes, artifacts, and interruptions to support recovery.

See [Architecture](docs/ARCHITECTURE.md) for design decisions and current
implementation status, and [Development](DEVELOPMENT.md) for setup and checks.

The CLI now provides `run start/list/inspect/attach/cancel` and
`supervisor start/status/stop`. A detached supervisor owns execution, private IPC,
durable start deduplication, and event replay across reconnects. Attachment is
read-only by default; closing it does not cancel work. Saved history remains
inspectable offline. See [command usage](DEVELOPMENT.md#run-commands-and-controlled-attachment).

Single-task specifications, isolated workspaces, independent artifact/check
validation, and review reports are implemented. Phase 2 real-client acceptance
passed for the registered Linux Codex container image on the tested macOS host:
real coding, live detach/reconnect, graceful cancellation and forced-client-death
cleanup. See [acceptance results and limits](docs/CLI_ACCEPTANCE.md#verified-production-cli-results-2026-12-20).

The [Linux Codex profile](docs/PROCESS_CONTAINMENT.md) requires the exact verified
local image/version, explicit Docker socket and client-managed login volume.
Container attempts use self-contained Git checkouts; native attempts use linked
worktrees. Native macOS Codex tool cleanup remains UNKNOWN and blocked by the
default cleanup requirement. Codex exec live input and resume remain unsupported.
Phase 3 graph submission, scheduling, concurrent sessions, verified artifact
handoffs, serialized integration, combined checks and durable reports are
implemented with deterministic fake-client tests. Submit version-1 tasks or
version-2 graphs with `run start --spec PATH`. Graph start acknowledges durable
admission; inspect/attach show subsequent launch and validation progress.
Use `run attach RUN_ID --task KEY` to filter events, and
`--input --request REQUEST_UUID` to answer an exact supported request.
Phase 3 real acceptance passed on 2026-12-21 for the registered container image
on macOS 26.3 arm64: overlapping sessions, live reconnect, verified dependent
artifacts, combined validation, conflict reporting and two-session cancellation.
Source branches, index entries and dirty files were preserved. See
[the exact evidence and opt-in procedure](docs/CLI_ACCEPTANCE.md#phase-3-opt-in-graph-acceptance).
See [graph CLI usage](DEVELOPMENT.md#phase-3-graph-cli-observation-and-control-step-7).
Automatic recovery remains future work.

Phase 4 step 3 adds the Claude print adapter behind a shared registry. Profiles
select `adapter_kind = "codex"` or `"claude"`; existing configurations default to
Codex. The [Claude profile](examples/claude-container.toml) retains its independently
verified container/version gates. See [protocol behavior and limits](docs/CLAUDE_COMPATIBILITY.md#phase-4-step-3-shared-registry-and-production-parser).
Phase 4 step 4 adds opt-in deterministic capability routing in version-3 graphs.
Use an ordered `client_candidates` array or pin a task with `client_profile`.
Selection evidence is persisted before dispatch; runtime changes fail the selected
attempt without fallback. See [routing configuration](DEVELOPMENT.md#deterministic-client-assignment-phase-4-step-4)
and the [mixed routing example](examples/run-routed.json).
Phase 4 step 5 adds durable backend inspection requests, exclusive input claims,
and delivery journaling for verified manual modes. Current Codex exec and Claude
print profiles still disable live input. Step 6 exposes client-labelled history,
intervention counts, versioned IPC inspection controls and reports. Attachments
remain read-only by default. Step 7 adds opt-in production mixed-client acceptance
fixtures for pinned/routed graphs, reconnect, conflicts and cancellation. Real
mixed-client acceptance passed on 2026-12-23 for the registered images on macOS
26.3 arm64: pinned/routed graphs, verified handoffs, combined validation, live
reconnect, conflicts and two-client cancellation. Separate Claude real-tool
cancellation and forced-death cleanup diagnostics passed. The required
manual-input gate remains blocked by both registered production modes. Phase 4 stays open.
See [the procedure and gates](docs/CLI_ACCEPTANCE.md#phase-4-opt-in-mixed-client-acceptance)
and [inspection semantics](DEVELOPMENT.md#durable-inspection-and-manual-control-phase-4-step-5).

See [inspection CLI controls](DEVELOPMENT.md#inspection-cli-ipc-and-reports-phase-4-step-6)
for exact-request actions and uncertain-delivery semantics.
