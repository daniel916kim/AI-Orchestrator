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

Single-task specifications, isolated worktrees, independent artifact/check
validation, and review reports are implemented. Real-client end-to-end acceptance
is blocked at Phase 2 Step 8. The [acceptance procedure](docs/CLI_ACCEPTANCE.md)
provides private disposable fixtures and a production-CLI gate audit; it does not
claim real acceptance has passed. Codex exec live input is unsupported, and forced cleanup
of out-of-group tool processes remains unresolved and blocked by default.

Container-backed execution now provides an independently owned Linux process
scope for tools that leave the PTY group. Controlled cleanup tests pass; the
[new Linux Codex profile](docs/PROCESS_CONTAINMENT.md#selected-implementation-and-current-evidence)
still requires its own reviewed image/version and real-client compatibility
before production submission is enabled. Native macOS compatibility is unchanged.
