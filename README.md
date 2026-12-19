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

The current CLI supports help/version. Library foundations now include Codex
preflight, an incremental Codex exec adapter, and
[single-task specifications](examples/task.json) with isolated worktree
preparation. The asynchronous library backend now collects durable execution
evidence. Independent artifact/check validation now produces review reports and
transactional acceptance. A detached supervisor now provides private IPC, durable
start deduplication, and event replay across reconnects. User-facing run commands
are the next step.
