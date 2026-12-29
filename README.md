# AI Orchestrator

AI Orchestrator is a local application for coordinating AI command-line agents,
such as Codex and Claude, on coding projects. It organizes work into tasks,
assigns agents, manages dependencies, and brings their results together.

Independent tasks run concurrently in isolated Git workspaces. Tasks that depend
on earlier results receive verified artifacts from those tasks. The orchestrator
integrates changes and checks the combined result before presenting it for review.

Users can follow progress, inspect agent output, respond to supported requests,
and cancel work through a command-line interface. A background supervisor keeps
sessions running when the interface closes, while persistent history preserves
outputs, decisions, and results for later inspection. A run can be exported for
offline inspection, and its stored content deleted by explicit selection.

Runs accept explicit task graphs or optional bounded goals with proposal review
and synthesis. Registered Codex and Claude container profiles target macOS 26.3
arm64. See [supported configurations](docs/ARCHITECTURE.md#scope-and-defaults)
and [recovery limitations](docs/ARCHITECTURE.md#startup-recovery-inventory).
