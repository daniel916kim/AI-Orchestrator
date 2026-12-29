# Configuration and task specifications

Use the same explicit configuration/state selection for every [CLI command](CLI.md).
Configuration declares defaults and profiles; it cannot register new builds,
prove containment or grant permissions.

## Configuration files

`--config PATH` loads one TOML file, resolving relative paths from its directory.
`--state-dir PATH` overrides state. Without a file, defaults apply with no clients;
home configuration, `.env` and provider API credentials are not read.

| Setting | Default |
|---|---|
| `state_dir` | `.ai-orchestrator/` |
| `limits.max_sessions` | 2 |
| `limits.active_seconds_per_task` | 1800 seconds |
| `limits.transcript_bytes_per_session` | 104857600 combined raw/display bytes; zero retains no content |
| `terminal.rows`, `terminal.columns` | 24, 80 |

Unknown keys, malformed limits and unsupported policies fail. See
[example settings](../examples/orchestrator.toml) and [retention](ARCHITECTURE.md#transcript-retention-and-replay).

## Client profiles

`[[clients]]` specifies ID/name, executable, tested versions, capabilities and
permissions. Names are spec labels; IDs cannot be reused with changed settings.
Bare executable names resolve on selection. Omitted `adapter_kind` means Codex;
`claude`/`claude-interactive` select separate protocols.

| Profile | Example / exact compatibility |
|---|---|
| Codex exec | [TOML](../examples/orchestrator-container.toml), [registry](CODEX_COMPATIBILITY.md) |
| Claude print | [TOML](../examples/claude-container.toml), [registry](CLAUDE_COMPATIBILITY.md) |
| Supervised Claude | [TOML](../examples/claude-interactive-container.toml), [controls](CLAUDE_INTERACTIVE.md) |

Combine entries with unique IDs/names, one state directory and existing separate
login volumes. Mixed acceptance requires one engine/socket. The host executable
is Docker; guest CLI/Python paths belong to container settings. `credential_layout`
defaults to `codex`; Claude selects `claude`. See [image/login setup](PROCESS_CONTAINMENT.md#registered-profiles).
The native example does not establish default-required forced cleanup.

Declared, protocol and boundary capabilities remain distinct; unknown required
support fails. Runtime versions are checked before launch. Task `requirements`
request `live_input`, `resume`, `forced_cleanup`, `repository_only_reads`,
`deny_network` and, in v3, `usage`. Forced cleanup defaults true; disabling it
proves no cleanup and grants no arbitrary tool access. Editing requires
workspace-write. Dispatch neither installs/pulls nor copies/authenticates clients.

## Task and run specifications

`run start --spec PATH` reads regular nonsymlink UTF-8 JSON with strict keys,
versions and duplicate-key rejection:

| Version | Shape / example |
|---|---|
| 1 | Pinned single task; [task.json](../examples/task.json) |
| 2 | Pinned graph; [run-graph.json](../examples/run-graph.json) |
| 3 | Graph with optional selection; [run-routed.json](../examples/run-routed.json) |

`RunSpec.load(Path(...))` from `orchestration.submission` validates without
preparing workspaces or launching clients. Repository paths resolve from the
spec file. `repository` must name a Git worktree root, not a bare repository or
subdirectory; `base_revision` selects the committed run base.

Graphs declare `goal`, repository/base, execution defaults and ordered `tasks`.
Tasks require unique `key`, `brief`, nonempty `artifact_paths`; optional fields
include dependencies, `artifact_inputs`, rules/checks and execution overrides.
`combined_checks` validate integration. Cycles, unknown/undeclared dependencies,
unsafe paths and case-folded or ancestor/descendant collisions fail.

All tasks use `source_mode=run_base`: predecessor edits are never inherited.
Input bindings name `dependency`, exact producer `artifact`, and distinct
`input_path` beneath reserved `.ai-orchestrator-inputs/`. Outputs/check directories
cannot target Git/application metadata or the reserved final-message path.

Each named check supplies argv, optional relative `cwd` (default `.`), positive
timeout and expected exit (default 0); [host restrictions](CHECK_EXECUTION.md) apply.
Final text cannot add commands. `artifact_rules` uniquely bind declared paths to
exact UTF-8 `expected_text`, lowercase `expected_sha256` and/or `max_bytes`
(default 16 MiB). Presence/type/size alone does not prove meaningful correctness.

Bounds: 128 KiB incoming/normalized document; 64 tasks; 256 edges; 64 artifacts,
checks or inputs/task; 64 combined checks; 64 ASCII characters/key. Composed briefs
must fit the client's 32 KiB invocation limit.

## Planning contracts

Goal specifications use version 4 through `run start --spec` or
`orchestration.planning.load_goal`. See [goal.json](../examples/goal.json)
and [proposal.json](../examples/proposal.json). Parsing creates no state or sessions.

Goals authorize repository/base, ordered `allowed_profiles`, requirements, run
limits, named check definitions and required/combined check references. `planner`
and optional `synthesis` each specify an allowed profile and active-time budget
(default: the worker limit). `acceptance_mode` defaults to `review`; `validated`
must be explicit. Normalization resolves the commit and freezes a digest-bound
authority envelope, including the maximum active time across all roles/workers.

`planning_limits` can lower the 64-task, 256-edge, 128 KiB proposal/graph/role
artifact ceilings and 32 KiB context/composed-brief bounds. Strings are limited
to 32 KiB and JSON nesting to 16. A proposal uses schema version 1 and supplies only task keys,
briefs, outputs, dependencies, artifact bindings, profile preferences and named
check references. Required checks are inherited; generated commands or policy
settings are rejected. The proposal example illustrates the schema; it is never
substituted for a planner artifact during acceptance. Structural validity does not
establish goal adequacy.
`context` contains explicitly selected text excerpts, framed as untrusted input
with saved reference/digest provenance; configuration and transcripts are not collected.

## Client selection

V1/v2 pin `client_profile`. V3 can omit the pin and use ordered `client_candidates`;
omitted/empty lists use configuration order. Named candidates must exist, and
selection chooses the first eligible resolved profile or rejects admission.

Tasks inherit run defaults. Task candidates replace an inherited pin unless a
local pin is supplied; local pins win. Time/transcript overrides inherit
independently, while session capacity belongs to the run. A usage requirement
needs reliable client observations.

Selection commits before attempts/workspaces. Capacity cannot change it; later
runtime drift fails that attempt without switching clients. Repeated start IDs
retain their normalized spec/decision. See [admission](EXECUTION.md#admission-and-dispatch).

## Local state and library access

`load_config(Path(...))` creates no state; writable `Database(config.state_dir)`
initializes/migrates it, and `Store(database)` provides repositories. Selection
resolves executables. [Persistence](ARCHITECTURE.md#persistent-records-and-files)
owns private permissions, schema compatibility and transaction/thread rules.
