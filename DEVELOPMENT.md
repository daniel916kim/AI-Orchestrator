# Development

This guide covers setup, checks, builds and contribution conventions. Use the
[reference map](#reference-map) for configuration, CLI usage and engine details.

## Setup

Use Python 3.12 or newer. Core development tests run on macOS and Linux;
production client support is narrower. Check the
[supported configurations](docs/ARCHITECTURE.md#scope-and-defaults) before running
real clients. `.python-version` selects 3.12 for tools that support it; pip does
not install Python or read that file.

From the repository root:

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
ai-orchestrator --help
```

The requirements file installs the package in editable mode and pins the
available development tools. Source edits take effect without reinstalling.
Build and transitive dependencies are not fully locked. Clients manage their own
authentication; development setup needs no provider API credentials or `.env` file.

For execution, configure a registered profile using the
[configuration guide](docs/CONFIGURATION.md#client-profiles) and
[container setup](docs/PROCESS_CONTAINMENT.md#registered-profiles). Installing the
Python package does not install clients, pull images or create logins.

## Checks

Run from the activated environment:

```sh
python -m unittest discover -s tests -v
ruff check --no-cache .
ruff format --check --no-cache .
mypy --cache-dir=/dev/null
mypy --cache-dir=/dev/null src/ai_orchestrator tests scripts
python -m pip check
python -m ai_orchestrator --help
python -m ai_orchestrator --version
```

Ruff and mypy cache output is disabled by these commands. The default suite uses
deterministic adapters and temporary state; it submits no real AI tasks and needs
no client credentials. PTY and Unix-socket tests require an environment permitting
those local operations. A sandbox-induced skip does not verify that integration.
See [fixture protocols and the manual PTY harness](tests/fixtures/README.md).

Run a focused module while changing one area, for example:

```sh
python -m unittest discover -s tests -p test_pool.py -v
```

Native policy and real-engine fixture checks are opt-in. Their prerequisites and
commands are in [check execution](docs/CHECK_EXECUTION.md#verification) and
[containment verification](docs/PROCESS_CONTAINMENT.md#verification). Optional
client-version/sandbox-helper checks do not submit model tasks.

Real-client probes and acceptance are separate deliberate operations using
existing authentication and private disposable repositories. Follow the
[acceptance runbook](docs/CLI_ACCEPTANCE.md); preparation alone is not acceptance.
The planning drivers prepare bounded goals and audit exact proposals, handoffs and
synthesis through the production CLI. Keep original failed evidence and distinguish
deterministic injection from real client/platform support.

## Source layout

| Location | Responsibility |
|---|---|
| `src/ai_orchestrator/domain/` | Immutable records, state transitions, events and timing |
| `src/ai_orchestrator/adapters/` | Registered client protocols, invocation and capability selection |
| `src/ai_orchestrator/transport/` | PTYs, live process/container ownership and transcript retention |
| `src/ai_orchestrator/storage/` | SQLite migrations, transactional repositories and offline history |
| `src/ai_orchestrator/orchestration/` | Admission, scheduling, execution, validation, recovery and maintenance |
| `src/ai_orchestrator/cli.py`, `attachment.py` | Commands, IPC requests and escaped presentation |
| `tests/`, `tests/fixtures/` | Deterministic regressions and trusted test adapters |
| `scripts/` | Opt-in probes and disposable acceptance tooling |

## Making changes

Keep client parsing in adapters, terminal mechanics in transport and scheduling
policy independent of the CLI. Follow the existing typed interfaces and validate
external data at their boundaries. See [execution contracts](docs/EXECUTION.md)
for admission, thread ownership, validation and integration responsibilities.

Use one SQLite connection per thread and keep external I/O outside write
transactions. Add versioned migrations rather than editing existing migrations;
preserve older read-only history. Persist state transitions and associated events
atomically. Test lifecycle changes with deterministic failure cases and retain
ownership/cancellation fences across late callbacks.

Declare runtime dependencies in `pyproject.toml` and development tools in
`requirements.txt`. After dependency changes, reinstall and check consistency.
Use focused checks during iteration and the full relevant regression suite before
finishing. Supporting a new client build, host, image or permission policy also
requires the separate compatibility/acceptance procedures.

## Building

```sh
python -m pip wheel --no-deps --wheel-dir dist .
```

The build backend and its dependencies are installed into a temporary isolated
environment automatically. Keep environments, build output, generated runtime
files, authentication and private application state out of Git.

## Reference map

| Topic | Reference |
|---|---|
| Components, lifecycle, recovery and operating limits | [Architecture](docs/ARCHITECTURE.md) |
| TOML, client profiles, JSON task/graph formats and inheritance | [Configuration](docs/CONFIGURATION.md) |
| Submission, observation, input, recovery, export and cleanup commands | [CLI usage](docs/CLI.md) |
| Admission, backend handles, validation, handoffs and integration | [Execution contracts](docs/EXECUTION.md) |
| IPC methods, versions, bounds and errors | [Supervisor IPC](docs/SUPERVISOR_IPC.md) |
| Client protocols and restrictions | [Codex](docs/CODEX_COMPATIBILITY.md), [Claude print](docs/CLAUDE_COMPATIBILITY.md), [supervised Claude](docs/CLAUDE_INTERACTIVE.md) |
| Process boundaries and project-check isolation | [Containment](docs/PROCESS_CONTAINMENT.md), [check execution](docs/CHECK_EXECUTION.md) |
| Manual fixture interaction and opt-in procedures | [Fixture guide](tests/fixtures/README.md), [acceptance runbook](docs/CLI_ACCEPTANCE.md) |

## Documentation maintenance

Keep reference docs focused on current behavior, supported configurations,
limitations and reproducible commands. Update the owning reference in place and
link to it instead of repeating the explanation in this guide. Keep this file
focused on the development workflow.

Put execution histories, dated validation results, test counts, private paths,
checkpoint hashes and investigation notes in the ignored `plans/archive/`
directory. Keep phase progress in local plans and verification summaries in review
notes. Raw captures, databases, transcripts and credentials stay outside Git.
