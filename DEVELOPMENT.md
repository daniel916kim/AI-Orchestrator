# Development

See [Architecture](docs/ARCHITECTURE.md) for component responsibilities, execution
semantics, and the distinction between the target design and current probes.

Use Python 3.12 or newer on macOS or Linux. The `.python-version` file selects
3.12 for tools that support it; pip does not install Python or read that file.

Run these commands from the repository root:

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
ai-orchestrator --help
```

The requirements file installs the local package in editable mode, so source
changes are immediately available without reinstalling it. The current CLI
supports help and version output; agent execution is not implemented yet.

`pyproject.toml` contains package metadata, runtime dependency declarations, the
build configuration, and tool settings. `requirements.txt` installs the project
and pins the development tools. Build and transitive dependencies are not fully
locked by this file.

When adding a runtime dependency, declare it in `pyproject.toml`. When adding or
updating a development tool, edit `requirements.txt`. Then rerun the install
command and appropriate checks.

```sh
python -m unittest discover -s tests -v
ruff check --no-cache .
ruff format --check --no-cache .
mypy --cache-dir=/dev/null
python -m pip check
python -m ai_orchestrator --version
```

These check commands avoid creating Ruff and mypy cache folders. Automated
behavior tests use a deterministic fake terminal client with temporary artifact
directories and bounded execution; no AI clients or credentials are required.
See [the fixture protocol and scenarios](tests/fixtures/README.md). Tests cover
both pipe-based fixture behavior and actual PTY mechanics on macOS: terminal
sizing, input waits, output capture, backpressure, cancellation, and cleanup.
Domain tests additionally cover acceptance rules, ownership, capability checks,
input resolution, active-time accounting, and strict event serialization without
running clients or touching application state. Linux is not yet verified.

To type-check the fixture and tests as well as application code:

```sh
mypy --cache-dir=/dev/null src/ai_orchestrator tests scripts
```

## PTY development spike

The separate harness launches one explicitly configured client with an argument
list and no shell. It gives the client a controlling terminal, configurable size,
and the inherited environment/login setup. Initially, input echo and output
newline translation are disabled; canonical input remains enabled. A client can
subsequently change its terminal settings. The application CLI still supports
only help/version.

For a fake-client smoke check, activate the development environment and run from
the repository root:

```sh
spike_dir=$(mktemp -d)
python scripts/codex_pty_spike.py \
  --executable "$VIRTUAL_ENV/bin/python" \
  --cwd "$spike_dir" --output-dir "$spike_dir/logs" \
  --rows 24 --columns 80 --timeout 60 --transcript-cap 1048576 \
  -- "$PWD/tests/fixtures/fake_terminal_client.py" \
  --scenario input-wait --artifact-dir "$spike_dir/artifacts"
```

The output directory must be new and its parent must exist. At `ready`, enter
`/submit TASK example task`. At `input_request`, enter `/observe input-wait`,
then `RESPOND example answer`. The fixture writes its artifact, emits completion,
and exits. Use `--scenario persistent` to inspect a live session after turn
completion; enter `QUIT` to exit that fixture normally.

| Operator command | Action |
|---|---|
| `/submit TEXT` | Send `TEXT` plus newline; record submission sent without content |
| `/observe NAME` | Record an explicit operator observation |
| `/resize ROWS COLS` | Change terminal size |
| `/cancel` or `/quit` | Cancel and clean up the owned group |
| Any other line | Send to the client without logging input content |

Observation names are `submission`, `input-wait`, `turn-complete`, and
`artifact-validated`. These are operator attestations. Inspect artifacts and
applicable checks before recording validation. The harness does not parse client
prompts or infer task success from silence, process exit, or artifact existence.
The timeout is total wall-clock time, including input waits; active-time
accounting comes later. Operator input is line based, limited to 4095 bytes per
line. Input EOF stops forwarding input while capture continues to the deadline.

The harness creates a private directory (0700) and files (0600), possibly further
restricted by umask:

- `raw.bin`: Original PTY bytes, capped by `--transcript-cap` (default 100 MiB).
  After truncation the harness continues draining output to avoid blocking clients.
- `display.txt`: Incrementally decoded text with terminal controls escaped, also
  used for console display. Its size is bounded by ten times the raw cap plus a
  decoder tail. Never replay `raw.bin` directly to a terminal.
- `events.jsonl`: Ordered lifecycle/process metadata, signal actions, truncation,
  and operator observations. Lifecycle events survive output truncation.

Input content is not logged. A client can change terminal echo or print secrets
into its output, so treat all transcripts as sensitive. Full transcript rotation
is deferred.

Cleanup sends SIGINT then SIGTERM with bounded waits (`--grace`, default 1.5
seconds per stage), force-kills/reaps the direct client if necessary, and kills
the remaining owned group. A small group-leader helper reserves the group identity
until cleanup, and the harness reaps it before closing descriptors. Descendants
that deliberately move to another process group/session are outside this spike's
cleanup guarantee. The process group is not a filesystem or network sandbox.
Closing the harness cancels work; detach/reconnect belongs to Phase 2.

Exit codes: 124 for deadline expiry, 130 for operator cancellation or Ctrl-C, 127
for a reported client launch failure, and 2 for harness configuration/input errors.
Otherwise the harness returns the client process status, which does not establish
task acceptance.

The [Codex compatibility report](docs/CODEX_COMPATIBILITY.md) records the Step 3
real-client findings, supported invocation, evidence, and open capability limits.
The tested exec mode provides structured completion under the PTY, but rejects
human approval requests; full interactive input and forced tool-process cleanup
remain unresolved. No production adapter is implemented yet.

To explicitly repeat the bounded real-client artifact checks:

```sh
python -m scripts.probe_codex_compatibility \
  --executable "$(command -v codex)" \
  --output-dir /private/tmp/my-new-codex-probe --repeat 3 --timeout 90
```

Choose a new evidence directory. This uses the existing client login and service
connection and creates disposable repositories under that directory. It preserves
on-request approvals and workspace-write sandboxing, does not answer prompts, and
stops on the first failed case without retrying. Real probes are opt-in and never
run as part of automated tests. The surrounding execution environment must permit
the client to initialize its own runtime and connect to its service. Keep raw
evidence outside Git and follow the report's limitations before using another
client version or policy.

## Building

To build a wheel:

```sh
python -m pip wheel --no-deps --wheel-dir dist .
```

The build backend and its dependencies are installed into a temporary isolated
environment automatically. Keep `.venv/`, `dist/`, and generated runtime files
out of Git. No `.env` file or provider API credentials are needed.
