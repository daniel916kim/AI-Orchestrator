# Codex compatibility

The production adapter runs one-shot `codex exec --json` through an owned PTY.
Configuration/version strings cannot extend this registered boundary.

## Registered configuration

| Field | Required value |
|---|---|
| Client / host | `codex-cli 0.179.0-alpha.5.1`; macOS 26.3 arm64 |
| Image | `sha256:7f96df7a00fe7258f919fe345cf880fc52160271ebf0d8c69e9923b56482184f` |
| Guest executables | `/usr/local/bin/codex`, `/usr/local/bin/python3` |
| Authentication / sandbox | Existing `codex`-layout volume; nested sandbox `true` |
| Terminal / policy | Owned 24×80 PTY, `TERM=dumb`; `workspace-write`, `on-request`, no extra arguments |

Use the [profile](../examples/orchestrator-container.toml) and
[image/login guide](PROCESS_CONTAINMENT.md#codex-image-and-login-setup).
The complete matching package/helpers are required; dispatch never installs,
pulls or copies authentication. Guest version verification occurs in an owned
scope. Native protocol compatibility does not establish forced tool cleanup;
that requirement remains blocked natively and separately enforced by containers.

## Invocation and input

Explicit argv, without shell interpolation:

```text
<configured-codex> -a on-request exec
  --ignore-user-config --ephemeral --no-subagents
  --sandbox workspace-write --json --color never
  -o <attempt-repository>/<reserved-final-message>
  <one multiline UTF-8 prompt argument>
```

Stdin task framing, live conversation/approval, continuation and resume are
unsupported; exec rejects human approval requests. Answer questions and TUI help
cannot enable input. Ignoring user config/using ephemeral mode does not isolate
authentication or all runtime/rule/skill accesses. Strict repository-only reads
and tool network denial remain rejected; a checkout is not a sandbox.

## Protocol interpretation

Expect `thread.started`, `turn.started`, ordered `item.*`, `turn.completed` with
usage, then process exit. Parse complete JSONL from merged stdout/stderr;
plain diagnostics and prompt/completion-like answer text remain content.
Validate session/item order and command outcomes. Unknown, malformed, duplicate,
contradictory, truncated or oversized evidence makes completion permanently
ambiguous, even if later bytes resemble success.

Bounds: 1 MiB/record, 4096 tracked items, 256-character identifiers. Recognized
record extensions are allowed, explicit errors/unsupported types are not. After
fatal parsing, discard parser input while transport keeps draining/capturing.
Confirmation waits for EOF; acceptance additionally requires submitted work,
exit/cleanup, the reserved regular final-message file and independent artifacts/
checks. A completed turn and exit zero cannot override a failed tool command.
Only reported token/cache/reasoning counters are retained; missing usage/cost
stays unknown.

## Ownership and cancellation

Tools can escape native groups/sessions. Registered attempts require full
[scope removal and same-engine absence](PROCESS_CONTAINMENT.md#owned-container-boundary)
plus local cleanup, independently of Docker attach exit. Engine/ownership/removal
uncertainty blocks replacement. Saved PIDs are not signalling authority;
cancellation cannot authorize an automatic retry.

## Reproduction

Deliberately use existing login and fresh private output directories:

```sh
python -m scripts.probe_codex_compatibility \
  --executable "$(command -v codex)" \
  --output-dir /private/tmp/new-codex --repeat 3 --timeout 90
python -m scripts.probe_container_codex --config /private/path/codex.toml \
  --output-dir /private/tmp/new-container-codex --run-real
```

The native artifact probe establishes protocol behavior, not containment. Its
`--case cancellation --timeout 60` variant observes a bounded tool that records
identity and self-expires after 15 seconds; cancellation follows the handshake.
`cancellation-forced` is rejected before state creation because native out-of-group
containment is unverified. Recorded PIDs never authorize signals.

Probes preserve invocation/transcript/artifact evidence, stop on failure and never
retry uncertain work. Keep originals outside Git. Sanitized
[`codex_exec_*.jsonl` fixtures](../tests/fixtures/README.md#codex-structural-fixtures)
and `test_codex_adapter.py` provide deterministic parser checks; use the
[acceptance runbook](CLI_ACCEPTANCE.md) for production workflows.
