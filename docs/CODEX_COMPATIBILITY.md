# Codex compatibility

The production Codex adapter supports bounded one-shot `codex exec --json`
tasks through the shared owned PTY. Support is restricted to the registered
build, host, invocation and execution boundary. A version string or user-declared
capability cannot register another configuration.

## Registered configuration

| Field | Required value |
|---|---|
| Client | `codex-cli 0.179.0-alpha.5.1` |
| Host | macOS 26.3 arm64 |
| Linux image | `sha256:7f96df7a00fe7258f919fe345cf880fc52160271ebf0d8c69e9923b56482184f` |
| Guest executable | `/usr/local/bin/codex` |
| Guest Python | `/usr/local/bin/python3` |
| Credential layout | `codex`, existing client-managed volume |
| Nested sandbox | `true` |
| Terminal | Owned 24 by 80 PTY, `TERM=dumb` |
| Policy | `workspace-write`, `on-request`, no extra arguments |

See [containment and login setup](PROCESS_CONTAINMENT.md) and the
[profile example](../examples/orchestrator-container.toml). The complete matching
Codex package, including its tool helpers, is required in the image. Dispatch
never installs a client, pulls an image or copies authentication material.
The actual guest version is checked inside an owned scope before launch.

Native macOS protocol compatibility does not establish arbitrary-tool cleanup.
Native forced cleanup remains unknown and the default requirement blocks that
execution path. Container cleanup is supplied by the separately verified boundary,
independently of the client's cleanup capability declaration.

## Invocation and input

The adapter prepares an explicit argument list, without a shell:

```text
<configured-codex> -a on-request exec
  --ignore-user-config --ephemeral --no-subagents
  --sandbox workspace-write --json --color never
  -o <attempt-repository>/<reserved-final-message>
  <one multiline UTF-8 prompt argument>
```

A multiline Unicode argument supplies the task. Stdin task framing, live
conversational input, human approval responses and resume are unsupported.
This exec configuration rejects human approval requests. Do not infer support
from interactive TUI prompts or advertised help commands.

`--ignore-user-config` and `--ephemeral` do not isolate authentication or eliminate
all client runtime-state, rules and skill accesses. Client login stays under the
client's control. Strict repository-only reads and tool network-denial requirements
remain rejected; a Git checkout is not a sandbox.

## Protocol interpretation

The expected lifecycle is:

```text
thread.started
turn.started
item.*
turn.completed {usage: ...}
client process exit
```

Stdout and stderr share the PTY. Parse complete JSONL records while preserving
plain diagnostics separately. Completion-like JSON and questions inside answer
text remain message content. The incremental parser validates lifecycle and item
order, command outcomes and the reported session identity. Unknown, malformed,
conflicting or truncated evidence makes completion ambiguous.

Confirmation waits for EOF. Acceptance additionally requires confirmed submission,
process exit, verified cleanup, the reserved regular final-message file, declared
artifact verification and independent checks. A completed turn and exit zero can
coexist with a failed tool command; they do not establish task success.

Preserve only reported token counters, including cache and reasoning fields.
Missing usage and monetary cost remain unknown. Never infer usage from text.

## Ownership and cancellation

Tools can run in another process group or session. Native PTY group cleanup alone
cannot guarantee their removal after forced client death. Registered container
attempts require full scope removal and an engine-confirmed absence result,
plus local descriptor/group cleanup. Changed engines, lost ownership or uncertain
removal block replacement work. Saved process IDs are evidence, not signalling
authority. Cancellation never authorizes an automatic retry.

## Reproduction

Run real probes only deliberately, using an existing login and fresh private
output directories. The native artifact probe checks protocol behavior; it does
not certify container execution or native forced cleanup:

```sh
python -m scripts.probe_codex_compatibility \
  --executable "$(command -v codex)" \
  --output-dir /private/tmp/my-new-codex-probe --repeat 3 --timeout 90
```

For the registered container configuration:

```sh
python -m scripts.probe_container_codex \
  --config /private/path/codex-container.toml \
  --output-dir /private/tmp/my-linux-codex-probe --run-real
```

These probes preserve invocation, transcript and independent artifact evidence,
stop on failure or uncertainty and never automatically retry. Keep captures and
run summaries outside Git. Sanitized structural fixtures live in
`tests/fixtures/codex_exec_*.jsonl`; deterministic parser tests are in
`tests/test_codex_adapter.py`. Use the [production acceptance runbook](CLI_ACCEPTANCE.md)
for live reconnect, cancellation, integration and combined-check verification.
