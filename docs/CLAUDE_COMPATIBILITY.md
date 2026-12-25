# Claude print compatibility

`adapter_kind = "claude"` selects the one-shot print adapter. The separately
registered [supervised adapter](CLAUDE_INTERACTIVE.md) provides bounded interactive
artifact creation; its manual controls do not extend print-mode capabilities.
Both use the shared production registry, PTY owner, backend and supervisor.

## Registered configuration

| Field | Required value |
|---|---|
| Client | `2.1.319 (Claude Code)` |
| Host | macOS 26.3 arm64 |
| Linux image | `sha256:5de777b78d8de0635821bd838fdb5163a5b737ec8423a99f0030de5ea94e3c53` |
| Guest executable | `/usr/local/bin/claude` |
| Guest Python | `/usr/local/bin/python3` |
| Credential layout | `claude`, existing separate client-managed volume |
| Policy | `workspace-write`, manual permissions with declared preallowed file tools |

The profile rejects native Claude, extra arguments, unregistered images/builds,
substituted guest paths or credential layouts, unsupported hosts and capability
claims exceeding evidence before spawn. Runtime verification requires the matching
live scope and repeats the exact guest version check. Configured capabilities
cannot register a new image or relax those gates.

See [build and login instructions](../containers/claude-linux/README.md), the
[profile example](../examples/claude-container.toml) and
[boundary requirements](PROCESS_CONTAINMENT.md). The named volume mounts at
`/home/agent/.claude`, with `CLAUDE_CONFIG_DIR` fixed there. Dispatch does not mount
the host home, credentials or Docker socket, and never installs or authenticates
clients. Native arbitrary-tool cleanup remains unverified and blocked.

## Invocation and permissions

Common controls are fixed by the adapter:

```text
--safe-mode --restricted --strict-mcp-config --mcp-config '{"mcpServers":{}}'
--setting-sources '' --disable-slash-commands --no-chrome
```

The print invocation adds:

```text
--print --verbose --output-format stream-json --no-session-persistence
--max-budget-usd 1 --tools Read,Write,Edit --permission-mode manual
--permission-prompts none --allowedTools Read,Write,Edit
-- <one multiline UTF-8 prompt argument>
```

This is an argument list, without shell interpolation. Only Read, Write and Edit
are exposed and preallowed under the registered workspace-write policy.
Unrecognized or unapproved actions are denied. The mode provides no live input,
continuation, model-selected shell, network tool or delegation tool.

Safe/restricted controls disable discovered customizations, ignore user/project/
local settings and constrain file tools. Safe mode does not remove all managed
policy or built-in behavior; init evidence is validated independently. Read-only
policy, strict repository-only reads and network-denial requirements are rejected
because the required enforcement has not been established for this profile.
Independent project checks belong to the orchestrator.

## Production parser

The incremental Claude parser validates session scope, unique ordered init/result,
tested version, enabled tools/extensions, message/tool lifecycles, permission
denials and terminal error evidence. Init alone leaves submission uncertain;
structured assistant/tool work confirms consumption. Only a valid nonerror result
followed by EOF confirms completion. The backend separately requires process exit
and cleanup; artifacts, checks and review remain independent. Final answer text
stays in the raw/escaped transcript; Claude does not produce or require Codex's
final-message file. Existing Codex file references and acceptance behavior remain.
Reported token/cache counters map to shared usage; monetary accounting is unchanged.

`system` records other than `init`, `ui_invalidate` and `thinking_tokens` are
rejected. `thinking_tokens` progress is accepted only after init, with
non-negative integer counts, and does not confirm consumption.

Records are limited to 1 MiB, with at most 4096 nonempty records and tracked
tools; progress records count toward that limit.
UTF-8 splits, CSI redraw/color sequences, diagnostics and EOF are handled without
scanning answer text for prompts. Unknown, malformed, duplicate, oversized,
truncated and contradictory evidence yields bounded uncertainty. Parser failure
causes existing backend cancellation/cleanup, without accepting early artifacts.
No live input, continuation, generic terminal bridge or second executor is added.

Reported cost uses the client's list-price basis, rather than verified subscription
charges. Missing fields remain unknown; nested iterations and model totals must
not be double-counted. A result, file or exit zero cannot override denied
permissions, tool errors, failed checks or unknown cleanup.

Configured adapter kinds are independent of profile names and executable paths.
Omitted kinds retain the legacy Codex default, including stored profiles.
Version-1 tasks and version-2 graphs use explicit profile names; version-3 graphs
may use deterministic capability routing. Admission and launch share adapter-owned
preflight, while declared, protocol and containment capabilities stay distinct.

## Cleanup and diagnostics

Claude uses the engine's normal syscall filter. The client capability
`forced_cleanup` remains unknown: the registered owned container boundary supplies
cleanup evidence independently. Changed engines or uncertain removal retain
launch holds; disabling a requirement cannot admit native or unregistered clients.

Real-tool cleanup diagnostics deliberately expose only Bash and preallow one
prewritten, bounded, self-expiring Python tool. This is an opt-in diagnostic
variant, rather than a production shell profile. Forced death uses a wrapper's
live child handle. Full scope removal, engine-confirmed absence and stopped
heartbeat must be verified, with unrelated controls surviving. Client exit or tool
expiry alone cannot establish cleanup.

## Reproduction

Use fresh private evidence directories and an existing registered configuration.
Metadata submits no model task; other cases require explicit real execution:

```sh
python -m scripts.probe_container_claude --config /private/path/claude.toml \
  --output-dir /private/tmp/new-claude-metadata --case metadata --run-real
python -m scripts.probe_container_claude --config /private/path/claude.toml \
  --output-dir /private/tmp/new-claude-artifact --case artifact --run-real
```

Additional cases are `denial`, `outside-read`, `outside-write`, `cancellation`
and `forced`. Keep raw captures, run results and session summaries outside Git.
See the [production acceptance runbook](CLI_ACCEPTANCE.md#mixed-client-acceptance)
for mixed-client graphs and separate cleanup diagnostics.

Sanitized selected wire fields and event order are retained in
`tests/fixtures/claude_print_success.jsonl`; see [fixture provenance](../tests/fixtures/README.md).
Deterministic checks cover parser faults, denial, split output, early artifacts,
cancellation and profile gates:

```sh
python -m unittest discover -s tests -p test_claude_adapter.py -v
python -m unittest discover -s tests -p test_claude_profile.py -v
```
