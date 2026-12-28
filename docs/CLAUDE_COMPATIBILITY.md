# Claude print compatibility

`adapter_kind="claude"` selects one-shot print; [supervised Claude](CLAUDE_INTERACTIVE.md)
is a separate protocol. Profile names are arbitrary; omitted adapter kinds retain
Codex semantics. See [selection](CONFIGURATION.md#client-selection).

## Registered configuration

| Field | Required value |
|---|---|
| Client / host | `2.1.319 (Claude Code)`; macOS 26.3 arm64 |
| Image | `sha256:5de777b78d8de0635821bd838fdb5163a5b737ec8423a99f0030de5ea94e3c53` |
| Guest executables | `/usr/local/bin/claude`, `/usr/local/bin/python3` |
| Authentication | Existing separate `claude`-layout volume at `/home/agent/.claude`, fixed `CLAUDE_CONFIG_DIR` |
| Policy | `workspace-write`, manual permissions, preallowed file tools |

Preflight rejects native/extra-argument/unregistered configurations, substituted
paths/layouts, unsupported hosts and unproven capabilities. Runtime verification
requires the matching live scope and guest version. Use the
[profile](../examples/claude-container.toml), [build/login guide](../containers/claude-linux/README.md)
and [boundary](PROCESS_CONTAINMENT.md); dispatch neither installs/authenticates nor
mounts host home/credentials/engine socket. Native forced cleanup remains blocked.

## Invocation and permissions

Fixed argument lists:

```text
--safe-mode --restricted --strict-mcp-config --mcp-config '{"mcpServers":{}}'
--setting-sources '' --disable-slash-commands --no-chrome
--print --verbose --output-format stream-json --no-session-persistence
--max-budget-usd 1 --tools Read,Write,Edit --permission-mode manual
--permission-prompts none --allowedTools Read,Write,Edit
-- <one multiline UTF-8 prompt argument>
```

Only Read/Write/Edit are exposed/preallowed. Other actions are denied; there is no
live input, continuation, shell, network or delegation tool. Controls disable
discovered customizations/settings/extensions, but do not eliminate all managed
policy/built-in behavior; validate init evidence independently. Read-only, strict
repository-only reads and network-denial requirements are unverified and rejected.
Project checks use the independent host runner.

## Production parser

Validate session scope, unique ordered init/result, tested version, tool/extensions,
message/tool lifecycle, permission denials and terminal errors. Init leaves
submission uncertain; structured assistant/tool work confirms consumption. A valid
nonerror result plus EOF confirms completion. Process exit/cleanup and independent
artifacts/checks remain mandatory. Final answers stay in transcripts; Claude does
not require Codex's final-message file.

Only `system` records `init`, `ui_invalidate` and `thinking_tokens` are accepted.
Thinking progress requires prior init and non-negative integers, counts toward
the record limit and never confirms consumption. Limits: 1 MiB/record, 4096
nonempty records/tracked tools. Split UTF-8, CSI redraws and diagnostics are handled
without prompt-text matching. Unknown, malformed, duplicate, oversized, truncated
or contradictory evidence yields bounded uncertainty and owned cleanup; early
artifacts cannot override it.

Token/cache counters map to shared usage without double-counting iterations/model
totals. Client cost is list-price basis, not verified subscription billing; absent
fields stay unknown. Results/files/exit zero cannot override denial, tool errors,
failed checks or uncertain cleanup.

## Cleanup and diagnostics

The normal engine syscall filter applies. Client `forced_cleanup` remains unknown;
[container proof](PROCESS_CONTAINMENT.md) independently supplies containment.
Engine/removal uncertainty fences launches; relaxing requirements cannot register
a native or unsupported client.

Real-tool diagnostics expose only Bash and one prewritten bounded/self-expiring
Python tool. This is not a production shell profile. Forced death uses its wrapper's
live child handle; require scope removal, engine-confirmed absence, stopped
heartbeat and surviving controls. Client exit/tool expiry alone is insufficient.

## Reproduction

Use existing registered configuration and fresh private evidence:

```sh
python -m scripts.probe_container_claude --config /private/path/claude.toml \
  --output-dir /private/tmp/new-claude --case artifact --run-real
```

`metadata` submits no model task. Other cases are `denial`, `outside-read`,
`outside-write`, `cancellation` and `forced`. Keep captures/results outside Git;
[acceptance](CLI_ACCEPTANCE.md#mixed-client-acceptance) covers mixed graphs and tools.
Sanitized [fixture provenance](../tests/fixtures/README.md#claude-production-parser-fixture)
and deterministic parser/profile checks are separate:

```sh
python -m unittest discover -s tests -p test_claude_adapter.py -v
python -m unittest discover -s tests -p test_claude_profile.py -v
```
