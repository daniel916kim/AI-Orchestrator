# Supervised Claude artifact creation

`adapter_kind = "claude-interactive"` selects a distinct supervised protocol.
It uses Claude Code `2.1.319`, the registered immutable Claude Linux image, the
existing owned PTY/container boundary, and a fresh invocation-scoped session UUID.
The registered host remains macOS 26.3 arm64. Native cleanup, other hosts/images,
resume and automatic recovery remain unsupported or unverified.

See the [profile example](../examples/claude-interactive-container.toml).
Use the client's existing separate login volume; do not copy credentials.
The print adapter and Codex exec retain their existing input restrictions.

## Supported work and permissions

This mode creates new declared artifact files. Existing files, long or unusual
artifact names, settings/Git paths, overwrite/edit dialogs, arbitrary terminal
text and unknown permission menus are not supported. Artifact paths use ordinary
ASCII letters, numbers, `_`, `.`, `/`, `-`, start with a letter or number, and
have at most 48 characters. Unsupported paths fail before client spawn.

Invocation fixes safe/restricted/manual permissions, disables customizations and
slash commands, ignores project/user/local settings and external MCP configuration,
and exposes only Read/Write/Edit. No write tool is preallowed. The adapter offers
approval only for the current, selected one-file creation dialog matching an exact
declared artifact. It never selects the option that enables automatic edits.
Unknown screens retain inspection/cancellation with no guessed input. Observed
tool errors, denial, parser faults and ownership loss cannot become success.

The same image/host/version, argument, credential-layout, policy and containment
gates apply independently of user capability declarations. Network-denial and
strict repository-only read requirements remain rejected. Interactive token/cost
usage is unknown; a usage requirement rejects this mode.

## Observation and control

A fixed 24 by 80 screen is reconstructed with pinned
[pyte](https://pypi.org/project/pyte/0.8.2/), behind bounded UTF-8/control-sequence
handling. Escape strings, grapheme cells and display dimensions are bounded.
Terminal titles and keyboard queries cannot trigger input. Raw bytes remain in
the private shared transcript; replay escapes terminal controls.

`manual_control_observed` events contain a stage, a screen fingerprint and a
bounded list of named actions, never response contents. They express a view for
operator inspection, not a verified approval request or completion signal.
`run inspect` exposes the latest `manual_controls`, exact inspection requests,
delivery uncertainty and append-only `manual_completion_intents` when available.

| View | Explicitly selected input |
|---|---|
| Default theme | `theme-default` |
| Informational security notes | `continue-notes` |
| No-selected workspace trust | `trust-workspace` or `deny` |
| Yes-selected declared new artifact | `approve-once` or `deny` |
| Idle submitted turn | `exit`, after separate completion intent |
| Client's second exit confirmation | `exit`, preserving the existing intent |
| Unknown/unsupported view | No input; retain evidence or cancel |

Input requires an exclusive supervisor claim, the exact run/task/attempt/session
request and an inspected cursor covering the current terminal view. A changed
view invalidates the old request. Claims release on detach; attempts and slots
remain owned. No arbitrary text, raw keystroke bridge, prompt auto-approval or
silent client fallback is provided.

Every write is journalled before delivery and remains **uncertain consumption**.
An accepted write is never replayed. A new terminal observation may resolve the
old inspection and open a fresh one, without fabricating an acknowledgement.
Unknown states do not pause active time; a supported wait needs an explicit
`wait` decision. Delivery resumes active time until a newly confirmed wait.

## Completion and validation

Text, an idle-looking view, a file or inactivity never confirms completion.
After reviewing the idle submitted turn, record `confirm_completion`. The request
stays pending and accepts a separate `exit` input. The append-only intent retains
operator identity and the inspected evidence cursor even after later redraws,
claim release and terminal-state changes.

The client may ask for a second exit action. That is a new scoped request, not a
replay. Clean exit zero, stopped writer, confirmed cleanup, verified artifacts,
task checks and combined integration checks remain mandatory. Errors, permission
denial or uncertain cleanup override completion intent. A service crash does not
resume or replace the attempt; existing ownership holds remain in force.

## CLI sequence

Inspect first and use the exact current request and cursor from saved evidence:

```sh
ai-orchestrator --config PATH run inspect RUN_ID
ai-orchestrator --config PATH run attach RUN_ID --request REQUEST_ID \
  --evidence-cursor CURSOR --inspection-action wait
ai-orchestrator --config PATH run attach RUN_ID --request REQUEST_ID \
  --evidence-cursor CURSOR --inspection-action input
```

The last command reads one hidden named action. Close the observer with Ctrl+C;
this releases its claim without cancelling execution. Inspect again before acting
on a new view. Do not resend an uncertain action.

For completion, first use `--inspection-action confirm_completion`; then use
`--inspection-action input` on that still-pending request and enter `exit`.
If the client asks again, inspect and select the new exit-confirmation request.
Cancellation remains `run cancel RUN_ID` throughout all waits and claims.

See [production acceptance](CLI_ACCEPTANCE.md#supervised-acceptance)
for the opt-in fixtures, retained evidence and precise limits.

The acceptance driver defaults to a two-hour operator window, configurable with
`--operator-timeout-seconds` (60–43200); the actual task active-time and control-I/O
limits remain enforced throughout.
