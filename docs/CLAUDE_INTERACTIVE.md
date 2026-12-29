# Supervised Claude artifact creation

`adapter_kind="claude-interactive"` uses the [registered Claude build/image/host](CLAUDE_COMPATIBILITY.md#registered-configuration),
owned PTY/container and a fresh invocation-scoped session UUID. Its
[profile](../examples/claude-interactive-container.toml) requires the existing
separate login volume. It does not extend Codex exec/Claude print input support.
Native cleanup, other configurations, resume and interrupted-session adoption
remain unsupported or unverified.

## Supported work and permissions

Only new declared artifacts are supported. Names are at most 48 characters using
ASCII letters/digits, `_`, `.`, `/`, `-`, starting with a letter/digit. Existing
files, overwrite/edit dialogs, settings/Git paths, unusual names and unknown menus
fail before spawn or retain inspection without guessed input.

Safe/restricted/manual controls expose only Read/Write/Edit, disable settings,
customizations/slash commands/external MCP and preallow no write. Approval matches
the selected one-file creation dialog to an exact declared artifact; automatic-edit
approval is never selected. Long creation previews require the recognized footer
menu and exact declared filename even when the title has scrolled out of view.
Runtime/permission gates apply independently of
configured capabilities. Strict repository-only reads/network denial remain
rejected. Usage/cost is unknown; a usage requirement rejects this mode.

## Observation and control

The recognized main interface confirms startup while Claude generates output.
Submission remains separate and is observed at the first declared-file write
prompt. Active-time limits continue to apply; readiness grants no tool approval
or completion intent.

Pinned pyte reconstructs a fixed 24×80 screen with bounded UTF-8, escape strings,
graphemes and display state. Titles/keyboard queries cannot cause input. Private
raw capture is shared; replay escapes controls.

`manual_control_observed` carries stage, screen fingerprint and named actions,
not approval/completion acknowledgement. Inspection exposes `manual_controls`,
requests, delivery uncertainty and append-only `manual_completion_intents`.

| View | Named input |
|---|---|
| Theme / informational notes | `theme-default` / `continue-notes` |
| No-selected workspace trust | `trust-workspace` or `deny` |
| Yes-selected declared new artifact | `approve-once` or `deny` |
| Idle submitted turn | `exit` after separate completion intent |
| Second exit confirmation | Fresh `exit` preserving intent |
| Unknown view | No input; inspect or cancel |

An exclusive claim, exact current request and cursor covering the view are
mandatory. Redraws invalidate old requests; detach releases claims but retains
execution/capacity. Input is named, not arbitrary text/keystrokes. Every write
commits intent first and reports **uncertain consumption**, never replay. New
observations can replace requests without fabricating acknowledgement. Unknown
views do not pause time; supported waits require explicit `wait`. Delivery resumes
timing until another confirmed wait. See [IPC controls](SUPERVISOR_IPC.md#inspection-controls-v2).

## Completion and validation

Text, idle appearance, files and inactivity cannot confirm completion. The operator
records `confirm_completion` on the idle submitted turn; its request stays pending
for a separate `exit`. Intent preserves operator/cursor across redraws and release.
A second exit prompt gets a new request, not replay. Clean exit zero, stopped
writers, cleanup and independent task/integration checks remain mandatory; errors,
denial or uncertainty override intent. Supervisor loss never resumes/replaces work.

## CLI sequence

```sh
ai-orchestrator --config PATH run inspect RUN_ID
ai-orchestrator --config PATH run attach RUN_ID --request REQUEST_ID \
  --evidence-cursor CURSOR --inspection-action wait
ai-orchestrator --config PATH run attach RUN_ID --request REQUEST_ID \
  --evidence-cursor CURSOR --inspection-action input
```

The last command reads one hidden named action. Ctrl-C detaches/releases its claim;
inspect again after a new view and never resend an uncertain action. For completion,
use `--inspection-action confirm_completion`, then `--inspection-action input` on
the pending request and enter `exit`. Select any second-exit request freshly.
`run cancel RUN_ID` remains available during waits/claims.

The [supervised acceptance procedure](CLI_ACCEPTANCE.md#supervised-acceptance)
owns operator-file handling, timing and required evidence.
