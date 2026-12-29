# CLI usage

The CLI submits to a detached supervisor and reads saved history; the supervisor
owns clients. Use each command's `--help` for full options.

## Configuration and supervisor

```sh
ai-orchestrator --config /private/path/orchestrator.toml supervisor start
ai-orchestrator --config /private/path/orchestrator.toml supervisor status
ai-orchestrator --config /private/path/orchestrator.toml supervisor stop
```

Use the same [configuration](CONFIGURATION.md) and optional `--state-dir` override
every time; later examples omit them for readability. Options can appear before
the group or on a subcommand. State paths must fit the 103-byte Unix socket limit.
Only `supervisor start`/`run start` can ensure a service; changing a running owner's
configuration requires stop/restart. Closing a CLI does not cancel work. Stop
acknowledges before cleanup; [uncertainty can keep the service available and fenced](ARCHITECTURE.md#process-ownership-cancellation-and-recovery).

## Submitting work

```sh
ai-orchestrator run start --spec /private/path/run.json
```

[Task/graph/goal specs](CONFIGURATION.md#task-and-run-specifications) produce a run UUID
on stdout and start-request UUID on stderr. Admission is not launch/success.
Only one nonterminal run is admitted per state. After a lost reply, repeat the
same normalized spec with the **original** `--request-id UUID`; a new ID can
submit new work, and changed content under an old ID is rejected.

## Proposal review

```sh
ai-orchestrator run plan RUN_UUID
ai-orchestrator run plan RUN_UUID --accept --proposal-id PROPOSAL_UUID --revision N --digest SHA256
ai-orchestrator run plan RUN_UUID --reject --proposal-id PROPOSAL_UUID --revision N --digest SHA256
```

Version-4 goals use the same `run start --spec` command. Review is the default;
workers wait for the exact saved proposal identity. Repeating the same decision
returns its saved result; stale or opposing decisions fail. Decisions require the
live supervisor, while saved proposal inspection works offline. Explicit
`acceptance_mode: validated` authorizes structural acceptance without review.
The [planning acceptance procedure](CLI_ACCEPTANCE.md#planning-and-synthesis-acceptance)
exercises exact review through these commands. Structural validity does not prove
goal adequacy. Rejection/cancellation launches
no further work; revisions require a fresh submission.

## Observing runs

```sh
ai-orchestrator run list
ai-orchestrator run inspect RUN_UUID
ai-orchestrator run attach RUN_UUID --task TASK_KEY --after EVENT_ID
ai-orchestrator run attach RUN_UUID --after EVENT_ID --no-follow
ai-orchestrator run cancel RUN_UUID
```

List/inspect/status/cancel/stop return JSON. `run list --after RUN_UUID` paginates;
inspection separates accepted tasks from aggregate integration/check outcomes,
pending requests and cleanup/recovery holds. Goal history also exposes phase,
proposal/authority digests, role budgets, decisions, synthesis and per-role usage.
`omitted` identifies bounded tails.

Attach replays/follows committed events with escaped transcript controls.
Reconnect after the last fully displayed event ID; text/timestamps are not cursors.
The CLI separates transcript spans and versioned event records with a newline,
even after mid-line output; client JSON is not an event envelope.
`--task` selects an exact key/UUID while preserving run events; omitting it shows
all tasks, including labelled planner/synthesis sessions selected by task UUID.
Worker keys never identify internal roles. `--no-follow` reads saved history only.
List/inspect/replay work offline
without initialization, migration, client discovery or replacement execution;
saved nonterminal state does not prove a surviving process.

Attachment is read-only by default. Ctrl-C/SIGTERM detach and release claims,
never cancel. `run cancel` requests fencing/cleanup; acknowledgement does not
release occupied capacity or prove cleanup. Commands never automatically rerun
uncertain work, repair conflicts, merge source branches or publish results.

## Input and inspection

```sh
ai-orchestrator run attach RUN_UUID --input --request REQUEST_UUID
ai-orchestrator run attach RUN_UUID --request REQUEST_UUID --evidence-cursor EVENT_ID --inspection-action wait
```

`--input` exclusively claims supported recognized input or coordinator clarification
before reading one hidden bounded UTF-8 response. Use `--task`/`--request` to make
selection unambiguous. Disconnect releases only the owner's claim. Responses stay
out of argv/logged input and are never resent; never send credentials through
clarification. Coordinator acknowledgement means saved context; recognized live
input requires adapter-confirmed delivery.

Inspection uses a current request/cursor and distinct `wait`, `continue`, `input`
or `confirm_completion`. Manual writes report uncertain consumption; intent still
requires exit/cleanup/checks. Codex exec/Claude print disable live input/resume.
See [supervised actions](CLAUDE_INTERACTIVE.md#cli-sequence) and [IPC meanings](SUPERVISOR_IPC.md#inspection-controls-v2).

## Recovery

```sh
ai-orchestrator recovery inspect --run RUN_UUID
ai-orchestrator recovery inspect --after LAST_RECOVERY_UUID
ai-orchestrator supervisor start
ai-orchestrator recovery reconcile RECOVERY_UUID --expected-revision REVISION
```

Omit `--run` to inspect all recovery records. Inspection works offline without
engines. Reconciliation requires the supervisor owner; stale/insufficient evidence
yields `cleanup_unresolved`. It cannot accept or resume interrupted work; a fresh
run requires submission. See [permanent holds](ARCHITECTURE.md#startup-recovery-inventory)
and [recovery protocol](SUPERVISOR_IPC.md#recovery-controls-ipc-v3).

## Export and cleanup

```sh
mkdir -m 700 /short/private/exports
ai-orchestrator run export RUN_UUID /short/private/exports/RUN_UUID
ai-orchestrator run inspect-export /short/private/exports/RUN_UUID
ai-orchestrator supervisor stop
ai-orchestrator cleanup preview RUN_UUID
ai-orchestrator cleanup execute RUN_UUID --resource artifact:ID --resource workspace:ID
```

Export requires a new destination outside state with a private parent; explicitly
add `--include-transcripts` if needed. It is unredacted evidence, not a restorable
Git repository. Cleanup is permanent, requires stopped supervision and accepts up
to 512 exact preview IDs. Select contained artifacts when deleting a workspace;
integration removal deletes the combined result. Repeat the same `intent` IDs after
interruption. Export includes verified saved proposals/synthesis; cleanup retains
referenced role evidence and refuses unfinished planning operations. See
[export](ARCHITECTURE.md#portable-export) and [cleanup rules](ARCHITECTURE.md#explicit-cleanup).

## Exit statuses

| Status | Meaning |
|---|---|
| 0 | Acknowledged command, nonterminal/successful replay, or input EOF detach |
| 2 | Invalid usage/config/spec or unsafe path |
| 3 | Service/history unavailable or reply lost; no automatic retry |
| 4 | Rejected/busy/unsupported/incompatible request |
| 5 | Attached/replayed run failed, cancelled or interrupted |
| 130 / 143 | Detached through Ctrl-C / SIGTERM |

Metadata commands return 0 even for failed outcomes: inspect JSON. Help/version
are side-effect free. [IPC](SUPERVISOR_IPC.md) defines programmatic schemas/errors.
