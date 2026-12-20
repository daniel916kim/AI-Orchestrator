# Codex PTY compatibility: Phase 1, Step 3

This report records the original native macOS observations. The separately
verified Linux container profile and production CLI evidence are recorded in
[process containment](PROCESS_CONTAINMENT.md) and [CLI acceptance](CLI_ACCEPTANCE.md).
Native forced cleanup remains UNKNOWN.

## Decision

Proceed with **validated completion for bounded, one-shot `codex exec --json`
tasks over the owned PTY**, limited to the tested build and launch configuration.
No terminal-parsing dependency is needed for this mode. This is compatibility
evidence, not a production adapter or approval of arbitrary unattended work.

Block execution configurations that require a live human approval or clarification
response inside `exec`: this build immediately rejects human approval requests
and does not offer a conversational input channel in this mode. Interactive TUI
startup input waits were observed and cancelled, but task-level clarification,
approval acceptance, and reliable TUI completion remain unverified.

Also block any claim of guaranteed tool-process cleanup after forced client
termination. The real tool process used another process group/session. It stopped
during graceful cancellation, but killing the PTY group alone cannot cover it.
Resolve these limits before enabling workflows that depend on those capabilities.

## Tested environment

| Field | Observation |
|---|---|
| Date | 2026-12-17; evidence timestamps use UTC |
| Client | `codex-cli 0.179.0-alpha.5.1` |
| Executable source | VS Code extension `openai.chatgpt-26.1215.22330-darwin-arm64`, `bin/macos-aarch64/codex` |
| Resolved executable | `~/.vscode/extensions/openai.chatgpt-26.1215.22330-darwin-arm64/bin/macos-aarch64/codex`; absolute path saved in local evidence |
| OS | macOS 26.3, build 25D125, arm64 |
| Python | 3.12.13, repository virtual environment |
| Authentication | Existing ChatGPT login; `codex login status` confirmed it; credentials were not copied |
| Model | Client-selected default, no model override; model identity not established by the captured JSON events |
| Terminal | Owned PTY, 24 rows × 80 columns; canonical input, input echo/output newline translation initially disabled |
| Terminal type | `dumb` for successful exec probes; explicitly `xterm-256color` for TUI probes |
| Workspace | Fresh disposable Git repositories under a private temporary directory |
| Probe limits | 90 seconds for artifact/read-only probes; 60 seconds for repeated input waits and cancellation; 2 MiB raw cap for repeatable artifact probes |

Support is restricted to this observed build/configuration. Do not encode the
editor-extension path as a default or extrapolate a supported version range.
Re-run compatibility checks when the executable/version or relevant settings
change. Linux has not been tested.

## Tested invocation and task framing

The successful task invocation was an argument list, with no shell:

```text
<configured-codex> -a on-request exec
  --ignore-user-config --ephemeral --no-subagents
  --sandbox workspace-write --json --color never
  -o <disposable-repository>/final.txt
  <one multiline UTF-8 prompt argument>
```

The working directory was the disposable repository. The prompt requested a
`result.txt` file with these exact UTF-8 bytes, including the final newline:

```text
café
PTY probe
```

The initial successful task and two further runs all produced the expected bytes,
a final-message file, ordered lifecycle events, and process exit 0. The two
repeatable runs also requested completion-like JSON and a question in the final
answer. Those strings remained inside an agent-message field and did not create
additional top-level completion or input events.

Task submission through a multiline Unicode **argument** is verified. Reading a
prompt from stdin is advertised by local help but was not tested under the PTY.
Do not assume newline submission or EOF framing for `exec`, and do not send
follow-up conversational input to a running exec process.

`--ignore-user-config` was selected explicitly for these controlled exec probes.
It does not isolate authentication, runtime state, rules, or skill discovery:
startup still accessed the existing Codex home and printed skill/state warnings.
No rules, approval controls, hooks, or sandbox were bypassed. `--ephemeral` does
not mean the client makes no runtime-state accesses.

## Evidence matrix

| Probe | Observed result | Consequence |
|---|---|---|
| Version/help | Captured local root, exec, and sandbox help before choosing flags | Local help establishes available flags; execution establishes behavior |
| PTY startup | Three artifact tasks reached `thread.started` then `turn.started` | Viable startup for this exec configuration |
| Submission | Multiline UTF-8 prompt argument accepted in all three tasks | Keep prompt boundaries in the argument list; no shell interpolation |
| Output | JSONL events and plain diagnostic lines share the PTY because stdout/stderr are merged | Parse complete JSON records; preserve diagnostics separately; never assume every line is JSON |
| Completion | Exactly one top-level `turn.completed` after `turn.started`, then client exit 0, expected artifact bytes and final-message file in all three tasks | Candidate acceptance requires all evidence, not a marker string or process exit alone |
| Misleading text | Two final answers contained literal `{"type":"turn.completed"}` and `Approval required?` as message text | Never scan answer text for completion/prompt substrings |
| Known input wait | Three TUI launches reached the folder-trust modal and its blocked-state terminal sequence; each was sent Ctrl-C and exited 0 | Startup wait/cancellation verified; this does not verify task-level approval or clarification |
| Unknown startup prompt | With `TERM=dumb`, TUI asked `Continue anyway? [y/N]:`; deadline cancellation followed without accepting | Unknown input cannot be auto-answered; terminal configuration matters |
| Task-level human approval | Exec printed an explicit warning that it immediately rejects human approval requests | Live human approval/resumption is unsupported in this exec configuration; actual runtime approval round trip remains unverified |
| Read-only enforcement | One model-generated shell write was denied by Seatbelt; marker absent; command status failed/exit 1 | `read-only` prevented this write; reject tasks requiring edits in this configuration |
| Failed task with normal exit | The denied-write probe still emitted `turn.completed` and exited 0 | Turn completion and process exit are not task success |
| Writable execution | Three real tool executions created and verified repository artifacts under `workspace-write` | Routine repository writing works in the tested exec configuration |
| Cancellation during tool execution | Cancelled after a Python child wrote its PID/group/session identity; Codex exited 1 without `turn.completed`; the child was absent afterward | Record interrupted/uncertain, preserve existing artifacts, never automatically rerun |
| Descendant ownership | Tool PID/group/session differed from the PTY anchor group; graceful cancellation removed it | Cannot infer forced-kill cleanup from the fake client's same-group behavior |
| Outer execution restriction | Initial launch failed initializing the app-server/runtime inside the surrounding restricted execution environment; no task artifact or turn-start event | Access to client runtime/login and service connection is a launch prerequisite; failure is not task success |
| Native sandbox helper | Root `--sandbox` selections did not distinguish the helper's behavior: both marker writes were denied. Local `sandbox -c ... --cd ...` instead required a named permission profile | Do not use those helper invocations as evidence of writable policy selection; the real exec probes establish the tested policies |
| Resume | Local help advertises resume commands; no continuation was attempted | Unsupported/unverified capability in the initial adapter; no implicit resume |
| Usage | `turn.completed.usage` included input, cached input, cache-write input, output, and reasoning-output token counts | Preserve only reported values; monetary cost and missing usage stay unknown |

## Input and completion interpretation

The observed exec lifecycle was:

```text
thread.started
turn.started
item.* (messages, tool calls, command executions)
turn.completed {usage: ...}
client process exit
```

The actual command item status and required artifacts/checks establish whether the
task succeeded. A final answer asserting success is not an independent check.
The denied-write task is a concrete counterexample: its turn completed normally
while its requested write failed. On cancellation, no terminal success event was
observed, and a previously written identity artifact remained on disk.

The repeated TUI input-wait probes used this invocation:

```text
TERM=xterm-256color <configured-codex>
  --no-daemon --no-alt-screen --sandbox workspace-write
  --ask-for-approval on-request -c approvals_reviewer="user"
  <prompt asking a question before writing>
```

They answered the terminal cursor-position query `ESC [ 6 n` with `ESC [ 1 ; 1 R`
through `PtySpike.send`, which is terminal negotiation, not an approval response.
The client then displayed a folder-trust modal and emitted this OSC sequence:

```text
ESC ] 7501;state=blocked:app=codex:kind=permission:id=startup/trust ESC \
```

On that observed startup wait, the probe recorded an input wait and sent byte
`0x03` (Ctrl-C). It never accepted trust or any approval. All three clients exited
0, showing that even user cancellation can have a normal process status. This
OSC sequence is an observed build-specific signal, not yet a stable public input
protocol or a general detector for runtime prompts.

The line-oriented harness console does not answer terminal queries or emulate a
screen automatically. Successful startup here required the explicit query reply
in the probe driver. Keep the production TUI input/completion capability disabled
until its protocol and controlled input ownership are implemented and tested.

## Cancellation and permissions limits

The bounded cancellation task created `child.json` and slept for at most 20
seconds. Once the identity file existed, the harness sent its normal cancellation
sequence. The client and tool were gone after cleanup; the tool's recorded group
was **not** the anchor's group. This supports graceful cancellation for this one
case, not a guarantee for arbitrary process trees or forced client death. A later
transport/supervisor must account for client-owned tool sessions and verify
cleanup independently before scheduling replacement work.

The read-only denial was a real client tool command, not a simulated failure:

```json
{"status":"failed","exit_code":1,"aggregated_output":"Command denied by sandbox"}
```

It did not create `read-only-marker.txt`. Workspace-write tasks created only their
requested repository artifacts during the successful tests. These observations
do not establish strict repository-only reads, the exact set of writable roots,
or tool network denial. A Git repository is not a sandbox. Block any requested
restriction that has not been shown enforceable; do not silently broaden it.

## Reproduction and evidence

The tracked, opt-in artifact probe is `scripts/probe_codex_compatibility.py`.
From the repository root, with the development environment activated:

```sh
python -m scripts.probe_codex_compatibility \
  --executable "$(command -v codex)" \
  --output-dir /private/tmp/my-new-codex-probe --repeat 3 --timeout 90
```

Choose a new output directory with an existing parent. This explicitly launches
real Codex tasks using its existing login/service connection. It creates private
disposable repositories, invocations, environment metadata, bounded transcripts,
and result summaries. It stops at the first failed or uncertain case and never
automatically retries a submission. It does not answer approvals. Real probes
are separate from the automated fake-client test suite.

Local evidence from this investigation is retained at:

```text
/private/tmp/ai-orchestrator-codex-hjrqwkoo/
  version.txt, help.txt, exec-help.txt, sandbox-help.txt
  first-invocation.json, initial/, initial-escalated/
  repeated/environment.json, repeated/summary.json
  repeated/artifact-{1,2}/{invocation.json,result.json,repo/,transcript/}
  tui-invocation.json, tui-first/
  tui-xterm-invocation.json, tui-xterm/
  input_wait_probes.py, input-wait-summary.json, input-wait-{1,2,3}/
  read-only-invocation.json, read-only-exec/
  sandbox-summary.json, sandbox-local-flags-summary.json
  cancel-invocation.json, cancel-summary.json, cancel-repo/, cancel-running/
```

The repeated startup/completion runs were the initial escalated task plus the two
tracked-driver runs. The initial task completed at 22:29 UTC; repeated input waits
ran at 22:33 UTC, followed by read-only/cancellation probes at 22:34–22:35 UTC.
Raw captures, runtime identifiers, and local workspaces remain outside Git.
At the final cleanup check, none of the 23 recorded anchor/client/tool PIDs was
still present. This observed check does not expand the forced-cleanup guarantee.
Temporary evidence may be removed by OS cleanup; the report retains the reviewed
findings and the tracked driver reproduces the artifact checks. Do not commit raw
transcripts or authentication material. Client output can contain sensitive data.

## Phase 2 handoff

The Phase 1 transport now lives in `src/ai_orchestrator/transport/` and is shared
by the spike console and integrated fake-client lifecycle tests. Those tests cover
durable input metadata, artifact acceptance, ambiguity, and cancellation within
the owned process group. They do not extend the tested Codex capabilities or
resolve the tool-session cleanup limitation recorded above. The real-client
observations in this report remain the 2026-12-17 probes, not new claims about
other builds or operating systems.

- Implement an exec adapter with capabilities for one-shot tasks, structured
  completion, observed usage, and no live conversational/approval input.
- Validate event shapes/order, command/check outcomes, expected artifacts, and
  exit status. Unknown or malformed terminal data must preserve uncertainty.
- Represent approval rejection and clarification as explicit unsupported/needs
  intervention outcomes, without treating arbitrary answer text as a prompt.
- Probe accepted trust, task-level approval/clarification, controlled responses,
  and TUI completion only with a deliberate manual user action; never auto-accept.
- Resolve tool-session cleanup after forced termination before claiming reliable
  cancellation for arbitrary coding tasks.
- Verify required filesystem/network policies, stdin task framing, and Linux
  separately. Resume stays disabled until an explicit continuation is tested.

## Phase 2 preflight implementation

The production preflight in `adapters/codex_profile.py` enforces the recorded
build, macOS 26.3/arm64 host, approval/sandbox configuration, and an empty allowlist
of extra arguments. It checks the actual executable's `--version` immediately
before preparing an invocation; user-declared versions/capabilities cannot extend
the evidence boundary. Live input and resume are disabled. Forced cleanup stays
unknown and is required by default, so configurations relying on it are blocked.
The shared transport now carries `TERM=dumb` explicitly rather than depending on
the attaching shell's terminal type.

The tracked probe adds `--case cancellation` for another self-expiring,
graceful-cancellation observation. It records out-of-group/session identity and
post-cleanup PID absence without signalling recorded tool PIDs. This evidence
cannot establish safe signalling under PID reuse or forced client death.
`--case cancellation-forced` fails before launching until a containment/ownership
mechanism can cover escaped tool sessions. Group ownership and parent-PID
snapshots alone do not satisfy this gate. The next required probe must verify
that mechanism under forced client death while an out-of-group tool is running,
including an unrelated-process control. No new real task/cancellation evidence
is claimed by implementing these checks.

## Phase 2 stream interpretation

`adapters/codex.py` now implements the one-shot exec interpreter behind the
existing preflight gate. It recognizes the observed lifecycle and agent-message,
tool-call, and command-execution shapes. It validates item ordering, retains
command failure separately from turn completion, and preserves reported session
IDs/usage. Confirmation waits for EOF; process status, artifacts, and independent
checks remain separate acceptance requirements. Unknown event/item types,
malformed fields, and conflicting/truncated evidence produce ambiguous completion.
No runtime input/approval detector is claimed for this exec profile.

Sanitized structural fixtures and adversarial tests live in
`tests/test_codex_adapter.py` and `tests/fixtures/codex_exec_*.jsonl`. Fixture values
are synthetic, not copied raw transcripts. The implementation was also replayed
against retained Phase 1 captures: the three artifact streams confirm completion,
the denied-write stream retains a command failure alongside turn completion, and
startup/cancellation streams remain ambiguous. This is parser validation of the
existing evidence, not new real-client runs or expanded capability support.

## Documentation cross-check

The installed binary and recorded runs are the compatibility authority. Current
official documentation was consulted for context:

- [Non-interactive mode](https://learn.chatgpt.com/docs/non-interactive-mode)
  documents JSONL event output and final-message artifacts.
- [Developer commands](https://learn.chatgpt.com/docs/developer-commands?surface=cli)
  documents invocation flags, including ephemeral runs and user-config selection.
- [Agent approvals and security](https://learn.chatgpt.com/docs/agent-approvals-security)
  describes separate sandbox/approval controls and native macOS enforcement.

Documentation examples and this alpha build's sandbox-helper interface differ;
the unsuccessful helper invocations above are recorded rather than generalized
into support claims.
