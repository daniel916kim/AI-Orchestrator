# Fake terminal client

`fake_terminal_client.py` is a standalone Python fixture for macOS and Linux. It
uses only the standard library, never launches an AI client, and writes only
`result.txt` in the explicitly supplied artifact directory. Run it directly:

```sh
python tests/fixtures/fake_terminal_client.py \
  --scenario complete --artifact-dir /tmp/orchestrator-fixture
```

At the `ready` event, enter `TASK example task`. A successful scenario writes the
artifact and emits `artifact` followed by `completed`. The persistent scenario
then waits for `QUIT`. Use a fresh disposable artifact directory for each run.
This fixture protocol makes no claims about Codex invocation or terminal behavior.

## Framing and synchronization

Commands are UTF-8 lines: `TASK <text>`, `RESPOND <text>`, `ACK`, `CONTINUE`, and
`QUIT`. Only the command expected at the current scenario stage is accepted.
EOF or an unexpected command produces `protocol_error` and exit code 2. Response
contents are consumed without being echoed or saved. Task text appears in the
artifact. Input is single-line; the fixture does not implement shell commands.

Events are flushed JSON objects, one per line, with an `event` field. There is one
exception: an `output_chunk` header is immediately followed by exactly `size` raw
bytes, without an extra newline. Read that many bytes, then send `ACK`. The next
JSON event starts immediately after those bytes. This handshake prevents chunks
from coalescing across acknowledgements; a consumer must still handle arbitrary
OS read boundaries within each chunk.

The `split-output` scenario splits a UTF-8 character and an ANSI escape sequence
across acknowledged chunks and includes a carriage-return redraw. `output-burst`
emits 256 KiB, exceeding ordinary read buffers. Raw output includes terminal
controls: capture it rather than replaying it to a terminal.

## Scenarios

| Scenario | Behavior after startup |
|---|---|
| `complete` | Accept task, write artifact, emit completion, exit 0 |
| `persistent` | Complete task, emit `idle`, wait for `QUIT`, emit `bye`, exit 0 |
| `input-wait` | Emit `input_request`, wait for `RESPOND`, emit `resumed`, complete |
| `unknown-input` | Emit `unrecognized_prompt`, wait for `RESPOND`, resume and complete |
| `misleading-prompt` | Emit an `answer` containing input-request-like text, complete |
| `early-artifact` | Write artifact, emit completion-like answer text, emit `awaiting_continue`, wait for `CONTINUE`, then emit real completion |
| `ambiguous-completion` | Write artifact, emit completion-like answer text, exit 0 without a completion event |
| `split-output` | Emit acknowledged chunks with split UTF-8/ANSI and redraw bytes, complete |
| `output-burst` | Emit a large acknowledged raw chunk, complete |
| `hang` | Emit `hanging` after submission, then remain silent |
| `abrupt-exit` | Emit `exiting` after submission, exit 23 without normal cleanup |
| `exit-without-artifact` | Accept task, exit 0 without an artifact or completion event |
| `startup-failure` | Emit `startup_failed`, exit 17 before accepting a task |
| `spawned-child` | Accept task, start a child, emit `child_started` with PID, wait |
| `ignore-first-cancel` | Start a child and wait; emit `cancel_ignored` for first cancellation signal |

`completed` identifies a fixture turn boundary, not acceptance by an orchestrator.
Process exit, answer text, and artifact existence are deliberately separate signals.

## Cancellation and deadlines

SIGINT or SIGTERM normally emits `cancelled` and exits 130. In
`ignore-first-cancel`, the first such signal is acknowledged and ignored; a second
cancels. Children are terminated, reaped, and reported with `child_stopped` before
normal cancellation or deadline exit. A child inherits the parent's process group
so the shared PTY transport can exercise group signalling. SIGKILL cannot run
fixture cleanup; a harness must own and clean up the entire process group.

Every invocation has a safety deadline (`--timeout`, positive integer seconds,
default 30). Expiry emits `deadline_exceeded`, cleans up children, and exits 124.
The test runner also bounds each scenario to 10 seconds and kills its owned
process group on failure. No sleeps coordinate normal scenario progress.

Run the automated checks from the repository root:

```sh
python -m unittest discover -s tests -v
```

Fixture checks use pipes and temporary directories; separate harness tests
exercise actual PTYs. See [the manual PTY harness](#manual-pty-harness)
for manual PTY use. `fake_adapter.py` interprets the fixture framing through the
shared library transport in the integrated lifecycle tests. `fake_lifecycle.py`
connects that adapter to configuration, domain rules, and SQLite. Both helpers
remain test code. The production Codex adapter is implemented separately in
`src/ai_orchestrator/adapters/codex.py`. The production execution backend is
implemented in `orchestration/backend.py`.

`backend_adapter.py` adapts the same deterministic client to the production
backend contract. Its invocation supplies `--initial-task` as an argument and
`--automatic-output` to stream split/burst output without fixture-only ACK writes.
Default fixture behavior and its original handshake tests are unchanged. The
backend fixture emits typed input acknowledgement after `resumed` and treats
artifact signals as unverified diagnostics. Only the test fixture declares its
known same-group cleanup capability; it cannot establish real Codex tool cleanup.

## Manual PTY harness

`scripts/codex_pty_spike.py` is a thin console over the shared synchronous
`PtyTransport` and process-ownership helpers. It adds operator observations and
line input; it does not implement another transport, scheduler or acceptance
engine. Activate the development environment and run from the repository root:

```sh
spike_dir=$(mktemp -d)
python scripts/codex_pty_spike.py \
  --executable "$VIRTUAL_ENV/bin/python" \
  --cwd "$spike_dir" --output-dir "$spike_dir/logs" \
  --rows 24 --columns 80 --timeout 60 --transcript-cap 1048576 \
  -- "$PWD/tests/fixtures/fake_terminal_client.py" \
  --scenario input-wait --artifact-dir "$spike_dir/artifacts" --timeout 60
```

The output directory must be new and its parent must exist. At `ready`, enter
`/submit TASK example task`. At `input_request`, enter `/observe input-wait`,
then `RESPOND example answer`. The fixture writes its artifact, emits completion
and exits. Use `persistent` to retain a live fixture after completion, then send
`QUIT` to exit normally.

| Console command | Action |
|---|---|
| `/submit TEXT` | Send a line and record submission without logging its content |
| `/observe NAME` | Record an explicit operator observation |
| `/resize ROWS COLS` | Change terminal size |
| `/cancel` or `/quit` | Cancel owned execution and clean up |
| Other input | Forward a line without logging its content |

Observation names are `submission`, `input-wait`, `turn-complete` and
`artifact-validated`. They are operator attestations, not parsed client evidence.
Inspect artifacts/checks before attesting validation. Silence, process exit and
an artifact file do not establish task success.

The harness launches an executable with an argument list and inherited environment,
with a controlling terminal and configurable size. Echo and output newline
translation start disabled; canonical input remains enabled. A client can change
terminal settings or echo secrets, so output remains sensitive. Input is line
based, bounded to 4095 bytes per line. EOF stops input forwarding while capture
continues. The harness deadline includes input waits; production active-time
accounting is separate.

Private output contains `retention.json`, raw/display segment pairs and bounded
`events.jsonl` metadata. The transcript cap covers combined raw/display content;
zero retains no content. Use [manifest-aware replay](../../docs/ARCHITECTURE.md#transcript-retention-and-replay)
rather than concatenating files or printing raw terminal controls.

Cleanup uses bounded SIGINT/SIGTERM stages (`--grace`, default 1.5 seconds),
force-kills/reaps the direct client if needed and cleans the live owned group.
Its anchor reserves group identity until cleanup. Descendants escaping that
group remain outside this native harness guarantee; it supplies no filesystem
or network sandbox. Closing the harness cancels work. Use the
[production CLI](../../docs/CLI.md#observing-runs) for detach/reconnect.

Harness exits are 124 for deadline expiry, 130 for operator cancellation/Ctrl-C,
127 for reported launch failure and 2 for configuration/input errors. Otherwise
it returns client status, which is not task acceptance. Real-client protocol
probes belong to the separate [Codex reproduction procedure](../../docs/CODEX_COMPATIBILITY.md#reproduction).

## Codex structural fixtures

`codex_exec_success.jsonl` and `codex_exec_denied.jsonl` preserve event/item shapes
reviewed from the Phase 1 compatibility captures. Their identifiers, commands,
message text, and usage values are synthetic; they contain no raw private output.
They are input data only and never execute the command strings they contain.
The success fixture includes prompt/completion-like answer text. The denied
fixture includes a failed tool command followed by normal turn completion.
`tests/test_codex_adapter.py` feeds them at arbitrary byte boundaries and adds
synthetic malformed/unknown protocol cases. These checks do not establish new
client versions, live input, permissions, or cancellation capabilities.

## Claude selected observations

`claude_observations.json` contains selected real init/result fields from the
2026-12-22 UTC Claude Code 2.1.319 PTY probes. Provenance includes each full raw
capture's SHA-256; paths are replaced and unrelated fields omitted. It is not a
complete transcript. See `docs/CLAUDE_COMPATIBILITY.md` for private evidence and
capability limits. Synthetic clients and mutated inputs in `test_claude_probe.py`
exercise probe behavior and do not establish new real-client support.

## Claude production parser fixture

`claude_print_success.jsonl` is a sanitized selected-field replay of the real
Claude Code 2.1.319 Step 1 `artifact/transcript/raw.bin` capture retained privately
under `.ai-orchestrator/compatibility/claude-step1-20261222/`. Raw SHA-256:
`14da9e2f1e18692d5b9a4604e1b51735c7d59e05be7a254f6eaad81b3b2f855e`.
Event order/types, init tool/version/extension fields, result classification,
usage and terminal counters come from that capture. Session/event/tool IDs,
message text, tool inputs/results, and rate-limit details are sanitized examples;
unneeded fields are omitted. This is not a complete original wire transcript.

`test_claude_adapter.py` mutates this fixture for malformed, oversized, denied,
contradictory and split streams. `test_backend.py` replays it through a real owned
PTY with a controlled boundary, writing an early artifact and exercising parser
fault cleanup/cancellation. These synthetic boundary cases do not certify a real
container, new version or mixed-client CLI workflow. Raw capture and escaped
display remain the shared transport's responsibility.

## Supervised terminal fixtures

`test_claude_interactive.py` constructs synthetic terminal screens and adversarial
redraws based on observed Claude Code 2.1.319 menus. They test split UTF-8/control
sequences, bounded screen/escape/grapheme memory, current declared-file selection,
spoofed startup text in the main screen, stale actions, denial and EOF. They are
not original terminal captures or new compatibility evidence.

`StagedManualFixture` in `backend_adapter.py` uses a deterministic local PTY to
exercise request replacement, claim ownership, uncertain delivery, wait timing,
append-only completion intent and clean-exit validation through the production
backend. Real compatibility is established only by the separately retained
opt-in production acceptance results.

## Planning acceptance fixtures

`planning_acceptance.py` scripts planner, worker and synthesis artifacts inside
owned containers for `test_planning_acceptance.py`; no authentication or model is
used. Task keys deliberately differ from output names. Rehearsal evidence is
labelled `scripted_engine_fixture` and cannot close real-client gates. Proposal
attacks and capture/acceptance/synthesis crashes remain deterministic lifecycle
injections. See the [planning runbook](../../docs/CLI_ACCEPTANCE.md#planning-and-synthesis-acceptance).
