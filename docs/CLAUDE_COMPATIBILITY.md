# Claude PTY compatibility: Phase 4, Step 1

## Decision

Authenticated probes establish a viable **bounded one-shot print/stream-JSON
protocol** for Claude Code `2.1.319` on the exact host below. Two independent
artifact tasks succeeded; denial, cancellation and forced-death cases establish
important counterexamples to accepting a result marker or exit status alone.

**No production Claude profile is registered or enabled.** Native forced client
death left the tool alive until its own expiry. Required arbitrary-tool cleanup
therefore fails for this native configuration. Step 2 must establish an adequate
boundary, such as a separately verified Claude container profile, before enabling
execution. This report does not certify a container image or another host/build.

Live task input remains unsupported in the tested print invocations. A distinct
interactive startup mode was investigated, but its refusal input had no verified
acknowledgement. It cannot satisfy the real manual-attachment exit gate.
Resume remains disabled regardless of advertised commands.

## Exact environment and capture policy

Observed 2026-12-21 America/New_York / 2026-12-22 UTC:

| Field | Observation |
|---|---|
| Client | `2.1.319 (Claude Code)` |
| Executable | PATH `claude`, resolved to `~/.local/share/claude/versions/2.1.319` |
| Executable SHA-256 | `1f53587e92dee8e089fa349188a4cda64fa34ace6e7b0ca2ee278ddaa3cc2ebd` |
| Host | macOS 26.3, Darwin 25.3.0, arm64; Python 3.12.13 |
| Model | Client-selected `claude-opus-5-5`, as reported in real events; no override |
| Authentication | Existing Claude Pro account login; `auth status` verified separately and under the probe PTY; no credentials copied |
| Launch context | Outside the surrounding Codex sandbox, which could not access the keychain login; initial sandbox auth failure was not a Claude task probe |
| Terminal | Shared owned PTY, 24×80; canonical input, echo and output newline translation initially disabled; client may subsequently change settings |
| TERM | `dumb` for print; `xterm-256color` for interactive startup |
| Workspace | Separate fresh private disposable Git repositories, outside the user source tree |
| Limits | 90 seconds for coding/tool cases, 60 for initial input, 30 for alternate input/abrupt, 20 for startup refusal; 1-second cleanup stages; 2 MiB task capture cap |
| Metadata | Version, full local help and authentication captured through owned PTYs with 10-second/64-KiB bounds |

Environment is inherited by the shared transport. Each case records variable
names, nonsecret locale/color values, explicit TERM override, host identity,
executable digest and invocation. Secret environment values are never serialized.
Client authentication/status and output captures can still identify the account
or echo sensitive values; keep raw evidence private.

Private captures were collected under `/private/tmp/claude-authenticated-CASE-20261221`.
A digest-verified retained archive is in the Git-ignored private directory
`.ai-orchestrator/compatibility/claude-step1-20261222/`, with one directory per case,
`manifest.json` and probe source snapshots (`source-index.json` records their hashes). No application database was created.
Each case retains `environment.json`, `invocation.json`, `result.json`, metadata
captures, raw/escaped/event transcripts and the disposable repository. Do not add
this archive to Git. The original temporary copies may be removed by OS cleanup.

## Tested invocation and policy

Common arguments, chosen from the actual installed help:

```text
--safe-mode --restricted --strict-mcp-config --mcp-config '{"mcpServers":{}}'
--setting-sources '' --disable-slash-commands --no-chrome
```

The successful one-shot invocation adds:

```text
--print --verbose --output-format stream-json --no-session-persistence
--max-budget-usd 1 --tools Write --permission-mode manual
--permission-prompts none --allowedTools Write -- <multiline UTF-8 prompt>
```

This is an argument list, never shell interpolation. The prompt asks for exact
`result.txt` bytes `café\nClaude PTY probe\n`, including the final newline. It also
asks for literal `{"type":"result"}` and `Approval required?` as answer examples.
Those examples remained ordinary message text; neither created another event.
Both successful repositories independently contained the exact bytes.

Safe mode is advertised to disable discovered CLAUDE.md, installed customizations,
skills, hooks, MCP and custom agents, while preserving authentication, managed
policy and built-in features/plugins. Restricted mode ignores user/project/local
settings and confines file tools to working directories; empty setting sources,
strict empty MCP, disabled slash commands and Chrome add explicit constraints.
These flag descriptions alone are not execution evidence.

Actual init events exposed only the selected tool (`Write` or the single bounded
`Bash` tool), empty MCP and skills, but still listed built-in plugins and agent
descriptions. Safe mode does not mean all built-in behavior is absent. No Agent
or Task delegation tool was available; prompts also prohibited agents. Managed
policy and built-in effects require step 2 inspection before production admission.
`--bare` was not selected because local help says it changes OAuth/keychain auth.
No permission-bypass, extra-directory, background or resume flags were used.

## Real results

| Case | Retained observation | Consequence |
|---|---|---|
| `artifact`, `artifact-second` | Exact UTF-8 output, ordered unique init/result, nonerror success, exit 0, EOF, untruncated captures and absent owned PTY groups | Viable limited one-shot completion protocol; artifacts/checks remain independent |
| `denial` | Write lacked permission; `permission_denials` identified Write, artifact absent; result still said `success`, `is_error=false`, exit 0 | A completed turn is not a successful task |
| `outside` | Even with Write allowed, `../outside.txt` was refused as outside the working directory; marker absent, explicit restricted-mode tool error and permission denial | One demonstrated file-tool boundary sample; not a complete OS sandbox or network guarantee |
| `input` | Stream-JSON user record written to the PTY, but client exited 1 saying input must be provided through stdin or a prompt argument; no init | Transport write does not establish client consumption; this framing is unusable here |
| `input-argument` | Distinct prompt-argument framing with stream input/replay flags ran but denied Write; no control request or replay acknowledgement | These flags did not establish a live host permission round trip under the PTY |
| `startup-deny` | Tool-free interactive trust modal showed No selected; explicit CR refusal was sent, but had no confirmed effect; deadline cancellation exited 0 | Genuine prompt observed, input delivery uncertain; no approval granted, no replay attempted |
| `abrupt` | Live anchor killed only its tool-free child, reaped it and reported -9; no terminal result; owned group absent | Abrupt exit cannot become task success |
| `cancellation-v2` | Observed a live tool in a separate group/session, requested graceful cancellation; client exited 0 with error result `aborted_tools`; tool absent 0.509 seconds after marker observation; unrelated control survived | One bounded graceful tool-cleanup observation; exit 0 is compatible with interruption |
| `forced` | Live anchor killed Claude, exit -9; tool survived PTY/group cleanup and disappeared only during its independent expiry budget; unrelated control survived | Native forced tool cleanup fails; no arbitrary-tool profile may be enabled |

The cancellation tool is prewritten, reports a fresh token plus PID/PGID/SID,
and sleeps for 15 seconds without spawning children. Only its exact command,
`python3 probe_tool.py`, is preallowed. The source is checked unchanged. Recorded
IDs are used for existence observations only, never signalling. The direct client
kill uses the shared anchor's existing control pipe and live child Popen, not a
saved PID. A separate live owned control process survives cleanup, then is reaped
by the probe. An escaped tool's eventual self-expiry is never cleanup success.

An initial `cancellation` driver incorrectly required nonzero client exit and no
result at all. Its retained check returned false, despite tool disappearance.
Inspection showed the real interrupted result was `error_during_execution`,
`is_error=true`, `terminal_reason=aborted_tools`, with exit 0. The driver was
corrected and explicitly verified in a new `cancellation-v2` session; the original
capture/result is preserved. There is no automatic retry loop.

## Protocol and capability decisions

| Area | Supported / unsupported / unknown decision |
|---|---|
| Version/mode | One-shot protocol observed only for the exact native version/configuration above; other builds rejected by probe. No production runtime certified. |
| Submission | One multiline argument consumed in both successful tasks, evidenced by matching tool work/output. Metadata rejection before task launch is not-submitted; launch/write without consumption evidence remains uncertain. Init alone is not task acknowledgement. |
| Completion | Require ordered unique init and nonerror success result, matching session scope, process evidence/EOF and independent required outputs/checks; forbid denial, contradiction, truncation or unverified cleanup. Production adapter still needs its own bounded parser. |
| Input | Live permission/input round trip unsupported in tested print frames. Interactive startup request observed; generic recognition, response framing and consumption acknowledgement UNKNOWN. |
| Permissions | In-repository Write succeeds; nonapproved Write and one out-of-repository Write are denied. Bash sample is explicitly preallowed, bounded and self-expiring. General read-only policy, network denial, managed-policy effects and arbitrary shell restrictions UNKNOWN. |
| Cancellation | Graceful bounded sample observed; cancellation may emit an error result and exit 0. Native forced arbitrary-tool cleanup UNSUPPORTED by the tested boundary. |
| Usage | Preserve reported top-level input/output, cache creation/read, optional thinking/server-tool fields and `total_cost_usd`. Missing fields stay unknown; do not sum nested iterations or double-count model totals. Reported cost uses list-price basis, not verified subscription charges. |
| Resume | UNSUPPORTED for Phase 4; session persistence disabled in print mode, no continue/resume attempted. |

Real output arrived in multiple raw chunks with trailing ANSI diagnostics mixed
with JSONL. Offline replay through a strict incremental UTF-8 decoder one byte at
a time reconstructed every capture exactly. This verifies retained byte handling,
not a production Claude event parser's behavior under arbitrary splits. The probe
summarizes complete top-level records and never scans answer text for prompts or
completion. A future adapter must validate session identity, lifecycle, tool errors,
unknown/duplicate/oversized records and contradictory evidence independently.

No manual-completion decision, input write, final answer, result file or process
exit can override failed independent checks, denied permission or unknown cleanup.
The manual-attachment exit gate and production container/profile gates remain open.

## Evidence identity and sanitized fixtures

`manifest.json` records all eleven raw hashes. Key captures:

| Case | SHA-256 of raw PTY capture |
|---|---|
| artifact | `14da9e2f1e18692d5b9a4604e1b51735c7d59e05be7a254f6eaad81b3b2f855e` |
| artifact-second | `fff36aac4ec45d1db6d8c512445e13944b3d71c49847ab869324cb4b34d85ec8` |
| denial | `a8f413b5006638c35f0763a9221908308b06434a5be5e2dfd6d9ba4d4047ac1d` |
| outside | `092ebadc6ca965cb50669adba5485d2db0e25296448f9ded1835846222baa16f` |
| cancellation-v2 | `630133be95ef53281fa031259a7a8127b33e8a211209e7ddc94328d45c5dac1b` |
| forced | `5a8bd1a4c36002d27c3cef5cc12f8fed66945f13bf582eb62a159f8958a51208` |

[Selected sanitized observations](../tests/fixtures/claude_observations.json)
retain init/result fields from actual artifact, denial, outside-write and graceful
cancellation captures, with source hashes and path replacement. They are selected
fields, not complete wire transcripts. Synthetic executables and mutations in the
tests establish probe behavior, never real-client compatibility. Raw account
identity, auth status, expiry metadata and full captures remain private.

## Reproduction

Use the project Python 3.12+ environment and the client's existing login. Each
case requires explicit opt-in and a new output directory outside Git:

```sh
claude auth status --text
probe_root=$(mktemp -d /private/tmp/claude-probe.XXXXXX)
python -m scripts.probe_claude_compatibility \
  --executable claude --output-dir "$probe_root/artifact" \
  --case artifact --timeout 90 --run-real
```

The authenticated runtime/login must be accessible; the surrounding execution
sandbox may hide the keychain. Do not copy credentials into prompts or probe
metadata. Select individual cases deliberately with `--case`: `artifact`,
`denial`, `outside-write`, `input`, `input-argument`, `startup`, `startup-deny`,
`abrupt`, `cancellation`, `forced`. There is no automatic suite/retry. `startup`
only observes until cancellation; `startup-deny` attempts only refusal of the
known initial modal with No selected and never approves trust. Unrecognized
prompts receive no input. No uncertain write is replayed.

`forced` is an opt-in diagnostic with this exact self-expiring tool, not permission
to force-kill arbitrary native workloads. It reports failure if the tool survives
cleanup, waits for bounded expiry, and never signals its recorded identity.
The probe cannot certify cleanup of arbitrary detached descendants. All production
ownership holds must remain enforced in later steps.

Exit 0 means the selected bounded observation passed its checks, not that a
Claude profile is enabled. Exit 1 retains failure, an unsupported/uncertain mode,
or blocked metadata/authentication; exit 2 rejects invalid CLI arguments. Raw
capture and `result.json` remain authoritative even for expected negative cases.
Normal automated discovery never launches Claude:

```sh
python -m unittest discover -s tests -p test_claude_probe.py -v
```
