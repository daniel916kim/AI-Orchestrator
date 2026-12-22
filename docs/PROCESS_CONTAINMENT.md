# Process containment implementation decision

The current native macOS execution backend cannot yet guarantee cleanup of every
Codex tool after forced client death. Keep forced cleanup UNKNOWN and required by
default until an enforced execution boundary and real acceptance evidence exist.
This document records the platform investigation and the implementation choices.
Container execution was selected and is implemented below; native privileged
integration remains a design alternative.

## Observed platform constraints

Investigation on macOS 26.3 / Darwin 25.3.0 arm64, 2026-12-19:

- The installed `sys/event.h` says NOTE_TRACK, NOTE_TRACKERR, and NOTE_CHILD have
  been unsupported since macOS 10.5. Registering NOTE_FORK | NOTE_TRACK against the
  probe's own process returned an EV_ERROR event with data 45 (ENOTSUP).
- The same header says NOTE_FORK does not pass the child PID through the actual
  kevent. A notification followed by a process-list scan is not atomic recursive
  ownership: short-lived intermediate parents can exit between observations.
- Existing anchor ownership safely reserves the original process group, but
  `setsid`/`setpgid` descendants can leave it. More process-group signalling does
  not establish ownership of those processes.
- Audit-token signalling can distinguish process incarnations, but a safe signal
  target does not prove that every descendant has been discovered.
- The installed Endpoint Security client interface requires Apple's entitlement
  and TCC authorization. The current macOS interface also requires privileged
  execution. The application has no such signed helper or installation flow.

These findings agree with Apple's primary sources:

- [XNU process filter](https://github.com/apple-oss-distributions/xnu/blob/main/bsd/kern/kern_event.c)
  explicitly rejects NOTE_TRACK/NOTE_TRACKERR/NOTE_CHILD.
- [XNU libproc interface](https://github.com/apple-oss-distributions/xnu/blob/main/libsyscall/wrappers/libproc/libproc.h)
  declares audit-token signalling.
- [Apple's Endpoint Security entitlement](https://developer.apple.com/documentation/bundleresources/entitlements/com.apple.developer.endpoint-security.client)
  must be requested from Apple.
- [Endpoint Security client requirements](https://developer.apple.com/documentation/endpointsecurity/client)
  distinguish missing entitlement, privilege, and TCC authorization.

The local SDK and observed host are the immediate compatibility authority;
upstream main or documentation for newer OS versions does not enable this host.
No system security settings have been disabled or changed.

## Container-backed execution

Use a dedicated Linux container per attempt, with a private cgroup/PID namespace.
The supervisor owns a live handle to the exact full container ID, independent of
its attached CLI and the Codex leader. Cleanup stops/removes that execution scope
and verifies it is empty even when guest descendants change group/session or
reparent. Engine failure, incomplete removal, or uncertain inspection holds new
execution rather than claiming cleanup.

Implementation work:

1. Add an explicit execution-boundary interface for launch, graceful cancellation,
   forced cleanup, and cleanup evidence. Boundary guarantees must be distinct from
   client protocol capabilities; user configuration cannot assert verified cleanup.
2. Add a local-engine container implementation with bounded commands, immutable
   image/container identity, no automatic pulls/restarts, no privileged mode, no
   host PID namespace, no runtime socket mount, and only explicit attempt mounts.
   Containment must be established before the client starts.
3. Add an evidence-backed Linux Codex profile rather than reusing macOS binary,
   version, sandbox, or authentication observations. Establish a deliberate client
   login procedure without copying the host's credential files into task inputs.
4. Integrate the scope with PTY capture, backend cleanup events, supervisor stop,
   and lost-owner holds. Persisted container IDs are evidence for explicit
   reconciliation, not authorization for an automatic replacement attempt.
5. Verify enforcement and cleanup under abrupt Codex death, rapid fork/exec,
   double-fork/setsid, repeated cancellation, slow output, and engine interruption.
   Do not infer host filesystem/network permissions merely from container use.

This changes the execution runtime and adds a local container-engine dependency.
Availability of a CLI binary alone does not establish a working engine, image,
Linux client, authentication, or validated policy.

## Native macOS privileged helper

Keep native execution, but add a signed, narrowly scoped Endpoint Security helper
with the required entitlement and authorization. This is a larger installation
and trust-model change; no entitlement, installation, or OS approval is implied
by the current application configuration.

Implementation work:

1. Obtain an appropriate signing identity/entitlement and define a reviewed helper
   installation, authorization, update, and removal procedure.
2. Establish authenticated per-attempt ownership before spawning Codex, and retain
   incarnation-specific identities for fork/exec/exit events across reparenting.
3. Treat sequence gaps, event loss, resource limits, authorization failures, and
   helper death as containment failures. Prove complete membership and shutdown
   under concurrent forks; an event subscriber alone is not a cleanup guarantee.
4. Signal only identities authorized by the live owning scope. Authenticate and
   bound helper IPC; a caller-provided PID or stored process record is insufficient.
5. Run the same adversarial cleanup and unrelated-process control tests before
   enabling any execution guarantee or updating Codex capability evidence.

This option requires OS privileges and signing prerequisites that cannot be
supplied by editing the Python process-group implementation.

## Required acceptance for either choice

Start a controlled tool that creates its own session and another that double
forks, plus an unrelated control process. Establish their identities while the
scope is live. Forcibly terminate the owned client through valid live authority;
verify tools stop before self-expiry, the scope is empty, descriptors close, and
the unrelated control stays alive. Include rapid-fork races, repeated shutdown,
owner/backend failure, and identity reuse rejection. Never use a saved PID as
signalling authority or turn a partial scan into a cleanup-confirmed event.

After deterministic enforcement tests, repeat the real Codex coding,
detach/reconnect, graceful cancellation, and forced-death cases in
[the CLI acceptance procedure](CLI_ACCEPTANCE.md). No capability is promoted and
no phase is marked complete solely from this investigation or design.

## Selected implementation and current evidence

Container execution was selected. `transport/container.py` now owns the local
engine/container scope; `ClientProfile.container` persists immutable runtime
settings, while legacy records decode with `container=None`. TOML accepts only a
fixed image ID, explicit Unix socket, guest executable/Python paths, and an
optional existing local credential volume. Arbitrary engine flags are rejected.

Before launch, the scope verifies Linux/cgroup-v2 engine identity, the pinned
image, absence of image-declared volumes, non-root user, private namespaces,
capability drop/no-new-privileges, read-only root, resource limits, and exact
mounts. The writable attempt is `/workspace`; the guest PTY shim is mounted
read-only. The shim sets real terminal dimensions and disables echo/output newline
translation before exec. Engine configuration is private and inherited Docker
endpoint/context overrides are removed. Images are never pulled automatically.

The scope journals creation before any workload start and captures the full ID
and owner token before attachment. Failed create replies are resolved only by the
same live scope's random name/token, never from a restored record. The attach CLI
may die without invalidating the container handle. Stop/removal targets the exact
verified container; a successful engine query must confirm absence afterward.
A changed/unavailable engine or unverified removal yields unresolved cleanup and
blocks replacement. Scope journals remain beside run history for explicit
reconciliation; there is no automatic adoption after supervisor loss.

The backend cleans the execution boundary even on persistence/adapter failure,
requires its cleanup proof independently of the client's capability declarations,
and records the inspected guest exit status rather than trusting a successful
host attach process. Project checks remain independently executed on the host by
the existing verified checker; their executable paths are not guest commands.

Controlled Docker Desktop tests on this macOS host used an already cached Linux
arm64 image, without a pull or AI task. The guest client spawned rapid
intermediates and double-forked descendants into new sessions. They kept writing
heartbeats after their direct client was forcibly killed. The host attach CLI was
then killed through its live anchor, and scope removal stopped the descendants
before their self-expiry. Both a host control process and a separate control
container remained running. The guest PTY was separately checked as 24×80 with
escaped/captured output. These establish this runtime path's controlled cleanup
behavior, not Linux Codex protocol, login, permissions, or real task acceptance.

Reproduce the opt-in controlled tests with an existing reviewed Python Linux image
that has no declared volumes (no image is pulled by the tests):

```sh
AI_ORCHESTRATOR_CONTAINER_IMAGE=sha256:YOUR_FULL_LOCAL_IMAGE_ID \
AI_ORCHESTRATOR_CONTAINER_SOCKET=/absolute/local/docker.sock \
python -m unittest discover -s tests -p test_container.py -v
```

Use [the candidate configuration](../examples/orchestrator-container.toml) and
[the image recipe](../containers/codex-linux/Dockerfile) for Linux Codex setup.
The recipe's private build context must contain the checksum-verified official
`codex-package-<target>.tar.gz` extracted under `codex-package/`, with a reviewed
Python base supplied as `BASE_IMAGE` by digest. Preserve the package layout,
including `bin/codex-code-mode-host`, `bin/codex-exec-server`, `codex-package.json`,
`codex-path/`, and `codex-resources/`. The standalone CLI archive omits helpers
required for tools in the observed release. The recipe checks required files
before completing its build.
Building/pulling an image and logging in are explicit operator actions; the
application does neither. Use the Linux client's own login flow into the selected
credential volume, initialized for the host UID/GID. Do not mount the Docker
socket, host home, or host Codex credentials into the worker.

`adapters/codex_linux.py` registers only the exact image/version verified below.
The native macOS compatibility report is unchanged. Other Linux images/versions
remain blocked before workspace allocation. The registry is reviewed source,
not a user-provided assertion or self-issued receipt. The version is also checked
inside its own disposable owned scope immediately before execution.

Client-managed login and the replacement image's bounded real compatibility
probe have now passed (evidence below). The observed image/version is now registered; production CLI acceptance is
recorded in [the acceptance report](CLI_ACCEPTANCE.md). Native forced cleanup remains
UNKNOWN; container test success does not promote that native capability.

### Local candidate image and authentication handoff

A candidate arm64 image was built locally from the official
[OpenAI 0.179.0-alpha.5.1 release](https://github.com/openai/codex/releases/tag/rust-v0.179.0-alpha.5.1)
and a digest-pinned Python 3.12 Linux base, with the complete matching package
and Git installed in the image. This replaces the earlier standalone-binary
candidate after the authenticated failure recorded below. The downloaded archive's
published SHA-256 was verified before extraction. The earlier candidate's version
and root/exec help ran inside owned scopes; the fixed exec flags are present.
Each replacement image needs its own version and sandbox checks. The client home is a separate
private `/home/agent` tmpfs because this client rejects helper creation under
`/tmp`. These checks ran without authentication or a model task.

Local candidate image ID:

```text
sha256:7f96df7a00fe7258f919fe345cf880fc52160271ebf0d8c69e9923b56482184f
```

Private build/provenance/help/scope evidence is retained at
`/private/tmp/ao-codex-linux-20261219/` until OS cleanup. This is a local candidate,
not a published image. Only this exact local image/version is registered;
acceptance results and remaining limits are recorded separately.

To authenticate deliberately in a terminal, create a **fresh** named volume and
initialize only that volume for your host UID/GID. The following login uses the
Linux client itself; it does not copy any host credential files. The temporary
root process is used solely to set ownership of the newly created volume, never
for an application attempt:

```sh
codex_image=sha256:7f96df7a00fe7258f919fe345cf880fc52160271ebf0d8c69e9923b56482184f
codex_volume="ai-orchestrator-login-$(uuidgen | tr '[:upper:]' '[:lower:]')"
docker volume create "$codex_volume"
docker run --rm --pull=never --network=none --read-only \
  --cap-drop=ALL --cap-add=CHOWN --user 0:0 \
  --mount "type=volume,src=$codex_volume,dst=/auth" \
  --entrypoint /bin/sh "$codex_image" \
  -c 'chmod 700 /auth && chown "$1:$2" /auth' sh "$(id -u)" "$(id -g)"
docker run --rm -it --init --pull=never --read-only \
  --cap-drop=ALL --security-opt no-new-privileges=true \
  --user "$(id -u):$(id -g)" \
  --tmpfs /tmp:rw,nosuid,nodev,mode=1777 \
  --tmpfs "/home/agent:rw,nosuid,nodev,mode=0700,uid=$(id -u),gid=$(id -g)" \
  --mount "type=volume,src=$codex_volume,dst=/home/agent/.codex" \
  --env HOME=/home/agent --env CODEX_HOME=/home/agent/.codex \
  --entrypoint /usr/local/bin/codex "$codex_image" login --device-auth
```

Complete the client-provided authentication in your browser, then set
`credential_volume` to that exact volume name in a private candidate TOML. Do not
share authentication codes or credential file contents. Authentication alone does not enable production execution; the exact image/version
must also match the reviewed compatibility registry.


### Constrained inner-sandbox support

Docker's built-in filter denied creation of the user namespace required by this
Codex build. `nested_sandbox = true` explicitly selects a packaged derivative of
the pinned Docker default-deny syscall baseline. It adds only clone, unshare,
mount, umount2, pivot_root, and setns operations required by rootless inner
sandboxing. This expands the reachable syscall surface relative to the engine's
built-in profile; all other baseline rules remain intact. The kernel still
requires capabilities in the appropriate namespace. The outer container retains
its dropped capabilities, private PID/cgroup namespaces, read-only root and
no-new-privileges. Privileged containers, extra capabilities, and unconfined
filters are not available through this option.

The original baseline, source commit, and Apache-2.0 license are bundled in
`transport/policies/`. The scope verifies the applied policy and records its
digest. A changed baseline fails closed pending review. Controlled tests run the
actual Codex sandbox helper and verify it denies writing a file on the outer
container's otherwise writable workspace. This is local enforcement evidence,
not authenticated model/tool completion evidence or a broad permission claim.

### Deliberate real compatibility probe after login

The local private candidate configuration is
`/private/tmp/ao-codex-linux-20261219/orchestrator-container.toml`. Set its
`credential_volume` to the freshly authenticated volume, then deliberately invoke:

```sh
python -m scripts.probe_container_codex \
  --config /private/tmp/ao-codex-linux-20261219/orchestrator-container.toml \
  --output-dir /private/tmp/my-linux-codex-compatibility \
  --run-real
```

This submits one real, bounded task using the existing owned container scope,
PTY transport, Codex interpreter, and independent regular-file verifier. It requires
explicit opt-in and an explicit client-managed credential volume. It retains
private invocation/transcript/result evidence, checks completion and the actual
guest exit, confirms boundary and local descriptor/group cleanup, and never
retries or edits the reviewed compatibility registry. Expected output is exact
UTF-8 data; final-message text is not authority for acceptance. Unsafe file types
or symlink/hard-link aliases cannot satisfy its artifact check.

This compatibility probe is separate from production CLI acceptance. Review its
real evidence before adding the exact image/version to the Linux registry. Then
repeat the production coding/checks, live detach/reconnect and cancellation cases.
The probe always reports `phase2_complete=false`, even when its bounded
compatibility case passes.

### First authenticated probe: missing tool host

The first authenticated Linux probe on 2026-12-20 failed. The client emitted a
warning that `/usr/local/bin/codex-code-mode-host` was absent; both tool calls
failed to spawn that helper and `result.txt` was absent. Guest exit status zero
and a terminal turn marker did not satisfy acceptance. The interpreter rejected
the pre-turn error item, and both container and local transport cleanup were
confirmed. Private evidence remains at
`/private/tmp/ao-linux-compat-20261220-1/`; this result must stay failed.

The image recipe now installs the complete official Linux package rather than
the standalone CLI. The matching arm64 musl package's published SHA-256 is
`dba6da6d85fd485a2ff4e1db1f300a823d6144d44d4a073b6a693f7461d27288`.
Package integrity, image build checks, version checks and controlled sandbox
checks do not establish working authenticated tools. The separately authorized
replacement probe is recorded below. The existing client-managed login volume can be reused without copying
credentials or repeating browser login.

The replacement image above passed all 226 tests on this host, including the
opt-in real client version, inner-sandbox write-denial and controlled escaped-tool
cleanup checks. The log is retained at
`/private/tmp/ao-codex-linux-20261219/package-checks.log`. These checks submitted no
model task.

### Replacement image: authenticated compatibility probe passed

One fresh, explicitly authorized probe passed on 2026-12-20 with image
`sha256:7f96df7a00fe7258f919fe345cf880fc52160271ebf0d8c69e9923b56482184f`
and `codex-cli 0.179.0-alpha.5.1`. Private evidence is retained at
`/private/tmp/ao-linux-compat-20261220-2/` until OS cleanup. The earlier failed
probe remains unchanged.

Observed evidence:

- Submission, session ID, ordered tool/command lifecycle, terminal turn and EOF
  were parsed without protocol errors or transcript truncation.
- The shell command completed with exit zero. Independent regular-file checks
  verified the exact 36-byte UTF-8 `result.txt`, including both final newlines,
  with SHA-256 `56d2eadb4408ec96cd2b6be4266ffe2136f3fe540007af9195918928c847b237`.
  The reserved final-message file was independently verified as a regular file.
- Usage was reported as 22,149 input tokens, 19,694 cached input tokens and 129
  output tokens; reported cache-write and reasoning counters were zero.
- The inspected guest exit status was zero, the owned container scope was
  removed, and local PTY/group/descriptor cleanup was confirmed.

This establishes bounded authenticated shell-tool completion for this exact
candidate under the fixed invocation. It does not prove cancellation during a
real tool run, live detach/reconnect, or production coding/check/review acceptance.
The exact image/version was subsequently registered after reviewing this evidence
and the controlled sandbox/containment checks. Production CLI acceptance is
recorded separately in [the acceptance report](CLI_ACCEPTANCE.md). No second task
was automatically submitted by this probe.

Container attempts now use a self-contained Git checkout at the recorded commit.
The controller fetches only committed objects into private metadata, without a
remote, source configuration, shared object storage, or host gitdir references.
The guest can run ordinary Git commands at `/workspace` without mounting source
Git metadata. Review checks the controller-recorded Git directory identity and
branch before capturing changes. Native attempts retain linked worktrees.

## Claude Linux profile (Phase 4 step 2)

Claude's native forced-death probe left its tool alive, so native execution stays
blocked even when callers relax a cleanup requirement. An independently pinned
Linux Claude image now passed real file operations, denied permissions,
out-of-workspace file access, normal cancellation and forced client death while
a tool kept running. Owned container removal stopped that tool before expiry;
an unrelated host process and container survived. Exact identity and evidence are
in [Claude compatibility](CLAUDE_COMPATIBILITY.md#phase-4-step-2-verified-linux-container-profile).

The explicit Claude credential layout mounts only its own client-managed volume
at `/home/agent/.claude`; no Codex credentials/defaults certify Claude. Legacy
container settings/history retain the Codex layout. Claude uses the ordinary
engine syscall profile, with the same non-root owner, private namespaces,
read-only root, fixed mounts/resources and exact live token/container identity.
The scope verifies credential destination/environment, CPU and tmpfs limits,
private IPC and the actual entrypoint/arguments/working directory before start.

The supported normal profile exposes only Read, Write and Edit. Real Bash cleanup
diagnostics are explicitly bounded opt-in variants, not production shell support.
Unsupported network/read-only policies, extra arguments, new images/builds and
client-asserted cleanup support are rejected. Client `forced_cleanup` remains
unknown; cleanup evidence is supplied separately by the owned boundary. Changed
engines, incomplete removal and lost ownership retain all existing launch holds.
Step 3 now wires this profile through the shared production adapter registry;
see [the parser and selection contract](CLAUDE_COMPATIBILITY.md#phase-4-step-3-shared-registry-and-production-parser).
Mixed-client real CLI acceptance remains Step 7.
