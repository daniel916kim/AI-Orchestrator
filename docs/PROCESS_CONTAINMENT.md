# Process containment

Native PTY groups cannot contain tools that escape into other groups/sessions;
forced native tool cleanup remains unknown and blocked by default. Registered
Linux containers provide independent cleanup on macOS 26.3 arm64. Client
capability declarations and fixture success cannot expand that guarantee.

## Owned container boundary

`transport/container.py` accepts only a pinned local image, explicit Unix socket,
registered guest paths and optional existing credential volume. No arbitrary
engine flags, image pulls, host-home/engine-socket mounts or credential copying.
Legacy `container=None` remains native; omitted credential layout means Codex.

| Verified launch constraint | Value |
|---|---|
| Engine/image | Same Linux/cgroup-v2 engine identity; exact registered image without declared volumes |
| Privilege/isolation | Non-root UID/GID, dropped capabilities, no-new-privileges, private PID/cgroup/IPC namespaces, init, no restart, bridge networking, read-only root |
| Resources | 256 PIDs, 2 GiB RAM, two CPUs; `/tmp` and `/home/agent` tmpfs each 256 MiB |
| Mounts | Writable attempt only at `/workspace`; read-only PTY shim; optional exact credential volume |
| Invocation | Exact entrypoint/argv/cwd/environment; private engine configuration with inherited endpoint/context overrides removed |
| Terminal | Shim sets actual dimensions and disables echo/output newline translation before exec |

Creation intent precedes workload start; immutable ID and random owner token are
journalled before attach. Attach-CLI death does not invalidate the boundary.
Cleanup requires engine-confirmed scope absence and local cleanup independently
of guest exit status; a successful Docker attach exit is insufficient. Host
[project checks](CHECK_EXECUTION.md) use their own execution boundary.

Abandoned cleanup treats journals as evidence. Version-2 private, bounded,
no-symlink journals must match database attempt/session/workspace bindings and
unchanged profile registration, endpoint/image/credential policy and all launch
constraints. Verify engine, immutable ID, exact name and owner labels immediately
before destruction. Only exact-name/ID lookups are allowed; never broad labels,
prefixes or scope adoption.

SQLite records cleanup intent/discovered IDs before engine mutations; journals
remain unchanged. Same-engine ID/name absence completes cleanup idempotently,
including a crash after removal. Missing ID plus absent name cannot exclude a late
create and stays held. Legacy/unbound/malformed journals, engine loss/change,
foreign labels, name reuse, drift or contradictions retain holds. Container removal
cannot release unrelated process/workspace/request/coordinator holds.

| Deadline | Bound |
|---|---|
| Engine commands | Normally 10 seconds; stop/removal 5 seconds; direct CLI reaping up to 2 seconds |
| Live startup/version probe | Remaining startup/task deadline, cancellation polled within 100 ms |
| Cleanup | Independent bounded commands; interrupted create/start can leave daemon-effect uncertainty even after CLI reaping |

Native signalling requires a live protected handle. Host/boot/process-start
observations are diagnostic; missing/reused PIDs cannot prove escaped descendants
absent. There is no persisted-PID signalling or generic force-clear.

## Registered profiles

| Protocol | Guest / layout | Nested sandbox | Exact build/image |
|---|---|---|---|
| Codex exec | `/usr/local/bin/codex`, `codex` | `true` | [Codex registry](CODEX_COMPATIBILITY.md#registered-configuration) |
| Claude print/supervised | `/usr/local/bin/claude`, `claude` | `false` | [Claude registry](CLAUDE_COMPATIBILITY.md#registered-configuration) |

Guest Python is `/usr/local/bin/python3`. Actual versions are checked in disposable
owned scopes before launch; registration is reviewed source, not a user receipt.
Changed builds/images/hosts/engines need separate verification. Codex authentication
mounts at `/home/agent/.codex`; Claude at `/home/agent/.claude` with fixed
`CLAUDE_CONFIG_DIR`. Unknown/cross-client layouts are rejected. Containment does
not establish client filesystem/network policy support.

## Codex image and login setup

Use the [profile](../examples/orchestrator-container.toml) and
[image recipe](../containers/codex-linux/Dockerfile). Its private build context must
contain the checksum-verified official `codex-package-<target>.tar.gz` extracted as
`codex-package/`, with reviewed `BASE_IMAGE` by digest. Preserve `bin/codex-code-mode-host`,
`bin/codex-exec-server`, `codex-package.json`, `codex-path/` and `codex-resources/`;
the standalone CLI archive omits required helpers. The recipe checks these files.
Building/pulling and client login are explicit operator actions.

Initialize only a **fresh** volume for the host UID/GID. The temporary root process
below only sets that volume's ownership; application attempts remain non-root.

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

Complete the client-provided browser flow, then set that exact `credential_volume`
in private TOML. Do not share codes/files or mount host authentication. Login alone
does not register an image/version or enable production execution.

### Constrained inner-sandbox support

`nested_sandbox=true` selects a packaged derivative of Docker's pinned default-deny
seccomp baseline. It adds only clone, unshare, mount, umount2, pivot_root and setns
for rootless inner sandboxing; other baseline rules remain. The syscall surface
expands, while namespace capabilities, dropped outer capabilities, private namespaces,
read-only root and no-new-privileges still apply. Privileged mode, extra capabilities
and unconfined filters are unavailable.

Baseline/source/Apache-2.0 license live in [transport/policies](../src/ai_orchestrator/transport/policies/SOURCE.md).
The boundary verifies and records its digest; drift fails closed. Helper tests must
deny a write permitted by the outer workspace mount. This proves local enforcement,
not authenticated model completion or broader client policy support.

## Claude image and login setup

The [Claude container guide](../containers/claude-linux/README.md) owns binary
provenance, deliberate building/login and probe commands. Claude uses the normal
engine syscall filter and file-only production tools; Bash cleanup probes are
separate diagnostic variants. The Codex nested policy is not applied to Claude.

## Workspaces

Container checkouts contain only the recorded commit, without source configuration,
remote, shared objects or host gitdir references. Review rechecks Git identity/branch.
Native attempts use linked worktrees; see [preparation](EXECUTION.md#workspace-preparation).

## Verification

Use an existing reviewed Linux Python image without declared volumes. Tests never
pull images. Export both variables so every command receives them:

```sh
export AI_ORCHESTRATOR_CONTAINER_IMAGE=sha256:YOUR_FULL_LOCAL_IMAGE_ID
export AI_ORCHESTRATOR_CONTAINER_SOCKET=/absolute/local/docker.sock
python -m unittest discover -s tests -p test_container.py -v
python -m unittest discover -s tests -p test_abandoned_cleanup.py -v
```

The latter abandons/reconciles an owned scope while preserving an unrelated
container. Docker Desktop/macOS and the declared [Linux fixture host](CHECK_EXECUTION.md)
(Docker 29.1, cgroup v2) are distinct from registered client acceptance. Optional client version/helper
probes require `AI_ORCHESTRATOR_CONTAINER_CLIENT_VERSION` matching the candidate.
[Real acceptance](CLI_ACCEPTANCE.md) independently requires live escaped tools,
forced client death, heartbeat cessation after scope removal, engine-confirmed
absence, local cleanup and surviving unrelated controls. Keep originals private.
