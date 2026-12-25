# Process containment

A PTY process group cannot cover arbitrary client tools: descendants may create
new groups or sessions and survive forced client death. Registered Linux
container profiles provide a separate owned cleanup boundary on macOS 26.3 arm64.
Native arbitrary-tool cleanup remains unknown and blocked by the default cleanup
requirement. Client declarations or fixture tests cannot expand that guarantee.

## Owned container boundary

Registered production clients execute in owned containers.
`transport/container.py` owns the local engine/container scope;
`ClientProfile.container` persists immutable runtime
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
and owner token before attachment. Failed create replies are resolved by the live scope or the separately verified
abandoned-scope path described below, using the exact random name/token and full
immutable identity. The attach CLI
may die without invalidating the container handle. Stop/removal targets the exact
verified container; a successful engine query must confirm absence afterward.
A changed/unavailable engine or unverified removal yields unresolved cleanup and
blocks replacement. Scope journals remain beside run history. After supervisor loss, an owner-only
cleanup pass can remove a verified abandoned container, without adopting execution.

Version-2 journals record the exact private directory/workspace and socket/policy
bindings. The cleanup pass requires matching database session/attempt/workspace
ownership and unchanged current client registration. It reads private bounded files
without following symlinks, verifies engine identity and the full launch constraints,
and checks owner labels, immutable ID and exact name before each destructive action.
Lookups use only an exact random name or immutable ID; broad label/prefix deletion
is unsupported. Version-1 or unbound journals remain inspectable and held.

SQLite records cleanup intent and any discovered ID before stop/removal. The scope
journal stays unchanged. Same-engine absence checks confirm completion; repeated
startup returns saved completion without repeating removal. A pending create with
no saved ID and an absent name stays held because a late create cannot be excluded.
Engine loss/change, foreign labels, name reuse, changed constraints, malformed
metadata and contradictory observations retain the hold. Other process, workspace,
request and coordinator holds are not waived by container removal.

Native signalling still requires the live protected handle. Host identity and,
where available through Linux procfs, boot/process-start evidence are diagnostic.
Neither missing nor reused PIDs prove escaped descendants absent. Native uncertainty
requires independent verification; there is no generic force flag.

The backend cleans the execution boundary even on persistence/adapter failure,
requires its cleanup proof independently of the client's capability declarations,
and records the inspected guest exit status rather than trusting a successful
host attach process. Project checks remain independently executed on the host by
the existing verified checker; their executable paths are not guest commands.

## Registered profiles

| Client | Immutable local image | Layout | Nested sandbox |
|---|---|---|---|
| Codex `0.179.0-alpha.5.1` | `sha256:7f96df7a00fe7258f919fe345cf880fc52160271ebf0d8c69e9923b56482184f` | `codex` | `true` |
| Claude `2.1.319` | `sha256:5de777b78d8de0635821bd838fdb5163a5b737ec8423a99f0030de5ea94e3c53` | `claude` | `false` |

Profiles fix the guest CLI under `/usr/local/bin/` and Python at
`/usr/local/bin/python3`. Preflight rejects unregistered images, changed versions,
unsupported hosts and substituted layouts. Actual runtime versions are checked
inside disposable owned scopes before client launch. Registration is reviewed
source, rather than a user-provided receipt. New images, engines or host versions
need separate evidence.

The scope verifies private PID/cgroup/IPC isolation, dropped capabilities,
no-new-privileges, non-root UID/GID, init, no restart, bridge networking, 256 PIDs,
2 GiB RAM, two CPUs, exact entrypoint/arguments/working directory, environment and
mount inventory. Private `/tmp` and `/home/agent` tmpfs mounts each have 256-MiB
limits. The writable checkout is mounted only at `/workspace`.

Codex credentials mount at `/home/agent/.codex`; Claude credentials mount at
`/home/agent/.claude` with fixed `CLAUDE_CONFIG_DIR`. Each client uses its own
existing named volume. Legacy settings/history without an explicit layout retain
Codex semantics; unknown layouts and cross-client substitutions are rejected.
The boundary supplies cleanup, rather than declaring client filesystem/network
policies verified. See [Codex](CODEX_COMPATIBILITY.md) and
[Claude](CLAUDE_COMPATIBILITY.md) for those independent limits.

## Codex image and login setup

Use [the profile example](../examples/orchestrator-container.toml) and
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
`credential_volume` to that exact volume name in a private profile TOML. Do not
share authentication codes or credential file contents. Authentication alone does
not enable production execution; the exact image/version must also match the
reviewed compatibility registry.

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

## Claude image and login setup

See the [Claude container guide](../containers/claude-linux/README.md) for verified
binary provenance, deliberate image building, client-managed login and probe
commands. Claude uses the engine's normal syscall profile; the expanded Codex
nested-sandbox policy is not applied to it. The normal production file-tool
profile exposes only Read, Write and Edit. Bounded Bash cleanup probes remain
separate diagnostic variants.

## Workspaces

Container attempts use a self-contained Git checkout at the recorded commit.
The controller fetches only committed objects into private metadata, without a
remote, source configuration, shared object storage or host gitdir references.
The guest can run Git at `/workspace` without mounting source Git metadata.
Review verifies the controller-recorded Git directory identity and branch before
capturing changes. Native attempts use linked worktrees.

## Verification

Run controlled containment tests only with an existing reviewed Linux Python
image without declared volumes. Tests do not pull images. They run against Docker
Desktop on the macOS host or a local Linux engine (verified with Docker 29.1,
cgroup v2, on the [declared Linux host](CHECK_EXECUTION.md)):

```sh
AI_ORCHESTRATOR_CONTAINER_IMAGE=sha256:YOUR_FULL_LOCAL_IMAGE_ID \
AI_ORCHESTRATOR_CONTAINER_SOCKET=/absolute/local/docker.sock \
python -m unittest discover -s tests -p test_container.py -v
python -m unittest discover -s tests -p test_abandoned_cleanup.py -v
```

The second command also abandons a running scope and reconciles it, leaving an
unrelated container running.

Real compatibility and [production acceptance](CLI_ACCEPTANCE.md) are separate
opt-in gates. Required evidence includes tools surviving forced client death
before scope removal, stopped heartbeats afterward, engine-confirmed absence,
local PTY/group cleanup and surviving unrelated host/container controls. A stopped
attach process or expired tool is insufficient. Preserve original failed attempts,
raw captures and results outside Git. Never signal saved PIDs, adopt journalled
containers or clear uncertain-cleanup holds automatically.
