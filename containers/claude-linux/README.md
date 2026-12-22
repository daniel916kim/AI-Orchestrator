# Claude Linux candidate image and login

The registered local image/version and real acceptance evidence are in
[Claude compatibility](../../docs/CLAUDE_COMPATIBILITY.md#phase-4-step-2-verified-linux-container-profile).
This image contains the CLI and Python, with no credentials or user settings.
Runtime restrictions belong to `ContainerScope`, not the Dockerfile.

## Build

Use the official [versioned native installation](https://code.claude.com/docs/en/setup)
release manifest and binary. For the tested Linux arm64 build:

- Version: `2.1.319`
- Manifest: `https://downloads.claude.ai/claude-code-releases/2.1.319/manifest.json`
- Binary: `https://downloads.claude.ai/claude-code-releases/2.1.319/linux-arm64/claude`
- Binary SHA-256: `a7e687fd1cb054d651c7588223de3786c99d4c682365e3c3ae1e59ce7f3a591f`
- Binary size: `339797432` bytes
- Cached Python base: `python@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14`

Download into a new private context outside Git, verify the binary against the
manifest **before** building, and copy only the Dockerfile and verified `claude`
binary into that context. Never include login files. Build deliberately:

```sh
docker build --pull=false --network=none \
  --build-arg BASE_IMAGE=python@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14 \
  --iidfile /PRIVATE_CONTEXT/image.id /PRIVATE_CONTEXT
```

Use an explicit trusted local engine endpoint. The final immutable image ID is
checked independently; the Dockerfile or a matching version string does not
register a rebuilt image. New IDs require their own retained compatibility and
cleanup evidence. Do not pull or install anything through production dispatch.

## Client-managed authentication

Use the Linux CLI's own [login and persistent-volume setup](https://code.claude.com/docs/en/devcontainer).
A macOS Keychain login does not initialize this volume. `CLAUDE_CONFIG_DIR` keeps
Claude's Linux config and login together. No host home, keychain, API keys or
Docker socket is mounted into the container.

For the registered image, create a fresh volume and initialize only its owner.
The temporary root initialization has no network, no host mounts, and only the
CHOWN capability; model tasks always run unprivileged without added capabilities.

```sh
claude_image=sha256:5de777b78d8de0635821bd838fdb5163a5b737ec8423a99f0030de5ea94e3c53
claude_volume="ai-orchestrator-claude-login-$(uuidgen | tr '[:upper:]' '[:lower:]')"
docker volume create "$claude_volume"
docker run --rm --pull=never --network=none --read-only \
  --cap-drop=ALL --cap-add=CHOWN --user 0:0 \
  --mount "type=volume,src=$claude_volume,dst=/auth" \
  --entrypoint /bin/sh "$claude_image" \
  -c 'chmod 700 /auth && chown "$1:$2" /auth' sh "$(id -u)" "$(id -g)"
docker run --rm -it --init --pull=never --read-only \
  --cap-drop=ALL --security-opt no-new-privileges=true \
  --pids-limit=256 --memory=2g --cpus=2 --user "$(id -u):$(id -g)" \
  --tmpfs /tmp:rw,nosuid,nodev,mode=1777 \
  --tmpfs "/home/agent:rw,nosuid,nodev,mode=0700,uid=$(id -u),gid=$(id -g)" \
  --mount "type=volume,src=$claude_volume,dst=/home/agent/.claude" \
  --env HOME=/home/agent --env CLAUDE_CONFIG_DIR=/home/agent/.claude \
  --env DISABLE_AUTOUPDATER=1 --env DISABLE_TELEMETRY=1 \
  --entrypoint /usr/local/bin/claude "$claude_image" auth login
```

Complete the browser flow and paste any requested code only into that terminal.
Use the exact volume name in a private copy of
[the example profile](../../examples/claude-container.toml). A successful login
never substitutes for image registration, protocol checks or scope cleanup.

## Probe

Every case requires explicit opt-in, a fresh evidence directory outside Git and
an existing supported login. Metadata submits no model task. Other cases submit
bounded real tasks and never automatically retry:

```sh
python -m scripts.probe_container_claude --config /PRIVATE/claude.toml \
  --output-dir /PRIVATE/new-metadata --case metadata --run-real
python -m scripts.probe_container_claude --config /PRIVATE/claude.toml \
  --output-dir /PRIVATE/new-artifact --case artifact --run-real
```

Other cases: `denial`, `outside-read`, `outside-write`, `cancellation`, `forced`.
Normal tasks expose only Read, Write and Edit. Cleanup diagnostics temporarily
expose only Bash with one preallowed, prewritten, self-expiring Python tool. They
are not a production shell capability. Forced diagnostics use a wrapper's live
Popen to kill/reap Claude; saved tool PIDs are evidence, never signal authority.

The verifier retains scope identity, inspected mounts/limits/environment, raw
private transcripts, independent bytes and unrelated-control outcomes. Raw auth
status/output may identify the account; do not commit or publish it. Unknown
cleanup remains a hold, not permission to adopt a saved container or retry work.
