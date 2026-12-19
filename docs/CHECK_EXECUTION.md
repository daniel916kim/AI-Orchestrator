# Project-check execution compatibility

The initial check runner uses `/usr/bin/sandbox-exec` on the tested macOS
26.3/arm64 host. This is independent of the Codex client protocol and does not
establish forced cleanup for Codex tool processes.

The inline profile is:

```scheme
(version 1)
(deny default)
(allow file-read*)
(allow process-exec)
(allow sysctl-read)
```

Checks inherit this policy through exec. Filesystem writes, networking, IPC,
forks, and child spawning are denied; reads remain available outside the
repository. The controller retains a protected direct-child process handle.
With child creation denied, direct-child reaping covers the check even if it
changes its process group. Commands requiring subprocesses or writable temporary
files are unsupported. No broader execution mode is substituted automatically.

Before checks run, the controller probes the policy using its own Python
executable under an owned PTY. The bounded probe attempts a private marker write,
`fork`, `posix_spawn`, and a loopback connection. It requires explicit permission
denials, exact output, successful exit, PTY EOF, and confirmed cleanup. An
unverified host or sandbox-creation failure blocks checks before their command
is launched. Ordinary restrictive outer sandboxes may prevent sandbox creation;
the application does not request escalation or weaken this policy.

Development validation on 2026-12-19 used temporary repositories and fake AI
clients. Real sandboxed checks verified:

- Successful read-only artifact checks and final task/run acceptance.
- Denial of artifact writes, networking, `fork`, `posix_spawn`, and subprocess
  creation.
- Bounded timeout and direct-child kill/reap when graceful signals are ignored.
- Correct recording of an explicitly expected nonzero exit code.

Reproduce with the development environment activated:

```sh
AI_ORCHESTRATOR_NATIVE_CHECKS=1 python -m unittest discover -s tests -p test_validation.py -v
```

The script uses no AI credentials or services. Native cases are opt-in so the
normal suite can run inside environments where the OS cannot apply this sandbox.
`checks.py` preserves bounded raw and escaped output and explicit truncation.
These files remain sensitive and are not safe to publish automatically.

Task specs authorize argument lists and expected exit outcomes. Commands from
final answers/manifests are never run. This is a narrow project-check runner,
not a generic application tool executor. Linux, writable checks, subprocess-based
test suites, and other host versions require separate enforcement evidence.
