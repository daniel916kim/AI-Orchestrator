# Project-check execution compatibility

Declared checks run on the host, independently of model clients, under a verified
read-only single-process boundary. Unsupported hosts or failed policy setup block
launch without an unrestricted fallback.

| Supported host | Mechanism / fixture configuration |
|---|---|
| macOS 26.3 arm64 | `/usr/bin/sandbox-exec` (Seatbelt) |
| Linux 6.8 aarch64 | Landlock ABI ≥3 plus seccomp allowlist; Ubuntu 24.04 VM, Python 3.12, Git 2.43 |

Other OS/architecture/macOS versions/kernel series need separate verification.
Python is the verified check runtime; commands needing unlisted syscalls,
subprocesses or writable temporary files are unsupported.

## Policy

Writes, networking, new processes and signalling others are denied. Reads are
**not repository-restricted**. The protected direct-child handle plus denied child
creation makes reaping cover the whole check even after process-group changes;
this does not establish containment for client tools.

macOS inherits this profile through exec:

```scheme
(version 1)
(deny default)
(allow file-read*)
(allow process-exec)
(allow sysctl-read)
```

Linux `transport/_linux_check.py` restricts itself and execs the check without a
remaining helper, privileges, packages or user namespaces:

- Landlock permits read/execute beneath `/`, including ABI-3 truncation denial.
- Default-deny seccomp blocks metadata changes, sockets, locks, sessions/groups,
  ptrace and io_uring; ioctl/fcntl accept only listed commands.
- Threads and connected Unix stream socket pairs are allowed for event-loop wakeups.
- Setup/exec failure ends in a signal, so it cannot match an expected exit code.

## Preflight and capture

An owned PTY probe uses the controller's Python to attempt a private marker write,
fork, posix_spawn and loopback connection. It requires exact denials/output,
successful exit, EOF and confirmed cleanup. Restrictive outer sandboxes can block
setup; the application neither requests escalation nor weakens the policy.

Raw plus escaped display prefixes are capped at 1 MiB/check and 4096 bytes/probe,
with worst-case escaping reserved; truncation is explicit. Capture failure leaves
outcome unknown and still requires cleanup. Cancellation escalation uses 0.3-second
stages. Captures remain sensitive; see [retention](ARCHITECTURE.md#transcript-retention-and-replay).

Only specification-authorized argv/expected exits execute. Final answers and
manifests cannot supply commands or become a generic tool executor.

## Verification

Run deliberately on a supported host; no AI credentials/services are used:

```sh
AI_ORCHESTRATOR_NATIVE_CHECKS=1 python -m unittest discover -s tests -p test_validation.py -v
```
