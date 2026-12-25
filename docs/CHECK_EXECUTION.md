# Project-check execution compatibility

Predeclared checks run on the host under an OS-enforced policy, independent of
any client protocol. Two configurations are supported:

| Host | Mechanism | Declared verification host |
|---|---|---|
| macOS 26.3 arm64 | `/usr/bin/sandbox-exec` (Seatbelt) | macOS 26.3 arm64 |
| Linux 6.8 aarch64 | Landlock (ABI 3 or newer) and a seccomp syscall allowlist | Ubuntu 24.04 virtual machine, Python 3.12, Git 2.43 |

The runner is chosen by host. Another OS, architecture, macOS version or kernel
series, or a host that cannot apply the policy, blocks checks before the command
is launched. No broader execution mode is substituted.

## Policy

On both hosts, filesystem writes, networking, new processes and signalling other
processes are denied. Reads are **not** restricted to the repository. The
controller retains a protected direct-child handle, and with child creation
denied, reaping that child covers the whole check even if it changes process
group. Commands requiring subprocesses or writable temporary files are
unsupported. This does not establish forced cleanup for client tool processes.

macOS uses this inline profile, inherited through exec:

```scheme
(version 1)
(deny default)
(allow file-read*)
(allow process-exec)
(allow sysctl-read)
```

On Linux, `transport/_linux_check.py` restricts itself and then execs the check,
so no helper process remains. It needs no privileges, packages or user
namespaces:

- Landlock grants only read and execute beneath `/`.
- seccomp refuses every syscall outside its allowlist. This covers metadata
  changes (`chmod`, `chown`, timestamps, extended attributes), sockets, file
  locks, new sessions or process groups, `ptrace` and `io_uring`.
- Threads are permitted, as are connected Unix stream socket pairs, which event
  loops use for wakeups. `ioctl` and `fcntl` accept only listed commands.
- A launcher setup or exec failure ends in a signal, so it cannot match a
  declared expected exit code.

Programs needing an unlisted syscall fail rather than gaining access. Python is
the verified check runtime; verify other toolchains before relying on them.

## Preflight and capture

Before checks run, the controller probes the policy using its own Python
executable under an owned PTY. The bounded probe attempts a private marker write,
`fork`, `posix_spawn`, and a loopback connection. It requires explicit permission
denials, exact output, successful exit, PTY EOF, and confirmed cleanup.
Restrictive outer sandboxes may prevent policy setup; the application does not
request escalation or weaken the policy.

`checks.py` preserves a bounded prefix of raw and escaped output with explicit
truncation, using a separate combined byte budget of 1 MiB per check and 4096
bytes per isolation probe. Prefix sizing reserves worst-case escaping overhead;
it can retain fewer raw bytes than half the budget. Capture write failures leave
the check outcome unknown and still require owned cleanup. These files remain
sensitive and are not safe to publish automatically. See the
[storage limits](ARCHITECTURE.md#transcript-retention-and-replay).

Task specs authorize argument lists and expected exit outcomes. Commands from
final answers/manifests are never run. This is a narrow project-check runner,
not a generic application tool executor.

## Verification

With the development environment activated, on either supported host:

```sh
AI_ORCHESTRATOR_NATIVE_CHECKS=1 python -m unittest discover -s tests -p test_validation.py -v
```

The cases use no AI credentials or services and cover the policy denials
independently of model sessions. They are opt-in so the normal suite can run
where the OS policy cannot be applied.
