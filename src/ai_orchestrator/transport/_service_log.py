"""Detached bounded log collector; lives until the supervisor closes its pipe."""

import fcntl
import os
import subprocess
import sys

SERVICE_LOG_CAP = 1024 * 1024


def collect(process: subprocess.Popen[bytes], descriptor: int) -> int:
    assert process.stdout is not None
    with process.stdout:
        while chunk := os.read(process.stdout.fileno(), 4096):
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX)
                try:
                    remaining = max(0, SERVICE_LOG_CAP - os.fstat(descriptor).st_size)
                    if remaining:
                        os.write(descriptor, chunk[:remaining])
                finally:
                    fcntl.flock(descriptor, fcntl.LOCK_UN)
            except OSError:
                pass  # Keep draining after disk faults or exhaustion.
    return process.wait()


def main() -> int:
    descriptor = int(sys.argv[1])
    try:
        with subprocess.Popen(
            sys.argv[2:],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            close_fds=True,
        ) as process:
            return collect(process, descriptor)
    finally:
        os.close(descriptor)


if __name__ == "__main__":
    raise SystemExit(main())
