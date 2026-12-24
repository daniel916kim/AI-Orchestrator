"""Private process-group anchor for the owned PTY transport.

Keep the group leader alive until the harness finishes cleanup, preventing group
ID reuse while it signals descendants. This helper is not a background service.
"""

import fcntl
import json
import os
import select
import signal
import subprocess
import sys
import termios


def main() -> int:
    status_fd, control_fd = int(sys.argv[1]), int(sys.argv[2])

    def report(event: str, **fields: object) -> None:
        os.write(status_fd, (json.dumps({"event": event, **fields}) + "\n").encode())

    # Caught handlers reset to defaults when the actual client is exec'd.
    # The anchor survives group cancellation until the owner sends SIGKILL.
    signal.signal(signal.SIGINT, lambda *_: None)
    signal.signal(signal.SIGTERM, lambda *_: None)
    signal.signal(signal.SIGHUP, lambda *_: None)
    client: subprocess.Popen[bytes] | None = None
    try:
        fcntl.ioctl(0, termios.TIOCSCTTY, 0)
        os.tcsetpgrp(0, os.getpgrp())
        report("anchor_ready")
        client = subprocess.Popen(sys.argv[3:], close_fds=True)
    except OSError as error:
        report("launch_failed", errno=error.errno)
    else:
        report("client_started", pid=client.pid, pgid=os.getpgrp(), sid=os.getsid(0))
    reported_exit = False
    while True:
        if client is not None and not reported_exit and client.poll() is not None:
            report("client_exited", returncode=client.returncode)
            reported_exit = True
        # The owner can request a direct kill and reap before the final group
        # kill. This prevents leaving the direct client as an orphaned zombie.
        ready, _, _ = select.select([control_fd], [], [], 0.05)
        if ready:
            command = os.read(control_fd, 1)
            if not command:
                os.killpg(os.getpgrp(), signal.SIGKILL)
            if command == b"K" and client is not None and client.poll() is None:
                client.kill()


if __name__ == "__main__":
    sys.exit(main())
