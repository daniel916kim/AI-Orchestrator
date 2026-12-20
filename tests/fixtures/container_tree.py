"""Guest-only, self-expiring adversarial process tree for containment acceptance."""

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path


def tool() -> None:
    os.setsid()
    if os.fork():
        return
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        with Path("heartbeat.txt").open("a") as stream:
            stream.write(f"{os.getpid()} {os.getpgrp()} {os.getsid(0)}\n")
        time.sleep(0.03)


def client() -> None:
    # Rapid intermediates exit; grandchildren reparent and leave the client's group.
    for _ in range(8):
        pid = os.fork()
        if pid == 0:
            tool()
            os._exit(0)
        os.waitpid(pid, 0)
    time.sleep(15)


def main() -> None:
    # Require namespace teardown/forced cleanup, rather than a cooperative tool exit.
    for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(signum, lambda *_: None)
    if len(sys.argv) > 1:
        client()
        return
    with subprocess.Popen([sys.executable, "-I", "-B", __file__, "client"]) as owned:
        Path("ready.json").write_text(
            json.dumps(
                {
                    "client_pid": owned.pid,
                    "controller_pid": os.getpid(),
                    "controller_group": os.getpgrp(),
                    "controller_session": os.getsid(0),
                }
            )
        )
        print("container-ready", flush=True)
        deadline = time.monotonic() + 12
        while not Path("kill-client").exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        owned.kill()  # This unreaped direct Popen reserves its PID; no persisted identity is used.
        owned.wait(timeout=2)
        Path("client-killed").write_text("forced\n")
        time.sleep(10)


if __name__ == "__main__":
    main()
