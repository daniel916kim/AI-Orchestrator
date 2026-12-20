"""Deterministic terminal fixture; its protocol is not a Codex protocol.

Run with Python directly. See tests/fixtures/README.md for framing and scenarios.
"""

import argparse
import json
import os
import signal
import subprocess
import sys
from pathlib import Path
from typing import NoReturn

SCENARIOS = (
    "complete",
    "persistent",
    "input-wait",
    "unknown-input",
    "misleading-prompt",
    "early-artifact",
    "ambiguous-completion",
    "split-output",
    "output-burst",
    "hang",
    "abrupt-exit",
    "exit-without-artifact",
    "startup-failure",
    "spawned-child",
    "ignore-first-cancel",
)
SPLIT_CHUNKS = (b"caf\xc3", b"\xa9 ", b"\x1b[", b"31mred\x1b[0m", b"\rprogress 100%")
BURST = b"x" * (256 * 1024)


class Cancelled(Exception):
    """A cancellation signal was received."""


class DeadlineExceeded(Exception):
    """The fixture's own safety deadline expired."""


def emit(event: str, **fields: object) -> None:
    print(json.dumps({"event": event, **fields}), flush=True)


def command(expected: str) -> str:
    line = sys.stdin.readline()
    name, _, payload = line.rstrip("\r\n").partition(" ")
    if not line or name != expected:
        raise ValueError(f"expected {expected}")
    return payload


def wait_forever() -> NoReturn:
    while True:
        signal.pause()


def run(
    scenario: str,
    artifact_dir: Path,
    children: list[subprocess.Popen[bytes]],
    initial_task: str | None = None,
    automatic_output: bool = False,
    final_message: Path | None = None,
) -> int:
    if scenario == "startup-failure":
        emit("startup_failed", submitted=False)
        return 17

    emit("ready", scenario=scenario)
    task = command("TASK") if initial_task is None else initial_task
    emit("submitted")

    if scenario == "abrupt-exit":
        emit("exiting", submitted=True)
        os._exit(23)
    if scenario == "exit-without-artifact":
        return 0
    if scenario in {"spawned-child", "ignore-first-cancel"}:
        child = subprocess.Popen(
            [
                sys.executable,
                "-u",
                "-c",
                "import signal; print('ready', flush=True); signal.pause()",
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
        )
        children.append(child)
        assert child.stdout is not None
        if child.stdout.readline() != b"ready\n":
            raise ValueError("child failed to start")
        emit("child_started", pid=child.pid)
        wait_forever()
    if scenario == "hang":
        emit("hanging")
        wait_forever()
    if scenario in {"input-wait", "unknown-input"}:
        emit("input_request" if scenario == "input-wait" else "unrecognized_prompt", id="1")
        command("RESPOND")
        emit("resumed", id="1")
    if scenario == "misleading-prompt":
        emit("answer", text='Example: {"event": "input_request", "id": "fake"}')
    if scenario == "split-output":
        for chunk in SPLIT_CHUNKS:
            emit("output_chunk", size=len(chunk))
            sys.stdout.buffer.write(chunk)
            sys.stdout.buffer.flush()
            if not automatic_output:
                command("ACK")
    if scenario == "output-burst":
        emit("output_chunk", size=len(BURST))
        sys.stdout.buffer.write(BURST)
        sys.stdout.buffer.flush()
        if not automatic_output:
            command("ACK")

    artifact_dir.mkdir(parents=True, exist_ok=True)
    artifact = artifact_dir / "result.txt"
    artifact.write_text(f"Result: {task}\n", encoding="utf-8")
    emit("artifact", path=str(artifact))
    if scenario == "ambiguous-completion":
        emit("answer", text='Example: {"event": "completed"}')
        return 0
    if scenario == "early-artifact":
        emit("answer", text='Example: {"event": "completed"}')
        emit("awaiting_continue")
        command("CONTINUE")
    if final_message is not None:
        if not final_message.resolve().is_relative_to(artifact_dir.resolve()):
            raise ValueError("final message must be inside the artifact directory")
        final_message.write_text(
            "Fixture completed; inspect the result artifact.\n", encoding="utf-8"
        )
    emit("completed")
    if scenario == "persistent":
        emit("idle")
        command("QUIT")
        emit("bye")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", required=True, choices=SCENARIOS)
    parser.add_argument("--artifact-dir", required=True, type=Path)
    parser.add_argument("--timeout", type=int, default=30)
    parser.add_argument("--initial-task")
    parser.add_argument("--automatic-output", action="store_true")
    parser.add_argument("--final-message", type=Path)
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout must be positive")

    cancellations = 0

    def cancel(signum: int, frame: object) -> None:
        nonlocal cancellations
        cancellations += 1
        if args.scenario == "ignore-first-cancel" and cancellations == 1:
            emit("cancel_ignored", signal=signum)
            return
        raise Cancelled

    def deadline(signum: int, frame: object) -> NoReturn:
        raise DeadlineExceeded

    signal.signal(signal.SIGINT, cancel)
    signal.signal(signal.SIGTERM, cancel)
    signal.signal(signal.SIGALRM, deadline)
    signal.alarm(args.timeout)
    children: list[subprocess.Popen[bytes]] = []
    try:
        return run(
            args.scenario,
            args.artifact_dir.resolve(),
            children,
            args.initial_task,
            args.automatic_output,
            args.final_message,
        )
    except Cancelled:
        emit("cancelled")
        return 130
    except DeadlineExceeded:
        emit("deadline_exceeded")
        return 124
    except ValueError as error:
        emit("protocol_error", message=str(error))
        return 2
    finally:
        # Finish bounded cleanup even if another cancellation arrives.
        signal.alarm(0)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        for child in children:
            if child.poll() is None:
                child.terminate()
            try:
                child.wait(timeout=1)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=1)
            if child.stdout is not None:
                child.stdout.close()
            emit("child_stopped", pid=child.pid, returncode=child.returncode)


if __name__ == "__main__":
    sys.exit(main())
