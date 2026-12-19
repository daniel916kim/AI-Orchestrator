"""Operator console for the shared PTY transport; imports never launch a client."""

import argparse
import os
import select
import sys
from collections.abc import Sequence
from pathlib import Path

from ai_orchestrator.config import DEFAULT_LIMITS
from ai_orchestrator.transport.pty import PtyConfig as SpikeConfig
from ai_orchestrator.transport.pty import PtyTimeout as SpikeTimeout
from ai_orchestrator.transport.pty import PtyTransport
from ai_orchestrator.transport.pty import safe_display as safe_display

__all__ = ["PtySpike", "SpikeConfig", "SpikeTimeout", "main", "operator_line", "safe_display"]


class PtySpike(PtyTransport):
    """Shared transport with explicit, development-only operator observations."""

    def observe(self, observation: str) -> None:
        if observation not in {"submission", "input-wait", "turn-complete", "artifact-validated"}:
            raise ValueError("unknown observation")
        self.event("operator_observation", observation=observation, source="operator")


def operator_line(spike: PtySpike, line: str) -> bool:
    """Handle explicit operator actions; never infer instructions from client output."""
    if line.strip() in {"/cancel", "/quit"}:
        spike.event("operator_cancelled")
        return False
    if line.startswith("/observe "):
        spike.observe(line.strip().split(" ", 1)[1])
    elif line.startswith("/resize "):
        _, rows, columns = line.split()
        spike.resize(int(rows), int(columns))
    elif line.startswith("/submit "):
        spike.send(line[len("/submit ") :].encode(), submission=True)
    else:
        spike.send(line.encode())
    return True


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--executable", type=Path, required=True)
    parser.add_argument("--cwd", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=24)
    parser.add_argument("--columns", type=int, default=80)
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("--grace", type=float, default=1.5)
    parser.add_argument(
        "--transcript-cap", type=int, default=DEFAULT_LIMITS.transcript_bytes_per_session
    )
    parser.add_argument("arguments", nargs=argparse.REMAINDER, help="client arguments after --")
    args = parser.parse_args(argv)
    arguments = args.arguments[1:] if args.arguments[:1] == ["--"] else args.arguments
    config = SpikeConfig(
        args.executable,
        tuple(arguments),
        args.cwd,
        args.output_dir,
        args.rows,
        args.columns,
        args.timeout,
        args.grace,
        args.transcript_cap,
    )
    try:
        with PtySpike(config) as spike:
            print(
                "Operator commands: /submit TEXT, /observe NAME, /resize ROWS COLS, /cancel.",
                file=sys.stderr,
            )
            stdin_open = True
            input_buffer = bytearray()
            while spike.returncode is None and not spike.launch_failed:
                spike.pump()
                print(spike.last_display, end="", flush=True)
                if stdin_open and select.select([sys.stdin], [], [], 0)[0]:
                    data = os.read(sys.stdin.fileno(), 4096)
                    if not data:
                        stdin_open = False
                        if input_buffer:
                            input_buffer.extend(b"\n")
                    else:
                        input_buffer.extend(data)
                    while b"\n" in input_buffer:
                        line, _, rest = input_buffer.partition(b"\n")
                        input_buffer = bytearray(rest)
                        if len(line) > 4095:
                            raise ValueError("operator input line exceeds 4095 bytes")
                        if not operator_line(spike, line.decode("utf-8") + "\n"):
                            return 130
                    if len(input_buffer) > 4095:
                        raise ValueError("operator input line exceeds 4095 bytes")
            return 127 if spike.launch_failed else (spike.returncode or 0)
    except SpikeTimeout as error:
        print(str(error), file=sys.stderr)
        return 124
    except KeyboardInterrupt:
        return 130
    except (OSError, ValueError) as error:
        print(safe_display(str(error)), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
