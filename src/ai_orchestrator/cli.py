"""Command-line entry point for the orchestrator."""

import argparse
from collections.abc import Sequence

from ai_orchestrator import __version__


def main(argv: Sequence[str] | None = None) -> int:
    """Parse CLI arguments; execution commands will follow the PTY spike."""
    parser = argparse.ArgumentParser(
        prog="ai-orchestrator",
        description="Coordinate local AI CLI agents through pseudoterminals.",
        epilog="Project skeleton: agent execution commands are not implemented yet.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.parse_args(argv)
    parser.print_help()
    return 0
