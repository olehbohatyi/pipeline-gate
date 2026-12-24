"""Command line for the human: ``spark-gate-mcp approve <run_id>``."""

from __future__ import annotations

import argparse
import sys

from spark_gate_mcp.approval.review import ReviewError, review
from spark_gate_mcp.catalog import REPO_ROOT


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="spark-gate-mcp", description=__doc__)
    commands = parser.add_subparsers(required=True, metavar="command")
    approve = commands.add_parser("approve", help="review a run and approve or reject it")
    approve.add_argument("run_id", help="the run that the agent asked to approve")
    args = parser.parse_args(argv)
    try:
        return 0 if review(args.run_id, REPO_ROOT) else 1
    except ReviewError as e:
        print(e, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
