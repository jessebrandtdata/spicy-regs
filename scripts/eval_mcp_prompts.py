#!/usr/bin/env python3
"""CLI entrypoint for the deterministic in-memory Spicy Regs MCP prompt eval harness.

Examples:
    # Offline deterministic parity run (no API key or external model needed):
    uv run --no-sync python scripts/eval_mcp_prompts.py

    # Run only vendored offline cases as JSON:
    uv run --no-sync python scripts/eval_mcp_prompts.py --case resolve_agency_lineage --case resolve_statutory_reference --json

    # Optional live external driver CLI hook:
    uv run --no-sync python scripts/eval_mcp_prompts.py --driver cli --cli-cmd "claude -p --output-format stream-json"
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shlex
import sys
from collections.abc import Sequence

from spicy_regs.mcp_eval import (
    CommandEvalDriver,
    DirectMcpEvalDriver,
    PromptEvalDriver,
    PromptEvalFailureError,
    ZeroGradedEvalError,
    run_prompt_eval,
)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run deterministic in-memory MCP prompt evaluations against spicy_regs.mcp_server.",
    )
    parser.add_argument(
        "--driver",
        choices=("direct", "cli"),
        default=os.environ.get("SPICY_REGS_EVAL_DRIVER", "direct"),
        help="Prompt driver: 'direct' (offline in-memory MCP) or 'cli' (external model CLI hook).",
    )
    parser.add_argument(
        "--cli-cmd",
        default=os.environ.get("SPICY_REGS_EVAL_CLI_CMD", ""),
        help="Command line for --driver=cli (parsed with shlex.split); receives JSON prompt envelope on stdin.",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=120.0,
        help="Per-case timeout in seconds when using --driver=cli (default: 120).",
    )
    parser.add_argument(
        "--case",
        action="append",
        dest="cases",
        help="Optional prompt case name to run (repeatable; defaults to all cases).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit the structured JSON report instead of human-readable output.",
    )
    return parser


def _select_driver(args: argparse.Namespace) -> PromptEvalDriver:
    if args.driver == "direct":
        return DirectMcpEvalDriver()
    if args.driver == "cli":
        cmd = shlex.split(args.cli_cmd) if args.cli_cmd else []
        if not cmd:
            raise SystemExit("--driver=cli requires --cli-cmd or SPICY_REGS_EVAL_CLI_CMD")
        return CommandEvalDriver(cmd, timeout_seconds=args.timeout)
    raise SystemExit(f"Unsupported driver: {args.driver!r}")


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    driver = _select_driver(args)
    try:
        report = asyncio.run(run_prompt_eval(driver=driver, case_names=args.cases))
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    if args.as_json:
        print(json.dumps(report.to_dict(), indent=2))
    else:
        print(report.format_report())
    try:
        report.raise_for_status()
    except (ZeroGradedEvalError, PromptEvalFailureError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
