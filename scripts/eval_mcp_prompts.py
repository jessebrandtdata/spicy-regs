#!/usr/bin/env python3
"""CLI entrypoint for the deterministic in-memory Spicy Regs MCP prompt eval harness.

The default ``--suite offline`` runs only the vendored offline prompt contracts
(``resolve_agency_lineage`` and ``resolve_statutory_reference``) so repeated runs
against the same code are 100% deterministic with zero network or clock
dependence. Pass ``--suite all`` (typically with ``SPICY_REGS_DATA_DIR`` or live
R2 access) to also run the catalog-dependent cases.

Examples:
    # Deterministic offline parity smoke (default --suite offline, no network/API key):
    uv run --no-sync python scripts/eval_mcp_prompts.py

    # Full suite against a local SPICY_REGS_DATA_DIR or live R2 catalog:
    uv run --no-sync python scripts/eval_mcp_prompts.py --suite all --json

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
    VENDORED_OFFLINE_CASE_NAMES,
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
        "--suite",
        choices=("offline", "all"),
        default="offline",
        help=(
            "Case suite when --case is not passed: 'offline' (default; deterministic vendored cases only) "
            "or 'all' (includes catalog/clock-dependent cases against SPICY_REGS_DATA_DIR or live R2)."
        ),
    )
    parser.add_argument(
        "--driver",
        choices=("direct", "cli"),
        default=os.environ.get("SPICY_REGS_EVAL_DRIVER", "direct"),
        help="Prompt driver: 'direct' (offline in-memory MCP smoke) or 'cli' (external model CLI hook).",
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
        help="Explicit prompt case name to run (repeatable; overrides --suite).",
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
    try:
        driver = _select_driver(args)
        case_names: Sequence[str] | None = (
            args.cases if args.cases else (VENDORED_OFFLINE_CASE_NAMES if args.suite == "offline" else None)
        )
        report = asyncio.run(run_prompt_eval(driver=driver, case_names=case_names))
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
