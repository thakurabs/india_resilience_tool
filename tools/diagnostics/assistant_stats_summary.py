"""Summarise an Ask IRT response-statistics log (CHG-1023).

Read-only. Reads the JSON-lines log written when ``IRT_ASSISTANT_STATS_LOG`` is set and
prints, for all answers and by task, the median, 90th percentile and maximum of each stage
(total, planning, checks, explanation, data read, execute, other) and of each model-call
measure by step (wall time, time to first token, reasoning time, prompt and generation
time, token counts).

Usage:
    python -m tools.diagnostics.assistant_stats_summary --log D:/irt_logs/ask_irt_stats.jsonl
    python -m tools.diagnostics.assistant_stats_summary --log stats.jsonl --json

Exit status 0 on success, 2 when the log cannot be read or holds no records.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Optional

from india_resilience_tool.assistant.stats import STATS_LOG_ENV, load_records, log_path, summarize


def _row(name: str, values: Optional[dict[str, Any]]) -> str:
    if not values:
        return f"  {name:<24} —"
    return f"  {name:<24} n={values['n']:<4} p50={values['p50']:<9g} p90={values['p90']:<9g} max={values['max']:g}"


def render(summary: dict[str, Any]) -> str:
    """Plain-text report of ``stats.summarize`` output."""
    lines = [f"Answers: {summary['answers']}", "", "Stages, all answers (seconds):"]
    lines += [_row(name, values) for name, values in summary["stages"].items()]
    for task, group in summary["by_task"].items():
        lines += ["", f"Stages for {task} ({group['answers']} answers):"]
        lines += [_row(name, values) for name, values in group["stages"].items() if values]
    for step, fields in summary["model_calls"].items():
        lines += ["", f"Model calls, {step} step:"]
        lines += [_row(name, values) for name, values in fields.items() if values]
    return "\n".join(lines)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--log", type=Path, default=log_path(),
                        help=f"Statistics log (default: ${STATS_LOG_ENV})")
    parser.add_argument("--json", action="store_true", help="Print the summary as JSON")
    args = parser.parse_args(argv)
    if args.log is None:
        print(f"Pass --log or set {STATS_LOG_ENV}.", file=sys.stderr)
        return 2
    try:
        records = load_records(args.log)
    except OSError as exc:
        print(f"Cannot read {args.log}: {exc}", file=sys.stderr)
        return 2
    if not records:
        print(f"No records in {args.log}.", file=sys.stderr)
        return 2
    summary = summarize(records)
    print(json.dumps(summary, indent=2) if args.json else render(summary))
    return 0


if __name__ == "__main__":
    sys.exit(main())
