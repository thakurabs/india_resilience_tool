"""Print Ask IRT conversation-log turns as a step-by-step retrace (CHG-1161). Read-only.

Examples::

    python -m tools.diagnostics.ask_irt_log_show --last           # the latest turn
    python -m tools.diagnostics.ask_irt_log_show --last 5         # the latest five turns
    python -m tools.diagnostics.ask_irt_log_show --sessions       # one line per session
    python -m tools.diagnostics.ask_irt_log_show --session 3f2a   # every turn of a session (id prefix)
    python -m tools.diagnostics.ask_irt_log_show --last --full    # model output in full

Each turn shows the caller (``chainlit``, ``cli``, ``tuning``, ``heldout``, ``python``; CHG-1172).
Reads ``logs/ask_irt/*.jsonl`` (or ``--dir``, or ``IRT_ASSISTANT_LOG_DIR``); writes nothing.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Iterator


def read_turns(folder: Path) -> Iterator[dict[str, Any]]:
    """Every logged turn in file order (files are named by UTC date, so this is time order)."""
    for path in sorted(folder.glob("*.jsonl")):
        with path.open(encoding="utf-8") as handle:
            for number, line in enumerate(handle, start=1):
                if not line.strip():
                    continue
                try:
                    yield json.loads(line)
                except json.JSONDecodeError:
                    print(f"[skipped unreadable line {path.name}:{number}]", file=sys.stderr)


def _short(value: Any, full: bool, limit: int = 700) -> str:
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    return text if full or len(text) <= limit else text[:limit] + " …"


def format_turn(entry: dict[str, Any], *, full: bool = False) -> str:
    """One turn as readable text: question, setup, each step with send-backs, then what the user saw."""
    answer = entry.get("answer") or {}
    plan = answer.get("plan") or {}
    setup = entry.get("setup") or {}
    lines = [
        "=" * 100,
        f"{entry.get('time')}  session {str(entry.get('session'))[:8]}  turn {entry.get('turn')}  "
        f"({entry.get('source')}, {entry.get('interface') or 'chainlit'})  model {setup.get('model')} think={setup.get('think')}  commit {setup.get('commit')}",
        f"USER: {entry.get('shown') or entry.get('question')}"
        + (f"   [sent as: {entry.get('question')}]" if entry.get("shown") else ""),
    ]
    if entry.get("pending"):
        lines.append(f"  replying to: {entry['pending'].get('asked')}")
    if entry.get("previous_plan"):
        prev = entry["previous_plan"]
        lines.append(f"  follow-up of: task={prev.get('task')} metrics={prev.get('metrics')} places={prev.get('places')}")
    if entry.get("error"):
        lines.append(f"  ERROR: {entry['error']}")
    if not answer:
        return "\n".join(lines)
    lines.append(f"  -> {answer.get('kind')} mode={answer.get('mode')} in {answer.get('seconds') or 0:.1f} s; "
                 f"task={plan.get('task')} metrics={plan.get('metrics')} places={plan.get('places')} "
                 f"{plan.get('scenario')} {plan.get('period')} {plan.get('statistic')}")
    lines.append("  STEPS:")
    sent_back = 0
    for step in answer.get("trace") or []:
        flags = [key for key in ("errors", "problems", "unverified", "error") if step.get(key)]
        sent_back += bool(flags)
        seconds = step.get("seconds")
        head = (f"   - {step.get('step')}" + (f" attempt {step['attempt']}" if step.get("attempt", 1) != 1 else "")
                + (f" · {seconds:.1f} s" if isinstance(seconds, (int, float)) else "")
                + (f" think={step['think']}" if step.get("think") else "") + ("  SENT BACK" if flags else ""))
        lines.append(head)
        for key in flags:
            items = step[key] if isinstance(step[key], list) else [step[key]]
            lines.extend(f"       {key}: {_short(item, full, 400)}" for item in items)
        if step.get("raw") is not None:
            lines.append(f"       model: {_short(step['raw'], full)}")
        rest = {k: v for k, v in step.items()
                if k not in ("step", "attempt", "seconds", "think", "raw", *flags)}
        if rest:
            lines.append(f"       {_short(rest, full, 300)}")
    lines.append(f"  {sent_back} step(s) sent back")
    lines.append("  SHOWN TO USER:")
    lines.extend("    " + line for line in (answer.get("text") or "").splitlines())
    for option in answer.get("options") or []:
        lines.append(f"    [option] {option.get('label') if isinstance(option, dict) else option}")
    for reading in answer.get("alternative_readings") or []:
        lines.append(f"    [reading] {reading.get('label')}")
    if answer.get("table"):
        table = answer["table"]
        lines.append(f"    [table] {table.get('title')}: {len(table.get('rows') or [])} rows")
    if answer.get("chart"):
        lines.append(f"    [chart] {answer['chart'].get('title')}")
    for note in answer.get("notes") or []:
        lines.append(f"    [note] {_short(note, full, 300)}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point; returns the exit status."""
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")  # the Windows console crashed on non-ASCII model text
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dir", type=Path,
                        default=Path(os.environ.get("IRT_ASSISTANT_LOG_DIR") or Path("logs") / "ask_irt"))
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--last", type=int, nargs="?", const=1, help="The latest N turns (default 1)")
    group.add_argument("--session", help="Every turn of the session whose id starts with this")
    group.add_argument("--sessions", action="store_true", help="List sessions")
    parser.add_argument("--full", action="store_true", help="Do not shorten model output")
    args = parser.parse_args(argv)
    if not args.dir.is_dir():
        print(f"No conversation log folder at {args.dir}", file=sys.stderr)
        return 1
    turns = list(read_turns(args.dir))
    if not turns:
        print(f"No turns logged in {args.dir}", file=sys.stderr)
        return 1
    if args.sessions:
        sessions: dict[str, list[dict[str, Any]]] = {}
        for entry in turns:
            sessions.setdefault(str(entry.get("session")), []).append(entry)
        for session, entries in sessions.items():
            first = entries[0]
            print(f"{session}  {first.get('time')}  {first.get('interface') or 'chainlit'}  {len(entries)} turn(s)  first: {first.get('question')!r:.80}")
        return 0
    if args.session:
        chosen = [e for e in turns if str(e.get("session")).startswith(args.session)]
    else:
        chosen = turns[-(args.last or 1):]
    if not chosen:
        print("No matching turns", file=sys.stderr)
        return 1
    print("\n".join(format_turn(entry, full=args.full) for entry in chosen))
    return 0


if __name__ == "__main__":
    sys.exit(main())
