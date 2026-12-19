"""Command-line interface for the assistant prototype.

Examples (Windows irt environment, so the local Ollama server is reachable)::

    python -m india_resilience_tool.assistant.cli "Which five districts in Maharashtra will see the most extreme-heat days by mid-century?"
    python -m india_resilience_tool.assistant.cli --chat
    python -m india_resilience_tool.assistant.cli --json "Profile Nagpur"
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from typing import Optional

from india_resilience_tool.assistant.llm import OllamaModel
from india_resilience_tool.assistant.loop import Answer, Assistant


def _format_table(table: dict) -> str:
    columns = table["columns"]
    rows = [[("" if row.get(c) is None else str(row.get(c))) for c in columns] for row in table["rows"]]
    widths = [max(len(c), *(len(r[i]) for r in rows)) for i, c in enumerate(columns)]
    line = "  ".join(c.ljust(w) for c, w in zip(columns, widths))
    body = ["  ".join(v.ljust(w) for v, w in zip(r, widths)) for r in rows]
    headings = [table["title"], *([table["source"]] if table.get("source") else [])]
    return "\n".join([*headings, line, "-" * len(line), *body])


def _step_label(step: dict) -> str:
    """One trace step for the timing line; the escalation marker has no time of its own (CHG-1058)."""
    if step.get("step") == "escalate":
        return f"retry at {step.get('think', 'medium')}"
    attempt = f"#{step['attempt']}" if "attempt" in step else ""
    seconds = f" {step['seconds']}s" if "seconds" in step else ""
    return f"{step.get('step', '?')}{attempt}{seconds}"


def render(answer: Answer, show_trace: bool = False) -> str:
    """Plain-text rendering of an answer."""
    parts = [answer.text]
    table = answer.table
    if table and answer.plan and answer.plan.task == "screen":
        matches = [row for row in table["rows"] if row["Criteria met"].startswith(str(len(answer.plan.conditions)) + " of")]
        if len(matches) > 10:
            parts += ["", "Showing the first 10 matches. Use --json with the screening question for all district rows."]
        table = {**table, "rows": matches[:10]} if matches else None
    if table:
        parts += ["", _format_table(table)]
    if answer.notes:
        parts += ["", "Notes:", *[f"- {n}" for n in answer.notes]]
    timing = ", ".join(_step_label(t) for t in answer.trace)
    parts += ["", f"[{answer.kind}; {answer.seconds:.1f}s total; {timing}]"]
    if show_trace:
        if answer.stats.get("stages"):
            stages = ", ".join(f"{name} {value:g}s" for name, value in answer.stats["stages"].items())
            parts.append(f"  stages — {stages}")
        for step in answer.trace:
            if metrics := step.get("model_metrics"):
                details = ", ".join(f"{key.replace('_', ' ')} {value:g}" for key, value in metrics.items())
                parts.append(f"  {step['step']}#{step['attempt']} server metrics — {details}")
            if step["step"] in ("task", "metrics") and step.get("errors"):
                raw = {k: v for k, v in (step.get("raw") or {}).items() if v not in (None, [], "")}
                parts += [f"  plan attempt {step['attempt']} rejected: {'; '.join(step['errors'])}",
                          f"    proposed: {json.dumps(raw, ensure_ascii=False)[:400]}"]
            if step["step"] == "explain" and step.get("problems"):
                parts += [f"  explanation attempt {step['attempt']} rejected: {' '.join(step['problems'])}"]
        if answer.plan:
            parts += ["", "Plan: " + json.dumps(answer.plan.summary(), indent=2, ensure_ascii=False)]
    return "\n".join(parts)


def main(argv: Optional[list[str]] = None) -> int:
    """Run one question, or an interactive chat with ``--chat``."""
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="IRT assistant prototype (heat metrics, districts).")
    parser.add_argument("question", nargs="?", help="Question to answer")
    parser.add_argument("--model", default="gpt-oss:20b")
    parser.add_argument("--think", default="low", help="Thinking level passed to Ollama (gpt-oss: low/medium/high)")
    parser.add_argument("--chat", action="store_true", help="Interactive session; follow-ups reuse the previous plan")
    parser.add_argument("--json", action="store_true", help="Print the full answer as JSON")
    parser.add_argument("--trace", action="store_true", help="Show the resolved plan")
    args = parser.parse_args(argv)
    assistant = Assistant(OllamaModel(name=args.model, think=args.think), interface="cli")  # logged (CHG-1172)
    if args.trace or args.chat:
        print(assistant.sources_report())  # which bundle and daily series are read (CHG-1046)
    if args.chat:
        previous = None
        pending = None
        while True:
            try:
                question = input("\nYou: ").strip()
            except EOFError:
                return 0
            if question.lower() in {"", "exit", "quit"}:
                return 0
            # A reply to a clarification resumes the original question (R2-P02, CHG-0874).
            answer = assistant.ask(question, previous, pending)
            print("\n" + render(answer, args.trace))
            pending = answer.pending if answer.kind == "clarify" else None
            previous = answer.remember_plan(previous)
    if not args.question:
        parser.error("give a question or --chat")
    answer = assistant.ask(args.question)
    if args.json:
        payload = asdict(answer)
        payload["plan"] = answer.plan.summary() if answer.plan else None
        payload["pending"] = ({"question": answer.pending.question, "asked": answer.pending.asked}
                              if answer.pending else None)
        print(json.dumps(payload, indent=2, default=str))
    else:
        print(render(answer, args.trace))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
