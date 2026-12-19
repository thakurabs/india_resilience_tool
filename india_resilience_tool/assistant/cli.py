"""Command-line interface for the assistant prototype.

Examples (Windows irt environment, so the local Ollama server is reachable)::

    python -m india_resilience_tool.assistant.cli "Which five districts in Maharashtra will see the most extreme-heat days by mid-century?"
    python -m india_resilience_tool.assistant.cli --chat
    python -m india_resilience_tool.assistant.cli --json "Profile Nagpur"

Behind the scenes is shown live on stderr (CHG-1173): the model's reasoning and output stream as they
are generated, and each step is shown in full when it finishes (checks, send-back reasons, server
timings). ``--steps names`` gives one line a step, ``--no-stream`` stops the streaming and
``--quiet`` shows the answer only.
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
from dataclasses import asdict
from typing import Optional

from india_resilience_tool.assistant.llm import OllamaModel, parse_think
from india_resilience_tool.assistant.loop import Answer, Assistant
from india_resilience_tool.assistant.step_view import step_lines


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


class LiveView:
    """Prints what happens behind the scenes to stderr while a question is answered (CHG-1173).

    ``on_token`` streams the model's reasoning and output as they are generated, labelled by call;
    ``on_step`` prints each step when it finishes (checks, send-back reasons, timings). Both may be
    called from more than one thread (the clarity reading runs alongside the task step), so writes
    are serialised and a new label is printed whenever the stream switches call or kind.
    Stderr keeps ``--json`` stdout parseable.
    """

    _KINDS = {"thinking": "reasoning", "content": "output"}

    def __init__(self, *, detail: bool = True, stream: bool = True) -> None:
        self.detail = detail
        self.stream = stream
        self._lock = threading.Lock()
        self._open: Optional[tuple[int, str]] = None  # (call, kind) of the stream line being written
        self._live: Optional[int] = None              # the call streaming now; others wait in _held
        self._held: dict[int, list[tuple[str, str]]] = {}
        self._finished: set[int] = set()

    def _close(self) -> None:
        if self._open is not None:
            sys.stderr.write("\n")
            self._open = None

    def _write(self, call: int, kind: str, text: str) -> None:
        if self._open != (call, kind):
            self._close()
            sys.stderr.write(f"  [model call {call} {self._KINDS.get(kind, kind)}] ")
            self._open = (call, kind)
        sys.stderr.write(text)

    def on_token(self, call: int, kind: str, text: str) -> None:
        """Stream one piece of the live call; a call running alongside is held and shown whole when it ends."""
        with self._lock:
            if self._live is None:
                self._live = call
            if call != self._live:
                self._held.setdefault(call, []).append((kind, text))
                if kind == "done":
                    self._finished.add(call)
                sys.stderr.flush()
                return
            if kind != "done":
                self._write(call, kind, text)
                sys.stderr.flush()
                return
            self._close()
            self._live = None
            # Held calls: print the finished ones whole; the first unfinished one becomes the live call.
            for held_call in sorted(self._held):
                for held_kind, held_text in self._held.pop(held_call):
                    if held_kind != "done":
                        self._write(held_call, held_kind, held_text)
                if held_call in self._finished:
                    self._finished.discard(held_call)
                    self._close()
                else:
                    self._live = held_call
                    break
            sys.stderr.flush()

    def on_step(self, step: dict) -> None:
        """Write one finished step; with streaming on, the model output already shown is not repeated."""
        lines = step_lines(step, detail=self.detail)
        if self.stream:
            lines = lines[:next((i for i, line in enumerate(lines) if line == "    model output:"), len(lines))]
        with self._lock:
            self._close()
            sys.stderr.write("\n".join(lines) + "\n")
            sys.stderr.flush()


def main(argv: Optional[list[str]] = None) -> int:
    """Run one question, or an interactive chat with ``--chat``."""
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="IRT assistant prototype (heat metrics, districts).")
    parser.add_argument("question", nargs="?", help="Question to answer")
    parser.add_argument("--model", default="gpt-oss:20b")
    parser.add_argument("--think", default="low",
                        help="Thinking level passed to Ollama (gpt-oss: low/medium/high; Qwen: true/false)")
    parser.add_argument("--chat", action="store_true", help="Interactive session; follow-ups reuse the previous plan")
    parser.add_argument("--json", action="store_true", help="Print the full answer as JSON")
    parser.add_argument("--trace", action="store_true", help="Show the resolved plan")
    parser.add_argument("--steps", choices=("full", "names", "off"), default="full",
                        help="Show each step live as it finishes, on stderr (CHG-1173): full (default: checks, "
                             "send-back reasons, model output, server timings), names (one line each) or off")
    parser.add_argument("--stream", action=argparse.BooleanOptionalAction, default=True,
                        help="Stream the model's reasoning and output live as it is generated (default on; CHG-1173)")
    parser.add_argument("--quiet", action="store_true", help="The answer only: no steps and no streaming")
    args = parser.parse_args(argv)
    stream = args.stream and not args.quiet
    show_steps = not args.quiet and args.steps != "off"
    view = LiveView(detail=args.steps == "full", stream=stream) if (stream or show_steps) else None
    on_step = view.on_step if view is not None and show_steps else None
    model = OllamaModel(name=args.model, think=parse_think(args.think), on_token=view.on_token if view and stream else None)
    assistant = Assistant(model, interface="cli")  # logged (CHG-1172)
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
            if view is not None:
                print("Working (each step appears when it finishes):", file=sys.stderr, flush=True)
            answer = assistant.ask(question, previous, pending, on_step=on_step)
            print("\n" + render(answer, args.trace))
            pending = answer.pending if answer.kind == "clarify" else None
            previous = answer.remember_plan(previous)
    if not args.question:
        parser.error("give a question or --chat")
    if view is not None:
        print("Working (each step appears when it finishes):", file=sys.stderr, flush=True)
    answer = assistant.ask(args.question, on_step=on_step)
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
