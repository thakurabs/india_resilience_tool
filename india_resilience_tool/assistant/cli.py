"""Command-line interface for the assistant prototype.

Examples (Windows irt environment, so the local Ollama server is reachable)::

    python -m india_resilience_tool.assistant.cli "Which five districts in Maharashtra will see the most extreme-heat days by mid-century?"
    python -m india_resilience_tool.assistant.cli --chat
    python -m india_resilience_tool.assistant.cli --json "Profile Nagpur"

Behind the scenes is shown live on stderr (CHG-1173): the model's reasoning and output stream as they
are generated, and each step is shown in full when it finishes (checks, send-back reasons, server
timings, how full the context window was). ``--steps names`` gives one line a step, ``--no-stream``
stops the streaming and ``--quiet`` shows the answer only. In a terminal it is drawn in colour with
rich (CHG-1174): ✓ passed, ↻ sent back, ✗ gave up, reasoning dim, the answer as Markdown with a table;
``--color never`` (or ``NO_COLOR``) gives plain text, and piped output is always plain.
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
from dataclasses import asdict
from typing import Any, Optional

from rich.console import Console
from rich.markdown import Markdown
from rich.table import Table
from rich.text import Text

from india_resilience_tool.assistant.llm import OllamaModel, parse_think
from india_resilience_tool.assistant.loop import Answer, Assistant
from india_resilience_tool.assistant.step_view import step_lines

#: Default model for the CLI and the phone bridge (user decision 2026-12-20, CHG-1183): Qwen 3.8 27B with thinking off
#: led GPT-OSS 20B on the regression, wave 2, probe and wave 3 held-out sets, with no errors and a p90 of about 11 s.
DEFAULT_MODEL = "qwen3.8:27b"
DEFAULT_THINK = "false"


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


def trace_lines(answer: Answer) -> list[str]:
    """The ``--trace`` details: stage times, server metrics, rejected plans and explanations, the plan."""
    parts: list[str] = []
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
    return parts


def render(answer: Answer, show_trace: bool = False) -> str:
    """Plain-text rendering of an answer."""
    parts = [answer.text]
    table = answer.table
    if table and answer.plan and answer.plan.task == "screen":
        matches = [row for row in table["rows"] if row["Criteria met"].startswith(str(len(answer.plan.conditions)) + " of")]
        if len(matches) > 10:
            parts += ["", "Showing the first 10 matches. Use --json with the screening question for all district rows."]
        table = {**table, "rows": matches[:10]} if matches else None
    tables = [table] if (table and answer.plan and answer.plan.task == "screen") else (
        answer.tables or ([table] if table else []))  # one table per ranked measure (CHG-1177)
    for each in tables:
        parts += ["", _format_table(each)]
    if answer.notes:
        parts += ["", "Notes:", *[f"- {n}" for n in answer.notes]]
    timing = ", ".join(_step_label(t) for t in answer.trace)
    parts += ["", f"[{answer.kind}; {answer.seconds:.1f}s total; {timing}]"]
    if show_trace:
        parts += trace_lines(answer)
    return "\n".join(parts)


_STATUS_STYLE = {"ok": ("✓", "green"), "sent_back": ("↻", "yellow"), "failed": ("✗", "red"), "info": ("•", "cyan")}


def step_status(step: dict) -> str:
    """``ok``, ``sent_back``, ``failed`` (gave up or errored) or ``info`` (a marker with no work of its own)."""
    if step.get("step") in ("unanswered",) or step.get("error"):
        return "failed"
    if step.get("errors") or step.get("problems") or step.get("unverified"):
        return "sent_back"
    if step.get("step") == "escalate":
        return "info"
    return "ok"


def context_use(step: dict, num_ctx: Optional[int]) -> Optional[tuple[int, int, int]]:
    """(tokens read, tokens generated, window) for a model call, or None when the step made none (CHG-1174).

    Each model call starts from a fresh prompt (a follow-up carries the previous plan, not the chat), so
    what fills the window is that one call's prompt plus what the model writes.
    """
    metrics = step.get("model_metrics") or {}
    read, written = metrics.get("prompt_eval_tokens"), metrics.get("generated_tokens")
    if not isinstance(read, int) or not num_ctx:
        return None
    return read, written if isinstance(written, int) else 0, int(num_ctx)


def context_text(read: int, written: int, window: int, width: int = 20) -> Text:
    """A coloured meter: green below 60 %, yellow below 85 %, red from 85 %."""
    share = (read + written) / window
    colour = "green" if share < 0.60 else "yellow" if share < 0.85 else "red"
    filled = min(width, round(share * width))
    meter = Text()
    meter.append("    context ", style="dim")
    meter.append("█" * filled, style=colour)
    meter.append("░" * (width - filled), style="grey35")
    meter.append(f" {read + written:,} / {window:,} tokens ({share:.0%})", style=colour)
    meter.append(f"  read {read:,}, written {written:,}", style="dim")
    return meter


class LiveView:
    """Shows what happens behind the scenes on stderr while a question is answered (CHG-1173, colour CHG-1174).

    ``on_token`` streams the model's reasoning (dim) and output as they are generated, labelled by call;
    ``on_step`` prints each finished step with a status mark (✓ passed, ↻ sent back, ✗ gave up), its
    details and how full the model's context window was. Both may be called from more than one thread
    (the clarity reading runs alongside the task step), so writes are serialised; one call streams at
    a time and a call running alongside is held and shown whole. Stderr keeps ``--json`` stdout clean.
    """

    _KINDS = {"thinking": "reasoning", "content": "output"}
    _TEXT_STYLE = {"thinking": "dim italic", "content": ""}
    _LABEL_STYLE = {"thinking": "magenta", "content": "cyan"}

    def __init__(self, *, detail: bool = True, stream: bool = True, console: Optional[Console] = None,
                 num_ctx: Optional[int] = None) -> None:
        self.detail = detail
        self.stream = stream
        self.console = console if console is not None else Console(stderr=True, highlight=False)
        self.num_ctx = num_ctx
        self._lock = threading.Lock()
        self._open: Optional[tuple[int, str]] = None  # (call, kind) of the stream line being written
        self._live: Optional[int] = None              # the call streaming now; others wait in _held
        self._held: dict[int, list[tuple[str, str]]] = {}
        self._finished: set[int] = set()
        self.reset()

    def reset(self) -> None:
        """Start a new question: clear the context tally."""
        self.calls: list[tuple[int, int, int]] = []

    def _print(self, renderable: Any = "", **kwargs: Any) -> None:
        self.console.print(renderable, soft_wrap=True, markup=False, highlight=False, **kwargs)

    def _close(self) -> None:
        if self._open is not None:
            self._print()
            self._open = None

    def _write(self, call: int, kind: str, text: str) -> None:
        if self._open != (call, kind):
            self._close()
            label = Text()
            label.append(f"  [model call {call} {self._KINDS.get(kind, kind)}] ", style=self._LABEL_STYLE.get(kind, ""))
            self._print(label, end="")
            self._open = (call, kind)
        self._print(Text(text, style=self._TEXT_STYLE.get(kind, "")), end="")

    def on_token(self, call: int, kind: str, text: str) -> None:
        """Stream one piece of the live call; a call running alongside is held and shown whole when it ends."""
        with self._lock:
            if self._live is None:
                self._live = call
            if call != self._live:
                self._held.setdefault(call, []).append((kind, text))
                if kind == "done":
                    self._finished.add(call)
                return
            if kind != "done":
                self._write(call, kind, text)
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

    def step_texts(self, step: dict) -> list[Text]:
        """The styled lines for one finished step (title, details, context meter)."""
        mark, colour = _STATUS_STYLE[step_status(step)]
        lines = step_lines(step, detail=self.detail)
        title = Text()
        title.append(f"{mark} ", style=f"bold {colour}")
        title.append(lines[0][2:], style="bold" if colour == "green" else f"bold {colour}")
        texts = [title]
        warning = False
        in_output = False
        for line in lines[1:]:
            if line == "    model output:":
                if self.stream:
                    break  # already streamed, not repeated
                in_output = True
            stripped = line.strip()
            if line.startswith("    ") and not line.startswith("      "):
                warning = stripped in ("Sent back because:", "Problems found:", "Numbers not found in the result:",
                                       "Error:")
            if in_output:
                style = "cyan"
            elif warning:
                style = "yellow"
            elif stripped.startswith(("model server:", "check seconds:", "reasoning:")):
                style = "dim"
            else:
                style = ""
            texts.append(Text(line, style=style))
        use = context_use(step, self.num_ctx)
        if use is not None:
            self.calls.append(use)
            if self.detail:
                texts.append(context_text(*use))
        return texts

    def on_step(self, step: dict) -> None:
        """Write one finished step."""
        with self._lock:
            self._close()
            for text in self.step_texts(step):
                self._print(text)

    def context_summary(self) -> Optional[Text]:
        """One line after the answer: the fullest call and the totals for this question."""
        if not self.calls:
            return None
        read, written, window = max(self.calls, key=lambda c: c[0] + c[1])
        share = (read + written) / window
        colour = "green" if share < 0.60 else "yellow" if share < 0.85 else "red"
        line = Text()
        line.append("Context: ", style="dim")
        line.append(f"fullest call {read + written:,} / {window:,} tokens ({share:.0%})", style=colour)
        line.append(f" · {len(self.calls)} model calls · {sum(c[0] for c in self.calls):,} tokens read, "
                    f"{sum(c[1] for c in self.calls):,} written in all", style="dim")
        return line


def render_rich(answer: Answer, console: Console, show_trace: bool = False) -> None:
    """Draw an answer in colour (CHG-1174): Markdown text, a table, dim notes and a dim timing line.

    ``--trace`` details stay in the plain form of ``render`` below the answer.
    """
    console.print(Markdown(answer.text))
    table = answer.table
    if table and answer.plan and answer.plan.task == "screen":
        matches = [row for row in table["rows"] if row["Criteria met"].startswith(str(len(answer.plan.conditions)) + " of")]
        if len(matches) > 10:
            console.print("Showing the first 10 matches. Use --json with the screening question for all district rows.",
                          style="dim")
        table = {**table, "rows": matches[:10]} if matches else None
    tables = [table] if (table and answer.plan and answer.plan.task == "screen") else (
        answer.tables or ([table] if table else []))  # one table per ranked measure (CHG-1177)
    for each in tables:
        grid = Table(title=each["title"], caption=each.get("source"), header_style="bold cyan",
                     title_style="bold", caption_style="dim", show_lines=False)
        for column in each["columns"]:
            grid.add_column(column, overflow="fold")
        for row in each["rows"]:
            grid.add_row(*[("" if row.get(c) is None else str(row.get(c))) for c in each["columns"]])
        console.print(grid)
    if answer.notes:
        console.print(Text("Notes", style="bold"))
        for note in answer.notes:
            console.print(Text(f"• {note}", style="dim"), soft_wrap=False)
    timing = ", ".join(_step_label(t) for t in answer.trace)
    console.print(Text(f"[{answer.kind}; {answer.seconds:.1f}s total; {timing}]", style="dim"))
    if show_trace:
        console.print(Text("\n".join(trace_lines(answer)), style="dim"), soft_wrap=True)


def _console(stderr: bool, choice: str) -> Console:
    """A rich console under the ``--color`` choice; ``auto`` colours a terminal and honours ``NO_COLOR``."""
    if choice == "always":
        # legacy_windows off: write ANSI codes even when captured (Windows would use console calls instead).
        return Console(stderr=stderr, force_terminal=True, legacy_windows=False, highlight=False)
    if choice == "never":
        return Console(stderr=stderr, no_color=True, color_system=None, highlight=False)
    return Console(stderr=stderr, highlight=False)


def main(argv: Optional[list[str]] = None) -> int:
    """Run one question, or an interactive chat with ``--chat``."""
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="IRT assistant prototype (heat metrics, districts).")
    parser.add_argument("question", nargs="?", help="Question to answer")
    parser.add_argument("--model", default=DEFAULT_MODEL, help=f"Ollama model (default {DEFAULT_MODEL}; gpt-oss:20b with --think low is the alternative)")
    parser.add_argument("--think", default=DEFAULT_THINK,
                        help="Thinking level passed to Ollama (gpt-oss: low/medium/high; Qwen: true/false)")
    parser.add_argument("--chat", action="store_true", help="Interactive session; follow-ups reuse the previous plan")
    parser.add_argument("--json", action="store_true", help="Print the full answer as JSON")
    parser.add_argument("--trace", action="store_true", help="Show the resolved plan")
    parser.add_argument("--steps", choices=("full", "names", "off"), default="full",
                        help="Show each step live as it finishes, on stderr (CHG-1173): full (default: checks, "
                             "send-back reasons, model output, server timings, context use), names (one line "
                             "each) or off")
    parser.add_argument("--stream", action=argparse.BooleanOptionalAction, default=True,
                        help="Stream the model's reasoning and output live as it is generated (default on; CHG-1173)")
    parser.add_argument("--quiet", action="store_true", help="The answer only: no steps and no streaming")
    parser.add_argument("--color", choices=("auto", "always", "never"), default="auto",
                        help="Colour (CHG-1174): auto (a terminal, unless NO_COLOR is set), always or never")
    parser.add_argument("--agent", action="store_true",
                        help="N2 phase 0 (CHG-1188): the model holds the conversation and calls IRT tools; code "
                             "checks every number in the reply")
    args = parser.parse_args(argv)
    out, err = _console(False, args.color), _console(True, args.color)
    styled = out.is_terminal and out.color_system is not None and not args.json
    stream = args.stream and not args.quiet
    show_steps = not args.quiet and args.steps != "off"
    view = (LiveView(detail=args.steps == "full", stream=stream, console=err)
            if (stream or show_steps) else None)
    on_step = view.on_step if view is not None and show_steps else None
    model = OllamaModel(name=args.model, think=parse_think(args.think), on_token=view.on_token if view and stream else None)
    num_ctx = model.num_ctx
    if view is not None:
        view.num_ctx = num_ctx  # the window each call's context use is measured against (CHG-1174)
    assistant = Assistant(model, interface="cli")  # logged (CHG-1172)
    agent = None
    if args.agent:
        from india_resilience_tool.assistant.agent import ToolAgent  # N2 phase 0 only (CHG-1188)
        agent = ToolAgent(assistant)
    if args.trace or args.chat:
        out.print(Text(assistant.sources_report(), style="dim"))  # bundle and daily series read (CHG-1046)
        out.print(Text(f"Model {args.model}, thinking {args.think}, context window {num_ctx:,} tokens"
                       + (", tool-using agent (N2 phase 0)" if args.agent else "") + ". "
                       "Type exit or an empty line to quit.", style="dim"))

    def answer_one(question: str, previous: Any = None, pending: Any = None) -> Answer:
        if view is not None:
            view.reset()
            err.print(Text("Working (each step appears when it finishes):", style="dim"))
        if agent is not None:
            answer = agent.ask(question, on_step=on_step)  # the conversation lives in the agent's history
        else:
            answer = assistant.ask(question, previous, pending, on_step=on_step)
        if view is not None and (summary := view.context_summary()) is not None:
            err.print(summary, soft_wrap=True)
        return answer

    if args.chat:
        previous = None
        pending = None
        while True:
            try:
                out.print()
                question = out.input(Text("You: ", style="bold cyan") if styled else "You: ").strip()
            except EOFError:
                return 0
            if question.lower() in {"", "exit", "quit"}:
                return 0
            # A reply to a clarification resumes the original question (R2-P02, CHG-0874).
            answer = answer_one(question, previous, pending)
            out.print()
            if styled:
                out.rule(style="grey35")
                render_rich(answer, out, args.trace)
            else:
                print(render(answer, args.trace))
            pending = answer.pending if answer.kind == "clarify" else None
            previous = answer.remember_plan(previous)
    if not args.question:
        parser.error("give a question or --chat")
    answer = answer_one(args.question)
    if args.json:
        payload = asdict(answer)
        payload["plan"] = answer.plan.summary() if answer.plan else None
        payload["pending"] = ({"question": answer.pending.question, "asked": answer.pending.asked}
                              if answer.pending else None)
        print(json.dumps(payload, indent=2, default=str))
    elif styled:
        render_rich(answer, out, args.trace)
    else:
        print(render(answer, args.trace))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
