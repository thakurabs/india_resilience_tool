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

CHG-1195/1196 (in a colour terminal): ``--chat`` opens with the Ask IRT picture (``splash.py``; ``--no-splash``;
not animated since CHG-1201, and not drawn at all with ``--backdrop``, where the terminal's background shows it).
The chat is the main thing on screen: the user's turn carries a yellow "You" tag, the answer sits in a sky-blue
"Ask IRT" box in bright text (colours from the IRT logo), and everything behind the scenes is grey. The model's
stream shows on one grey line that updates in place and is cleared when the call ends, so the reply is not
printed twice; captured or piped stderr keeps the full labelled stream.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import threading
import uuid
from pathlib import Path
from dataclasses import asdict
from typing import Any, Optional

from rich import box
from rich.console import Console, Group
from rich.live import Live
from rich.markdown import Markdown
from rich.panel import Panel
from rich.table import Table
from rich.text import Text
from rich.theme import Theme

from india_resilience_tool.assistant.llm import OllamaModel, parse_think
from india_resilience_tool.assistant.loop import Answer, Assistant
from india_resilience_tool.assistant.step_view import step_lines

#: Default model for the CLI and the phone bridge (user decision 2026-12-20, CHG-1183): Qwen 3.8 27B with thinking off
#: led GPT-OSS 20B on the regression, wave 2, probe and wave 3 held-out sets, with no errors and a p90 of about 11 s.
DEFAULT_MODEL = "qwen3.8:27b"
DEFAULT_THINK = "false"

#: CHG-1196 chat colours, from the IRT logo: the user (sun yellow), Ask IRT (sky blue), the answer (bright), and
#: what happens behind the scenes (greys).
SUN = "rgb(249,184,0)"
SKY = "rgb(0,191,255)"
BRIGHT = "rgb(240,240,240)"
QUIET = "rgb(110,110,120)"
QUIETER = "rgb(80,80,90)"
THEME = Theme({"markdown.h1": f"bold {SKY}", "markdown.h2": f"bold {SKY}", "markdown.h3": f"bold {SKY}",
               "markdown.strong": f"bold {BRIGHT}", "markdown.item.bullet": SKY, "markdown.item.number": SKY,
               "markdown.paragraph": BRIGHT, "markdown.text": BRIGHT, "markdown.code": SUN,
               "markdown.link": SKY, "markdown.hr": QUIETER})


#: CHG-1284: what typed alone in the chat starts a new conversation (and what ends the chat).
NEW_COMMANDS = frozenset({"new", "/new"})
EXIT_COMMANDS = frozenset({"", "exit", "quit"})


#: CHG-1284 (user, 2026-12-29): shown when a chat starts and after "new". Written by code from the reviewed About IRT
#: records (``about.RECORDS``: about, official, about_limits, advice); display only, never in the model's history,
#: so the assistant behaves as in the evaluated runs.
GREETING = (
    "Hello, I'm **Ask IRT**, the assistant for the India Resilience Tool (IRT), developed in-house by the Foundation "
    "for Resilience Actions (FRA).\n\n"
    "I answer questions from IRT's published climate-hazard data for India's states and union territories, districts "
    "and blocks: heat, humid heat and heat stress at work, cold, rain, drought, river flooding and sea level. I can:\n\n"
    "- show how a hazard changes over time in a place\n"
    "- compare places, or rank the districts or blocks of an area\n"
    "- give a place's profile across the main hazards\n"
    "- explain what a measure means and where the data comes from\n\n"
    "I describe hazards, not overall risk, and I don't give advice on what to do.\n\n"
    "**What would you like to do?** For example: *How will days at or above 35 °C change in Nagpur district?*")


def show_greeting(console: Console, styled: bool) -> None:
    """Print the greeting (CHG-1284): in the Ask IRT box in colour terminals, as plain text otherwise."""
    if styled:
        console.print(Panel(Markdown(GREETING), title=Text(" Ask IRT ", style=f"bold black on {SKY}"),
                            title_align="left", border_style=SKY, box=box.ROUNDED, padding=(1, 2)))
    else:
        console.print(GREETING.replace("**", "").replace("*", ""))


def start_new_conversation(assistant: Assistant, agent: Any = None) -> None:
    """Forget the conversation so far (CHG-1284): the agent's history, results and numbers, and a new log session,
    so the conversation log does not number the new turns as later turns of the old conversation."""
    if agent is not None:
        agent.reset()
    assistant.log_session = uuid.uuid4().hex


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
                      f"    proposed: {json.dumps(raw, ensure_ascii=False)}"]  # CHG-1285: in full
        if step["step"] == "explain" and step.get("problems"):
            parts += [f"  explanation attempt {step['attempt']} rejected: {' '.join(step['problems'])}"]
    if answer.plan:
        parts += ["", "Plan: " + json.dumps(answer.plan.summary(), indent=2, ensure_ascii=False)]
    return parts


def _agent_charts(answer: Answer) -> list[Any]:
    """The agent's charts (CHG-1277, several since CHG-1282) as ``ChartSpec`` objects; empty for the old daily chart."""
    from india_resilience_tool.assistant.charts import spec_from_dict
    stored = list(getattr(answer, "charts", None) or []) or [getattr(answer, "chart", None)]
    return [spec for spec in (spec_from_dict(c) for c in stored) if spec is not None]


def _agent_chart(answer: Answer) -> Any:
    """The agent's first chart as a ``ChartSpec``, or None."""
    charts = _agent_charts(answer)
    return charts[0] if charts else None


def not_drawn_line(answer: Answer) -> Optional[str]:
    """The line under the charts when the three-chart cap left results out (CHG-1282)."""
    count = int(getattr(answer, "charts_not_drawn", 0) or 0)
    if not count:
        return None
    return f"Charts for {count} more result{'s' if count > 1 else ''} are not drawn; the tables above show them."


def save_image_charts(answer: Answer, folder: Path, fmt: str, open_it: bool = False) -> list[Path]:
    """Write each of the answer's charts as an image (CHG-1277; one file per chart since CHG-1282).

    Raises:
        OSError: when a file cannot be written; ValueError for an unknown format.
    """
    from india_resilience_tool.assistant.chart_image import save_chart
    paths = [save_chart(spec, folder, fmt) for spec in _agent_charts(answer)]
    for path in paths if open_it else []:
        try:
            if os.name == "nt":
                os.startfile(str(path))  # type: ignore[attr-defined]  # noqa: S606 - the user's own chart file
            else:
                subprocess.Popen(["xdg-open", str(path)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except OSError:
            pass
    return paths


CUT_NOTE = "Showing the first 10 matches. Use --json with the screening question for all district rows."


#: CHG-1335: a comparison of more places than this is shown with a row per place (seven columns were 195 characters wide).
MAX_PLACE_COLUMNS = 5


def places_as_rows(table: dict[str, Any]) -> dict[str, Any]:
    """A comparison with a column for each of many places, turned round: a row per place, a column per measure."""
    places = [c for c in table["columns"] if c not in ("indicator", "units")]
    if table["columns"][:2] != ["indicator", "units"] or "place" in places or len(places) <= MAX_PLACE_COLUMNS:
        return table
    names = [f"{row['indicator']} ({row['units']})" for row in table["rows"]]
    return {**table, "columns": ["place", *names],
            "rows": [{"place": place, **{name: row.get(place) for name, row in zip(names, table["rows"])}}
                     for place in places]}


def shown_tables(answer: Answer) -> tuple[list[dict[str, Any]], bool]:
    """The tables a reader is shown, one per result (CHG-1177), and whether a screen's matches were cut to ten.

    Of a screen, only places that meet every cutoff are shown. CHG-1313: read from each table, not from the turn's last
    plan: a screen followed by a ranking, or one that no place met, printed all 784 districts.
    """
    tables, cut = [], False
    for table in answer.tables or ([answer.table] if answer.table else []):
        if "Criteria met" in table["columns"]:
            matches = [r for r in table["rows"] if len(set(str(r["Criteria met"]).split(" of "))) == 1
                       and r["Criteria met"] != "Unevaluable"]
            cut = cut or len(matches) > 10
            if not matches:
                continue
            table = {**table, "rows": matches[:10]}
        tables.append(places_as_rows(table))
    return tables, cut


def render(answer: Answer, show_trace: bool = False, charts: str = "off") -> str:
    """Plain-text rendering of an answer."""
    parts = [answer.text]
    tables, cut = shown_tables(answer)
    if cut:
        parts += ["", CUT_NOTE]
    for each in tables:
        parts += ["", _format_table(each)]
    if charts in ("text", "both") and _agent_charts(answer):  # CHG-1277; every chart since CHG-1282
        from india_resilience_tool.assistant.chart_text import plain_text_chart
        for spec in _agent_charts(answer):
            parts += ["", plain_text_chart(spec)]
        if (line := not_drawn_line(answer)) is not None:
            parts += ["", line]
    if answer.notes:
        parts += ["", "Notes:", *[f"- {n}" for n in answer.notes]]
    timing = ", ".join(_step_label(t) for t in answer.trace)
    parts += ["", f"[{answer.kind}; {answer.seconds:.1f}s total; {timing}]"]
    if show_trace:
        parts += trace_lines(answer)
    return "\n".join(parts)


#: Muted status colours: the steps are background (CHG-1196).
_STATUS_STYLE = {"ok": ("✓", "rgb(90,150,90)"), "sent_back": ("↻", "rgb(185,150,60)"),
                 "failed": ("✗", "rgb(190,80,80)"), "info": ("•", "rgb(70,140,170)")}
_FULLNESS = ("rgb(80,130,80)", "rgb(170,140,60)", "rgb(180,80,80)")  # context below 60 %, below 85 %, from 85 %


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
    colour = _FULLNESS[0] if share < 0.60 else _FULLNESS[1] if share < 0.85 else _FULLNESS[2]
    filled = min(width, round(share * width))
    meter = Text()
    meter.append("    context ", style=QUIETER)
    meter.append("█" * filled, style=colour)
    meter.append("░" * (width - filled), style="rgb(50,50,58)")
    meter.append(f" {read + written:,} / {window:,} tokens ({share:.0%})", style=QUIET)
    meter.append(f"  read {read:,}, written {written:,}", style=QUIETER)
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
    _TEXT_STYLE = {"thinking": f"italic {QUIETER}", "content": QUIET}
    _LABEL_STYLE = {"thinking": QUIETER, "content": QUIETER}
    _TICKER = {"thinking": "model thinking…", "content": "model writing…"}

    def __init__(self, *, detail: bool = True, stream: bool = True, console: Optional[Console] = None,
                 num_ctx: Optional[int] = None, collapse: Optional[bool] = None) -> None:
        """
        Args:
            collapse: Show the stream as one line that updates in place and is cleared when the call ends
                (CHG-1196); default: when the console is a terminal. Otherwise every piece is printed, labelled.
        """
        self.detail = detail
        self.stream = stream
        self.console = console if console is not None else Console(stderr=True, highlight=False)
        self.num_ctx = num_ctx
        self.collapse = self.console.is_terminal if collapse is None else collapse
        self._ticker: Optional[Live] = None
        self._tail: dict[int, tuple[str, str]] = {}  # call -> (kind, last characters) while collapsed
        self._lock = threading.Lock()
        self._open: Optional[tuple[int, str]] = None  # (call, kind) of the stream line being written
        self._live: Optional[int] = None              # the call streaming now; others wait in _held
        self._held: dict[int, list[tuple[str, str]]] = {}
        self._finished: set[int] = set()
        self.reset()

    def reset(self) -> None:
        """Start a new question: clear the context tally and any stream line left by a call that never ended."""
        self.calls: list[tuple[int, int, int]] = []
        if getattr(self, "_ticker", None) is not None:
            self._ticker.stop()
            self._ticker = None
        self._tail = {}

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

    def _tick(self, call: int, kind: str, text: str) -> None:
        """Collapsed stream: one grey line per running call, updated in place, gone when the call ends."""
        if kind == "done":
            self._tail.pop(call, None)
        else:
            old_kind, tail = self._tail.get(call, (kind, ""))
            tail = (tail if old_kind == kind else "") + " ".join(text.split("\n"))
            self._tail[call] = (kind, tail[-400:])
        if not self._tail:
            if self._ticker is not None:
                self._ticker.stop()  # transient: the line is cleared
                self._ticker = None
            return
        width = max(20, self.console.size.width - 24)
        lines = []
        for each, (each_kind, tail) in sorted(self._tail.items()):
            line = Text("  │ ", style=QUIETER)
            line.append(self._TICKER.get(each_kind, each_kind) + " ", style=QUIET)
            line.append(" ".join(tail.split())[-width:], style=f"italic {QUIETER}")
            lines.append(line)
        if self._ticker is None:
            self._ticker = Live(Group(*lines), console=self.console, transient=True, auto_refresh=False)
            self._ticker.start()
        self._ticker.update(Group(*lines), refresh=True)

    def on_token(self, call: int, kind: str, text: str) -> None:
        """Stream one piece of the live call; a call running alongside is held and shown whole when it ends."""
        if self.collapse:
            with self._lock:
                self._tick(call, kind, text)
            return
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
        status = step_status(step)
        mark, colour = _STATUS_STYLE[status]
        lines = step_lines(step, detail=self.detail)
        edge = "  │ " if self.collapse else ""  # the grey edge, in a terminal only

        def gutter() -> Text:
            # Assembled, not ``Text(..., style) + other``: a base style would spread over the whole line.
            return Text.assemble((edge, QUIETER))
        title = gutter()
        title.append(f"{mark} ", style=colour)
        title.append(lines[0][2:], style=QUIET if status == "ok" else colour)
        texts = [title]
        warning = False
        in_output = False
        for line in lines[1:]:
            if line in ("    model output:", "    model wrote:"):
                # CHG-1285: a collapsed stream is cleared when the call ends, so the output is shown here; only a
                # stream left on screen (not collapsed) already shows it.
                if self.stream and not self.collapse:
                    break  # already streamed, not repeated
                in_output = True
            stripped = line.strip()
            if line.startswith("    ") and not line.startswith("      "):
                warning = stripped in ("Sent back because:", "Problems found:", "Numbers not found in the result:",
                                       "Error:")
            if in_output:
                style = QUIET
            elif warning:
                style = _STATUS_STYLE["sent_back"][1]
            elif stripped.startswith(("model server:", "check seconds:", "reasoning:")):
                style = QUIETER
            else:
                style = QUIET
            texts.append(Text.assemble((edge, QUIETER), (line, style)))
        use = context_use(step, self.num_ctx)
        if use is not None:
            self.calls.append(use)
            if self.detail:
                meter = gutter()
            meter.append_text(context_text(*use))
            texts.append(meter)
        return texts

    def on_step(self, step: dict) -> None:
        """Write one finished step."""
        with self._lock:
            self._close()
            for text in self.step_texts(step):
                # With the collapsed stream running, Live prints the step above its line.
                (self._ticker.console.print(text, soft_wrap=True) if self._ticker is not None else self._print(text))

    def context_summary(self) -> Optional[Text]:
        """One line after the answer: the fullest call and the totals for this question."""
        if not self.calls:
            return None
        read, written, window = max(self.calls, key=lambda c: c[0] + c[1])
        share = (read + written) / window
        colour = _FULLNESS[0] if share < 0.60 else _FULLNESS[1] if share < 0.85 else _FULLNESS[2]
        line = Text("  └ ", style=QUIETER)
        line.append("context: ", style=QUIETER)
        line.append(f"fullest call {read + written:,} / {window:,} tokens ({share:.0%})", style=colour)
        line.append(f" · {len(self.calls)} model calls · {sum(c[0] for c in self.calls):,} tokens read, "
                    f"{sum(c[1] for c in self.calls):,} written in all", style=QUIETER)
        return line


def render_rich(answer: Answer, console: Console, show_trace: bool = False, charts: str = "off") -> None:
    """Draw an answer in colour (CHG-1174): Markdown text, a table, grey notes and a grey timing line.

    CHG-1196: the answer and its tables sit in a sky-blue "Ask IRT" box in bright text; notes and timing are grey,
    outside it. ``--trace`` details stay in the plain form of ``render`` below the answer.
    """
    # The code-written "Based on" lines close the answer in grey (they are disclosures, not the reply).
    reply, _, based = answer.text.partition("\n\n**Based on**\n")
    parts: list[Any] = [Markdown(reply)]
    tables, cut = shown_tables(answer)
    if cut:
        parts.append(Text(CUT_NOTE, style=QUIET))
    for each in tables:
        grid = Table(title=each["title"], caption=each.get("source"), header_style=f"bold {SKY}",
                     title_style=f"bold {BRIGHT}", title_justify="left", caption_style=QUIET, border_style=QUIET,
                     box=box.SIMPLE_HEAD, show_lines=False)
        for column in each["columns"]:
            grid.add_column(column, overflow="fold", style=BRIGHT)
        for row in each["rows"]:
            grid.add_row(*[("" if row.get(c) is None else str(row.get(c))) for c in each["columns"]])
        parts += [Text(""), grid]
    specs = _agent_charts(answer) if charts in ("text", "both") else []
    if specs:  # CHG-1277: the text charts under the tables, inside the answer box (several since CHG-1282)
        from india_resilience_tool.assistant.chart_text import render_text_chart
        for spec in specs:
            parts += [Text(""), render_text_chart(spec)]
        if (line := not_drawn_line(answer)) is not None:
            parts += [Text(""), Text(line, style="dim")]
    if based:
        parts += [Text(""), Text("Based on", style=f"bold {QUIET}"),
                  Text(based.replace("*", ""), style=QUIET)]
    console.print(Panel(Group(*parts), title=Text(" Ask IRT ", style=f"bold black on {SKY}"), title_align="left",
                        border_style=SKY, box=box.ROUNDED, padding=(1, 2)))
    if answer.notes:
        console.print(Text("  Notes", style=f"bold {QUIET}"))
        for note in answer.notes:
            console.print(Text(f"  • {note}", style=QUIET), soft_wrap=False)
    timing = ", ".join(_step_label(t) for t in answer.trace)
    console.print(Text(f"{answer.kind} · {answer.seconds:.1f} s · {timing}", style=QUIETER), justify="right")
    if show_trace:
        console.print(Text("\n".join(trace_lines(answer)), style="dim"), soft_wrap=True)


def _console(stderr: bool, choice: str) -> Console:
    """A rich console under the ``--color`` choice; ``auto`` colours a terminal and honours ``NO_COLOR``."""
    if choice == "always":
        # legacy_windows off: write ANSI codes even when captured (Windows would use console calls instead).
        return Console(stderr=stderr, force_terminal=True, legacy_windows=False, highlight=False, theme=THEME)
    if choice == "never":
        return Console(stderr=stderr, no_color=True, color_system=None, highlight=False)
    return Console(stderr=stderr, highlight=False, theme=THEME)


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
    parser.add_argument("--no-splash", action="store_true",
                        help="Start --chat without the Ask IRT splash (CHG-1195)")
    parser.add_argument("--backdrop", action="store_true",
                        help="The terminal shows the Ask IRT backdrop (the \"Ask IRT\" Windows Terminal profile): the "
                             "splash fades into it instead of leaving a still copy (CHG-1198)")
    parser.add_argument("--agent", action="store_true",
                        help="N2 phase 0 (CHG-1188): the model holds the conversation and calls IRT tools; code "
                             "checks every number in the reply")
    # CHG-1277 (BL-0046, design assistant/design_charts_cli.md): charts for agent answers.
    parser.add_argument("--charts", choices=("text", "image", "both", "off"), default="text",
                        help="charts with --agent answers: inline text bars (default), an image file, both, or none")
    parser.add_argument("--chart-format", choices=("png", "pdf", "svg"), default="png",
                        help="image chart format: PNG at 300 dpi (default), or vector PDF or SVG")
    parser.add_argument("--chart-dir", default=os.path.join("logs", "ask_irt", "charts"),
                        help="folder for image charts (default logs/ask_irt/charts)")
    parser.add_argument("--open-charts", action="store_true", help="open each image chart with the system viewer")
    args = parser.parse_args(argv)
    out, err = _console(False, args.color), _console(True, args.color)
    styled = out.is_terminal and out.color_system is not None and not args.json
    stream = args.stream and not args.quiet
    show_steps = not args.quiet and args.steps != "off"
    view = (LiveView(detail=args.steps == "full", stream=stream, console=err)
            if (stream or show_steps) else None)
    on_step = view.on_step if view is not None and show_steps else None
    model = OllamaModel(name=args.model, think=parse_think(args.think), on_token=view.on_token if view and stream else None)
    if args.agent:
        from india_resilience_tool.assistant.agent import AGENT_NUM_CTX
        model.num_ctx = AGENT_NUM_CTX  # CHG-1205: before the warm-up, so Ollama loads the model once
    num_ctx = model.num_ctx
    if view is not None:
        view.num_ctx = num_ctx  # the window each call's context use is measured against (CHG-1174)
    assistant = Assistant(model, interface="cli")  # logged (CHG-1172)
    agent = None
    if args.agent:
        from india_resilience_tool.assistant.agent import ToolAgent  # N2 phase 0 only (CHG-1188)
        agent = ToolAgent(assistant, prime=bool(args.chat))  # CHG-1355: the user types while the prompt is cached
    if args.chat and styled and not args.quiet and not args.no_splash:
        from india_resilience_tool.assistant import splash  # CHG-1195: colour terminals only
        # CHG-1201 (user, 2026-12-21): no start-up animation. The backdrop profile already shows the picture, so
        # nothing is drawn there; other terminals get the still picture once.
        splash.play(out, seconds=0, backdrop=args.backdrop)
    if args.trace or args.chat:
        out.print(Text(assistant.sources_report(), style=QUIETER if styled else "dim"))  # bundle and daily series read (CHG-1046)
        out.print(Text(f"Model {args.model}, thinking {args.think}, context window {num_ctx:,} tokens"
                       + (", tool-using agent (N2 phase 0)" if args.agent else "") + ". "
                       "Type new for a new conversation, exit or an empty line to quit.",
                       style=QUIETER if styled else "dim"))

    def show_image(answer: Answer) -> None:
        """Save the answer's charts as images when --charts asks for them, and say where (CHG-1277, CHG-1282)."""
        if args.charts not in ("image", "both"):
            return
        try:
            paths = save_image_charts(answer, Path(args.chart_dir), args.chart_format, args.open_charts)
        except Exception as exc:  # noqa: BLE001 - a chart is optional; the answer is already on screen
            err.print(Text(f"  Chart image not written ({type(exc).__name__}: {exc}).", style="bold red"))
            return
        for path in paths:
            out.print(Text(f"  Chart saved: {path.resolve()}", style=QUIET if styled else ""))

    def show_answer(answer: Answer) -> None:
        """Print the answer, then its image charts. When drawing fails, it is printed again without charts, and at worst
        as plain text, so an answer is never lost to its drawing and the chat goes on (CHG-1314, review B32)."""
        for charts in dict.fromkeys((args.charts, "off")):
            try:
                if styled:
                    render_rich(answer, out, args.trace, charts)
                else:
                    print(render(answer, args.trace, charts))
                break
            except Exception as exc:  # noqa: BLE001 - AE-21: a display error must not end the chat
                err.print(Text(f"  Not drawn as planned ({type(exc).__name__}: {exc}).", style="bold red"))
        else:
            print(answer.text)
        show_image(answer)

    def answer_one(question: str, previous: Any = None, pending: Any = None) -> Answer:
        if view is not None:
            view.reset()
            err.print(Text("  ⋯ working (each step appears when it finishes)", style=QUIET))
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
        out.print()
        show_greeting(out, styled)  # CHG-1284
        while True:
            try:
                out.print()
                question = out.input(Text.assemble((" You ", f"bold black on {SUN}"), "  ")
                                     if styled else "You: ").strip()
            except EOFError:
                return 0
            if question.lower() in EXIT_COMMANDS:
                return 0
            if question.lower() in NEW_COMMANDS:  # CHG-1284
                start_new_conversation(assistant, agent)
                previous = pending = None
                out.print(Text("  New conversation: nothing from before is kept.", style=QUIET if styled else ""))
                out.print()
                show_greeting(out, styled)
                continue
            # A reply to a clarification resumes the original question (R2-P02, CHG-0874).
            try:
                answer = answer_one(question, previous, pending)
            except Exception as exc:  # noqa: BLE001 - CHG-1242: one failed turn must not end the chat
                err.print(Text(f"  Something went wrong ({type(exc).__name__}: {exc}). Ask again or rephrase.",
                               style="bold red"))
                continue
            out.print()
            show_answer(answer)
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
    else:
        show_answer(answer)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
