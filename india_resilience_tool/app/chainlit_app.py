"""Chainlit chat interface for Ask IRT (CHG-1100).

Run from the repository root in the Windows ``irt`` environment, so the local Ollama
server is reachable::

    chainlit run india_resilience_tool/app/chainlit_app.py

The page shows each assistant step live (CHG-1099 ``on_step``), clarification options as
buttons, the results table, the model chart and the method notes. It reads the same
published bundle and model as the Streamlit view; the model choice follows
``OllamaModel`` defaults and the ``IRT_ASSISTANT_*`` environment variables.

Every turn is appended to the conversation log (CHG-1161, ``assistant/conversation_log.py``):
``logs/ask_irt/<UTC date>.jsonl`` by default; read it back with
``python -m tools.diagnostics.ask_irt_log_show --last``.

One ``Assistant`` is shared by every browser session and answers one question at a time:
the assistant changes its model's reasoning setting during a retry, so concurrent calls
are not safe. This is a development interface, not a multi-user service.
"""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import Any, Optional

import chainlit as cl
import pandas as pd
import plotly.graph_objects as go

from india_resilience_tool.assistant.catalogue import SCENARIO_LABELS
from india_resilience_tool.assistant.conversation_log import ConversationLog
from india_resilience_tool.assistant.llm import OllamaModel
from india_resilience_tool.assistant.loop import Answer, Assistant, Pending
from india_resilience_tool.assistant.planner import Plan

_LOG = logging.getLogger(__name__)

_STEP_NAMES = {
    "task": "Understanding the question",
    "metrics": "Choosing indicators",
    "escalate": "Retrying with more reasoning",
    "execute": "Computing from published data",
    "explain": "Writing the answer",
    "audit": "Checking numbers and notes",
}

_STARTERS = (
    ("Most extreme-heat districts in Maharashtra",
     "What are the five districts in Maharashtra with the most days at or above 35°C under SSP2-4.5 "
     "in 2040–2060? Use the ensemble mean."),
    ("Hazard profile of Nagpur", "Profile Nagpur"),
    ("Pune and Nagpur compared",
     "Compare extreme heat days in Pune and Nagpur under SSP5-8.5 by mid-century."),
)

_assistant: Optional[Assistant] = None
_assistant_lock = asyncio.Lock()   # builds the shared assistant once
_question_lock = asyncio.Lock()    # one question at a time (see module docstring)
_conversation_log = ConversationLog.from_env()  # one JSON line per turn (CHG-1161)


# ----- shared assistant ------------------------------------------------------------------------
async def _get_assistant() -> Assistant:
    """Build the shared assistant on first use; the catalogue build runs off the event loop."""
    global _assistant
    async with _assistant_lock:
        if _assistant is None:
            # The page logs each turn itself with button labels and sources (CHG-1161), so the
            # assistant's own per-ask log is off here to avoid a second line per turn (CHG-1172).
            _assistant = await asyncio.to_thread(Assistant, OllamaModel(),
                                                 conversation_log=ConversationLog(enabled=False))
            _LOG.info("Ask IRT data sources: %s", _assistant.sources_report())
        return _assistant


# ----- pure helpers (no Chainlit calls) --------------------------------------------------------
def step_title(step: dict[str, Any]) -> str:
    """A readable name for one trace entry, with its attempt number and time."""
    kind = step.get("step", "?")
    name = _STEP_NAMES.get(kind, str(kind).replace("_", " ").capitalize())
    if kind == "escalate":
        return f"{name} ({step.get('think', 'medium')})"
    if kind == "execute" and step.get("task"):
        name = f"{name}: {step['task']}"
    if step.get("attempt", 1) > 1:
        name = f"{name}, attempt {step['attempt']}"
    if step.get("errors") or step.get("problems") or step.get("unverified") or step.get("error"):
        name = f"{name}, sent back"
    if isinstance(step.get("seconds"), (int, float)):
        name = f"{name} · {step['seconds']:.1f} s"
    return name


def step_detail(step: dict[str, Any]) -> str:
    """Markdown body for one trace entry: what was checked, and what the model proposed."""
    parts: list[str] = []
    for key, label in (("errors", "Sent back because"), ("problems", "Problems found"),
                       ("unverified", "Numbers not found in the result")):
        if step.get(key):
            items = step[key] if isinstance(step[key], list) else [step[key]]
            parts.append(f"**{label}:**\n" + "\n".join(f"- {item}" for item in items))
    if step.get("error"):
        parts.append(f"**Error:** {step['error']}")
    if step.get("step") == "execute" and "rows" in step:
        parts.append(f"{step['rows']} result rows.")
    if step.get("step") == "audit" and step.get("removed_notes"):
        parts.append("Notes removed: " + ", ".join(map(str, step["removed_notes"])))
    if step.get("raw") is not None:
        parts.append("Model output:\n```json\n" + json.dumps(step["raw"], indent=2, ensure_ascii=False) + "\n```")
    return "\n\n".join(parts) or "Done."


def context_line(answer: Answer) -> str:
    """Place, scenario, period and statistic of a ranking or screen, as the Streamlit view shows."""
    plan = answer.plan
    if answer.kind != "analysis" or plan is None or plan.task not in ("rank", "screen"):
        return ""
    scenario = SCENARIO_LABELS.get(plan.scenario, plan.scenario)
    period = "" if plan.snapshot else f" · {plan.period}"
    line = f"{plan.state or 'India'} · {scenario}{period} · {plan.computed_statistic or plan.statistic}"
    coverage = answer.coverage
    if plan.task == "rank" and not plan.conditions and "units_total" in coverage:
        line += (f" · {coverage['units_with_values']} of {coverage['units_total']} published "
                 f"{plan.level}s had a ranking value")
    return line


def table_frame(answer: Answer) -> Optional[pd.DataFrame]:
    """The answer's table as a DataFrame, with the ranking value column named and given units."""
    if not answer.table:
        return None
    frame = pd.DataFrame(answer.table["rows"], columns=answer.table["columns"])
    plan = answer.plan
    if plan is not None and plan.task == "rank" and not plan.conditions and plan.metric and "value" in frame:
        units = "days/year" if plan.metric.units == "days" else plan.metric.units
        frame = frame.rename(columns={"value": f"{plan.metric.label} ({units})"})
    return frame


def chart_figure(chart: dict[str, Any]) -> Optional[go.Figure]:
    """One line per climate model over the years; missing years leave gaps."""
    rows = pd.DataFrame(chart.get("rows") or [])
    if rows.empty or rows["value"].isna().all():
        return None
    figure = go.Figure()
    for model, group in rows.sort_values("year").groupby("model", sort=True):
        figure.add_trace(go.Scatter(x=group["year"], y=group["value"], name=str(model),
                                    mode="lines+markers", connectgaps=False))
    figure.update_layout(yaxis_title=chart.get("title", ""), xaxis_title="Year", hovermode="x unified",
                         margin=dict(l=40, r=10, t=10, b=40), legend=dict(font=dict(size=10)))
    return figure


def clarify_options(answer: Answer) -> list[str]:
    """The clickable options when the answer is a clarifying question."""
    plan: Optional[Plan] = answer.plan
    if answer.pending is None or plan is None or not plan.clarify_options:
        return []
    return list(plan.clarify_options)


# ----- Chainlit handlers -----------------------------------------------------------------------
@cl.set_starters
async def starters() -> list[cl.Starter]:
    """Example questions on the empty screen."""
    return [cl.Starter(label=label, message=message) for label, message in _STARTERS]


@cl.on_chat_start
async def start() -> None:
    """A new conversation: no earlier analysis, no open question; start loading the assistant."""
    cl.user_session.set("previous", None)
    cl.user_session.set("pending", None)
    cl.user_session.set("turns", 0)
    asyncio.create_task(_warm())


async def _log_turn(*, source: str, question: str, shown: Optional[str] = None, answer: Optional[Answer] = None,
                    error: Optional[str] = None, previous: Optional[Plan] = None,
                    pending: Optional[Pending] = None) -> None:
    """Record one turn in the conversation log off the event loop; never fails the answer (CHG-1161)."""
    turn = int(cl.user_session.get("turns") or 0) + 1
    cl.user_session.set("turns", turn)
    model = getattr(_assistant, "model", None)
    await asyncio.to_thread(_conversation_log.record, session=str(cl.user_session.get("id")), turn=turn,
                            source=source, question=question, shown=shown, answer=answer, error=error,
                            previous=previous, pending=pending, model=model)


async def _warm() -> None:
    try:
        await _get_assistant()
    except Exception:  # noqa: BLE001 - reported again, to the user, on the first question
        _LOG.exception("Ask IRT could not be loaded in the background")


@cl.on_message
async def on_message(message: cl.Message) -> None:
    """Answer a typed question (or a typed reply to a clarifying question)."""
    await _answer(message.content.strip(), source="typed")


@cl.action_callback("clarify")
async def on_clarify(action: cl.Action) -> None:
    """A clarification option was clicked: answer it as the user's reply."""
    await action.remove()
    await cl.Message(content=action.payload["label"], type="user_message").send()
    await _answer(action.payload["number"], source="clarify", shown=action.payload["label"])


@cl.action_callback("reading")
async def on_reading(action: cl.Action) -> None:
    """An alternative reading or a decline offer was clicked: run its plan at once (C-13, CHG-1145)."""
    readings: list[dict[str, Any]] = cl.user_session.get("readings") or []
    index = int(action.payload.get("index", -1))
    if not 0 <= index < len(readings):
        return
    reading = readings[index]
    await cl.Message(content=reading["label"], type="user_message").send()
    previous: Optional[Plan] = cl.user_session.get("previous")
    try:
        assistant = await _get_assistant()
        answer = await asyncio.to_thread(assistant.run_reading, reading)
    except (OSError, ValueError, KeyError) as exc:
        _LOG.exception("Could not run the chosen reading")
        await _log_turn(source="reading", question=reading["label"], error=repr(exc), previous=previous)
        await cl.Message(content="That option could not be run. Try asking it in your own words.").send()
        return
    await _log_turn(source="reading", question=reading["label"], answer=answer, previous=previous)
    if answer.kind != "error":
        cl.user_session.set("pending", None)
        cl.user_session.set("previous", answer.remember_plan(cl.user_session.get("previous")))
    await _send(answer)


async def _answer(question: str, *, source: str, shown: Optional[str] = None) -> None:
    if not question:
        return
    try:
        assistant = await _get_assistant()
    except (OSError, ValueError) as exc:
        _LOG.exception("Could not open the assistant data bundle")
        await _log_turn(source=source, question=question, shown=shown, error=f"bundle: {exc!r}")
        await cl.Message(content="The published climate data bundle could not be opened. "
                                 "Check the IRT data directory and try again.").send()
        return

    loop = asyncio.get_running_loop()
    steps: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

    def on_step(step: dict[str, Any]) -> None:  # runs on the worker thread
        loop.call_soon_threadsafe(steps.put_nowait, step)

    previous: Optional[Plan] = cl.user_session.get("previous")
    pending: Optional[Pending] = cl.user_session.get("pending")
    answer: Optional[Answer] = None
    error: Optional[str] = None
    async with cl.Step(name="Analysing published data", type="run", default_open=True,
                       auto_collapse=True, show_input=False) as run:
        async with _question_lock:
            work = asyncio.create_task(asyncio.to_thread(
                assistant.ask, question, previous=previous, pending=pending, on_step=on_step))
            while not (work.done() and steps.empty()):
                try:
                    step = await asyncio.wait_for(steps.get(), timeout=0.25)
                except asyncio.TimeoutError:
                    continue
                async with cl.Step(name=step_title(step), type="tool", show_input=False) as step_box:
                    step_box.output = step_detail(step)
            try:
                answer = work.result()
            except (OSError, ValueError, KeyError) as exc:
                _LOG.exception("Could not complete the assistant request")
                error = repr(exc)
        run.name = f"Analysed in {answer.seconds:.1f} s" if answer else "Analysis failed"

    await _log_turn(source=source, question=question, shown=shown, answer=answer, error=error,
                    previous=previous, pending=pending)
    if answer is None:
        await cl.Message(content="The analysis could not be completed. Check the local model and "
                                 "data bundle, then try again.").send()
        return
    if answer.kind != "error":
        cl.user_session.set("pending", answer.pending)
        cl.user_session.set("previous", answer.remember_plan(previous))
    await _send(answer)


async def _send(answer: Answer) -> None:
    """Send the answer: text, context line, table, chart, notes and any clarification buttons."""
    if answer.kind == "error":
        await cl.Message(content=f"**Could not answer.** {answer.text}").send()
        return
    if answer.kind == "briefing" and answer.briefing:
        # The briefing files as downloads in the chat (CHG-1111); they are also saved under outputs/briefings.
        files = [cl.File(name=Path(path).name, path=path, display="inline")
                 for path in answer.briefing.get("files", {}).values()]
        frame = table_frame(answer)
        tables = [cl.Dataframe(name=answer.table.get("title", "Profile"), data=frame, display="inline")] if frame is not None else []
        await cl.Message(content=answer.text, elements=[*files, *tables]).send()
        return
    options = clarify_options(answer)
    content = (answer.plan.clarify_question or answer.text) if options else answer.text
    line = context_line(answer)
    if line:
        content += f"\n\n*{line}*"
    elements: list[Any] = []
    frame = table_frame(answer)
    if frame is not None:
        title = answer.table.get("title", "Results")
        if answer.table.get("source"):
            content += f"\n\n<sub>{answer.table['source']}</sub>"
        elements.append(cl.Dataframe(name=title, data=frame, display="inline", size="large"))
    if answer.chart:
        figure = chart_figure(answer.chart)
        if figure is not None:
            elements.append(cl.Plotly(name=answer.chart.get("title", "Chart"), figure=figure, display="inline"))
    if answer.notes:
        elements.append(cl.Text(name="Method and provenance", display="side",
                                content="\n".join(f"- {note}" for note in answer.notes)))
        content += "\n\nMethod and provenance"
    actions = [cl.Action(name="clarify", label=option, payload={"number": str(number), "label": option})
               for number, option in enumerate(options, start=1)]
    # Other readings and decline offers as one-tap buttons (C-13); their text list stays in the answer.
    cl.user_session.set("readings", list(answer.alternative_readings))
    actions += [cl.Action(name="reading", label=reading["label"], payload={"index": index})
                for index, reading in enumerate(answer.alternative_readings)]
    await cl.Message(content=content, elements=elements, actions=actions).send()
