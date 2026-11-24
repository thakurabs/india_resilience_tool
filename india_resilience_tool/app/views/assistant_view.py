"""Streamlit presentation for IRT's district climate assistant."""

from __future__ import annotations

import logging
from contextlib import nullcontext
from dataclasses import dataclass, field

import altair as alt
import pandas as pd
import streamlit as st

from india_resilience_tool.assistant.catalogue import SCENARIO_LABELS
from india_resilience_tool.assistant.llm import OllamaModel
from india_resilience_tool.assistant.loop import Answer, Assistant, Pending
from india_resilience_tool.assistant.plan import ResolvedPlan

_LOG = logging.getLogger(__name__)
_CHAT_KEY = "irt_assistant_chat"
_QUEUED_KEY = "irt_assistant_queued_question"
_STARTER = (
    "What are the five districts in Maharashtra with the most days at or above 35°C "
    "under SSP2-4.5 in 2040–2060? Use the ensemble mean."
)


@dataclass
class _Chat:
    turns: list[tuple[str, Answer]] = field(default_factory=list)
    assistant: Assistant | None = None
    previous: ResolvedPlan | None = None
    pending: Pending | None = None


def _start_new_chat() -> None:
    st.session_state.pop(_CHAT_KEY, None)
    st.session_state.pop(_QUEUED_KEY, None)


def _queue_question(question: str, display_text: str, clarification_index: int | None = None) -> None:
    if clarification_index is not None:
        chat = st.session_state.get(_CHAT_KEY)
        if (chat is None or chat.pending is None or clarification_index >= len(chat.turns)
                or chat.turns[clarification_index][1].pending is not chat.pending):
            return
    st.session_state[_QUEUED_KEY] = (question, display_text)


def _ask(chat: _Chat, question: str) -> Answer:
    if chat.assistant is None:
        try:
            chat.assistant = Assistant(OllamaModel())
        except (OSError, ValueError):
            _LOG.exception("Could not open the assistant data bundle")
            return Answer("error", "The published climate data bundle could not be opened. "
                                   "Check the IRT data directory and try again.")
    try:
        answer = chat.assistant.ask(question, previous=chat.previous, pending=chat.pending)
    except (OSError, ValueError, KeyError):
        _LOG.exception("Could not complete the assistant request")
        return Answer("error", "The analysis could not be completed. Check the local model and data bundle, then try again.")
    if answer.kind != "error":
        chat.pending = answer.pending
        chat.previous = answer.remember_plan(chat.previous)
    return answer


def _render_answer(answer: Answer, pending: Pending | None, index: int) -> None:
    if answer.kind == "error":
        st.error(answer.text)
        return

    plan = answer.plan
    if plan and pending and answer.pending is pending and answer.text == pending.asked and plan.clarify_options:
        st.markdown(plan.clarify_question or answer.text)
        for number, option in enumerate(plan.clarify_options, start=1):
            st.button(option, key=f"irt_assistant_option_{index}_{number}",
                      on_click=_queue_question, args=(str(number), option, index))
    else:
        st.markdown(answer.text)

    if answer.chart:
        chart = pd.DataFrame(answer.chart["rows"])
        chart["segment"] = chart["value"].isna().groupby(chart["model"]).cumsum()
        chart = chart.dropna(subset=["value"])
        if not chart.empty:
            figure = alt.Chart(chart).mark_line(point=True).encode(
                x=alt.X("year:Q", axis=alt.Axis(format="d"), scale=alt.Scale(zero=False)),
                y=alt.Y("value:Q", title=answer.chart["title"], scale=alt.Scale(zero=False)),
                color="model:N", detail="segment:N", tooltip=["year:Q", "model:N", "value:Q"],
            )
            st.altair_chart(figure, key=f"irt_assistant_chart_{index}")

    column_config = {}
    screening = bool(answer.kind == "analysis" and plan and plan.operation == "screen_places")
    joint_screen = bool(answer.kind == "analysis" and plan and plan.operation == "screen_heat_drought")
    if answer.kind == "analysis" and plan and (plan.operation == "rank" or screening or joint_screen):
        scenario = SCENARIO_LABELS.get(plan.scenario, plan.scenario)
        scope = "Named districts" if screening else plan.state or "India"
        statistic = plan.computed_statistic or plan.statistic
        st.caption(f"{scope} · {scenario} · {plan.period} · Ensemble {statistic}")
        coverage = answer.coverage
        if plan.operation == "rank" and not plan.rank_filter and "units_total" in coverage:
            st.caption(f"{coverage['units_with_values']} of {coverage['units_total']} published districts had a ranking value.")
        # The filtered finding already shows the criterion and coverage, including zero matches.
        if not joint_screen and not plan.rank_filter and plan.metric:
            units = "days/year" if plan.metric.units == "days" else plan.metric.units
            column_config = {"value": st.column_config.NumberColumn(f"{plan.metric.label} ({units})")}
    if answer.table:
        expander = ("Full candidate table" if screening else "Full district evidence" if joint_screen else None)
        with st.expander(expander) if expander else nullcontext():
            if not plan or plan.operation != "rank":
                st.caption(answer.table["title"])
            if answer.table.get("source"):
                st.caption(answer.table["source"])
            rows = pd.DataFrame(answer.table["rows"], columns=answer.table["columns"])
            st.dataframe(rows, hide_index=True, column_config=column_config, key=f"irt_assistant_result_{index}")
    if answer.notes:
        with st.expander("Method and provenance"):
            st.markdown("\n".join(f"- {note}" for note in answer.notes))


def render_assistant_view() -> None:
    """Render a per-session conversation and run the assistant once per submission."""
    chat = st.session_state.setdefault(_CHAT_KEY, _Chat())
    heading, controls = st.columns([4, 1], vertical_alignment="center")
    heading.title("Ask IRT")
    heading.caption("Explore published district heat indicators and screen for heat and drought together.")
    controls.button("New chat", key="irt_assistant_reset", on_click=_start_new_chat, disabled=not chat.turns)

    if not chat.turns:
        st.button("Rank Maharashtra districts by extreme-heat days", key="irt_assistant_starter",
                  on_click=_queue_question, args=(_STARTER, _STARTER))

    for index, (question, answer) in enumerate(chat.turns):
        with st.chat_message("user"):
            st.text(question)
        with st.chat_message("assistant"):
            _render_answer(answer, chat.pending, index)

    typed = st.chat_input("Ask about district hazards", key="irt_assistant_input")
    question, display_text = st.session_state.pop(_QUEUED_KEY, (typed or "", typed or ""))
    if question.strip():
        with st.chat_message("user"):
            st.text(display_text.strip())
        with st.chat_message("assistant"), st.status("Analysing published data…"):
            answer = _ask(chat, question.strip())
        chat.turns.append((display_text.strip(), answer))
        st.rerun()
