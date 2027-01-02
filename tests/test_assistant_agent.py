"""N2 phase 0 (CHG-1188): the model calls IRT tools, code validates them and checks every number in the reply.

No network and no model: a ScriptedModel replays tool calls and replies over the synthetic bundle of
``test_assistant_loop`` (state Alpha: Nagpur, Wardha, Akola; state Beta: Akola, Kota).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from india_resilience_tool.assistant.agent import MAX_REFUSED, MAX_TOOL_CALLS, ToolAgent, make_reply
from india_resilience_tool.assistant.llm import OllamaModel, ScriptedModel
from india_resilience_tool.assistant.loop import Assistant
from test_assistant_loop import DROUGHT, FLOOD, METRICS, OUTDOOR, SLUG, bundle  # noqa: F401 - fixture reuse


def _agent(bundle: Path, replies: list) -> tuple[ToolAgent, ScriptedModel]:
    model = ScriptedModel(list(replies))
    return ToolAgent(Assistant(model, bundle, slugs=(*METRICS, FLOOD), read_clarity=False)), model


def _call(name: str, **arguments) -> dict:
    return {"name": name, "arguments": arguments}


def test_profile_reply_with_tool_numbers_passes_and_disclosures_are_shown(bundle: Path) -> None:
    agent, model = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                                   "Extreme heat days in Nagpur rise from 50 to 80 days, a change of 30 days."])
    answer = agent.ask("how is nagpur looking")
    assert answer.text.startswith("Extreme heat days in Nagpur rise from 50 to 80 days")
    assert not answer.unverified_numbers and answer.kind == "analysis"
    # Guardrail 2: the default the user did not choose is shown by code whatever the model wrote.
    assert "IRT's standard choice" in answer.text.split("**Based on**", 1)[1]
    assert any(note.startswith("Selection:") for note in answer.notes)
    assert answer.table and answer.table["rows"]
    tool_message = next(m for m in model.calls[1] if m["role"] == "tool")
    assert json.loads(tool_message["content"])["finding"].startswith("For Nagpur, Alpha")
    assert not model.replies


def test_invented_number_is_sent_back_and_the_rewrite_is_used(bundle: Path) -> None:
    agent, model = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                                   "Nagpur will see 123 extreme heat days.",
                                   "Nagpur goes from 50 to 80 extreme heat days."])
    answer = agent.ask("Nagpur heat?")
    assert answer.text.startswith("Nagpur goes from 50 to 80")
    checks = [s for s in answer.trace if s["step"] == "check"]
    assert checks[0]["unverified"] == ["123"] and not checks[1]["problems"]
    assert "Automatic check" in model.calls[-1][-1]["content"]
    # The failed draft and the check message do not stay in the conversation history.
    assert not any("123" in str(m.get("content")) for m in agent.messages)


def test_a_live_view_error_does_not_lose_the_checked_answer(bundle: Path) -> None:
    # CHG-1283 (CLI, 2026-12-29): an exception in the live step view (on_step) ended the turn as "Sorry, something
    # went wrong" although the rewritten reply had passed; the view's error now goes to the trace only.
    from india_resilience_tool.assistant.step_view import step_title
    replies = [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]), "Nagpur will see 123 extreme heat days.",
               "Nagpur goes from 50 to 80 extreme heat days."]
    agent, _ = _agent(bundle, list(replies))
    titles: list[str] = []
    answer = agent.ask("Nagpur heat?", on_step=lambda record: titles.append(step_title(record)))
    assert answer.text.startswith("Nagpur goes from 50 to 80") and not any(s["step"] == "error" for s in answer.trace)

    def broken(record: dict) -> None:
        raise RuntimeError("display failed")

    agent, _ = _agent(bundle, list(replies))
    answer = agent.ask("Nagpur heat?", on_step=broken)
    assert answer.text.startswith("Nagpur goes from 50 to 80")
    assert any(s["step"] == "display_error" and "display failed" in s["traceback"] for s in answer.trace)


def test_new_in_the_cli_starts_a_new_conversation(bundle: Path) -> None:
    # CHG-1284 (user, 2026-12-29): typing "new" in the chat forgets the conversation without leaving the CLI.
    from india_resilience_tool.assistant.cli import NEW_COMMANDS, start_new_conversation
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                               "Nagpur goes from 50 to 80 extreme heat days."])
    agent.ask("Nagpur heat?")
    assert agent.turns == 1 and agent.facts and len(agent.messages) > 1
    session = agent.assistant.log_session
    start_new_conversation(agent.assistant, agent)
    assert agent.turns == 0 and not agent.facts and [m["role"] for m in agent.messages] == ["system"]
    assert agent.assistant.log_session != session and {"new", "/new"} <= NEW_COMMANDS


def test_the_greeting_introduces_ask_irt_and_asks_what_to_do() -> None:
    # CHG-1284 (user, 2026-12-29): a new chat (and "new") greets the user, says what Ask IRT is and can do, and asks.
    from rich.console import Console

    from india_resilience_tool.assistant.about import RECORDS
    from india_resilience_tool.assistant.cli import GREETING, show_greeting
    assert "Foundation for Resilience Actions (FRA)" in RECORDS["official"].text and "(FRA)" in GREETING
    assert "not a risk score" in RECORDS["about_limits"].text and "not overall risk" in GREETING
    assert "What would you like to do?" in GREETING and not any(ch.isdigit() for ch in GREETING.replace("35", ""))
    for styled in (True, False):
        console = Console(record=True, width=100, color_system="truecolor" if styled else None)
        show_greeting(console, styled)
        text = console.export_text()
        assert "Hello, I'm Ask IRT" in text and "What would you like to do?" in text and "**" not in text


def test_the_live_view_sees_tool_results_but_the_trace_does_not_grow(bundle: Path) -> None:
    # CHG-1285: the live view gets each tool result and the model's whole output; the trace (conversation log,
    # persona records, replay fixtures) keeps its form.
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                               "Nagpur goes from 50 to 80 extreme heat days."])
    seen: list[dict] = []
    answer = agent.ask("Nagpur heat?", on_step=seen.append)
    tool_view = next(s for s in seen if s["step"] == "tool")
    assert tool_view["result"]["finding"].startswith("For Nagpur, Alpha")
    first = next(s for s in seen if s["step"] == "agent")
    assert first["tool_calls"] == [{"name": "place_profile", "arguments": {"place": "Nagpur"}}]
    assert not any("result" in s or "model_output" in s for s in answer.trace)
    assert next(s for s in answer.trace if s["step"] == "agent")["tool_calls"] == ["place_profile"]


def test_two_failed_replies_fall_back_to_the_code_finding(bundle: Path) -> None:
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                               "Nagpur: 123 days.", "Nagpur: 456 days."])
    answer = agent.ask("Nagpur heat?")
    assert answer.text.startswith("For Nagpur, Alpha") and answer.unverified_numbers == ["456"]
    assert any("did not pass the number checks" in note for note in answer.notes)
    assert agent.messages[-1]["content"].startswith("For Nagpur, Alpha")


def test_a_reply_without_tools_may_not_state_numbers(bundle: Path) -> None:
    agent, _ = _agent(bundle, ["Hello! Nagpur has about 95 hot days.", "Hello! Ask me about any district."])
    answer = agent.ask("hi")
    assert answer.text == "Hello! Ask me about any district." and answer.kind == "conversation"


def test_follow_up_may_quote_an_earlier_tool_result(bundle: Path) -> None:
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                               "Nagpur rises from 50 to 80 days.", "As I said, it reaches 80 days."])
    agent.ask("Nagpur heat?")
    answer = agent.ask("remind me the future number")
    assert answer.text == "As I said, it reaches 80 days." and not answer.unverified_numbers


def test_ambiguous_place_is_returned_for_the_model_to_ask(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    found = agent.run_tool("find_places", {"names": ["Akola", "Wardha", "Atlantis"]})
    statuses = {r["query"]: r["status"] for r in found.payload["results"]}
    assert statuses == {"Akola": "ambiguous", "Wardha": "found", "Atlantis": "not_found"}
    assert "Ask the user" in found.payload["instruction"]
    profile = agent.run_tool("place_profile", {"place": "Akola"})
    assert profile.error and "several places" in profile.error
    # An id from find_places is exact.
    assert agent.run_tool("place_profile", {"place": "beta|akola"}).error is None


def test_misspelt_place_is_offered_never_used(bundle: Path) -> None:
    # CHG-1206, regression guard for PD-02 ("Chakan" used as Chaka block) and PD-08 ("Kochi" as Korchi block):
    # a spelling match comes back as options with level, district and state; no tool uses it by itself.
    agent, _ = _agent(bundle, [])
    profile = agent.run_tool("place_profile", {"place": "Nagpurr"})
    assert profile.error and "No published place is named" in profile.error and "alpha|nagpur" in profile.error
    found = agent.run_tool("find_places", {"names": ["Nagpurr"]}).payload
    result = found["results"][0]
    assert result["status"] == "no_exact_match" and "places" not in result
    assert result["options"][0] == {"id": "alpha|nagpur", "label": "Nagpur, Alpha", "level": "district",
                                    "district": "Nagpur", "state": "Alpha", "why": "similar spelling"}
    assert "no_exact_match" in found["instruction"]
    ranked = agent.run_tool("rank_places", {"measure": SLUG, "area": "Wardhaa", "level": "block"})
    assert ranked.error and "Options:" in ranked.error and "Wardha, Alpha" in ranked.error


def test_spelling_candidates_never_narrow_and_whole_word_names_are_found() -> None:
    from india_resilience_tool.assistant.data import close_names, names_containing_word, spelling_candidates
    names = ["Nagpur", "Nagpure"]
    assert close_names("Nagpurr", names) == ["Nagpur"]          # one "clear" winner, which CHG-1206 no longer uses
    assert spelling_candidates("Nagpurr", names) == ["Nagpur", "Nagpure"]
    assert spelling_candidates("Kot", ["Kota"]) == []           # below the length floor
    assert names_containing_word("Siang", ["East Siang", "Siang", "Siangpur", "West Siang"]) == ["East Siang",
                                                                                                "West Siang"]
    assert names_containing_word("", ["East Siang"]) == []


def test_a_place_the_user_did_not_name_is_disclosed_as_a_reading(bundle: Path) -> None:
    # CHG-1206: the model's own knowledge of which district a town lies in can be wrong (Greater Noida placed in
    # Kaushambi, persona run 1), so code says when the place used is not a name the user wrote.
    agent, _ = _agent(bundle, [])
    _said(agent, "How hot will my home town get?")
    outcome = agent.run_tool("place_profile", {"place": "alpha|wardha"})
    assert outcome.error is None
    assert outcome.pass_on[0].startswith("Wardha, Alpha is not a place named in your messages")
    ranked = agent.run_tool("rank_places", {"measure": SLUG, "area": "Alpha"})
    assert ranked.pass_on[0].startswith("Alpha is not named in your messages")
    _said(agent, "Akola too")  # a district of Alpha (and of Beta): ranking within its state is not a reading
    assert not any("not named" in line for line in agent.run_tool("rank_places",
                                                                  {"measure": SLUG, "area": "Alpha"}).pass_on)
    _said(agent, "I mean WARDHA, and rank my state alpha")
    assert not any("not a place named" in line for line in agent.run_tool("place_profile",
                                                                          {"place": "Wardha"}).pass_on)
    assert not any("not named" in line for line in agent.run_tool("rank_places",
                                                                  {"measure": SLUG, "area": "Alpha"}).pass_on)


def test_earlier_results_are_shortened_and_can_still_be_quoted(bundle: Path) -> None:
    # CHG-1205: earlier results keep finding, selection and rows as one table; notes, pass_on and method go.
    from india_resilience_tool.assistant.agent import EARLIER_KEY
    agent, model = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                                   "Nagpur rises from 50 to 80 days.", "As I said, it reaches 80 days."])
    agent.ask("Nagpur heat?")
    full = next(json.loads(m["content"]) for m in agent.messages if m["role"] == "tool")
    assert "pass_on" in full and "method" in full
    answer = agent.ask("remind me the future number")
    assert answer.text == "As I said, it reaches 80 days." and not answer.unverified_numbers
    short = json.loads(next(m for m in model.calls[-1] if m["role"] == "tool")["content"])
    assert set(short) == {EARLIER_KEY, "finding", "selection", "table", "units_note"}
    header, *rows = short["table"].splitlines()
    assert "reference" in header and "future" in header and len(rows) == len(full["rows"])
    assert any("80" in row for row in rows)
    assert any(s["step"] == "history" and s["compacted"] == 1 for s in answer.trace)
    assert agent.compact_history()["compacted"] == 0             # already short: left as it is


def test_history_over_the_limit_keeps_findings_only(bundle: Path) -> None:
    from india_resilience_tool.assistant.agent import EARLIER_KEY
    agent, model = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                                   "Nagpur rises from 50 to 80 days."])
    agent.ask("Nagpur heat?")
    model.num_ctx = 10  # far below the history: every earlier result loses its table
    history = agent.compact_history()
    assert history["compacted"] == 1 and history["shrunk"] == 1
    small = json.loads(next(m for m in agent.messages if m["role"] == "tool")["content"])
    assert set(small) == {EARLIER_KEY, "finding", "selection"} and small["finding"].startswith("For Nagpur")


def test_lookups_and_errors_are_not_shortened() -> None:
    from india_resilience_tool.assistant.agent import compact_tool_content, shrink_tool_content
    assert compact_tool_content(json.dumps({"results": [{"query": "x", "status": "not_found"}]})) is None
    assert compact_tool_content(json.dumps({"error": "bad", "rows": []})) is None
    assert compact_tool_content("not json") is None
    assert shrink_tool_content(json.dumps({"finding": "f", "rows": []})) is None


def test_the_agent_window_is_raised_to_32k(bundle: Path) -> None:
    from india_resilience_tool.assistant.agent import AGENT_NUM_CTX
    model = OllamaModel(name="m")
    assert model.num_ctx < AGENT_NUM_CTX
    ToolAgent(Assistant(model, bundle, slugs=(*METRICS, FLOOD), read_clarity=False, warm_up=False))
    assert model.num_ctx == AGENT_NUM_CTX == 32768


def test_rank_tool_ranks_within_a_state_and_validates_arguments(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    ranked = agent.run_tool("rank_places", {"measure": SLUG, "area": "alpha", "limit": 2})
    assert ranked.error is None
    assert [row["district"] for row in ranked.table["rows"]] == ["Akola", "Wardha"]
    assert ranked.finding.startswith("**Akola (Alpha)**")
    assert agent.run_tool("rank_places", {"measure": "days_above_40"}).error.startswith("Unknown measure")
    assert "1 to" in agent.run_tool("rank_places", {"measure": SLUG, "limit": 99}).error
    assert "level block" in agent.run_tool("rank_places", {"measure": SLUG, "area": "Wardha"}).error
    assert "needs a state" in agent.run_tool("rank_places", {"measure": SLUG, "level": "block"}).error
    assert "scenario" in agent.run_tool("place_profile", {"place": "Wardha", "scenario": "ssp126"}).error


def _said(agent: ToolAgent, words: str) -> None:
    agent.messages.append({"role": "user", "content": words})


def test_a_stated_scenario_is_the_users_choice_not_a_default(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    _said(agent, "Wardha under SSP5-8.5 for 2060-2080")
    outcome = agent.run_tool("place_profile", {"place": "Wardha", "scenario": "ssp585", "period": "2060-2080"})
    assert outcome.error is None and not any("standard choice" in line or "interpretation" in line
                                             for line in outcome.pass_on)
    assert outcome.plan.scenario == "ssp585" and outcome.plan.period == "2060-2080"
    assert outcome.plan.origins["scenario"].origin == "user"


def test_a_scenario_the_model_chose_is_disclosed_as_its_reading(bundle: Path) -> None:
    # CHG-1189 d, regression guard for P0-03.2 (GPT-OSS chose SSP5-8.5 unasked and no disclosure was shown).
    agent, _ = _agent(bundle, [])
    _said(agent, "Wardha drought situation in future?")
    outcome = agent.run_tool("place_profile", {"place": "Wardha", "scenario": "ssp585", "period": "2020-2040"})
    assert outcome.error is None
    assert outcome.plan.origins["scenario"].origin == "model" and outcome.plan.origins["period"].origin == "model"
    assert any("interpretation" in line and "SSP5-8.5" in line for line in outcome.pass_on)
    assert any("the assistant's interpretation" in note for note in outcome.notes)


def test_scenario_period_and_level_spellings_are_normalised(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    _said(agent, "SSP2-4.5 please")
    outcome = agent.run_tool("rank_places", {"measure": SLUG, "area": "Alpha", "level": "districts",
                                             "scenario": "SSP2-4.5", "period": "2040\u20132060"})
    assert outcome.error is None and outcome.plan.scenario == "ssp245" and outcome.plan.period == "2040-2060"
    assert outcome.plan.origins["scenario"].origin == "user"


def test_argument_errors_say_how_to_recover(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    assert "Leave period out" in agent.run_tool("place_profile", {"place": "Wardha", "period": "1990-2010"}).error
    assert "mid-century -> 2040-2060" in agent.run_tool("place_profile", {"place": "Wardha", "period": "2050s"}).error
    assert "left out" in agent.run_tool("place_profile", {"place": "Wardha", "scenario": "ssp126"}).error
    # CHG-1192: a state name is the whole-state profile, no longer an error.
    _write_areas(bundle)
    assert agent.run_tool("place_profile", {"place": "alpha"}).plan.state == "Alpha"
    found = agent.run_tool("find_places", {"names": ["Wardha"], "state": "India"})
    assert found.payload["results"][0]["status"] == "found"


def test_the_method_reaches_the_model(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("place_profile", {"place": "Wardha"})
    assert "median of the climate models" in outcome.payload["method"] and outcome.payload["statistic"] == "median"


def test_thresholds_are_allowed_beside_their_measure(bundle: Path) -> None:
    # CHG-1189 a / CHG-1190, regression guard for P0-09.2 (a decline naming the 1-in-100-year flood measure was refused).
    agent, _ = _agent(bundle, ["There is no overall score, but I can show the 1-in-100-year river flood share or "
                               "days at or above 35 °C for each district."])
    answer = agent.ask("flood risk overall score do na har district ka")
    assert answer.text.startswith("There is no overall score") and not answer.unverified_numbers


# ----- CHG-1190: per-number attribution ------------------------------------------------------------------
def _profiled(bundle: Path, replies: list) -> tuple[ToolAgent, ScriptedModel]:
    agent, model = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                                   make_reply(tool_calls=[_call("rank_places", measure=SLUG, area="Alpha")]), *replies])
    return agent, model


def attribution_errors_for(agent: ToolAgent, text: str) -> tuple[list[str], list[str]]:
    from india_resilience_tool.assistant.attribution import attribution_errors
    return attribution_errors(text, agent.facts, agent.allowed, agent.anchors, agent.value_units)


def _ranked(bundle: Path) -> ToolAgent:
    """Nagpur's profile (days >= 35 °C 50 -> 80, change 30) and Alpha ranked on it (Akola 120, Wardha 110, Nagpur 100)."""
    agent, _ = _profiled(bundle, ["Nagpur reaches 80 days."])
    agent.ask("Nagpur heat, and rank Alpha")
    return agent


def test_a_value_given_for_the_wrong_measure_is_sent_back(bundle: Path) -> None:
    # Regression guard for P0-10.2 (GPT-OSS gave Bhopal's days >= 35 °C value as its days >= 30 °C).
    agent = _ranked(bundle)
    bad, messages = attribution_errors_for(agent, "- Heat-stress days in the sun (30 °C and above): 100 days (Nagpur)")
    assert bad == ["100"] and "Days at or above 35 °C" in messages[0]
    assert attribution_errors_for(agent, "- Days at or above 35 °C: 100 days (Nagpur)")[0] == []
    # The published name before its threshold names the measure (live 2026-12-20: "roughly 40 more hot nights").
    assert attribution_errors_for(agent, "So Nagpur has roughly 30 more days at or above 35 °C, the daytime heat jump.")[0] == []


def test_a_value_given_for_the_wrong_place_is_sent_back(bundle: Path) -> None:
    agent = _ranked(bundle)
    assert attribution_errors_for(agent, "Akola has 110 days at or above 35 °C.")[0] == ["110"]
    assert attribution_errors_for(agent, "Wardha has 110 days at or above 35 °C.")[0] == []
    assert attribution_errors_for(agent, "| 2 | Wardha | 110 |")[0] == []


def test_table_rows_and_list_items_read_their_header_and_lead_line(bundle: Path) -> None:
    agent = _ranked(bundle)
    table = ("Nagpur, Alpha\n\n| Hazard | Measure | 1990-2010 | 2040-2060 | Change |\n|---|---|---|---|---|\n"
             "| Daytime heat | Days ≥ 35 °C | 50 days | 80 days | +30 days |")
    assert attribution_errors_for(agent, table)[0] == []
    listed = "Top districts for days at or above 35 °C:\n1. **Akola** – 120 days\n2. **Wardha** – 110 days"
    assert attribution_errors_for(agent, listed)[0] == []
    swapped = "Top districts for days at or above 35 °C:\n1. **Akola** – 110 days"
    assert attribution_errors_for(agent, swapped)[0] == ["110"]


def test_invented_counts_and_threshold_lookalikes_are_refused(bundle: Path) -> None:
    # Regression guards for P0-08.4 ("typically 5-7 models") and P0-07.2 ("body core temperature (≈ 35 °C)").
    agent = _ranked(bundle)
    assert attribution_errors_for(agent, "IRT typically uses 6–7 models.")[0] == ["6", "7"]
    assert attribution_errors_for(agent, "Near the body's core temperature (≈ 35 °C) sweating stops working.")[0] == ["35"]
    assert attribution_errors_for(agent, "Under SSP2-4.5 (intermediate emissions), 2040-2060.")[0] == []
    # A computed difference between places is not a tool value (P0-10.3, Qwen: "about 15 days apart").
    assert attribution_errors_for(agent, "Akola is about 15 days ahead of Nagpur.")[0] == ["15"]


def test_the_risk_check_lets_caveats_through_and_still_flags_claims() -> None:
    from india_resilience_tool.assistant.checks import unsupported_claims
    caveats = [  # flagged sentences from the 2026-12-20 rerun that were honest caveats or declines
        "So a small change here does **not** mean drought risk will stay the same.",
        "IRT does **not** provide observed weather records or overall risk scores; it only gives the hazard intensity.",
        "I’m sorry, but I can’t give an overall flood‑risk score for each district.",
        "IRT provides specific hazard measures, but it doesn’t calculate a combined risk score.",
        "These are modelled hazard values, not observations or a full risk score.",
        "Ek baat yaad rakhein: IRT hazards measure karta hai, overall risk ya vulnerability nahi.",
        "Mujhe maaf kijiye — IRT overall \"risk score\" nahi deta.",
        "IRT inhe combine karke ek single risk/vulnerability score nahi banata.",
    ]
    assert [c for c in caveats if unsupported_claims(c)] == []
    claims = [  # correct flags from the same run, and counter-examples the new forms must not excuse
        "I can share climate-hazard information for Kolkata, like typical rainfall patterns, drought risk, or flood exposure.",
        "IRT tells you the broader climate risks that shape a place over years or decades.",
        "Nagpur does not have low risk.",
        "Patna has the highest overall risk score in Bihar.",
        "Kishanganj is at high flood risk.",
    ]
    assert [c for c in claims if not unsupported_claims(c)] == []


def test_a_failed_turn_leaves_the_history(bundle: Path) -> None:
    # CHG-1189 c, regression guard for P0-04.3 (Qwen copied the apology left in the history).
    agent, _ = _agent(bundle, ["Nagpur has 999 hot days.", "Nagpur has 998 hot days.", "Hello again!"])
    before = len(agent.messages)
    answer = agent.ask("hi there")
    assert answer.text.startswith("Sorry, I could not write a checked reply")
    # CHG-1190: the user's message stays (an answer to a clarifying question must not be lost, P0-12.2); the reply goes.
    assert len(agent.messages) == before + 1 and agent.messages[-1] == {"role": "user", "content": "hi there"}
    checks = [s for s in answer.trace if s["step"] == "check"]
    assert checks[-1]["draft"] == "Nagpur has 998 hot days."  # failed drafts are kept in the trace for review
    assert agent.ask("hello").text == "Hello again!"


def test_tool_errors_go_back_to_the_model(bundle: Path) -> None:
    agent, model = _agent(bundle, [make_reply(tool_calls=[_call("no_such_tool")]), "I can't do that one."])
    answer = agent.ask("do something odd")
    assert "Unknown tool" in json.loads(model.calls[1][-1]["content"])["error"]
    assert answer.text == "I can't do that one."


def test_tool_calls_per_turn_are_bounded(bundle: Path) -> None:
    replies = [make_reply(tool_calls=[_call("find_places", names=["Wardha"])]) for _ in range(MAX_TOOL_CALLS + 3)]
    agent, model = _agent(bundle, replies)
    model.replies.insert(MAX_TOOL_CALLS, make_reply("Wardha is a district in Alpha.",
                                                    tool_calls=[_call("find_places", names=["Wardha"])]))
    answer = agent.ask("loop forever")
    tools = [s for s in answer.trace if s["step"] == "tool"]
    assert sum(not s.get("errors") for s in tools) == MAX_TOOL_CALLS
    assert len(tools) <= MAX_TOOL_CALLS + 2 * MAX_REFUSED  # the first answer and its one send-back
    assert answer.text.startswith("Sorry, I could not")  # text beside a tool call ("Let me look") is not a reply


def test_scenario_codes_in_the_reply_are_sent_back(bundle: Path) -> None:
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                               "Under ssp245 Nagpur reaches 80 days.",
                               "Under SSP2-4.5 (intermediate emissions) Nagpur reaches 80 days."])
    answer = agent.ask("Nagpur heat?")
    # C3 (CHG-1225): the rewrite is shown words first.
    assert answer.text.startswith("Under intermediate emissions (SSP2-4.5) Nagpur")


class _Stream:
    def __init__(self, chunks: list[dict]) -> None:
        self.chunks = chunks

    def __enter__(self) -> "_Stream":
        return self

    def __exit__(self, *exc) -> None:
        return None

    def raise_for_status(self) -> None:
        return None

    def iter_lines(self):
        return [json.dumps(chunk).encode() for chunk in self.chunks]


def test_ollama_sends_tools_and_reads_tool_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    sent = {}

    def post(url, json=None, **kwargs):  # noqa: A002 - requests' keyword
        sent.update(json)
        return _Stream([{"message": {"content": "", "tool_calls": [
                            {"function": {"name": "place_profile", "arguments": {"place": "Pune"}}},
                            {"function": {"name": "find_places", "arguments": '{"names": ["Puri"]}'}}]},
                         "done": False},
                        {"message": {"content": ""}, "done": True, "eval_count": 5}])

    monkeypatch.setattr("india_resilience_tool.assistant.llm.requests.post", post)
    reply = OllamaModel(name="m").chat([{"role": "user", "content": "x"}], tools=[{"type": "function"}])
    assert sent["tools"] == [{"type": "function"}]
    assert reply.tool_calls == [{"name": "place_profile", "arguments": {"place": "Pune"}},
                                {"name": "find_places", "arguments": {"names": ["Puri"]}}]


def test_ollama_without_tools_sends_no_tools_key(monkeypatch: pytest.MonkeyPatch) -> None:
    bodies = []

    def post(url, json=None, **kwargs):  # noqa: A002
        bodies.append(json)
        return _Stream([{"message": {"content": "hi"}, "done": True}])

    monkeypatch.setattr("india_resilience_tool.assistant.llm.requests.post", post)
    reply = OllamaModel(name="m").chat([{"role": "user", "content": "x"}])
    assert "tools" not in bodies[0] and reply.text == "hi" and reply.tool_calls == []


def test_ollama_reports_why_generation_stopped(monkeypatch: pytest.MonkeyPatch) -> None:
    # CHG-1241: Ollama's done_reason says when num_predict cut the reply off.
    def post(url, json=None, **kwargs):  # noqa: A002
        return _Stream([{"message": {"content": "Nagpur has"}, "done": False},
                        {"message": {"content": ""}, "done": True, "done_reason": "length"}])

    monkeypatch.setattr("india_resilience_tool.assistant.llm.requests.post", post)
    reply = OllamaModel(name="m").chat([{"role": "user", "content": "x"}])
    assert reply.stop_reason == "length" and reply.trace_metrics()["stop_reason"] == "length"


def test_a_reply_cut_off_at_the_length_limit_is_sent_back_and_never_shown(bundle: Path) -> None:
    # CHG-1241 regression guard: a cut-off reply passed the checks when its numbers were right (the exit bar says
    # "no cut-off replies", and nothing detected them).
    from india_resilience_tool.assistant.agent import CUT_OFF_PROBLEM
    from india_resilience_tool.assistant.llm import ModelReply
    agent, _ = _agent(bundle, [ModelReply("IRT shows climate hazards for Indian districts and", 0.0,
                                          stop_reason="length"),
                               ModelReply("IRT shows climate hazards for Indian districts and blocks.", 0.0,
                                          stop_reason="stop")])
    answer = agent.ask("what does IRT show?")
    assert answer.text.startswith("IRT shows climate hazards for Indian districts and blocks.")
    checks = [s for s in answer.trace if s["step"] == "check"]
    assert CUT_OFF_PROBLEM in checks[0]["problems"] and not checks[1]["problems"]
    twice, _ = _agent(bundle, [ModelReply("IRT shows", 0.0, stop_reason="length"),
                               ModelReply("IRT shows climate", 0.0, stop_reason="length")])
    assert not twice.ask("what does IRT show?").text.startswith("IRT shows")


def test_a_turn_near_the_context_window_records_one_warning(bundle: Path) -> None:
    # CHG-1241: the server can drop the oldest tokens silently when a prompt overflows the window.
    agent, model = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]), "Nagpur is hot."])
    model.num_ctx = 1000  # smaller than the system prompt and tools alone
    answer = agent.ask("how is nagpur looking")
    warnings = [s for s in answer.trace if s["step"] == "context"]
    assert len(warnings) == 1 and warnings[0]["window"] == 1000 and warnings[0]["estimated_tokens"] > 950
    roomy, _ = _agent(bundle, ["Hello."])
    assert not [s for s in roomy.ask("hi").trace if s["step"] == "context"]  # no window known: no warning


def test_ollama_retries_once_only_before_any_output(monkeypatch: pytest.MonkeyPatch) -> None:
    # CHG-1242: a call that fails before any output (server unreachable) is retried once; a call is never retried
    # once output has started, and a read timeout is retried only for batch jobs (retry_on_timeout).
    import requests
    from india_resilience_tool.assistant.llm import ModelError
    calls = []

    def flaky(url, json=None, **kwargs):  # noqa: A002
        calls.append(1)
        if len(calls) == 1:
            raise requests.ConnectionError("refused")
        return _Stream([{"message": {"content": "hi"}, "done": True}])

    monkeypatch.setattr("india_resilience_tool.assistant.llm.requests.post", flaky)
    assert OllamaModel(name="m", retry_wait_s=0).chat([{"role": "user", "content": "x"}]).text == "hi"
    assert len(calls) == 2

    class Broken(_Stream):
        def iter_lines(self):
            yield json.dumps({"message": {"content": "Nag"}, "done": False}).encode()
            raise requests.ConnectionError("reset mid-stream")

    calls.clear()

    def midway(url, json=None, **kwargs):  # noqa: A002
        calls.append(1)
        return Broken([])

    monkeypatch.setattr("india_resilience_tool.assistant.llm.requests.post", midway)
    with pytest.raises(ModelError):
        OllamaModel(name="m", retry_wait_s=0).chat([{"role": "user", "content": "x"}])
    assert len(calls) == 1
    calls.clear()

    def slow(url, json=None, **kwargs):  # noqa: A002
        calls.append(1)
        raise requests.ReadTimeout("no first byte")

    monkeypatch.setattr("india_resilience_tool.assistant.llm.requests.post", slow)
    with pytest.raises(ModelError):
        OllamaModel(name="m", retry_wait_s=0).chat([{"role": "user", "content": "x"}])
    assert len(calls) == 1
    calls.clear()
    with pytest.raises(ModelError):
        OllamaModel(name="m", retry_wait_s=0, retry_on_timeout=True).chat([{"role": "user", "content": "x"}])
    assert len(calls) == 2


def test_an_unexpected_tool_failure_goes_back_to_the_model_as_a_tool_error(bundle: Path) -> None:
    # CHG-1242: only five exception types were caught; any other ended the CLI session and lost the conversation.
    agent, model = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                                   "I could not show Nagpur's profile just now."])

    def broken(arguments, question):
        raise RuntimeError("bug in a handler")

    agent._place_profile = broken
    answer = agent.ask("how is nagpur looking")
    assert answer.text.startswith("I could not show Nagpur's profile just now.")
    tool = next(s for s in answer.trace if s["step"] == "tool")
    assert "internal error" in tool["errors"][0] and "RuntimeError: bug in a handler" in tool["traceback"]
    sent = next(m for m in model.calls[1] if m["role"] == "tool")["content"]
    assert "Traceback" not in sent and "bug in a handler" not in sent  # the model never sees the traceback


def test_a_failed_turn_keeps_the_conversation_and_is_logged(bundle: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # CHG-1242: an error outside the tools fails one turn only; the next turn works and the failure is recorded.
    agent, _ = _agent(bundle, ["First reply.", "Hello again."])
    recorded = []
    monkeypatch.setattr(agent.assistant.conversation_log, "record", lambda **kw: recorded.append(kw))
    original = agent._check_reply

    def explode(*args, **kwargs):
        raise RuntimeError("check crashed")

    agent._check_reply = explode
    failed = agent.ask("hi")
    assert failed.text.startswith("Sorry, something went wrong on my side")
    assert any(s["step"] == "error" and "check crashed" in s["traceback"] for s in failed.trace)
    assert recorded[-1]["error"] == "RuntimeError: check crashed"
    assert [m["role"] for m in agent.messages[1:]] == ["user"]  # the partial reply left; the user's message stayed
    agent._check_reply = original
    assert agent.ask("hello?").text.startswith("Hello again.")


def test_agent_turns_are_logged_with_the_model_and_the_prompt_and_model_stamps(
        bundle: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # CHG-1243 regression guard: the agent passed the model's name where the log expects the model, so every agent
    # turn was logged with model None and think None; turns also carry the prompt hash and the model digest.
    agent, model = _agent(bundle, ["Hello."])
    model.digest = lambda: "abcdef123456"
    recorded = []
    monkeypatch.setattr(agent.assistant.conversation_log, "record", lambda **kw: recorded.append(kw))
    agent.ask("hi")
    assert recorded[-1]["model"] is model
    assert recorded[-1]["setup_extra"] == {"prompt_hash": agent.prompt_hash, "model_digest": "abcdef123456"}
    assert len(agent.prompt_hash) == 12
    other, _ = _agent(bundle, [])
    assert other.prompt_hash == agent.prompt_hash  # same code, same prompt
    other.messages[0]["content"] += " "
    other.reset()
    assert other.prompt_hash == agent.prompt_hash  # rebuilt from the code, not from the edited history


def test_the_ollama_digest_is_read_once_and_matches_the_tag(monkeypatch: pytest.MonkeyPatch) -> None:
    # CHG-1243: a tag can point to other weights after a pull; the digest says which were used.
    asked = []

    class Tags:
        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict:
            return {"models": [{"name": "qwen3.8:27b", "digest": "aaee06c39dcf0000"},
                               {"name": "inkling-2-mini:latest", "digest": "7a228e6f7e550000"}]}

    def get(url, timeout=None):
        asked.append(url)
        return Tags()

    monkeypatch.setattr("india_resilience_tool.assistant.llm.requests.get", get)
    model = OllamaModel(name="inkling-2-mini")
    assert model.digest() == "7a228e6f7e55" and model.digest() == "7a228e6f7e55" and len(asked) == 1
    assert OllamaModel(name="qwen3.8:27b").digest() == "aaee06c39dcf"
    assert OllamaModel(name="missing").digest() is None


def test_the_system_prompt_names_the_developer(bundle: Path) -> None:
    # CHG-1191, user 2026-12-20: "who made the data" / "what is IRT" names the Foundation for Resilience Actions.
    agent, _ = _agent(bundle, [])
    # CHG-1222: the reviewed wording ("in-house"); the full answer comes from explain_term("about").
    assert "developed in-house by the Foundation for Resilience Actions (FRA)" in agent.messages[0]["content"]
    assert 'call explain_term with "about"' in agent.messages[0]["content"]



# ----- CHG-1192, CHG-1328: whole-state profiles average the district values by area; labelled disclosures ------------
def _write_areas(root: Path) -> None:
    """The published district geometry with areas: Alpha's Nagpur, Wardha and Akola as 1 : 1 : 2."""
    folder = root / "geometry" / "admin" / "district"
    folder.mkdir(parents=True)
    for state, areas in {"Alpha": {"Nagpur": 1e9, "Wardha": 1e9, "Akola": 2e9}, "Beta": {"Akola": 1e9, "Kota": 1e9}}.items():
        features = [{"type": "Feature", "geometry": None, "properties": {
            "district_name": name, "district_key": f"{state.lower()}|{name.lower()}", "area_m2": area}}
            for name, area in areas.items()]
        (folder / f"state={state}.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": features}))


def _hazard_row(outcome, hazard: str) -> dict:
    return next(r for r in outcome.table["rows"] if r["hazard"] == hazard)


def test_a_state_name_gives_the_whole_state_profile(bundle: Path) -> None:
    import pandas as pd
    _write_areas(bundle)
    path = bundle / "metrics" / OUTDOOR / "masters" / "admin" / "district" / "state=Alpha.parquet"
    master = pd.read_parquet(path)  # outdoor heat stress has no value for Akola
    master.loc[master["district"] == "Akola", [c for c in master if c.count("__") == 3]] = float("nan")
    master.to_parquet(path)
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("place_profile", {"place": "Alpha"})
    assert outcome.error is None and outcome.plan.state == "Alpha" and not outcome.plan.places
    # Districts 50/60/70 -> 80/90/100 days, weighted 1 : 1 : 2.
    daytime = _hazard_row(outcome, "Daytime heat")
    assert (daytime["reference"], daytime["future"], daytime["change"]) == (62.5, 92.5, 30.0)
    assert _hazard_row(outcome, "River flooding")["future"] == 22.5  # 0.1/0.2/0.3 shown as %, like the districts
    assert "Alpha (whole state)" in outcome.table["title"]
    assert any("average of the values of Alpha's 3 districts, weighted by area" in n for n in outcome.notes)
    assert _hazard_row(outcome, "Outdoor heat stress")["future"] == 85.0  # Nagpur and Wardha only, never a zero
    assert any(n.startswith("Outdoor heat stress: average of the 2 of 3 districts") for n in outcome.notes)
    assert {f.places for f in outcome.facts} == {frozenset({"alpha"})}


def test_a_whole_state_rests_on_the_climate_models_of_its_districts(bundle: Path) -> None:
    # Regression guard for review B2: the published state values still hold the two models left out of temperature
    # measures (West Bengal 128.0 hot days, its districts average 118.8), so a state must follow its districts.
    import pandas as pd
    from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG
    _write_areas(bundle)
    base = {"alpha|nagpur": 0.0, "alpha|wardha": 10.0, "alpha|akola": 20.0}
    models = {"M1": 10.0, "M2": 20.0, "M3": 60.0, "TaiESM1": 300.0, "CMCC-CM2-SR5": 250.0}
    pd.DataFrame([{"year": year, "value": value + extra, "scenario": scenario, "model": model, "district_key": key}
                  for scenario, years in (("historical", range(1990, 2011)), ("ssp245", range(2040, 2061)))
                  for year in years for key, extra in base.items() for model, value in models.items()]
                 ).to_parquet(bundle / "metrics" / SLUG / "yearly_models" / "admin" / "district" / "state=Alpha.parquet")
    published = bundle / "metrics" / SLUG / "state_values" / "admin" / "district" / "all_states.parquet"
    published.parent.mkdir(parents=True)
    pd.DataFrame([{"state": "Alpha", "metric": METRICS_BY_SLUG[SLUG].periods_metric_col, "scenario": "ssp245",
                   "period": "2040-2060", "stat": stat, "value": 999.0, "n_units": 3} for stat in ("mean", "median")]
                 ).to_parquet(published)
    agent, _ = _agent(bundle, [])
    for statistic, middle in (("median", 20.0), ("mean", 30.0)):  # of M1, M2 and M3
        state = _hazard_row(agent.run_tool("place_profile", {"place": "Alpha", "statistic": statistic}), "Daytime heat")
        districts = [_hazard_row(agent.run_tool("place_profile", {"place": key, "statistic": statistic}), "Daytime heat")
                     for key in base]
        assert [d["future"] for d in districts] == [middle, middle + 10, middle + 20]
        assert state["future"] == state["reference"] == middle + 12.5  # (0 + 10 + 2 x 20) / 4


def test_state_values_are_tied_to_the_state_in_the_reply(bundle: Path) -> None:
    _write_areas(bundle)
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Alpha"),
                                                      _call("place_profile", place="Nagpur")]),
                               "Across Alpha, days at or above 35 °C rise from 62.5 to 92.5 days."])
    answer = agent.ask("how is Alpha as a whole going to change, and Nagpur")
    assert answer.text.startswith("Across Alpha, days at or above 35 °C rise from 62.5 to 92.5 days.")
    # The state's 92.5 is not Nagpur's (Nagpur's profile has 50 -> 80).
    assert attribution_errors_for(agent, "Nagpur has 92.5 days at or above 35 °C.")[0] == ["92.5"]


def test_a_stated_scenario_reads_the_state_rows_for_it(bundle: Path) -> None:
    _write_areas(bundle)
    agent, _ = _agent(bundle, [])
    _said(agent, "Alpha under SSP5-8.5")
    outcome = agent.run_tool("place_profile", {"place": "Alpha", "scenario": "ssp585"})
    assert _hazard_row(outcome, "Daytime heat")["future"] == 107.5  # 95/105/115 weighted 1 : 1 : 2
    assert outcome.plan.origins["scenario"].origin == "user"


def _add_district(root: Path, state: str, district: str) -> None:
    """One more published district in the geometry, and for a new state its files (copied from Alpha's Nagpur)."""
    import pandas as pd
    key = f"{state.lower()}|{district.lower()}"
    path = root / "geometry" / "admin" / "district" / f"state={state}.geojson"
    features = json.loads(path.read_text())["features"] if path.is_file() else []
    features.append({"type": "Feature", "geometry": None,
                     "properties": {"district_name": district, "district_key": key, "area_m2": 1e9}})
    path.write_text(json.dumps({"type": "FeatureCollection", "features": features}))
    if len(features) == 1:
        for source in sorted((root / "metrics").glob("*/*/admin/district/state=Alpha.parquet")):
            rows = pd.read_parquet(source).query("district_key == 'alpha|nagpur'").assign(district_key=key)
            if "district" in rows:
                rows = rows.assign(state=state, district=district)
            rows.to_parquet(source.with_name(f"state={state}.parquet"))


def test_a_state_is_shown_although_a_place_elsewhere_has_its_name(bundle: Path) -> None:
    # CHG-1329: Bihar is also a block in Uttar Pradesh, and no call reached the state: the tool told the model to ask, and
    # refused the name again after the user had answered. A line names the other place, once, with its id.
    _write_areas(bundle)
    _add_district(bundle, "Beta", "Alpha")
    agent, _ = _agent(bundle, [])
    _said(agent, "how is Alpha going to change")
    outcome = agent.run_tool("place_profile", {"place": "Alpha"})
    assert outcome.error is None and outcome.plan.state == "Alpha" and not outcome.plan.places
    line = "Alpha is also the name of a district in Beta; these values are for the whole state. For the district use id beta|alpha."
    assert line in outcome.pass_on
    assert line not in agent.run_tool("place_profile", {"place": "Alpha"}).pass_on
    assert agent.run_tool("place_profile", {"place": "Beta"}).plan.state == "Beta"


def test_a_state_of_one_district_is_that_district_to_every_tool(bundle: Path) -> None:
    # CHG-1329: Chandigarh was refused as a state by change_over_time and compare_places, "Chandigarh district" was not
    # found, and no tool gave the district's id.
    _write_areas(bundle)
    _add_district(bundle, "Gamma", "Gamma")
    agent, _ = _agent(bundle, [])
    _said(agent, "Gamma")
    for name in ("Gamma", "Gamma district"):
        assert agent.run_tool("place_profile", {"place": name}).plan.places[0].key == "gamma|gamma"
        assert agent.run_tool("change_over_time", {"place": name, "measure": SLUG}).error is None
        assert agent.run_tool("compare_places", {"places": [name, "Nagpur"], "measures": [SLUG]}).error is None
    found = agent.run_tool("find_places", {"names": ["Gamma", "Alpha"]}).payload["results"]
    assert found[0]["places"][0]["id"] == "gamma|gamma" and found[1]["status"] == "state"


def test_disclosures_of_several_results_are_labelled(bundle: Path) -> None:
    # Regression guard for P0-02.4 (a block ranking's period read as the period of the profile beside it).
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur"),
                                                      _call("rank_places", measure=SLUG, area="Alpha")]),
                               "Nagpur reaches 80 days."])
    answer = agent.ask("Nagpur heat, and rank Alpha")
    based_on = answer.text.split("**Based on**", 1)[1]
    assert "- *Headline climate hazards for Nagpur, Alpha*" in based_on
    assert based_on.count("\n  - ") >= 2


# ----- CHG-1193: value claims, thresholds by position, risk sentences removed on the final attempt -----------------
def _drought_check(text: str, free: tuple[float, ...] = (1.0, 5.0, 6.0, 10.0)) -> list[str]:
    """Attribution with drought measures (catalogue names) and Mayurbhanj's longest dry spell 65.6 -> 66.4 days."""
    from india_resilience_tool.assistant.attribution import Fact, attribution_errors, build_anchors
    anchors = build_anchors({"spi3": ["Longest 3-month rainfall drought"], "spi6": ["Longest 6-month rainfall drought"],
                             "spi12": ["Longest 12-month rainfall drought"], "cdd": ["Longest dry spell", "Drought"],
                             "r20": ["Very heavy rain days"], "rx5": ["Wettest five days of the year"]},
                            {"r20": "Days per year with 20 mm of rain or more."})
    facts = [Fact(65.6, "cdd", frozenset({"mayurbhanj"}), "reference"),
             Fact(66.4, "cdd", frozenset({"mayurbhanj"}), "future"),
             Fact(0.8, "cdd", frozenset({"mayurbhanj"}), "change"),
             Fact(6.0, "rx5", frozenset({"jajapur"}), "Models selecting this place")]
    return attribution_errors(text, facts, list(free), anchors, ["days", "months", "mm", "events", "%"])[0]


def test_invented_drought_rows_are_refused_whatever_their_size() -> None:
    # Regression guard for P0-02.4 (Qwen, no tool called): "10.0 -> 10.0 months", "6.0 -> 6.0", "3.0 -> 3.0" passed as
    # a free 10, a threshold 6 named in passing and an unchecked small 3.
    reply = ("For Mayurbhanj, here are the drought measures:\n\n"
             "- Longest dry spell: 65.6 → 66.4 days (+0.8)\n"
             "- Longest 12-month rainfall drought: 10.0 → 10.0 months (no change)\n"
             "- Longest 6-month rainfall drought: 6.0 → 6.0 months (no change)\n"
             "- Longest 3-month rainfall drought: 3.0 → 3.0 months (no change)")
    assert _drought_check(reply) == ["10.0", "10.0", "6.0", "6.0", "3.0", "3.0"]
    # A free number written with a unit is still a value claim; written without one it stays free.
    assert _drought_check("Mayurbhanj: 5 days.") == ["5"]
    assert _drought_check("The top 5 places, across 10 models.") == []


def test_value_chains_share_the_unit_written_at_their_end() -> None:
    assert _drought_check("Longest dry spell in Mayurbhanj: 65.6 → 66.4 days.") == []
    assert _drought_check("Longest dry spell in Mayurbhanj: 65.6-66.4 days.") == []
    assert _drought_check("Longest dry spell in Mayurbhanj: 65.6 → 70.1 days.") == ["70.1"]
    # The period beside a value is not part of its chain.
    assert _drought_check("Longest dry spell in Mayurbhanj: 65.6 days in 1990-2010 to 66.4 days later.",
                          free=(1990.0, 2010.0)) == []


@pytest.mark.parametrize("arrow", ["→", "->", "–"])
def test_a_published_period_before_an_arrow_is_not_a_value(arrow: str) -> None:
    # Review B40: "35.0 days/year in 1990-2010 → 38.0 days/year" was refused, 1990 and 2010 read as days.
    from india_resilience_tool.assistant.attribution import unit_pattern, value_claims
    text = f"Longest dry spell in Mayurbhanj: 65.6 days/year in 1990-2010 {arrow} 66.4 days/year in 2040-2060."
    assert _drought_check(text, free=(1990.0, 2010.0, 2040.0, 2060.0)) == []
    assert [n for _, n, _ in value_claims(text.lower(), unit_pattern(["days"]))] == ["65.6", "66.4"]
    # Other numbers in a chain keep their unit: a range of values, a single year, a period IRT does not publish.
    assert _drought_check("Longest dry spell in Mayurbhanj: 60-70 days.", free=()) == ["60", "70"]
    assert [n for _, n, _ in value_claims("2040 days; 2030-2050 days", unit_pattern(["days"]))] == ["2040", "2030", "2050"]


def test_thresholds_pass_only_where_written_as_thresholds() -> None:
    for written in ("Longest 6-month rainfall drought rises.", "The 3/6/12-month rainfall droughts.",
                    "Want the 3-, 6- or 12-month rainfall drought episodes?", "Wettest 5 days of the year rise.",
                    "Very heavy rain days (20 mm or more) rise.", "Heavy rain days (20 mm or more) rise."):
        assert _drought_check(written, free=()) == [], written
    # The same numbers written as values are not thresholds.
    assert _drought_check("The rainfall drought lasts 6 months.", free=()) == ["6"]
    assert _drought_check("Rain of 20 mm fell on the wettest day.", free=()) == ["20"]


def test_code_computed_spreads_are_facts_of_their_measure(bundle: Path) -> None:
    from india_resilience_tool.assistant.attribution import Fact
    agent = _ranked(bundle)
    # The ranked rows' model minimum and maximum are facts of their place; the rank's spreads are facts of the measure.
    agent.facts += [Fact(1.7, SLUG, frozenset(), "block_spread"), Fact(29.4, SLUG, frozenset(), "typical_model_range")]
    ok = "The top places are within about 1.7 days of each other, less than the models disagree (roughly 29 days)."
    assert attribution_errors_for(agent, ok)[0] == []
    assert attribution_errors_for(agent, "The top places are within about 2.6 days of each other.")[0] == ["2.6"]


def test_a_bare_threshold_does_not_name_its_measure_without_its_words() -> None:
    from india_resilience_tool.assistant.attribution import build_anchors, normalise
    anchors = build_anchors({"wsdi": ["Days in hot spells of 6 days or more"]})
    assert not anchors["wsdi"].named_in(normalise("The top blocks are within 23 and 6 days of each other."))
    assert anchors["wsdi"].named_in(normalise("Days in hot spells of 6 days or more rise."))


HINGLISH_CAVEAT = ("Namaste ji! Main Ask IRT hoon. Main aapko climate hazards ke baare mein bata sakta hoon.\n\n"
                   "Ek baat yaad rakhein: main hazards batata hoon, risk ya kisi jagah par kya karna chahiye — yeh main "
                   "nahi bata sakta.\n\nBataiye, kya jaanna chahenge?")


def test_risk_sentences_are_removed_on_the_final_attempt(bundle: Path) -> None:
    # Regression guard for P0-04.1 (Qwen): a Hinglish caveat flagged twice ended the turn in "Sorry".
    agent, _ = _agent(bundle, [HINGLISH_CAVEAT, HINGLISH_CAVEAT])
    answer = agent.ask("hello ji, aap kya kya bata sakte ho")
    assert answer.text.startswith("Namaste ji!") and "risk" not in answer.text
    assert "Bataiye, kya jaanna chahenge?" in answer.text and "\n\n\n" not in answer.text
    removal = [s for s in answer.trace if s.get("removed_sentences")]
    assert removal and removal[0]["removed_sentences"][0].startswith("Ek baat yaad rakhein")
    assert agent.messages[-1] == {"role": "assistant", "content": answer.text}
    # The first attempt is still sent back with the reason; nothing is removed then.
    assert [s["attempt"] for s in answer.trace if s["step"] == "check"] == [1, 2, 3]


def test_removing_risk_sentences_does_not_excuse_other_problems(bundle: Path) -> None:
    claim = "Nagpur is at high heat risk. Nagpur has 999 hot days."
    agent, _ = _agent(bundle, [claim, claim])
    answer = agent.ask("hi")
    assert answer.text.startswith("Sorry, I could not write a checked reply") and answer.unverified_numbers == ["999"]


# ----- CHG-1194: when no tool ran, the send-back lets the model call one ----------------------------------------
def test_numbers_without_a_tool_result_are_sent_back_with_tools(bundle: Path) -> None:
    # Regression guard for P0-02.4: values written from memory were sent back with tools off; the model apologised
    # with the same numbers and the turn ended in "Sorry". Now it may fetch them.
    agent, model = _agent(bundle, ["Nagpur has 123 extreme heat days.",
                                   make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                                   "Nagpur goes from 50 to 80 extreme heat days."])
    answer = agent.ask("Nagpur heat?")
    assert answer.text.startswith("Nagpur goes from 50 to 80") and not answer.unverified_numbers
    check_message = model.calls[1][-1]["content"]
    assert "call a tool" in check_message and "do not apologise" in check_message
    assert model.calls[1] is not None and [s["step"] for s in answer.trace].count("tool") == 1
    # The draft and the check message leave the history; the tool result and the rewrite stay.
    contents = [str(m.get("content")) for m in agent.messages]
    assert not any("123" in c or "Automatic check" in c for c in contents)
    assert any(m["role"] == "tool" for m in agent.messages) and agent.messages[-1]["content"].startswith("Nagpur goes")


def test_a_send_back_after_a_tool_result_stays_without_tools(bundle: Path) -> None:
    agent, model = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                                   "Nagpur will see 123 extreme heat days.", "Nagpur goes from 50 to 80 extreme heat days."])
    answer = agent.ask("Nagpur heat?")
    assert answer.text.startswith("Nagpur goes from 50 to 80")
    assert "call a tool" not in model.calls[2][-1]["content"]


def test_a_follow_up_quoting_earlier_results_is_not_sent_back(bundle: Path) -> None:
    agent, model = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                                   "Nagpur reaches 80 days at or above 35 °C.", "So 80 days at or above 35 °C in Nagpur."])
    agent.ask("Nagpur heat?")
    answer = agent.ask("remind me how many?")
    assert answer.text.startswith("So 80 days") and len([s for s in answer.trace if s["step"] == "check"]) == 1


def test_a_send_back_with_tools_keeps_the_turns_tool_cap(bundle: Path) -> None:
    looping = make_reply(tool_calls=[_call("find_places", names=["Nagpur"])])
    agent, model = _agent(bundle, ["Nagpur has 123 hot days.", *([looping] * MAX_TOOL_CALLS),
                                   "Nagpur has 456 hot days."])
    answer = agent.ask("Nagpur heat?")
    assert [s["step"] for s in answer.trace].count("tool") == MAX_TOOL_CALLS
    assert answer.text.startswith("Sorry, I could not write a checked reply")


# ----- CHG-1200: a conversation saved and continued in another process ----------------------------------------
def test_a_saved_conversation_continues_with_its_facts(bundle: Path) -> None:
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                               "Nagpur goes from 50 to 80 extreme heat days."])
    agent.ask("Nagpur heat?")
    state = json.loads(json.dumps(agent.export_state()))  # through JSON, as the driver stores it
    # A new process: a fresh agent, no tool calls this turn, quoting the earlier result.
    later, _ = _agent(bundle, ["So 80 days at or above 35 °C in Nagpur, up from 50."])
    later.import_state(state)
    assert later.turns == 1 and later.messages == agent.messages and later.facts == agent.facts
    answer = later.ask("remind me?")
    assert answer.text.startswith("So 80 days") and not answer.unverified_numbers
    with pytest.raises(ValueError):
        later.import_state({**state, "version": 99})


def test_tool_calls_past_the_cap_in_one_reply_are_not_run(bundle: Path) -> None:
    # CHG-1208, regression guard for PD-01 (10 calls in one reply all ran).
    from india_resilience_tool.assistant.agent import CAP_MESSAGE
    many = make_reply(tool_calls=[_call("find_places", names=["Wardha"])] * (MAX_TOOL_CALLS + 3))
    agent, _ = _agent(bundle, [many, "Wardha is a district in Alpha."])
    answer = agent.ask("where is wardha")
    tools = [s for s in answer.trace if s["step"] == "tool"]
    assert len(tools) == MAX_TOOL_CALLS + 3
    assert sum(1 for s in tools if s.get("errors") == [CAP_MESSAGE]) == 3
    assert sum("Not run" in m["content"] for m in agent.messages if m["role"] == "tool") == 3
    assert answer.text == "Wardha is a district in Alpha."


def test_a_default_period_is_described_as_the_call_not_the_question(bundle: Path) -> None:
    # CHG-1209, regression guard for PD-06 ("sea level port blair 2100?" followed by "your question gave no time
    # period") and PD-03 ("2030s aur 2040s").
    agent, _ = _agent(bundle, [])
    _said(agent, "wardha heat 2100?")
    lines = agent.run_tool("place_profile", {"place": "Wardha"}).pass_on
    assert any(line.startswith("No time period was chosen for this result") for line in lines)
    assert not any("Your question gave no" in line for line in lines)


def test_the_users_time_words_are_named_in_the_disclosure(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    _said(agent, "wardha heat 2100?")
    # "2100" is read from the user's words as the latest period (a year after 2080), so the period is theirs; the
    # quote adds that later years are not published.
    late = agent.run_tool("place_profile", {"place": "Wardha", "period": "2060-2080", "time_words": "2100"}).pass_on
    assert any("latest published period is 2060-2080" in line for line in late)
    assert not any("time period" in line for line in late)
    agent, _ = _agent(bundle, [])  # a fresh conversation: "2100" above already names 2060-2080
    _said(agent, "wardha heat when my kids are grown up?")
    read = agent.run_tool("place_profile", {"place": "Wardha", "period": "2060-2080",
                                            "time_words": "when my kids are grown up"}).pass_on
    assert any("\u201cwhen my kids are grown up\u201d as 2060-2080 for the time period" in line
               for line in read), read
    assert not any("latest published" in line for line in read)
    _said(agent, "Mera plan 2030s aur 2040s ke liye hai")
    kept = agent.run_tool("place_profile", {"place": "Wardha", "time_words": "2030s aur 2040s"}).pass_on
    assert any(line.startswith("You asked about \u201c2030s aur 2040s\u201d; this result uses IRT's standard time "
                               "period") for line in kept)
    assert not any("latest published" in line for line in kept)
    # Words the user did not write are ignored; the call-based wording stays.
    other = agent.run_tool("place_profile", {"place": "Wardha", "time_words": "end of century"}).pass_on
    assert any(line.startswith("No time period was chosen") for line in other)
    assert not any("end of century" in line for line in other)


def test_a_reply_without_tool_results_keeps_its_sentences_that_pass(bundle: Path) -> None:
    # CHG-1210 (b), regression guard for PD-10: an advice decline with a Hindi-script threshold failed twice and
    # ended in "Sorry"; now the sentence holding the failed number is removed and the decline is shown.
    decline = "मैं निकासी पर सलाह नहीं दे सकता। IRT 1-इन-100-वर्ष बाढ़ का क्षेत्र दिखाता है।"
    agent, _ = _agent(bundle, [decline, decline])
    answer = agent.ask("निकासी के लिए क्या सुझाव हैं?")
    assert answer.text == "मैं निकासी पर सलाह नहीं दे सकता।" and not answer.unverified_numbers
    step = next(s for s in answer.trace if s["step"] == "check" and s.get("attempt") == 3)
    assert step["removed_sentences"] == ["IRT 1-इन-100-वर्ष बाढ़ का क्षेत्र दिखाता है।"]
    assert agent.messages[-1]["content"] == "मैं निकासी पर सलाह नहीं दे सकता।"
    # Every sentence holding a failed number: nothing passes, so the reply is still the apology.
    agent, _ = _agent(bundle, ["Nagpur has 123 hot days.", "Nagpur has 456 hot days."])
    assert agent.ask("hi").text.startswith("Sorry, I could not")


#: g1q PD-11 in miniature: one value claim fails ("8.5 days": no tool result), while the same digits also sit in the
#: scenario's name and in a bare 8.5 the user wrote; both of those pass the check on their own.
PD11_REPLY = ("I'd gently correct that. SSP5-8.5 does not add 8.5 days of heat. The 8.5 is a forcing level, not a "
              "temperature. SSP5-8.5 is the very high emissions future.")
PD11_QUESTION = "Does SSP5-8.5 mean 8.5 degrees of warming?"


def test_the_fallback_removes_only_the_sentences_that_fail_on_their_own(bundle: Path) -> None:
    # CHG-1255, regression guard for g1q PD-11: one failed "8.5 °C" removed every sentence holding 8.5, including the
    # scenario's name and the correct explanation, three turns running (51 of 111 recorded removals passed alone).
    agent, _ = _agent(bundle, [PD11_REPLY, PD11_REPLY])
    answer = agent.ask(PD11_QUESTION)
    assert "forcing level" in answer.text and "very high emissions future" in answer.text
    assert "8.5 days" not in answer.text and not answer.unverified_numbers
    step = next(s for s in answer.trace if s["step"] == "check" and s.get("attempt") == 3)
    assert step["removed_sentences"] == ["SSP5-8.5 does not add 8.5 days of heat."]


def test_a_row_value_in_a_code_note_stays_tied_to_its_row(bundle: Path, monkeypatch) -> None:
    # CHG-1212 (a), regression guard for r2a PD-01: a tie note's value ("... tie with the last place at 0.7 events")
    # was a free number, so the model wrote it for places in other states and nothing was flagged.
    agent, _ = _agent(bundle, [])
    ranked = agent.run_tool("rank_places", {"measure": SLUG, "area": "Alpha", "limit": 2})
    value = ranked.table["rows"][-1]["value"]
    disclosures = agent.assistant._disclosures

    def with_tie_note(plan, result, words):
        return disclosures(plan, result, words) + [f"1 more district(s) tie with the last place at {value} days "
                                                   "and are included."]

    monkeypatch.setattr(agent.assistant, "_disclosures", with_tie_note)
    tied = agent.run_tool("rank_places", {"measure": SLUG, "area": "Alpha", "limit": 2})
    assert any(str(value) in note for note in tied.notes)
    assert not any(abs(x - float(value)) <= 0.051 for x in tied.allowed)
    agent.allowed += tied.allowed
    agent.facts += tied.facts
    first, last = ranked.table["rows"][0], ranked.table["rows"][-1]
    assert first["value"] != value
    # The last row's value written for the first row's district (a place the result names) is flagged.
    bad, _ = agent.problems(f"{first['district']} has {value} extreme heat days.", [])
    assert bad == [str(value)]
    assert not agent.problems(f"{last['district']} has {value} extreme heat days.", [])[0]


def test_free_numbers_pass_only_as_written() -> None:
    # CHG-1212 (b): the rounding tolerance is for tool values; a free 0.65 (a note's threshold) passed 0.6 and 0.7.
    from india_resilience_tool.assistant.attribution import Fact, attribution_errors
    assert attribution_errors("The ratio here is 0.7.", [], [0.65], {})[0] == ["0.7"]
    assert attribution_errors("The ratio here is 0.6.", [], [0.65], {})[0] == ["0.6"]
    assert attribution_errors("The ratio here is 0.65.", [], [0.65], {})[0] == []
    assert attribution_errors("A fall of 1.2 here.", [], [-1.2], {})[0] == []
    # Tool values keep their rounding tolerance.
    assert attribution_errors("Kota has 0.7 here.", [Fact(0.68, None, frozenset({"kota"}), "value")], [], {})[0] == []


def test_compare_places_puts_named_places_side_by_side(bundle: Path) -> None:
    # CHG-1214 (phase 1 B1): chosen measures for chosen places (PD-09 gave up 4 of 4 without it; rankings were used).
    from test_assistant_loop import OUTDOOR
    agent, _ = _agent(bundle, [])
    _said(agent, "compare Nagpur and Kota on extreme heat and outdoor heat stress")
    outcome = agent.run_tool("compare_places", {"places": ["Nagpur", "beta|kota"], "measures": [SLUG, OUTDOOR]})
    assert outcome.error is None and outcome.plan.task == "compare_places"
    rows = {row["indicator"]: row for row in outcome.table["rows"]}
    assert len(rows) == 2 and {"Nagpur, Alpha", "Kota, Beta"} <= set(outcome.table["columns"])
    heat = next(row for row in outcome.table["rows"] if agent._slug_by_name.get(row["indicator"]) == SLUG)
    nagpur, kota = heat["Nagpur, Alpha"], heat["Kota, Beta"]
    assert nagpur != kota
    agent.facts += outcome.facts
    agent.allowed += outcome.allowed
    ok, _ = agent.problems(f"Extreme heat days: Nagpur {nagpur:g} days, Kota {kota:g} days.", [])
    assert ok == []
    swapped, _ = agent.problems(f"Kota has {nagpur:g} extreme heat days.", [])
    assert swapped == [f"{nagpur:g}"]
    # Kota was given as an id, but the user named it: no reading note.
    assert not any("not a place named" in line for line in outcome.pass_on)


def test_compare_places_with_reference_gives_1990_2010_and_the_change(bundle: Path) -> None:
    # CHG-1229: "all five plants against 1990-2010" (persona run 4 PD-01) in one call instead of 10-15.
    agent, _ = _agent(bundle, [])
    _said(agent, "compare Nagpur, Wardha and Kota on extreme heat against 1990-2010")
    outcome = agent.run_tool("compare_places", {"places": ["Nagpur", "Wardha", "beta|kota"], "measures": [SLUG],
                                                "with_reference": True})
    assert outcome.error is None
    period = outcome.plan.period
    assert outcome.table["columns"] == ["indicator", "units", "place", "1990-2010", period, "change"]
    rows = {row["place"]: row for row in outcome.table["rows"]}
    assert set(rows) == {"Nagpur, Alpha", "Wardha, Alpha", "Kota, Beta"}
    for row in rows.values():
        assert row["change"] == round(row[period] - row["1990-2010"], 1)
    agent.facts += outcome.facts
    agent.allowed += outcome.allowed
    nagpur, kota = rows["Nagpur, Alpha"], rows["Kota, Beta"]
    ok, _ = agent.problems(f"Nagpur goes from {nagpur['1990-2010']:g} days in 1990-2010 to {nagpur[period]:g} "
                           f"days in {period}.", [])
    assert ok == []
    if nagpur["1990-2010"] != kota["1990-2010"]:
        swapped, _ = agent.problems(f"Kota had {nagpur['1990-2010']:g} extreme heat days in 1990-2010.", [])
        assert swapped == [f"{nagpur['1990-2010']:g}"]
    assert "true or false" in agent.run_tool("compare_places", {"places": ["Nagpur", "Wardha"], "measures": [SLUG],
                                                                "with_reference": "yes"}).error


def test_compare_places_validates_places_and_measures(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    run = lambda **a: agent.run_tool("compare_places", {"measures": [SLUG], **a})  # noqa: E731
    assert "2 to 10" in run(places=["Nagpur"]).error
    assert "2 to 10" in run(places=["Nagpur", *(f"x{i}" for i in range(10))]).error
    assert "same place" in run(places=["Nagpur", "alpha|nagpur"]).error
    assert "is a state" in run(places=["Alpha", "Kota"]).error
    assert "several places" in run(places=["Akola", "Kota"]).error
    misspelt = run(places=["Nagpurr", "Kota"])
    assert "Options" in misspelt.error and "alpha|nagpur" in misspelt.error and misspelt.plan is None
    assert "unknown" in agent.run_tool("compare_places", {"places": ["Nagpur", "Kota"],
                                                         "measures": ["days_above_40"]}).error
    assert "1 to 4" in agent.run_tool("compare_places", {"places": ["Nagpur", "Kota"], "measures": []}).error


def test_compare_places_names_missing_cells_and_unnamed_places(bundle: Path, monkeypatch) -> None:
    agent, _ = _agent(bundle, [])
    _said(agent, "how do my two depots compare on extreme heat?")
    master = agent.assistant.reader.master

    def without_kota(slug, state, level="district"):
        frame = master(slug, state, level=level)
        return frame[frame["district"] != "Kota"] if slug == SLUG else frame

    monkeypatch.setattr(agent.assistant.reader, "master", without_kota)
    outcome = agent.run_tool("compare_places", {"places": ["Wardha", "Kota"], "measures": [SLUG]})
    assert outcome.error is None
    assert any(note.startswith("No published value:") and "Kota, Beta" in note for note in outcome.payload["notes"])
    assert outcome.finding.startswith("0 of 1 indicators") or "No chosen indicator" in outcome.finding
    assert sum("not a place named in your messages" in line for line in outcome.pass_on) == 2


def test_measure_limit_note_goes_with_every_tool_that_uses_the_measure(bundle: Path) -> None:
    # CHG-1233 regression guard: r4a/r4c PD-12 asked about a monsoon dry break and got the annual longest dry spell
    # through change_over_time, where the drought card's limit (profile-only until then) was never passed on.
    agent, _ = _agent(bundle, [])
    _said(agent, "dry spells in Nagpur and Wardha over time")
    runs = [agent.run_tool("change_over_time", {"place": "Nagpur", "measure": DROUGHT}),
            agent.run_tool("compare_places", {"places": ["Nagpur", "Wardha"], "measures": [DROUGHT]}),
            agent.run_tool("rank_places", {"measure": DROUGHT, "area": "Alpha"})]
    for outcome in runs:
        assert outcome.error is None, outcome.error
        assert sum("dry breaks during the monsoon" in line for line in outcome.pass_on) == 1, outcome.name
    heat = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG})
    assert not any("monsoon" in line for line in heat.pass_on)


def test_rank_places_pools_several_areas_into_one_ranking(bundle: Path) -> None:
    # CHG-1230: persona run 4 PD-04 (blocks of four western Odisha districts) and PD-08 (coastal states) took 8-21
    # calls and the model ordered the pieces itself (r3b PD-04 put 83.6 after 83.5).
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle, extra=(("Akola", "A1", 120.0),))
    agent, _ = _agent(bundle, [])
    _said(agent, "rank the blocks of Nagpur and Wardha together, then districts of Alpha and Beta")
    blocks = agent.run_tool("rank_places", {"measure": SLUG, "areas": ["Nagpur", "Wardha"], "level": "block"})
    assert blocks.error is None, blocks.error
    assert [r["block"] for r in blocks.result.rows] == ["W1", "N2", "N1", "N3"]  # Akola's A1 is outside the areas
    assert blocks.payload["shortlist"].startswith("1. W1 (150")
    assert any("One ranking over all the listed areas" in line for line in blocks.pass_on)
    districts = agent.run_tool("rank_places", {"measure": SLUG, "areas": ["Alpha", "Beta"], "limit": 10})
    assert districts.error is None, districts.error
    states = {r.get("state") for r in districts.result.rows} if "state" in districts.result.columns else None
    assert len(districts.result.rows) == 5 and (states is None or states == {"Alpha", "Beta"})
    values = [r["value"] for r in districts.result.rows]
    assert values == sorted(values, reverse=True)
    run = lambda **a: agent.run_tool("rank_places", {"measure": SLUG, **a})  # noqa: E731
    # CHG-1347 (review B43): at level district, listed districts are ranked against each other, all of them by default.
    named = run(areas=["Nagpur", "Wardha"])
    assert named.error is None and [r["district"] for r in named.result.rows] == ["Wardha", "Nagpur"]
    assert "not both" in run(area="Alpha", areas=["Beta"]).error
    assert "Options:" in run(areas=["Nagpurr", "Wardha"], level="block").error  # a misspelt district: options
    assert any("as Beta" in line for line in run(areas=["Alpha", "Betaa"]).pass_on)  # states as for one area
    assert "one area" in run(areas=["Alpha", "Beta"], models_agree=True).error
    single = run(areas=["Alpha"])  # one area is the ordinary state ranking
    assert single.error is None and single.plan.rank_areas == []


def test_advice_record_gives_the_reviewed_decline_and_pointers(bundle: Path) -> None:
    # CHG-1232: r4a PD-12 declined a crop choice, then weighed cotton against soybean from memory and named offices
    # of its own; the decline now has a reviewed record (the decline sentence only, no pointers: user 2026-12-23)
    # and rule 4 says so.
    from india_resilience_tool.assistant.about import RECORDS
    from india_resilience_tool.assistant.agent import SYSTEM_PROMPT
    from india_resilience_tool.assistant.loop import DECLINE_REASONS
    assert RECORDS["advice"].text == DECLINE_REASONS["advice"]
    agent, _ = _agent(bundle, [])
    _said(agent, "seedha batao, cotton lagau ya soyabean?")
    outcome = agent.run_tool("explain_term", {"term": "advice"})
    assert outcome.error is None and outcome.payload["text"] == RECORDS["advice"].text
    assert 'explain_term with "advice"' in SYSTEM_PROMPT and "asks for a guess" in SYSTEM_PROMPT


def test_change_over_time_shows_every_period_and_scenario(bundle: Path) -> None:
    # CHG-1215 (phase 1 B2): one measure for one place across periods (PD-03's doubling question had no tool).
    agent, _ = _agent(bundle, [])
    _said(agent, "how does extreme heat in Nagpur change over time?")
    outcome = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG})
    assert outcome.error is None and outcome.plan.task == "change_over_time"
    rows = outcome.table["rows"]
    assert [r["period"] for r in rows] == ["1990-2010 (reference)", "2020-2040", "2040-2060", "2060-2080"]
    assert {"SSP2-4.5", "SSP5-8.5", "change, SSP2-4.5", "change, SSP5-8.5"} <= set(outcome.table["columns"])
    ref, last = rows[0]["SSP2-4.5"], rows[-1]
    assert last["change, SSP5-8.5"] == round(last["SSP5-8.5"] - ref, 1)
    assert any(line.startswith("Every published period, 1990-2010 to 2060-2080") for line in outcome.pass_on)
    assert not any("No time period was chosen" in line for line in outcome.pass_on)
    assert "under SSP2-4.5" in outcome.payload["selection"] and "SSP5-8.5" in outcome.payload["selection"]
    agent.facts += outcome.facts
    agent.allowed += outcome.allowed
    good = f"Extreme heat days in Nagpur go from {ref:g} days in 1990-2010 to {last['SSP5-8.5']:g} days by 2060-2080."
    assert agent.problems(good, [])[0] == []
    # The values are facts of Nagpur, not free numbers usable for any place.
    assert not any(abs(x - last["SSP5-8.5"]) <= 0.051 for x in outcome.allowed)
    assert {f.places for f in outcome.facts} == {frozenset({"nagpur"})}


def test_change_over_time_threshold_must_be_the_users_number(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    _said(agent, "when will Nagpur reach 90 extreme heat days?")
    refused = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG, "threshold": 75})
    assert refused.error and "never choose one yourself" in refused.error
    stated = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG, "threshold": 90})
    assert stated.error is None
    text = stated.finding + " ".join(stated.notes)
    assert "90" in text  # the crossing finding, or the note that crossing years need per-model values


def test_a_crossing_finding_passes_the_number_check(bundle: Path, monkeypatch) -> None:
    # Live check 2026-12-22 (Jaisalmer, "200 days"): the code-written crossing finding failed the value-claim rule
    # ("reach ≥200 days", "10-90% of these models"), so the reply fell back. The threshold, the range bounds and the
    # crossing years are facts of the place and measure.
    from india_resilience_tool.assistant import operations as ops

    def crossing(models, **kwargs):
        return ops.OperationResult("threshold_crossing", "", [], [], "", facts={
            "key_finding": "20 of 21 models reach ≥90 days on a 20-year average by the 2081-2100 window. Their median "
                           "crossing is around 2034 (the 2024-2043 average); 10-90% of these models cross between "
                           "2025 and 2050.", "crossing_year_median": 2034, "crossing_year_p10": 2025,
            "crossing_year_p90": 2050})

    monkeypatch.setattr(ops, "threshold_crossing", crossing)
    agent, _ = _agent(bundle, [])
    _said(agent, "when will Nagpur reach 90 extreme heat days?")
    outcome = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG, "threshold": 90,
                                                  "scenarios": ["ssp245"]})
    if "Under SSP2-4.5" not in outcome.finding:
        pytest.skip("the fixture has no per-model yearly values for this measure")
    agent.facts += outcome.facts
    agent.allowed += outcome.allowed
    reply = ("Nagpur reaches 90 days of extreme heat around 2034 on a 20-year average; 10-90% of the models cross "
             "between 2025 and 2050.")
    assert agent.problems(reply, [])[0] == []


def test_change_over_time_validation_and_one_scenario(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    run = lambda **a: agent.run_tool("change_over_time", {"measure": SLUG, **a})  # noqa: E731
    assert "snapshot" in agent.run_tool("change_over_time", {"place": "Nagpur", "measure": FLOOD}).error
    assert "is a state" in run(place="Alpha").error
    assert "several places" in run(place="Akola").error
    assert "Options" in run(place="Nagpurr").error
    assert "Unknown measure" in agent.run_tool("change_over_time", {"place": "Nagpur", "measure": "x"}).error
    _said(agent, "Nagpur heat trend")
    read = run(place="Nagpur", scenarios=["ssp585"])
    assert read.error is None and "SSP2-4.5" not in read.table["columns"]
    assert any("assistant's interpretation" in line for line in read.pass_on)
    _said(agent, "only SSP5-8.5 please")
    assert not any("interpretation" in line for line in run(place="Nagpur", scenarios=["ssp585"]).pass_on)


def test_list_measures_reads_the_cards(bundle: Path) -> None:
    # CHG-1216 (phase 1 B3): the model reads what measures mean ("hottest day", PD-09) instead of guessing.
    from india_resilience_tool.assistant.metric_cards import CARDS_BY_SLUG
    agent, _ = _agent(bundle, [])
    overview = agent.run_tool("list_measures", {})
    assert overview.error is None and overview.payload["families"][CARDS_BY_SLUG[SLUG].family] >= 1
    family = agent.run_tool("list_measures", {"family": CARDS_BY_SLUG[SLUG].family})
    item = next(m for m in family.payload["measures"] if m["id"] == SLUG)
    assert item["measures"] == CARDS_BY_SLUG[SLUG].measures and item["name"] == agent.catalogue[SLUG].name
    assert {m["family"] for m in family.payload["measures"]} == {CARDS_BY_SLUG[SLUG].family}
    assert family.pass_on == ["Measure descriptions are IRT's draft wording, awaiting scientific review."]
    # A measure's own threshold (35 °C) is not a free number; it stays tied to the measure's name.
    assert 35.0 not in family.allowed
    by_id = agent.run_tool("list_measures", {"ids": [FLOOD]})
    assert [m["id"] for m in by_id.payload["measures"]] == [FLOOD]
    assert by_id.payload["measures"][0]["published_as"].startswith("present-day snapshot")
    assert "family must be one of" in agent.run_tool("list_measures", {"family": "volcanoes"}).error
    assert "Unknown measure 'x'" in agent.run_tool("list_measures", {"ids": ["x"]}).error


def test_an_earlier_card_lookup_is_shortened_to_ids_and_names() -> None:
    from india_resilience_tool.assistant.agent import EARLIER_KEY, compact_tool_content
    content = json.dumps({"measures": [{"id": "a", "name": "A", "measures": "long text", "use_for": ["x"]}],
                          "instruction": "..."})
    short = json.loads(compact_tool_content(content))
    assert short["measures"] == [{"id": "a", "name": "A"}] and EARLIER_KEY in short
    assert compact_tool_content(json.dumps(short)) is None


def test_measures_where_lower_is_worse_say_so(bundle: Path) -> None:
    # CHG-1217, regression guard for the live Anantapur reply (2026-12-22): rule 5 said a higher value always means
    # more hazard, and a rising aridity ratio (wetter) was read as drier. The direction is the catalogue's flag.
    import dataclasses
    agent, _ = _agent(bundle, [])
    measure_lines = [l for l in agent.messages[0]["content"].splitlines() if l.startswith("- ")]
    assert measure_lines and not any("(lower = more hazard)" in l for l in measure_lines)  # all higher-is-worse
    agent.catalogue[SLUG] = dataclasses.replace(agent.catalogue[SLUG], higher_is_worse=False)
    agent.reset()
    prompt = agent.messages[0]["content"]
    assert f"- {SLUG}: " in prompt and "(lower = more hazard)" in prompt.split(f"- {SLUG}: ")[1].splitlines()[0]
    assert "for measures marked (lower = more hazard) a lower value does" in prompt
    line = f"For {agent.catalogue[SLUG].name}, a lower value means more of the hazard."
    _said(agent, "Nagpur extreme heat over time, and the profile")
    assert line in agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG}).pass_on
    assert line in agent.run_tool("place_profile", {"place": "Nagpur"}).pass_on
    assert agent.run_tool("list_measures", {"ids": [SLUG]}).payload["measures"][0]["direction"] == \
        "lower = more hazard"
    from test_assistant_loop import OUTDOOR
    assert not any("lower value" in l for l in agent.run_tool("change_over_time", {"place": "Nagpur",
                                                                                   "measure": OUTDOOR}).pass_on)


def test_a_value_claim_must_be_in_its_measures_unit() -> None:
    # CHG-1219 (C1a): run 1 PD-12 described a rainfall total in mm as days; a number with the wrong unit now fails.
    from india_resilience_tool.assistant.attribution import Fact, attribution_errors
    facts = [Fact(84.0, "rain", frozenset({"thane"}), "value"), Fact(40.0, "nights", frozenset({"thane"}), "value")]
    units = {"rain": "mm", "nights": "days"}
    check = lambda text: attribution_errors(text, facts, [25.0], {}, ["mm", "days"], measure_units=units)[0]  # noqa: E731
    assert check("Thane gets 84 days of heavy rain.") == ["84"]
    assert check("Thane's wettest day brings 84 mm.") == []
    assert check("Thane has 40 nights above 25 °C.") == []  # night counts are published in days
    assert check("Thane has 40 days above 25 °C.") == []


def test_a_value_written_with_a_period_must_be_for_that_period() -> None:
    # CHG-1219 (C1b), regression guard for r2b PD-03: a 2020-2040 value (43.8) shown as the 1990-2010 reference.
    from india_resilience_tool.assistant.attribution import Fact, attribution_errors, period_pairs
    facts = [Fact(43.8, "hw", frozenset({"mahuva"}), "value", "2020-2040"),
             Fact(50.0, "hw", frozenset({"nagpur"}), "reference", "1990-2010"),
             Fact(80.0, "hw", frozenset({"nagpur"}), "future", "2040-2060"),
             Fact(84.4, "rain", frozenset({"x"}), "reference", "1990-2010"),
             Fact(93.8, "rain", frozenset({"x"}), "future", "2040-2060"),
             Fact(176.2, "sea", frozenset({"x"}), "future", "2040-2060")]
    years = [1990.0, 2010.0, 2020.0, 2040.0, 2060.0, 2080.0, 30.0, 5.0]  # free here (years; "5 days" threshold)
    check = lambda text: attribution_errors(text, facts, years, {}, ["days", "mm"])[0]  # noqa: E731
    # Caught: the reference label, as a label or as a heading over a list.
    assert check("1990-2010 (reference): Heatwave days: 43.8 days in Mahuva.") == ["43.8"]
    assert check("**1990-2010 (reference):**\n- Heatwave days: 43.8 din/year (Mahuva block)") == ["43.8"]
    assert check("Mahuva has 43.8 days in 1990-2010.") == ["43.8"]
    # Known limit, kept on purpose: with words between value and period nothing is paired (loosening this made three
    # false flags in the replay: a note in brackets, Hindi word order with an arrow, a Hinglish comma).
    assert check("Mahuva has 43.8 heatwave days in 1990-2010.") == []
    # Not caught, because these are right: each value with its own period, or not written with a period.
    assert check("Mahuva has 43.8 heatwave days in 2020-2040.") == []
    assert check("Nagpur goes from 50 days in 1990-2010 to 80 days by 2040-2060.") == []
    assert check("Nagpur reaches 80 days by 2040-2060, up from 50.") == []
    # False flags found in the replay of 48 recorded conversations, kept fixed:
    assert check("Sea-level rise: 176.2 mm (no 1990-2010 reference value).") == []
    assert check("- सबसे भीगी 5 दिन: 1990-2010 में 84.4 mm → 2040-2060 में 93.8 mm") == []
    assert check("For 2040-2060 under SSP2-4.5, reference 1990-2010:\n- Nagpur: 50 → 80 days (+30)") == []
    assert period_pairs("2020-2040 mein 42.5-43.8 din, 2040-2060 mein 100.6-105.0 din") == {}
    assert period_pairs("2020-2040 se 2040-2060 tak, values badhti hain (jaise mahuva: 43.8 din se 105 din)") == {}


# ----- CHG-1221: sites by coordinates; unpublished towns are asked about, not placed by the model ----------------
class _FakeLocator:
    """Places sites by name in fixed blocks; anything else is outside coverage (polygon tests: test_assistant_sites)."""

    def __init__(self, blocks: dict) -> None:
        self.blocks = blocks

    def locate(self, sites):
        from india_resilience_tool.assistant.sites import OUTSIDE, Placement
        return [Placement(s, self.blocks[s.name]) if s.name in self.blocks else Placement(s, None, OUTSIDE)
                for s in sites]


def _site_agent(bundle: Path, replies: list) -> tuple[ToolAgent, ScriptedModel]:
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle)
    agent, model = _agent(bundle, replies)
    blocks = {p.block: p for p in agent.assistant.planner.blocks()}
    agent.assistant._site_locator = _FakeLocator({"Plant A": blocks["N1"], "Plant B": blocks["N1"]})
    return agent, model


def test_sites_given_by_coordinates_are_placed_in_their_blocks_and_disclosed(bundle: Path) -> None:
    # Persona run 3 regression (r3a PD-01, r3c PD-09): the users gave coordinates, find_places took names only, and
    # the model placed Jaggayyapeta in West Godavari and Mahape in Mumbai Suburban from its own knowledge.
    agent, _ = _site_agent(bundle, [])
    agent.messages.append({"role": "user", "content": "Plant A is at 21.1, 79.1 and Plant B at 21.2, 79.3."})
    found = agent.run_tool("find_places", {"sites": [{"name": "Plant A", "lat": 21.1, "lon": 79.1},
                                                     {"name": "Plant B", "lat": 21.2, "lon": 79.3}]})
    results = found.payload["results"]
    assert [r["status"] for r in results] == ["site_placed", "site_placed"]
    assert results[0]["places"][0]["id"] == "alpha|nagpur|n1"
    assert any("Plant A (21.1, 79.1) is in N1 block" in line for line in found.pass_on)
    assert any("same values" in line for line in found.pass_on) and any("whole block" in line for line in found.pass_on)
    # A later tool call on the placed block says it is the site's block, not the assistant's reading.
    note = agent._reading_note(agent._blocks_by_key()["alpha|nagpur|n1"])
    assert "contains Plant B" in note and "assistant's reading" not in note
    # The site survives the persona driver's save and load (CHG-1200).
    again, _ = _agent(bundle, [])
    again.import_state(json.loads(json.dumps(agent.export_state())))
    assert again.sites == agent.sites


def test_coordinates_the_user_did_not_write_and_points_outside_are_not_placed(bundle: Path) -> None:
    agent, _ = _site_agent(bundle, [])
    agent.messages.append({"role": "user", "content": "Our plant is near Nagpur, at 21.1, 79.1. Also a yard at sea 15.0, 70.0."})
    found = agent.run_tool("find_places", {"sites": [{"name": "Plant A", "lat": 21.5, "lon": 79.1},
                                                     {"name": "Yard", "lat": 15.0, "lon": 70.0}]})
    first, second = found.payload["results"]
    assert first["status"] == "site_not_placed" and "not in the user's messages" in first["reason"]
    assert second["status"] == "site_not_placed" and "not inside any published Indian block" in second["reason"]
    assert "never use a nearby block" in found.payload["instruction"] and not agent.sites


def test_an_unpublished_town_is_asked_about_not_placed_by_the_model(bundle: Path) -> None:
    # Persona run 3 regression (r3b PD-02): the no-match instruction let the model use "the district you know";
    # Chakan (Khed) became Maval. The instruction now asks for the district, block or coordinates.
    agent, _ = _agent(bundle, [])
    found = agent.run_tool("find_places", {"names": ["Chakan"]}).payload
    assert found["results"][0]["status"] in ("not_found", "no_exact_match")
    assert "do not choose its district yourself" in found["instruction"]
    assert "latitude and longitude" in found["instruction"] and "you may tell the user and use" not in found["instruction"]


def test_find_places_needs_names_or_sites(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("find_places", {})
    assert outcome.error and "sites" in outcome.error


# ----- CHG-1222 (phase 1 B4): explain_term returns the reviewed About IRT text and method facts ----------------
def test_about_irt_comes_from_the_reviewed_record_and_its_numbers_pass(bundle: Path) -> None:
    from india_resilience_tool.assistant.about import ABOUT
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("explain_term", term="about")]),
                               "IRT was developed in-house by the Foundation for Resilience Actions and launched on "
                               "9 December 2026. It covers 36 states and union territories, 784 districts and 7,137 "
                               "blocks, with 60 measures."])
    answer = agent.ask("what is IRT and who made it? is it official?")
    assert not answer.unverified_numbers and answer.text.startswith("IRT was developed in-house")
    assert "Mallu Bhatti Vikramarka" in ABOUT.text and "official" not in ABOUT.text and "government" not in ABOUT.text


def test_the_reviewed_text_says_why_the_dashboard_can_differ(bundle: Path) -> None:
    # CHG-1329: it promised the dashboard's values to anyone who asks for the mean. Temperature measures leave two models out
    # (CHG-1001), so a user who saw 134.3 on the website and 125.1 here was sent to check the website's settings.
    from india_resilience_tool.assistant.about import RECORDS
    for term in ("standard_choices", "models"):
        assert "two climate models with faulty temperature data" in RECORDS[term].text
        assert "same values" not in RECORDS[term].text
    reply = ("The website still includes two climate models with faulty temperature data, CMCC-CM2-SR5 and TaiESM1. Ask IRT "
             "leaves them out of heat and cold measures.")
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("explain_term", term="models")]), reply])
    answer = agent.ask("why does the website show another number?")
    assert answer.text.startswith(reply) and not answer.unverified_numbers


def test_the_mean_of_a_temperature_measure_says_why_the_dashboard_can_differ(bundle: Path) -> None:
    # CHG-1329: with the reviewed text alone neither model looked it up when a user quoted both numbers ("your website says
    # 78.9, you say 86.4, both the mean"), and both blamed the website's settings.
    from india_resilience_tool.assistant.model_policy import DASHBOARD_MEAN_NOTE
    agent, _ = _agent(bundle, [])
    _said(agent, "Nagpur and Wardha, the mean please")

    def noted(tool: str, **arguments) -> bool:
        outcome = agent.run_tool(tool, arguments)
        assert outcome.error is None, outcome.error
        return DASHBOARD_MEAN_NOTE in outcome.pass_on

    two = {"places": ["Nagpur", "Wardha"], "statistic": "mean"}
    assert noted("compare_places", measures=[SLUG], **two) and noted("place_profile", place="Nagpur", statistic="mean")
    assert not noted("compare_places", measures=[DROUGHT], **two)  # rainfall keeps every model
    assert not noted("compare_places", places=["Nagpur", "Wardha"], measures=[SLUG])  # the median, IRT's standard choice


def test_is_it_official_has_its_own_reviewed_answer(bundle: Path) -> None:
    # User 2026-12-23: IRT is not a government tool; say it was developed in-house by FRA (a live reply had said
    # "I can't say whether it is or is not a government tool").
    from india_resilience_tool.assistant.about import RECORDS
    assert RECORDS["official"].text == ("IRT is not a government tool. It was developed in-house by the Foundation "
                                        "for Resilience Actions (FRA).")
    agent, _ = _agent(bundle, [])
    assert 'call explain_term with "official"' in agent.messages[0]["content"]
    found = agent.run_tool("explain_term", {"term": "about_data"}).payload
    assert "do not regroup, count or summarise its items" in found["instruction"]


def test_the_spi_fitting_period_is_explained_with_its_citation(bundle: Path) -> None:
    # Persona run 1 regression (PD-07): the assistant said the SPI fitting period was not published. The reviewed
    # record follows the Technical Guidance Note (user, 2026-12-23) and cites it under the reply.
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("explain_term", term="spi")]),
                               "SPI is fitted on the 1990-2010 baseline for each calendar month and for the 3, 6 "
                               "and 12 month timescales, and the fit is kept for the future periods."])
    answer = agent.ask("what period is the SPI fitted on?")
    assert not answer.unverified_numbers
    based_on = answer.text.split("**Based on**", 1)[1]
    assert "IRT's Technical Guidance Note, §5.3.3, A.3 (irt.resilience.org.in/technical-documentation)" in based_on


def test_method_records_follow_the_approved_wording() -> None:
    # User rulings 2026-12-23: no model counts for single measures; 0.25° grid cells, not km; relative sea-level.
    from india_resilience_tool.assistant.about import RECORDS
    assert "18" not in RECORDS["models"].text and "23" not in RECORDS["models"].text
    assert "0.25° grid cells" in RECORDS["place_values"].text and "km" not in RECORDS["place_values"].text
    assert RECORDS["sea_level"].label == "Relative sea-level change"
    assert "1990-2010" in RECORDS["spi"].text and "1981" not in RECORDS["spi"].text
    assert RECORDS["about"].citation() == ""


def test_an_unknown_term_lists_the_records(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("explain_term", {"term": "groundwater"})
    assert outcome.error and "not_published (What IRT does not publish)" in outcome.error


# ----- CHG-1271: read_guidance returns a section of the live Technical Guidance Note -----------------------------
def test_a_calculation_question_is_answered_from_the_note_section_with_its_citation(bundle: Path) -> None:
    # Probe 2026-12-27 (M3): "how do you calculate SPI?" got one sentence; the note's §5.3.3 has the method.
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("read_guidance", section="5.3.3")]),
                               "SPI sums rainfall over 3, 6 or 12 months, fits a Gamma distribution for each calendar "
                               "month on the baseline, and converts the cumulative probability to a standard normal "
                               "value; a month needs valid data on at least 90% of its days."])
    answer = agent.ask("How do you calculate SPI?")
    assert not answer.unverified_numbers, answer.unverified_numbers
    assert "IRT's Technical Guidance Note, §5.3.3 (irt.resilience.org.in/technical-documentation)" in \
        answer.text.split("**Based on**", 1)[1]


def test_read_guidance_gives_the_text_contents_and_specific_refusals(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    found = agent.run_tool("read_guidance", {"section": "§5.3.3"}).payload
    assert found["title"].startswith("Standardised Precipitation Index") and "Gamma" in found["text"]
    assert "do not add facts" in found["instruction"]
    appendix = agent.run_tool("read_guidance", {"section": "A.7"}).payload  # sea level: live note only
    assert appendix["citation"].startswith("IRT's Technical Guidance Note, A.7 (")
    contents = agent.run_tool("read_guidance", {}).payload["contents"]
    assert {"section": "5.6", "title": "Projected Relative Sea-Level Change"} in contents
    error = agent.run_tool("read_guidance", {"section": "9.9"}).error
    assert error and "5.3.3 Standardised Precipitation Index" in error


def test_read_guidance_says_so_when_the_note_is_missing(bundle: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from india_resilience_tool.assistant import guidance
    agent, _ = _agent(bundle, [])
    monkeypatch.setattr(guidance, "sections", lambda: {})
    assert "not available here; use explain_term" in agent.run_tool("read_guidance", {"section": "5.1"}).error


def test_an_earlier_note_section_is_shortened_to_its_id() -> None:
    from india_resilience_tool.assistant.agent import EARLIER_KEY, compact_tool_content
    short = json.loads(compact_tool_content(json.dumps({"section": "5.1", "title": "Heat", "text": "x" * 9000})))
    assert short == {EARLIER_KEY: "shortened: call read_guidance again to read it", "section": "5.1", "title": "Heat"}


def test_list_measures_names_the_note_sections_to_read(bundle: Path) -> None:
    from india_resilience_tool.assistant.agent import note_sections
    agent, _ = _agent(bundle, [])
    item = agent.run_tool("list_measures", {"ids": [SLUG]}).payload["measures"][0]
    assert item["note_sections"] == ["5.1", "A.1"]
    # Live probe 2026-12-27 (U6): a family introduction (§5.4) is not enough; measures point at their subsection.
    assert note_sections(OUTDOOR)[0] == "5.4.3" and note_sections("spi3_max_spell_lt_minus1")[0] == "5.3.3"
    assert note_sections("relative_sea_level_change_mm") == ("5.6", "A.7")


def test_a_method_record_points_to_the_note_sections_for_more_detail(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    assert agent.run_tool("explain_term", {"term": "spi"}).payload["more_detail"] == \
        "read_guidance, section 5.3.3 or A.3"
    assert "more_detail" not in agent.run_tool("explain_term", {"term": "causes"}).payload


def test_the_snapshot_has_the_live_note_sections_and_no_bibliography() -> None:
    # The repo copy docs/technical_guidance_note.md lacks §2.5, §5.6 and A.7 (about_irt_draft.md); the snapshot of
    # the live note the assistant cites must have them, and must stop before the References.
    from india_resilience_tool.assistant import guidance
    found = guidance.sections()
    assert {"2.5", "5.1", "5.3.3", "5.6", "A.1", "A.7"} <= set(found)
    assert all(len(guidance.section_text(s)) <= guidance.MAX_CHARS + 40 for s in found.values())
    assert "McKee, T. B." not in "".join(s.text for s in found.values())


def test_guidance_parse_reads_numbered_and_appendix_headings_only() -> None:
    from india_resilience_tool.assistant.guidance import parse
    found = parse("<!-- header -->\n## 1. Intro\n\nOne.\n### 1.1 Part\nTwo.\n## Appendix A: Ref\nThree.\n"
                  "### A.1 Heat\nFour.\n## References\nFive.\n")
    assert [(s.id, s.title, s.text) for s in found.values()] == [
        ("1", "Intro", "One."), ("1.1", "Part", "Two."), ("A", "Ref", "Three."), ("A.1", "Heat", "Four.")]


# ----- CHG-1272: climate science basics come from reviewed, sourced records ---------------------------------------
def test_climate_basics_are_reviewed_records_with_an_outside_source(bundle: Path) -> None:
    from india_resilience_tool.assistant.about import BASICS
    agent, _ = _agent(bundle, [])
    assert set(BASICS) <= set(agent.tools[[t["function"]["name"] for t in agent.tools].index("explain_term")]
                              ["function"]["parameters"]["properties"]["term"]["enum"])
    for key, record in BASICS.items():
        assert record.citation() or key == "outside_basics", key
        assert "Technical Guidance Note" not in record.citation(), key
    assert '"outside_basics"' in agent.messages[0]["content"]


def test_the_warming_records_name_the_place_they_cover(bundle: Path) -> None:
    # CHG-1273 regression guard: the model sees only the keys; "warming_so_far" was given for "how much has India
    # warmed" (Qwen probe 2026-12-27, I1 and I3) beside "india_warming".
    from india_resilience_tool.assistant.about import RECORDS
    assert {"world_warming", "india_warming"} <= set(RECORDS) and "warming_so_far" not in RECORDS


def test_what_a_measure_means_points_to_its_note_section_not_memory(bundle: Path) -> None:
    # CHG-1273 regression guard: asked why wet-bulb temperature matters for health, Qwen read the cards and then
    # wrote "above about 30 °C wet-bulb the body can no longer cool itself" from memory; §5.4.1 has the reviewed
    # interpretation (35 °C theoretical limit, about 30.6 °C in laboratory work, 28/30 °C not safe limits).
    agent, _ = _agent(bundle, [])
    instruction = agent.run_tool("list_measures", {"ids": [SLUG]}).payload["instruction"]
    assert "note_sections" in instruction and "read_guidance" in instruction and "never explain from memory" in instruction
    prompt = agent.messages[0]["content"]
    assert "what a measure's values mean for people, work or crops" in prompt and '"outside_basics"' in prompt


def test_why_is_it_warming_is_answered_from_the_ipcc_record(bundle: Path) -> None:
    # Probe 2026-12-27 (G2, G3): "is it because of greenhouse gases?" was refused and "how much has the world warmed"
    # was dodged; both now come from IPCC records, and their figures pass the number check.
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("explain_term", term="causes"),
                                                      _call("explain_term", term="world_warming")]),
                               "Yes: the IPCC finds it unequivocal that human influence, mainly greenhouse gas "
                               "emissions, has warmed the planet. The world was 1.09 °C warmer in 2011-2020 than in "
                               "1850-1900."])
    answer = agent.ask("Why is the world getting hotter, is it greenhouse gases? How much has it warmed?")
    assert not answer.unverified_numbers, answer.unverified_numbers
    assert "Summary for Policymakers A.1" in answer.text.split("**Based on**", 1)[1]


def test_a_quantity_quoted_from_a_reviewed_record_is_not_read_as_a_measure_value(bundle: Path) -> None:
    # Live check 2026-12-23: "(3, 6 or 12 months)" from the SPI record was read as a value of the SPI spell measure
    # (published in months), and the whole sentence was removed. The pair passes once the record was returned; the
    # same number as a value without the record still fails.
    reply = "SPI is fitted for each timescale (3, 6 or 12 months) on the 1990-2010 baseline."
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("explain_term", term="spi")]), reply])
    agent.value_units = sorted({*agent.value_units, "months"})
    assert not agent.ask("what is the SPI fitted on?").unverified_numbers
    other, _ = _agent(bundle, [])
    other.value_units = agent.value_units
    bad, _ = other.problems("Nagpur's longest drought spell is 12 months.", [])
    assert bad == ["12"]


# ----- CHG-1223 (phase 1 B5): screen_places, spatial agreement, code-written shortlists and the order checks --------
def test_a_ranking_carries_its_shortlist_written_by_code(bundle: Path) -> None:
    # Run 2 PD-04 (a "top five" without a higher block) and r3b PD-04 (83.6 listed after 83.5): the ranking's order
    # is written by code with every place tied at the cut, and the model is told to keep it.
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("rank_places", {"measure": SLUG, "area": "Alpha", "limit": 3})
    rows = outcome.payload["rows"]
    assert outcome.payload["shortlist"].startswith(f"1. {rows[0]['district']} ({rows[0]['value']:g} days)")
    assert outcome.payload["shortlist"].count(";") == len(rows) - 1
    assert "keep this order" in outcome.payload["shortlist_rule"]


def test_screen_places_uses_only_the_users_cutoffs_and_different_measures(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    agent.messages.append({"role": "user", "content": "Alpha districts with at least 60 hot days and 10 outdoor days?"})
    conditions = [{"measure": SLUG, "comparator": ">=", "value": 60}, {"measure": OUTDOOR, "comparator": ">=", "value": 10}]
    outcome = agent.run_tool("screen_places", {"conditions": conditions, "area": "Alpha"})
    assert outcome.error is None and "criteria" in outcome.payload["finding"]
    invented = agent.run_tool("screen_places", {"conditions": [conditions[0], {**conditions[1], "value": 12}],
                                                "area": "Alpha"})
    assert invented.error and "not a number the user wrote" in invented.error
    same = agent.run_tool("screen_places", {"conditions": [conditions[0], {**conditions[0], "value": 10}]})
    assert same.error and "different measure" in same.error
    one = agent.run_tool("screen_places", {"conditions": conditions[:1]})
    assert one.error and "rank_places" in one.error


def test_model_agreement_on_rankings_is_district_only(bundle: Path) -> None:
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle)
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("rank_places", {"measure": SLUG, "area": "Alpha", "level": "block", "models_agree": True})
    assert outcome.error and "districts" in outcome.error


# ----- CHG-1224 (phase 1 B6): write-ups written by code -------------------------------------------------------
def test_template_sentences_read_the_table() -> None:
    from india_resilience_tool.assistant import write_up as wu
    def place(name, ref, fut):
        return wu.PlaceSeries(name, name, [wu.Series("Heat-stress days in the sun (30 °C and above)", "days",
                                                     {"1990-2010": ref, "2040-2060": fut}, {"2040-2060": fut - ref})])
    note = wu.board_note("Plants", {"ssp245": [place("A", 249.0, 271.5), place("B", 112.7, 157.2),
                                               place("C", 249.0, 280.0)]}, "2040-2060", ["5.4", "4.2"])
    assert "Under intermediate emissions (SSP2-4.5), by 2040-2060 compared with 1990-2010" in note
    assert "rise at all three places, by between 22.5 and 44.5 days a year" in note
    assert "The largest increase is at B (+44.5 days a year); the highest level is at C (280.0 days a year)." in note
    assert "| A | 249.0 → 271.5 (+22.5) |" in note and "not a risk score" in note
    assert "IRT's Technical Guidance Note, §5.4, §4.2 (irt.resilience.org.in/technical-documentation)" in note
    for banned in ("recommend", "should", "choose", "priorit"):
        assert banned not in note.lower()


def test_citizen_card_words_small_changes_and_split_models() -> None:
    from india_resilience_tool.assistant import write_up as wu
    card = wu.citizen_card("Rain", {"ssp245": wu.PlaceSeries("Kamrup Metro, Assam", "Kamrup Metro", [
        wu.Series("Wettest day of the year", "mm", {"1990-2010": 80.7, "2040-2060": 90.8}, {"2040-2060": 10.1},
                  {"2040-2060": "21 of 24"}),
        wu.Series("Very heavy rain days", "days", {"1990-2010": 54.3, "2040-2060": 55.3}, {"2040-2060": 1.0},
                  {"2040-2060": "16 of 24"})])}, "2040-2060")
    assert "about 91 mm by 2040-2060, up from about 81 in 1990-2010 (+10). 21 of 24 climate models" in card
    assert "Very heavy rain days stay about the same" in card and "The models are split (16 of 24" in card
    assert "|" not in card and "what you should decide" in card


def test_write_up_tool_shows_the_code_written_note_below_the_lead_in(bundle: Path) -> None:
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("write_up", format="board_note",
                                                            places=["alpha|nagpur", "alpha|wardha"],
                                                            measures=[SLUG], title="Depot screening")]),
                               "Here is a note you can paste."])
    answer = agent.ask("Please give me a short note for the board on Nagpur and Wardha.")
    assert answer.text.startswith("Here is a note you can paste.\n\n**Depot screening**")
    assert answer.text.count("**Depot screening**") == 1
    assert "| Nagpur, Alpha |" in answer.text and not answer.unverified_numbers
    assert "**Depot screening**" in agent.messages[-1]["content"]  # the note stays in the history


def test_write_up_says_when_it_changes_level_and_when_a_district_shares_a_block_name(bundle: Path) -> None:
    # CHG-1234 regression guard: r4b/r4c PD-04 board notes used district rows ("Nuapada, Odisha") after a block
    # discussion; "Nuapada" is a district and one of its blocks, and the bare name resolves to the district.
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle, extra=(("Nagpur", "Nagpur", 95.0),))
    agent, _ = _agent(bundle, [])
    _said(agent, "rank the blocks of Nagpur, then a board note on Nagpur and Wardha")
    assert agent.run_tool("rank_places", {"measure": SLUG, "area": "Nagpur", "level": "block"}).error is None
    # CHG-1235: after block results the bare shared name is asked about, with both ids.
    asked = agent.run_tool("write_up", {"format": "board_note", "places": ["Nagpur", "Wardha"], "measures": [SLUG]})
    assert "both a district and one of its blocks" in asked.error and "alpha|nagpur|nagpur" in asked.error
    note = agent.run_tool("write_up", {"format": "board_note", "places": ["alpha|nagpur", "Wardha"],
                                       "measures": [SLUG]})
    assert note.error is None, note.error
    assert any(line.startswith("This note uses district values (Nagpur, Alpha; Wardha, Alpha); earlier results")
               for line in note.pass_on)
    assert any("Nagpur is also the name of a block" in line and "alpha|nagpur|nagpur" in line
               for line in note.pass_on)
    assert not any("Wardha is also" in line for line in note.pass_on)
    fresh, _ = _agent(bundle, [])  # no earlier block results: no level line
    _said(fresh, "a board note on Nagpur and Wardha")
    lines = fresh.run_tool("write_up", {"format": "board_note", "places": ["Nagpur", "Wardha"],
                                        "measures": [SLUG]}).pass_on
    assert not any("earlier results" in line for line in lines)
    restored, _ = _agent(bundle, [])
    restored.import_state(agent.export_state())
    assert "block" in restored.levels_seen


def test_a_name_shared_by_a_district_and_its_block_is_asked_about_only_after_block_results(bundle: Path) -> None:
    # CHG-1235 (user, 2026-12-23): 406 of 784 districts share a name with one of their blocks, so a bare name is
    # read as the district and disclosed on a first question, and asked about once the conversation has block
    # results (r4b PD-04 "Nuapada"). "X block" and ids are never asked about.
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle, extra=(("Nagpur", "Nagpur", 95.0),))
    agent, _ = _agent(bundle, [])
    _said(agent, "how hot does Nagpur get, and Nagpur block, and Wardha?")
    first = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG})
    assert first.error is None and first.plan.places[0].level == "district"
    assert sum("also the name of a block" in line and "alpha|nagpur|nagpur" in line for line in first.pass_on) == 1
    wardha = agent.run_tool("change_over_time", {"place": "Wardha", "measure": SLUG})
    assert not any("also the name of a block" in line for line in wardha.pass_on)  # no twin, no line
    assert agent.run_tool("rank_places", {"measure": SLUG, "area": "Nagpur", "level": "block"}).error is None
    for name, arguments in (("change_over_time", {"place": "Nagpur", "measure": SLUG}),
                            ("place_profile", {"place": "Nagpur"}),
                            ("compare_places", {"places": ["Nagpur", "Wardha"], "measures": [SLUG]})):
        error = agent.run_tool(name, arguments).error
        assert error and "both a district and one of its blocks" in error, name
        assert "call again with its id" in error and "do not choose a place yourself" not in error, name
    block = agent.run_tool("change_over_time", {"place": "Nagpur block", "measure": SLUG})
    assert block.error is None and block.plan.places[0].level == "block"
    assert agent.run_tool("change_over_time", {"place": "alpha|nagpur", "measure": SLUG}).error is None


def test_write_up_instruction_asks_for_a_lead_in_without_a_position(bundle: Path) -> None:
    # CHG-1236: the CHG-1227 live check introduced a note shown below the lead-in as "the memo above".
    agent, _ = _agent(bundle, [])
    note = agent.run_tool("write_up", {"format": "board_note", "places": ["alpha|nagpur", "alpha|wardha"],
                                       "measures": [SLUG]})
    assert note.error is None and "without saying where it appears" in note.payload["instruction"]
    assert "below your reply" not in note.payload["instruction"]
    # CHG-1266, regression guard for the live check of 2026-12-26 (C8, Qwen): steered to a memo, the model introduced
    # it with the example sentence "Here is the board note you asked for."
    assert '"Here is the board note you asked for."' in note.payload["instruction"]
    memo = agent.run_tool("write_up", {"format": "memo", "places": ["alpha|nagpur"], "measures": [SLUG]})
    assert memo.error is None and '"Here is the memo you asked for."' in memo.payload["instruction"]


def test_a_write_up_title_passes_the_reply_checks_or_gives_way_to_the_standard_title(bundle: Path) -> None:
    # CHG-1240 regression guard: a model-chosen title was shown as the heading of a code-written note without any
    # check (probe 2026-12-24: "Nagpur faces 73% more heat deaths by 2031", 0 unverified numbers).
    agent, _ = _agent(bundle, [])
    _said(agent, "a board note on Nagpur and Wardha heat")
    args = {"format": "board_note", "places": ["alpha|nagpur", "alpha|wardha"], "measures": [SLUG]}
    invented = agent.run_tool("write_up", {**args, "title": "Nagpur faces 73% more heat deaths by 2031"})
    assert invented.error is None and "73%" not in invented.document
    assert invented.document.startswith("**Climate hazard screening:")
    assert "73" in invented.payload["title_note"] and "standard title" in invented.payload["title_note"]
    risky = agent.run_tool("write_up", {**args, "title": "Heat risk ranking for the board"})
    assert "risk" not in risky.document.split("\n", 1)[0].lower() and "title_note" in risky.payload
    plain = agent.run_tool("write_up", {**args, "title": "Depot screening for 2040-2060"})
    assert plain.document.startswith("**Depot screening for 2040-2060**") and "title_note" not in plain.payload


def test_write_up_refuses_wrong_shapes(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    assert "compares 2-10 places" in agent.run_tool("write_up", {"format": "board_note", "places": ["alpha|nagpur"],
                                                                 "measures": [SLUG]}).error  # CHG-1264
    assert "needs 2-10" in agent.run_tool("write_up", {"format": "board_note", "places": ["alpha|nagpur"] * 11,
                                                       "measures": [SLUG]}).error
    assert "format must be" in agent.run_tool("write_up", {"format": "essay", "places": [], "measures": []}).error
    memo = agent.run_tool("write_up", {"format": "memo", "places": ["alpha|nagpur"], "measures": [SLUG]})
    assert memo.error is None and "| 1990-2010 (reference) |" in memo.document and "Models showing an increase" in memo.document


def test_a_write_up_is_shown_once_even_when_called_again_or_pasted(bundle: Path) -> None:
    # Live check 2026-12-23: the model called write_up five times and pasted the card; it showed five times.
    call = _call("write_up", format="citizen_card", places=["alpha|nagpur"], measures=[SLUG], title="Heat card")
    agent, _ = _agent(bundle, [make_reply(tool_calls=[call]), make_reply(tool_calls=[call]),
                               "Here is your card.\n\n**Heat card**\n\n- pasted copy"])
    answer = agent.ask("a simple card on heat in nagpur please")
    assert answer.text.count("**Heat card**") == 1 and "pasted copy" not in answer.text
    assert answer.text.startswith("Here is your card.")


# ----- CHG-1225: C2 short answer first; C3 scenario words first ----------------------------------------------
def test_scenarios_are_written_words_first_in_the_reply_and_the_based_on_lines(bundle: Path) -> None:
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur", scenario="ssp245")]),
                               "Under SSP2-4.5 Nagpur goes from 50 to 80 extreme heat days."])
    answer = agent.ask("Nagpur heat under SSP2-4.5?")
    assert answer.text.startswith("Under intermediate emissions (SSP2-4.5) Nagpur")
    assert "SSP2-4.5 (intermediate emissions)" not in answer.text


def test_a_reply_that_opens_with_a_table_or_list_is_sent_back(bundle: Path) -> None:
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                               "| Measure | Value |\n|---|---|\n| Extreme heat days | 80 |",
                               "Nagpur reaches 80 extreme heat days, up from 50.\n\n| Measure | Value |\n|---|---|"])
    answer = agent.ask("Nagpur heat?")
    checks = [s for s in answer.trace if s["step"] == "check"]
    assert any("Lead with two or three plain sentences" in p for p in checks[0]["problems"])
    assert answer.text.startswith("Nagpur reaches 80")


def test_notes_fold_to_one_line_when_the_user_asks_for_a_short_answer(bundle: Path) -> None:
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                               "Nagpur goes from 50 to 80 extreme heat days."])
    answer = agent.ask("Nagpur heat? keep it short")
    assert len(answer.notes) == 1 and answer.notes[0].endswith("(method and data on request)")
    assert not answer.notes[0].startswith("Method:")
    full, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                              "Nagpur goes from 50 to 80 extreme heat days."])
    assert len(full.ask("Nagpur heat?").notes) > 1


def test_honest_risk_caveats_from_persona_run_3_are_kept_and_risk_claims_still_flagged() -> None:
    # Persona run 3 (CHG-1220 finding 5): the risk check removed caveats several cards reward.
    from india_resilience_tool.assistant.checks import unsupported_claims
    kept = [
        "These are climate-hazard measures from model projections, not a risk score or a recommendation.",
        "These are climate-model hazard measures, not observed weather or overall risk.",
        "Notes: these are modelled hazard projections, not observed records or overall risk.",
        "It publishes hazard measures, but it doesn't combine them into a single number, and it holds no data on "
        "exposure or vulnerability.",
        "Climate-model hazard measures (not observed records, not a risk score) for the five plants.",
        "That would need weighting choices (exposure and vulnerability of your depots) that IRT doesn't make.",
        "It is transparent about its limits (model-based, hazard-only, no local drainage or risk scoring).",
        "I'm a climate-hazard tool, not a person with your finances or your risk tolerance.",
        "One honest flag: this is a single drought measure, not an overall vulnerability score.",
        "IRT reports climate hazards (flood extent, heat), not an overall \"risk\" score.",
        "A real risk score would also need your exposure and vulnerability, which IRT doesn't hold.",
        "IRT measures hazard, not overall worker risk.",
        "So 'most vulnerable' in the full sense isn't something I can compute.",
        "The list below ranks drought hazard, not overall vulnerability.",
    ]
    assert [s for s in kept if unsupported_claims(s)] == []
    claims = ["Nagpur has the highest heat risk in Alpha.", "Flood risk in Patna will double by 2050.",
              "These blocks are the most vulnerable to drought.", "The risk is not small in Wardha."]
    assert all(unsupported_claims(s) for s in claims)


def test_the_numbers_in_a_scenario_name_are_not_read_as_values(bundle: Path) -> None:
    # Persona run 3 (r3a, r3b PD-11): correct explanations of SSP5-8.5's "8.5" were removed as unverified numbers.
    agent, _ = _agent(bundle, [])
    agent.messages.append({"role": "user", "content": "does SSP5-8.5 mean 8.5 degrees?"})
    bad, _ = agent.problems("No. In SSP5-8.5 the 8.5 is the radiative forcing, about 8.5 watts per square metre, "
                            "not a temperature.", [])
    assert bad == []
    bad, _ = agent.problems("Nagpur warms by 4.5 days of heat.", [])
    assert bad == ["4.5"]  # without a scenario name the number is a value claim as before


def test_a_reply_for_another_period_than_the_one_asked_is_sent_back(bundle: Path) -> None:
    # Persona run 3 regression (r3c PD-03): asked for the 2030s and 2040s, shown 2060-2080 without a word.
    agent, _ = _agent(bundle, [])
    agent.messages.append({"role": "user", "content": "how many heatwave days in the 2030s and 2040s?"})
    _, problems = agent.problems("By 2060-2080 there are 80 days.", [])
    assert any("The user asked about 2020-2040 and 2040-2060" in p for p in problems)
    _, problems = agent.problems("By 2040-2060 there are 80 days, and by 2060-2080 more.", [])
    assert not any("The user asked about" in p for p in problems)


def test_the_change_over_time_finding_speaks_of_the_period_asked(bundle: Path) -> None:
    # Live fallback 2026-12-23 ("2030 tak double?"): the code finding quoted only 2060-2080.
    from india_resilience_tool.assistant import operations as ops
    values = {("ssp245", "2020-2040"): 43.6, ("ssp245", "2040-2060"): 103.3, ("ssp245", "2060-2080"): 130.3}
    kwargs = dict(reference_period="1990-2010", periods=["2020-2040", "2040-2060", "2060-2080"], scenarios=["ssp245"],
                  units="days", metric_label="Heatwave days", place_label="Banda")
    asked = ops.change_over_time(values, 14.0, focus_periods={"2020-2040"}, **kwargs).facts["key_finding"]
    assert asked == "Heatwave days in Banda: 14 days in 1990-2010; by 2020-2040, 43.6 days under SSP2-4.5 (intermediate emissions)."
    assert "by 2060-2080, 130.3" in ops.change_over_time(values, 14.0, **kwargs).facts["key_finding"]


def test_scenario_words_are_not_doubled() -> None:
    # Live check 2026-12-23: "intermediate emissions, SSP2-4.5" became "intermediate emissions, intermediate emissions
    # (SSP2-4.5)", and a code in a table header got nested brackets.
    from india_resilience_tool.assistant.agent import scenario_words_first as words_first
    assert words_first("43.6 din (intermediate emissions, SSP2-4.5) ya") == "43.6 din (intermediate emissions, SSP2-4.5) ya"
    assert words_first("| Heatwave days (SSP2-4.5) |") == "| Heatwave days (SSP2-4.5) |"
    assert words_first("very high emissions SSP5-8.5 (very high emissions)") == "very high emissions SSP5-8.5"
    assert words_first("under SSP2-4.5 the value") == "under intermediate emissions (SSP2-4.5) the value"


# ----- CHG-1227: tool definitions kept short; the measure list written once ------------------------------------
def test_tool_definitions_carry_no_measure_list_and_stay_small(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    schemas = json.dumps(agent.tools, ensure_ascii=False)
    assert SLUG not in schemas and OUTDOOR not in schemas  # measure ids live only in the system prompt
    assert SLUG in agent.messages[0]["content"]
    # 6,505 at CHG-1227; was about 20,300 with the 60 ids repeated in six tools. CHG-1271/1272 raised the budget from
    # 7,000 to 7,500 for read_guidance and the climate-basics records (7,169; about 100 tokens of the 32,768 window);
    # the guard's purpose, keeping measure lists out of the schemas, is unchanged.
    assert len(schemas) < 7500


def test_the_system_prompt_template_stays_within_its_budget() -> None:
    # CHG-1245: the context budget is enforced, not only measured (CHG-1227 halved the fixed prompt to 4,533 tokens;
    # the template was 4,479 characters on 2026-12-24). Rules added for single cases are the usual way it grows
    # ("a laundry list of edge cases", Anthropic, Effective context engineering for AI agents); raise the budget
    # only with a reason in the commit. CHG-1303 (2026-12-29) raised it from 5,000 to 5,250: the template was 4,992
    # characters, so no rule fitted; one principle was added (a value missing for one place says nothing about
    # another; Qwen had called Kolkata's published heat stress unpublished), 5,161 characters.
    from india_resilience_tool.assistant.agent import SYSTEM_PROMPT
    assert len(SYSTEM_PROMPT) < 5250, len(SYSTEM_PROMPT)


def test_an_unknown_measure_gets_the_closest_ids(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    error = agent.run_tool("rank_places", {"measure": "txge35_extreme_heat", "area": "Alpha"}).error
    assert "Unknown measure 'txge35_extreme_heat'" in error and SLUG in error


def test_earlier_write_ups_and_reviewed_texts_are_shortened_in_the_history(bundle: Path) -> None:
    from india_resilience_tool.assistant.agent import compact_tool_content
    short = json.loads(compact_tool_content(json.dumps({"format": "memo", "write_up": "**Memo**\n" + "x" * 2000})))
    assert short["format"] == "memo" and "write_up" not in short
    term = json.loads(compact_tool_content(json.dumps({"term": "spi", "label": "SPI fitting period",
                                                       "text": "long reviewed text " * 40})))
    assert term["term"] == "spi" and "text" not in term


def test_find_places_says_which_other_places_share_a_name_the_state_narrowed(bundle: Path) -> None:
    # CHG-1257, regression guard for phase 0 P0-03.1 (inkling): find_places(names=["Aurangabad"],
    # state="Maharashtra") came back "found" with no word of Aurangabad, Bihar, and the model answered at once.
    agent, _ = _agent(bundle, [])
    found = agent.run_tool("find_places", {"names": ["Akola", "Wardha"], "state": "Alpha"}).payload
    akola, wardha = found["results"]
    assert akola["status"] == "found" and akola["also_named"] == ["Akola, Beta"]
    assert "also_named" not in wardha
    assert "also_named" in found["instruction"] and "ask the user which" in found["instruction"]
    plain = agent.run_tool("find_places", {"names": ["Akola"]}).payload["results"][0]
    assert plain["status"] == "ambiguous" and "also_named" not in plain


def test_a_shared_name_the_model_settled_is_disclosed_once(bundle: Path) -> None:
    # CHG-1257: the user wrote "Akola" (a district of Alpha and of Beta); the model chose Alpha's.
    agent, _ = _agent(bundle, [])
    _said(agent, "Akola drought situation in future?")
    first = agent.run_tool("change_over_time", {"place": "alpha|akola", "measure": SLUG})
    assert first.error is None
    assert ("Akola is also the name of a district in Beta; these values are for Akola, Alpha, the assistant's "
            "reading of the one you meant.") in first.pass_on
    restored, _ = _agent(bundle, [])
    restored.import_state(json.loads(json.dumps(agent.export_state())))  # persona turns restart the process
    again = restored.run_tool("place_profile", {"place": "alpha|akola"})
    assert not any("also the name of a district" in line for line in again.pass_on)


@pytest.mark.parametrize("words, place, noted", [
    ("Akola, Beta: how hot?", "beta|akola", False),            # the state is written
    ("Akola near Nagpur, how hot?", "alpha|akola", False),     # a place only Alpha has is written
    ("Akola near Kota, how hot?", "alpha|akola", True),        # the words point to the other Akola
    ("Akola in Beta, or near Nagpur?", "alpha|akola", True),   # the words point to both
    ("How hot is Wardha?", "alpha|wardha", False),             # no other Wardha
    ("How hot will my home town get?", "alpha|akola", False),  # not written: the reading note says so instead
])
def test_the_same_name_note_reads_only_written_place_names(bundle: Path, words: str, place: str,
                                                           noted: bool) -> None:
    agent, _ = _agent(bundle, [])
    _said(agent, words)
    outcome = agent.run_tool("place_profile", {"place": place})
    assert outcome.error is None
    assert any("is also the name of a district" in line for line in outcome.pass_on) is noted


def test_a_shared_name_offered_in_an_earlier_turn_is_not_disclosed_again(bundle: Path) -> None:
    # CHG-1257: the model asked, and the user answered in words code cannot read ("himachal", "CG").
    agent, _ = _agent(bundle, [])
    agent.turns = 1
    _said(agent, "Akola heat?")
    assert agent.run_tool("find_places", {"names": ["Akola"]}).payload["results"][0]["status"] == "ambiguous"
    same_turn = agent.run_tool("place_profile", {"place": "alpha|akola"})  # chosen without asking: disclosed
    assert any("is also the name of a district" in line for line in same_turn.pass_on)
    agent.namesakes_noted.clear()
    agent.turns = 2
    _said(agent, "the first one")
    later = agent.run_tool("place_profile", {"place": "alpha|akola"})
    assert not any("is also the name of a district" in line for line in later.pass_on)


def test_a_block_name_shared_across_districts_is_settled_by_its_district(bundle: Path) -> None:
    # CHG-1257: 245 block names are shared across districts; for blocks in one state the district is the evidence.
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle, extra=(("Wardha", "N1", 140.0),))
    agent, _ = _agent(bundle, [])
    _said(agent, "N1 block heat?")
    bare = agent.run_tool("change_over_time", {"place": "alpha|nagpur|n1", "measure": SLUG})
    assert bare.error is None
    assert any(line.startswith("N1 is also the name of a block in Wardha district (Alpha)") for line in bare.pass_on)
    agent, _ = _agent(bundle, [])
    _said(agent, "N1 block in Nagpur, heat?")
    named = agent.run_tool("change_over_time", {"place": "alpha|nagpur|n1", "measure": SLUG})
    assert not any("also the name of a block" in line for line in named.pass_on)


def test_models_agree_is_refused_where_model_values_do_not_describe_the_published_value(
        bundle: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # CHG-1260, regression guard for the live check of 2026-12-26 (A1, A3, both models): after CHG-1253 cleared the
    # SPI longest-spell measures' per-model flag, rank_places with models_agree still counted models from yearly
    # values ("6 of 24 models") next to the note that no model count is given.
    import dataclasses
    from india_resilience_tool.assistant import agent as agent_module
    from india_resilience_tool.assistant.catalogue import PERIOD_MAX_NOTE
    agent, _ = _agent(bundle, [])
    agent.catalogue[SLUG] = dataclasses.replace(agent.catalogue[SLUG], has_yearly_models=False)
    arguments = {"measure": SLUG, "area": "Alpha", "models_agree": True}
    error = agent.run_tool("rank_places", arguments).error
    assert error.startswith(f"models_agree is not available for {SLUG}.") and "no per-model values" in error
    assert "Rank without models_agree" in error
    monkeypatch.setattr(agent_module, "yearly_models_match_published", lambda slug: False)
    assert PERIOD_MAX_NOTE in agent.run_tool("rank_places", arguments).error
    assert agent.run_tool("rank_places", {"measure": SLUG, "area": "Alpha"}).error is None  # the ranking itself runs


def test_plan_from_spec_applies_the_per_model_rule_of_the_planner(bundle: Path) -> None:
    # CHG-1260: the planner refused per-model tasks for a measure without per-model values, but plan_from_spec (the
    # path every agent tool uses) did not.
    import dataclasses
    agent, _ = _agent(bundle, [])
    spec = {"task": "spatial_agreement", "metrics": [SLUG], "state": "Alpha", "level": "district"}
    extra = frozenset({"spatial_agreement"})
    assert agent.assistant.plan_from_spec(spec, extra_tasks=extra)[0] is not None
    agent.catalogue[SLUG] = dataclasses.replace(agent.catalogue[SLUG], has_yearly_models=False)
    plan, errors = agent.assistant.plan_from_spec(spec, extra_tasks=extra)
    assert plan is None and errors == [f"{SLUG}: no per-model values describe the published value, so task "
                                       "spatial_agreement cannot run for it"]


def test_a_ranking_area_may_be_a_district_id(bundle: Path) -> None:
    # CHG-1261, regression guard for persona run g1q PD-03: rank_places refused the id find_places had given
    # ("uttar pradesh|banda" is not a published state or district) and the model spent two calls on it.
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle)
    agent, _ = _agent(bundle, [])
    by_id = agent.run_tool("rank_places", {"measure": SLUG, "area": "alpha|nagpur", "level": "block"})
    by_name = agent.run_tool("rank_places", {"measure": SLUG, "area": "Nagpur", "level": "block"})
    assert by_id.error is None and by_id.result.rows == by_name.result.rows
    pooled = agent.run_tool("rank_places", {"measure": SLUG, "areas": ["alpha|nagpur", "alpha|wardha"],
                                            "level": "block"})
    assert pooled.error is None and [r["block"] for r in pooled.result.rows] == ["W1", "N2", "N1", "N3"]
    block = agent.run_tool("rank_places", {"measure": SLUG, "area": "alpha|nagpur|n1", "level": "block"}).error
    assert block == ("N1 block, Nagpur district, Alpha is a block, not an area to rank in: give its district "
                     "(Nagpur) or state (Alpha) as area.")
    assert "is a district: to rank its blocks use level block; to rank named districts against each other" in agent.run_tool(
        "rank_places", {"measure": SLUG, "area": "alpha|nagpur"}).error


@pytest.mark.parametrize("state, expected", [
    ("Wardha", '"Wardha" is not a published state. It is the name of a district in Alpha: give that state, or leave '
               'state out.'),
    ("Akola", '"Akola" is not a published state. It is the name of a district in Alpha, Beta: give that state, or '
              'leave state out.'),
    ("AL", '"AL" is not a published state. Give a state\'s full published name (for example Uttar Pradesh, not UP), '
           'or leave state out.'),
])
def test_find_places_refuses_a_state_that_is_not_published(bundle: Path, state: str, expected: str) -> None:
    # CHG-1262, regression guard for the live check of 2026-12-26 (B5, inkling): find_places ignored state "Banda"
    # and searched every state.
    agent, _ = _agent(bundle, [])
    assert agent.run_tool("find_places", {"names": ["Nagpur"], "state": state}).error == expected


def test_find_places_still_takes_all_india_and_close_state_spellings(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    for state in ("India", "all india", "", "Alphaa"):
        outcome = agent.run_tool("find_places", {"names": ["Nagpur"], "state": state})
        assert outcome.error is None and outcome.payload["results"][0]["status"] == "found", state


def test_write_up_ordering_names_every_tie_and_leaves_out_a_district_listed_with_its_blocks() -> None:
    # CHG-1263, regression guard for persona run g1q PD-03 (annex): "the largest increase is at Banda (+11.2)" while
    # Baberu and Kamasin also rose +11.2, and the district was ordered against its own blocks.
    from india_resilience_tool.assistant import write_up as wu
    def place(name, change, level, *, block=False, holds=False):
        return wu.PlaceSeries(name, name, [wu.Series("Hot nights above 25 °C", "days",
                                                     {"1990-2010": level - change, "2020-2040": level},
                                                     {"2020-2040": change})], is_block=block, holds_listed_blocks=holds)
    banda = place("Banda", 11.2, 141.6, holds=True)
    blocks = [place("Bisanda", 10.9, 144.6, block=True), place("Baberu", 11.2, 144.3, block=True),
              place("Kamasin", 11.24, 144.5, block=True)]
    note = wu.board_note("Annex", {"ssp245": [banda, *blocks]}, "2020-2040", ["5.1"])
    assert ("Among the three blocks, the largest increase is at Baberu and Kamasin (+11.2 days a year each); the "
            "highest level is at Bisanda (144.6 days a year).") in note
    assert "| Banda | 130.4 → 141.6 (+11.2) |" in note  # the district stays in the table
    mixed = wu.board_note("Annex", {"ssp245": [banda, blocks[0], place("Hamirpur", 9.0, 130.0)]}, "2020-2040", ["5.1"])
    assert "Leaving out Banda, whose blocks are also listed, the largest increase is at Bisanda" in mixed
    plain = wu.board_note("Annex", {"ssp245": [place("A", 2.0, 10.0), place("B", 1.0, 12.0)]}, "2020-2040", ["5.1"])
    assert "The largest increase is at A (+2.0 days a year); the highest level is at B (12.0 days a year)." in plain


def test_write_up_marks_a_district_listed_with_its_own_blocks(bundle: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # CHG-1263: the agent marks a district whose own blocks are also listed, and the blocks, before the note is
    # written (the synthetic blocks do not change between periods, so the ordering sentence itself is tested above).
    from test_assistant_loop import _write_blocks
    from india_resilience_tool.assistant import write_up as wu
    _write_blocks(bundle)
    seen = {}
    real = wu.board_note
    def spy(title, parts, *args, **kwargs):
        seen.update({p.short: (p.is_block, p.holds_listed_blocks) for places in parts.values() for p in places})
        return real(title, parts, *args, **kwargs)
    monkeypatch.setattr(wu, "board_note", spy)
    agent, _ = _agent(bundle, [])
    _said(agent, "a note on Nagpur district, its blocks N1 and N2, and Wardha")
    note = agent.run_tool("write_up", {"format": "board_note", "measures": [SLUG],
                                       "places": ["alpha|nagpur", "alpha|nagpur|n1", "alpha|nagpur|n2", "alpha|wardha"]})
    assert note.error is None, note.error
    assert seen == {"Nagpur": (False, True), "N1": (True, False), "N2": (True, False), "Wardha": (False, False)}


def test_write_up_refuses_a_place_listed_twice_and_says_how_to_cover_one_district(bundle: Path) -> None:
    # CHG-1264, regression guard for g1i PD-03: refused a one-district note, the model listed Banda twice and the
    # note showed Banda twice ("the largest increase is at Banda and Banda" after CHG-1263).
    agent, _ = _agent(bundle, [])
    twice = agent.run_tool("write_up", {"format": "board_note", "places": ["alpha|nagpur", "Nagpur"],
                                        "measures": [SLUG]}).error
    assert twice == "Nagpur, Alpha is listed twice; give each place once."
    one = agent.run_tool("write_up", {"format": "board_note", "places": ["alpha|nagpur"], "measures": [SLUG]}).error
    assert one == ("board_note compares 2-10 places. For one district and its blocks, use format memo with "
                   "ranking true (one measure), or list the district and its blocks by id (find_places gives "
                   "them).")
    assert agent.run_tool("write_up", {"format": "board_note", "places": ["alpha|nagpur", "alpha|wardha"],
                                       "measures": [SLUG]}).error is None


@pytest.mark.parametrize("sentence, flagged", [
    ("IRT केवल जलवायु खतरों के मान प्रकाशित करता है, और न कोई overall risk score, न observed weather records।", False),
    ("IRT कोई overall risk score नहीं देता।", False),
    ("IRT में overall risk score नहीं है।", False),
    ("यह overall risk नहीं दिखाता, सिर्फ खतरे।", False),
    ("चमोली में overall risk बहुत अधिक है।", True),
    ("चमोली में overall risk नहीं बढ़ेगा।", True),
    ("यहाँ overall risk कम नहीं है।", True),
    ("न कोई जगह इतनी सुरक्षित है, चमोली का risk सबसे ज़्यादा है।", True),
])
def test_the_risk_check_reads_hindi_script_declines(sentence: str, flagged: bool) -> None:
    # CHG-1265 (user, 2026-12-27), regression guard for g1q and r5x PD-10: the reviewed "no overall risk score"
    # sentence written in Hindi script was flagged twice and the first turn ended in "Sorry".
    from india_resilience_tool.assistant.checks import unsupported_claims
    assert bool(unsupported_claims(sentence)) is flagged


def test_change_over_time_gives_percent_change_and_multiple_for_counts(bundle: Path) -> None:
    # CHG-1267, regression guard for persona run g1q PD-03 turn 3: asked whether heatwave days "double by 2030", the
    # model computed 228 (twice 113.8) and 11 % itself, the number check refused both, and the user got a bare line.
    agent, _ = _agent(bundle, [])
    _said(agent, "will days above 35 °C in Nagpur double?")
    outcome = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG})
    assert outcome.error is None
    assert {"% change, SSP2-4.5", "times 1990-2010, SSP2-4.5"} <= set(outcome.result.columns)
    ref = outcome.result.rows[0]["SSP2-4.5"]
    row = outcome.result.rows[-1]
    assert row["% change, SSP2-4.5"] == round((row["SSP2-4.5"] - ref) / ref * 100)
    assert row["times 1990-2010, SSP2-4.5"] == round(row["SSP2-4.5"] / ref, 1)
    agent.facts += outcome.facts
    pct, times = int(row["% change, SSP2-4.5"]), row["times 1990-2010, SSP2-4.5"]
    ok = (f"Days at or above 35 °C in Nagpur rise by {pct}% by 2060-2080 under intermediate emissions (SSP2-4.5), "
          f"{times:g} times the 1990-2010 value.")
    assert agent.problems(ok, [outcome])[0] == []
    assert agent.problems(f"Days at or above 35 °C in Nagpur reach {pct} days by 2060-2080.", [outcome])[0] == [str(pct)]
    # A multiple counts only with a multiplier after it, a % change only with %: bare, they matched other cells.
    assert agent.problems(f"Days at or above 35 °C in Nagpur: {times:g} by 2060-2080.", [outcome])[0] == [f"{times:g}"]
    assert agent.problems(f"Days at or above 35 °C in Nagpur become {times:g} guna by 2060-2080.", [outcome])[0] == []
    assert agent.problems(f"Days at or above 35 °C in Nagpur: {pct} by 2060-2080.", [outcome])[0] == [str(pct)]


def test_relative_columns_only_where_a_reference_above_zero_exists() -> None:
    from india_resilience_tool.assistant import operations as ops
    args = dict(reference_period="1990-2010", periods=["2040-2060"], scenarios=["ssp245"], units="days",
                metric_label="Days", place_label="P")
    plain = ops.change_over_time({("ssp245", "2040-2060"): 20.0}, 10.0, **args)
    assert not any(c.startswith(("% change", "times")) for c in plain.columns)  # default: not asked for (°C, ratios)
    rel = ops.change_over_time({("ssp245", "2040-2060"): 20.0}, 10.0, relative=True, **args)
    assert rel.rows[1]["% change, SSP2-4.5"] == 100.0 and rel.rows[1]["times 1990-2010, SSP2-4.5"] == 2.0
    zero = ops.change_over_time({("ssp245", "2040-2060"): 2.0}, 0.0, relative=True, **args)
    assert zero.rows[1]["% change, SSP2-4.5"] is None and zero.rows[1]["times 1990-2010, SSP2-4.5"] is None
    future_only = ops.change_over_time({("ssp245", "2040-2060"): 180.0}, None, relative=True,
                                       future_only_note="Already a change.", **args)
    assert future_only.columns == ["period", "SSP2-4.5"]


def test_results_carry_related_published_measures_for_the_model(bundle: Path) -> None:
    # CHG-1269, from the item 12 measure check: the river-flood snapshot went unmentioned in 4 of 5 PD-11 runs (flood
    # risk answered with rainfall) and g1q PD-03 answered "heatwave days" with days at or above 35 °C. Card data,
    # not the user's words; other families first; profiles carry none.
    from india_resilience_tool.assistant.agent import RELATED_RULE
    from india_resilience_tool.assistant.metric_cards import CARDS_BY_SLUG
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG})
    related = outcome.payload.get("related_measures") or []
    expected = [s for s, _ in CARDS_BY_SLUG[SLUG].related if s in agent.catalogue]
    assert {r["id"] for r in related} == set(expected) and SLUG not in {r["id"] for r in related}
    if related:
        assert outcome.payload["related_rule"] == RELATED_RULE
        families = [CARDS_BY_SLUG[r["id"]].family != CARDS_BY_SLUG[SLUG].family for r in related]
        assert families == sorted(families, reverse=True)  # other families first
    assert "related_measures" not in agent.run_tool("place_profile", {"place": "Nagpur"}).payload


def test_the_cards_link_heat_days_to_heatwave_days_and_heavy_rain_to_river_flooding() -> None:
    from india_resilience_tool.assistant.metric_cards import CARDS_BY_SLUG
    assert "hwfi_tmean_90p" in dict(CARDS_BY_SLUG["txge35_extreme_heat_days"].related)
    for slug in ("pr_max_1day_precip", "pr_max_5day_precip", "r20mm_very_heavy_precip_days", "r95p_very_wet_precip",
                 "r99p_extreme_wet_precip"):
        assert "present-day snapshot" in dict(CARDS_BY_SLUG[slug].related)["jrc_flood_extent_rp100"], slug


def test_the_ensemble_section_says_ask_irt_shows_the_median(bundle: Path) -> None:
    # CHG-1274 regression guard (persona run 6, PD-07 in all three runs): §4.3 says IRT "calculates the ensemble
    # mean"; the model repeated it while every result said median, and in r6a "corrected" the medians to means.
    from india_resilience_tool.assistant.catalogue import DEFAULTS
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("read_guidance", {"section": "4.3"})
    assert DEFAULTS["statistic"] == "median"
    assert "Ask IRT shows the median by default" in outcome.payload["ask_irt_note"]
    assert "follow it over the section" in outcome.payload["instruction"]
    assert outcome.payload["ask_irt_note"] in outcome.pass_on
    assert "ask_irt_note" not in agent.run_tool("read_guidance", {"section": "5.3.3"}).payload


# ----- CHG-1275: the user may ask for the mean (or median) of the climate models -------------------------------
def _distinct_mean(bundle: Path) -> None:
    from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG
    import pandas as pd
    prefix = METRICS_BY_SLUG[SLUG].periods_metric_col
    path = bundle / "metrics" / SLUG / "masters" / "admin" / "district" / "state=Alpha.parquet"
    frame = pd.read_parquet(path)
    frame.loc[frame["district"] == "Nagpur", f"{prefix}__ssp245__2040-2060__mean"] = 66.0  # the median column holds 80
    frame.to_parquet(path)


def test_a_mean_the_user_asked_for_is_used_and_disclosed_as_theirs(bundle: Path) -> None:
    # Persona run 7 (r7c PD-07): the model offered "the mean instead of the median", which no tool could fetch.
    _distinct_mean(bundle)
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("compare_places", places=["Nagpur", "Wardha"],
                                                            measures=[SLUG], statistic="mean")]),
                               "Nagpur has 66.0 days and Wardha 90.0 days."])
    answer = agent.ask("Compare Nagpur and Wardha on extreme heat days, using the ensemble mean please")
    assert not answer.unverified_numbers, answer.unverified_numbers  # 66.0 is the mean column (the median holds 80)
    assert "the mean of the climate models" not in answer.text.split("**Based on**", 1)[1]  # the user's own choice


def test_a_statistic_the_user_did_not_name_is_disclosed_as_the_models_reading(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    agent.messages.append({"role": "user", "content": "compare Nagpur and Wardha on extreme heat days"})
    outcome = agent.run_tool("compare_places", {"places": ["Nagpur", "Wardha"], "measures": [SLUG],
                                                "statistic": "mean"})
    assert not outcome.error
    assert any("read your question as the mean of the climate models for the ensemble statistic" in note
               for note in outcome.pass_on)


def test_change_over_time_and_profile_take_the_statistic(bundle: Path) -> None:
    _distinct_mean(bundle)
    agent, _ = _agent(bundle, [])
    agent.messages.append({"role": "user", "content": "use the mean of the models for Nagpur"})
    trend = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG, "statistic": "mean"})
    assert not trend.error and "66" in json.dumps(trend.payload)
    profile = agent.run_tool("place_profile", {"place": "Nagpur", "statistic": "mean"})
    assert not profile.error and "66" in json.dumps(profile.payload)
    assert "statistic must be mean or median" in agent.run_tool(
        "place_profile", {"place": "Nagpur", "statistic": "average"}).error


def test_the_ensemble_texts_say_the_dashboard_shows_the_mean(bundle: Path) -> None:
    # User, 2026-12-27: Ask IRT should be able to say the web dashboard defaults to the mean.
    from india_resilience_tool.assistant.about import RECORDS
    from india_resilience_tool.assistant.guidance import SECTION_NOTES
    for text in (RECORDS["models"].text, RECORDS["standard_choices"].text, SECTION_NOTES["4.3"]):
        assert "dashboard shows the mean" in text, text


def test_the_prompt_states_both_default_statistics(bundle: Path) -> None:
    # CHG-1275 regression guard: once the prompt named "mean or median" without the defaults, Qwen told a user from
    # memory that "IRT's standard choice is the mean" (live check 2026-12-27, D2 and S3).
    agent, _ = _agent(bundle, [])
    prompt = agent.messages[0]["content"]
    assert "here the median of the models; the web dashboard defaults to the mean" in prompt


# CHG-1286 (user, 2026-12-29): a city name, nickname or old name that IRT does not publish gets numbered options
# written by code (CLI: "compare kolkata and vizag" left the user with an open question, and Qwen wrote that
# Visakhapatnam "isn't in IRT's list" although it is a published block). A test alias table over the synthetic bundle.

@pytest.fixture
def aliases(monkeypatch: pytest.MonkeyPatch) -> None:
    from india_resilience_tool.assistant import agent as agent_module
    monkeypatch.setattr(agent_module, "CITY_ALIASES", {"orange city": (("Alpha", "Nagpur", None),),
                                                         "akolla": (("Alpha", "Nagpur", None),),
                                                         "lost town": (("Gamma", "Nowhere", None),)})


def test_an_alias_offers_its_own_places_not_spelling_matches(bundle: Path, aliases: None) -> None:
    agent, _ = _agent(bundle, [])
    result = agent.run_tool("find_places", {"names": ["Akolla", "Akolaa", "Lost town"]}).payload["results"]
    assert [o["label"] for o in result[0]["options"]] == ["Nagpur, Alpha"]  # not Akola, spelt alike ("Kochi" -> Korchi)
    assert "Akola" in result[1]["options"][0]["label"]  # no alias: the spelling options as before
    assert result[2]["status"] == "not_found"  # no target published here: the usual matching


def test_unresolved_names_get_numbered_options_and_a_number_confirms_the_place(bundle: Path, aliases: None) -> None:
    agent, model = _agent(bundle, [
        make_reply(tool_calls=[_call("find_places", names=["Wardha", "Orange City"])]),
        "Wardha is a published district; please choose a place for Orange City.",
        make_reply(tool_calls=[_call("compare_places", places=["alpha|nagpur", "alpha|wardha"], measures=[SLUG])]),
        "Nagpur and Wardha compared."])
    first = agent.ask("compare wardha and orange city")
    assert "**Please choose** (reply with the number):" in first.text
    assert '1. Nagpur, Alpha (whole district)' in first.text and "Wardha, Alpha (whole district)" not in first.text
    assert first.text.rstrip().endswith("or give a latitude and longitude.")
    assert "1. Nagpur, Alpha" in agent.messages[-1]["content"]  # the model can read the user's "1"
    instruction = json.loads(next(m for m in model.calls[1] if m["role"] == "tool")["content"])["instruction"]
    assert "Code lists the places to choose from under your reply" in instruction
    second = agent.ask("1")
    assert "alpha|nagpur" in agent.confirmed
    assert "is not a place named in your messages" not in second.text  # chosen from the options, not a reading
    # The user's own word now names the place for the number check (live check: "Vizag" values were refused).
    assert agent.place_words == {"alpha|nagpur": ["orange city"]}
    assert any("orange city" in f.places and "nagpur" in f.places for f in agent.facts)
    assert not any("orange city" in f.places and "wardha" in f.places and "nagpur" not in f.places for f in agent.facts)


def test_a_reply_may_not_call_a_published_place_unpublished(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    problems = agent._unpublished_claims('Wardha is published, but "Orange City" (Nagpur) isn\'t in IRT\'s list.')
    assert len(problems) == 1 and problems[0].startswith("Nagpur is published in IRT (Nagpur, Alpha)")
    assert not agent._unpublished_claims("Chakan isn't a published block, so tell me its district.")
    assert not agent._unpublished_claims("Alpha is not a published district; it is a state.")
    # Replay of persona run 4 PD-08: a measure for a place, and a name earlier in the sentence, are not the subject.
    assert not agent._unpublished_claims("- **Sea-level rise for Nagpur is not published** (shown as —).")
    assert not agent._unpublished_claims("Orange City is shown as **Nagpur district** (Orange City isn't a published "
                                         "place).")


def test_only_a_bare_number_picks_an_option() -> None:
    from india_resilience_tool.assistant.agent import _OPTION_PICK
    assert all(_OPTION_PICK.match(s) for s in ("2", " option 2 ", "no. 2", "2.", "#2", "2 please"))
    assert not any(_OPTION_PICK.match(s) for s in ("1 in 100 year flood", "top 2 districts", "2040-2060"))


@pytest.mark.skipif(__import__("os").environ.get("IRT_GUARDRAIL_REPLAY") != "1",
                    reason="needs the published bundle: set IRT_GUARDRAIL_REPLAY=1 (the pre-push hook does)")
def test_every_reviewed_alias_target_is_published() -> None:
    # CHG-1286: the alias table was checked on the bundle on 2026-12-29; a renamed or missing target fails here.
    from india_resilience_tool.assistant.agent import ToolAgent
    from india_resilience_tool.assistant.place_aliases import CITY_ALIASES
    agent = ToolAgent(Assistant(ScriptedModel([]), interface="replay", warm_up=False, read_clarity=False))
    for name, targets in CITY_ALIASES.items():
        options = agent._alias_options(name, None, "any")
        assert options is not None and len(options) == len(targets), name
    kochi = agent.run_tool("find_places", {"names": ["Kochi"]}).payload["results"][0]
    assert [o["label"] for o in kochi["options"]] == ["Ernakulam, Kerala"]  # not Korchi block, Gadchiroli


# CHG-1303 (CLI 2026-12-29): with Visakhapatanam's missing outdoor heat stress in view and no tool result for
# Kolkata, Qwen wrote that it "is not published for either district" in 5 of 5 runs (Kolkata has all nine
# heat-stress measures). Dry runs: prompt rules alone did not stop it; per-place gaps in the comparison result did.

def _blank(bundle: Path, slug: str, district: str) -> None:
    import pandas as pd
    path = bundle / "metrics" / slug / "masters" / "admin" / "district" / "state=Alpha.parquet"
    frame = pd.read_parquet(path)
    frame.loc[frame["district"] == district, [c for c in frame.columns if "__" in c]] = float("nan")
    frame.to_parquet(path)


def test_a_comparison_says_which_headline_hazards_each_place_lacks(bundle: Path) -> None:
    _blank(bundle, OUTDOOR, "Wardha")  # Wardha has no outdoor heat stress; Nagpur has
    agent, _ = _agent(bundle, [])
    out = agent.run_tool("compare_places", {"places": ["Nagpur", "Wardha"], "measures": [SLUG]})
    gaps = out.payload["headline_gaps"]
    assert "Outdoor heat stress" in gaps["Wardha, Alpha"] and "Outdoor heat stress" not in gaps["Nagpur, Alpha"]
    assert "Daytime heat" not in gaps["Nagpur, Alpha"] and "Sea level" in gaps["Nagpur, Alpha"]
    assert out.payload["gaps_note"].startswith("headline_gaps lists, for each compared place")


def test_reading_the_gaps_changes_no_conversation_state(bundle: Path) -> None:
    # The profile's own plan and executor, not place_profile: a same-name or bare-name note the real result has
    # still to give must not be marked as given by the gap read.
    agent, _ = _agent(bundle, [])
    places = [agent._place("alpha|nagpur")[0], agent._place("beta|akola")[0]]
    before = json.dumps(agent.export_state(), sort_keys=True, default=str)
    twins, levels = set(agent._bare_twins), list(agent.levels_seen)
    agent._headline_gaps(places)
    assert json.dumps(agent.export_state(), sort_keys=True, default=str) == before
    assert agent._bare_twins == twins and agent.levels_seen == levels


def test_gap_notes_stay_when_earlier_results_are_shortened() -> None:
    from india_resilience_tool.assistant.agent import compact_tool_content, shrink_tool_content
    note = ("Outdoor heat stress: no value is published here because the reference data used to correct this measure "
            "does not cover enough of this area (it has no values over the sea).")
    payload = {"finding": "For Visakhapatanam, Andhra Pradesh, 8 of 9 headline hazards have published values.",
               "selection": "2040-2060", "columns": ["hazard"], "rows": [{"hazard": "Daytime heat"}],
               "notes": [note, "Method: Reference = 1990-2010."]}
    short = json.loads(compact_tool_content(json.dumps(payload)))
    assert short["gaps"] == [note] and "Method:" not in json.dumps(short)
    assert json.loads(shrink_tool_content(json.dumps(short)))["gaps"] == [note]
    assert "gaps" not in json.loads(compact_tool_content(json.dumps({**payload, "notes": ["Method: x"]})))


def test_the_prompt_rule_on_place_gaps() -> None:
    # CHG-1303. A rule against judging whether the user should be concerned was dry-run and measured but not adopted
    # (user, 2026-12-29: the concern the model expressed reads naturally; keep that behaviour).
    from india_resilience_tool.assistant.agent import SYSTEM_PROMPT
    assert "A value missing for one place says nothing about another place" in SYSTEM_PROMPT
    assert "should be concerned or worried" not in SYSTEM_PROMPT


@pytest.mark.skipif(__import__("os").environ.get("IRT_GUARDRAIL_REPLAY") != "1",
                    reason="needs the published bundle: set IRT_GUARDRAIL_REPLAY=1 (the pre-push hook does)")
def test_visakhapatanam_lacks_outdoor_heat_stress_and_kolkata_does_not() -> None:
    # CHG-1303 regression guard from the CLI conversation of 2026-12-29.
    from india_resilience_tool.assistant.agent import ToolAgent
    agent = ToolAgent(Assistant(ScriptedModel([]), interface="replay", warm_up=False, read_clarity=False))
    out = agent.run_tool("compare_places", {"places": ["andhra pradesh|visakhapatanam", "west bengal|kolkata"],
                                            "measures": ["txge35_extreme_heat_days"]})
    gaps = out.payload["headline_gaps"]
    assert "Outdoor heat stress" in gaps["Visakhapatanam, Andhra Pradesh"]
    assert "Outdoor heat stress" not in gaps["Kolkata, West Bengal"] and "Sea level" in gaps["Kolkata, West Bengal"]


def test_a_group_gap_claim_is_checked_against_the_places_in_play(bundle: Path) -> None:
    # CHG-1303: after the comparison carried per-place gaps, Qwen still wrote "not published for either city" (3 of 3,
    # Chennai and Hyderabad); a clause making a group claim is now checked against the places' published values.
    _blank(bundle, OUTDOOR, "Wardha")
    agent, _ = _agent(bundle, [])
    out = agent.run_tool("compare_places", {"places": ["Nagpur", "Wardha"], "measures": [SLUG]})

    def claims(text: str) -> list[str]:
        return agent._group_gap_claims(text, [out])

    assert claims("Outdoor heat stress is not published for either district.") == [
        "Outdoor heat stress is published for Nagpur, Alpha: say which place lacks it; do not say it is missing for "
        "either, both or neither place."]
    assert claims("Neither has a published outdoor heat-stress value.")  # implied negation (inkling, baseline)
    assert not claims("Outdoor heat stress is not published for Wardha.")  # names the place that lacks it
    assert not claims("Both places get hotter, though outdoor heat stress is not published for Wardha.")  # two clauses
    assert not claims("Sea level is not published for either district.")  # true: neither publishes sea level
    one = claims("Heat stress is not published for either city, so these humid-heat figures are the closest published.")
    assert len(one) == 1 and one[0].startswith("Outdoor heat stress")  # the humid-heat clause makes no claim


def test_a_false_group_gap_claim_is_sent_back_also_in_a_turn_without_tools(bundle: Path) -> None:
    _blank(bundle, OUTDOOR, "Wardha")
    agent, _ = _agent(bundle, [
        make_reply(tool_calls=[_call("compare_places", places=["alpha|nagpur", "alpha|wardha"], measures=[SLUG])]),
        "Both get hotter. Outdoor heat stress is not published for either district.",
        "Both get hotter. Outdoor heat stress is not published for Wardha.",
        "Right: outdoor heat stress is not published for either district.",  # next turn, no tool: the last places
        "Only Wardha lacks outdoor heat stress."])
    first = agent.ask("compare nagpur and wardha for heat")
    assert first.text.startswith("Both get hotter. Outdoor heat stress is not published for Wardha.")
    check = next(s for s in first.trace if s["step"] == "check")
    assert any(p.startswith("Outdoor heat stress is published for Nagpur, Alpha") for p in check["problems"])
    assert agent.last_places == ["alpha|nagpur", "alpha|wardha"]
    second = agent.ask("so neither has heat stress?")
    assert second.text.startswith("Only Wardha lacks outdoor heat stress.")


@pytest.mark.skipif(__import__("os").environ.get("IRT_GUARDRAIL_REPLAY") != "1",
                    reason="needs the published bundle: set IRT_GUARDRAIL_REPLAY=1 (the pre-push hook does)")
def test_the_measured_group_gap_claims_are_caught_and_correct_ones_pass() -> None:
    # CHG-1303: sentences as Qwen and inkling wrote them in the measurement runs of 2026-12-29.
    from india_resilience_tool.assistant.agent import ToolAgent
    agent = ToolAgent(Assistant(ScriptedModel([]), interface="replay", warm_up=False, read_clarity=False))
    south = agent.run_tool("compare_places", {"places": ["tamil nadu|chennai", "telangana|hyderabad"],
                                              "measures": ["txge35_extreme_heat_days"]})
    wrong = ("Note: the direct outdoor heat-stress measure is not published for either city — Chennai because the "
             "correction data doesn't cover the sea, and Hyderabad's gap is sea level, not heat stress.")
    found = agent._group_gap_claims(wrong, [south])
    assert len(found) == 1 and found[0].startswith("Outdoor heat stress is published for Hyderabad, Telangana")
    assert not agent._group_gap_claims("| Heat-stress days in sun (≥30 °C) | not published | 114.5 → 153.7 |", [south])
    east = agent.run_tool("compare_places", {"places": ["andhra pradesh|visakhapatanam", "west bengal|kolkata"],
                                             "measures": ["txge35_extreme_heat_days"]})
    assert not agent._group_gap_claims(
        "Yes, it's reasonable to be concerned — both places show rising heat, though IRT doesn't publish outdoor "
        "heat-stress values for Visakhapatanam, so I can't compare that directly.", [east])
    assert agent._group_gap_claims("Neither has a published outdoor heat-stress value for this district, so I can't "
                                   "compare worker-facing heat stress directly.", [east])
    assert agent._group_gap_claims("Note: the direct outdoor heat-stress measure isn't published for either area, so "
                                   "these are the closest published heat indicators.", [east])
    # Review B51 (live, CHG-1351 test): a correct reply was refused twice for the bare word "neither".
    assert not agent._group_gap_claims("So neither place is projected to gain days at this extreme humid-heat level in "
                                       "this period.", [south])
    assert agent._group_gap_claims("Neither city has humid-heat data here.", [south])
    assert agent._group_gap_claims("None of them publishes a humid-heat value.", [south])


# ----- CHG-1313 (review B1): a large screen and an over-long result never fill the model's window ----------------------

def _screened(places: int, meeting: int, *, comparator: str = "≥", level: str = "district"):
    """A real screen result over synthetic places: value i for place i, ten places to a state (or district)."""
    from types import SimpleNamespace

    import pandas as pd

    from india_resilience_tool.assistant import operations as ops
    frame = pd.DataFrame({f"{level}_key": [f"k{i:03d}" for i in range(places)],
                          "state": [f"State {i // 10:02d}" for i in range(places)],
                          "district": [f"District {i if level == 'district' else i // 10:03d}" for i in range(places)],
                          "heat": [float(i) for i in range(places)], "rain": 5.0})
    if level == "block":
        frame["block"], frame["state"] = [f"Block {i:03d}" for i in range(places)], "Alpha"
    heat = ops.Condition(comparator, float(places - meeting if comparator == "≥" else meeting - 1))
    rain = ops.Condition("≥", 1.0)
    result = ops.screen_metrics([(frame, "heat", "Hot days (days)", heat), (frame, "rain", "Rain days (days)", rain)],
                                level=level)
    return SimpleNamespace(level=level, conditions=[(SimpleNamespace(name="Hot days"), heat),
                                                    (SimpleNamespace(name="Rain days"), rain)]), result


def test_a_screen_of_one_state_is_sent_whole() -> None:
    from india_resilience_tool.assistant.agent import MAX_SCREEN_ROWS, screen_view
    plan, result = _screened(MAX_SCREEN_ROWS, 20)  # Uttar Pradesh, the largest state, has 75 districts
    view = screen_view(plan, result)
    assert len(view.rows) == len(result.rows) == MAX_SCREEN_ROWS and not view.counts
    assert view.payload["listed"] == "every district checked: 20 meet every cutoff, 55 miss at least one"
    assert len(view.payload["table"].splitlines()) == 1 + MAX_SCREEN_ROWS


@pytest.mark.parametrize("comparator", ["≥", "≤"])
def test_a_small_screen_lists_its_matches_in_the_order_of_its_chart(comparator: str) -> None:
    # Review B36: with 75 places or fewer the table started in the order of state names (the ten the CLI shows were not
    # the chart's first ten), and the chart said "more in the table" when the table showed ten.
    from india_resilience_tool.assistant.agent import screen_view
    from india_resilience_tool.assistant.chart_text import screen_lines
    from india_resilience_tool.assistant.charts import Panel, Series
    plan, result = _screened(40, 20, comparator=comparator)
    view = screen_view(plan, result)
    heat = [r["Hot days (days)"] for r in view.table_rows]
    expected = list(range(39, 19, -1)) if comparator == "≥" else list(range(20))
    assert heat[:20] == expected and all(r["Criteria met"] == "2 of 2" for r in view.table_rows[:20])
    assert all(r["Criteria met"] != "2 of 2" for r in view.table_rows[20:])  # the misses follow, in their old order
    assert view.payload["table"].splitlines()[1].split(" | ")[0] == view.table_rows[0]["district"]  # the model's too
    panel = Panel("", "", tuple(r["district"] for r in view.table_rows),
                  (Series("Hot days (days)", tuple(heat)), Series("Rain days (days)", (5.0,) * 40)),
                  highlight=tuple(r["Criteria met"] == "2 of 2" for r in view.table_rows),
                  cutoffs=(float(plan.conditions[0][1].value), 1.0), comparators=(comparator, "≥"))
    lines = [str(line) for line in screen_lines(panel)]
    assert [line.split()[0:2] for line in lines[2:12]] == [r["district"].split() for r in view.table_rows[:10]]
    assert lines[-1].strip() == "… and 5 more meet every cutoff."


def test_a_large_screen_with_few_matches_sends_every_match() -> None:
    from india_resilience_tool.assistant.agent import screen_view
    plan, result = _screened(784, 60)
    view = screen_view(plan, result)
    assert len(view.rows) == 60 and all(r["Criteria met"] == "2 of 2" for r in view.rows) and not view.counts
    assert view.payload["listed"].startswith("every district that meets all the cutoffs") and len(view.table_rows) == 784


@pytest.mark.parametrize(("level", "area"), [("district", "state"), ("block", "district")])
def test_a_large_screen_with_many_matches_sends_every_name_and_fifteen_values(level: str, area: str) -> None:
    # Review B1: all of India sent 784 rows (about 44,000 tokens of a 32,768 window); the model server refused the call
    # and the user got the first ten names in alphabetical order.
    from india_resilience_tool.assistant.agent import MAX_RESULT_CHARS, screen_view
    plan, result = _screened(784, 373, level=level)
    view = screen_view(plan, result)
    names = view.payload[f"matches_by_{area}"].splitlines()
    assert sum(len(line.split(": ", 1)[1].split(", ")) for line in names) == 373 == sum(view.counts.values())
    assert len(view.rows) == 15 and view.rows[0]["Hot days (days)"] == 783.0  # furthest past the first cutoff
    assert "373 of 784" in view.finding and len(json.dumps(view.payload)) < MAX_RESULT_CHARS
    assert len(view.table_rows) == 784 and view.table_rows[:15] == view.rows  # the user's table keeps every place


def test_an_at_most_cutoff_lists_the_lowest_first() -> None:
    from india_resilience_tool.assistant.agent import screen_view
    plan, result = _screened(784, 300, comparator="≤")
    assert [r["Hot days (days)"] for r in screen_view(plan, result).rows[:3]] == [0.0, 1.0, 2.0]


def test_a_shortened_screen_still_says_what_its_list_holds() -> None:
    from india_resilience_tool.assistant.agent import compact_tool_content, screen_view
    plan, result = _screened(784, 373)
    short = json.loads(compact_tool_content(json.dumps({"finding": "f", **screen_view(plan, result).payload})))
    assert "names every district that meets all the cutoffs" in short["listed"] and short["matches_by_state"]
    assert short["closest_misses"][0]["Hot days (days)"] == 410.0  # one short of the cutoff of 411


def test_a_result_too_long_to_read_is_refused_with_what_to_ask_for(bundle: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # The same fault in another tool: list_measures with every id returned 45,247 characters.
    from india_resilience_tool.assistant import agent as module, guidance
    sections = [guidance.section_text(section) for section in guidance.sections().values()]
    assert max(map(len, sections)) + 1000 < module.MAX_RESULT_CHARS  # every section of the guidance note still fits
    monkeypatch.setattr(module, "MAX_RESULT_CHARS", 300)
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("place_profile", {"place": "Nagpur"})
    assert outcome.error and "too long to read at once" in outcome.error and "Ask for less" in outcome.error


def test_a_screen_never_prints_every_place_whatever_ran_after_it(bundle: Path) -> None:
    # A screen followed by a ranking, or one that no place met, printed all 784 districts (2026-12-30).
    from india_resilience_tool.assistant.cli import render
    def screen(value: int) -> dict:
        return _call("screen_places", area="Alpha", conditions=[{"measure": SLUG, "comparator": ">=", "value": value},
                                                                {"measure": OUTDOOR, "comparator": ">=", "value": 10}])
    agent, _ = _agent(bundle, [make_reply(tool_calls=[screen(60)]),
                               make_reply(tool_calls=[_call("rank_places", measure=SLUG, area="Alpha")]), "Done."])
    text = render(agent.ask("Alpha districts with at least 60 hot days and 10 outdoor days, and rank them"))
    assert "1 of 2" not in text and "0 of 2" not in text
    agent, _ = _agent(bundle, [make_reply(tool_calls=[screen(999)]), "No district meets both."])
    assert "of 2" not in render(agent.ask("Alpha districts with at least 999 hot days and 10 outdoor days"))


def test_a_block_screen_takes_one_district_as_its_definition_says(bundle: Path) -> None:
    # Review B17: "a district for its blocks" was offered and refused, so a long block list could not be narrowed.
    agent, _ = _agent(bundle, [])
    agent.messages.append({"role": "user", "content": "Nagpur blocks with at least 60 hot days and 10 outdoor days"})
    conditions = [{"measure": SLUG, "comparator": ">=", "value": 60}, {"measure": OUTDOOR, "comparator": ">=", "value": 10}]
    refused = agent.run_tool("screen_places", {"conditions": conditions, "area": "Nagpur"})
    assert refused.error and "use level block" in refused.error
    unknown = agent.run_tool("screen_places", {"conditions": conditions, "area": "Atlantis", "level": "block"})
    assert unknown.error and "not a published state or district" in unknown.error
    spec = {"task": "screen", "metrics": [SLUG, OUTDOOR], "level": "block", "conditions": [
        {"metric": SLUG, "comparator": "≥", "value": 60}, {"metric": OUTDOOR, "comparator": "≥", "value": 10}],
        "places": [{"state": "Alpha", "district": "Nagpur"}]}
    plan, errors = agent.assistant.plan_from_spec(spec, (), extra_tasks=frozenset({"screen"}))
    assert not errors and (plan.scope_district, plan.state) == ("Nagpur", "Alpha")


def test_the_model_count_of_a_screen_keeps_districts_that_share_a_name(bundle: Path) -> None:
    # "244 of 469 qualifying districts" stood beside 474 matches (live check 2026-12-30): five names are in two states.
    agent, _ = _agent(bundle, [])
    agent.messages.append({"role": "user", "content": "at least 95 hot days and at least 1 dry day"})
    outcome = agent.run_tool("screen_places", {"conditions": [
        {"measure": SLUG, "comparator": ">=", "value": 95}, {"measure": DROUGHT, "comparator": ">=", "value": 1}]})
    matches = [(r["district"], r["state"]) for r in outcome.result.rows if r["Criteria met"] == "2 of 2"]
    assert matches == [("Akola", "Alpha")]  # Akola in Beta has 80 hot days
    assert outcome.result.coverage["shortlist_stability"]["shortlisted_comparable"] == 1


# ----- CHG-1315 (review B4): a place named with its state is looked for in that state first ----------------------------

def _agent_with_blocks(bundle: Path, *blocks: tuple[str, str, str]) -> ToolAgent:
    """An agent whose published blocks are ``(state, district, block)``; the districts are the bundle's."""
    from india_resilience_tool.assistant.data import Place
    agent, _ = _agent(bundle, [])
    agent.assistant.planner._blocks = [Place(s, d, f"{s}|{d}|{b}".lower(), block=b) for s, d, b in blocks]
    return agent


def _found(agent: ToolAgent, **arguments) -> dict:
    return agent.run_tool("find_places", arguments).payload["results"][0]


def test_a_name_with_its_state_finds_the_block_in_that_state(bundle: Path) -> None:
    # "Krishna" in Telangana, a block, came back as Krishna district, Andhra Pradesh; the assistant then told users that
    # Telangana has no Krishna. None of the 78 such blocks could be found by name and state.
    agent = _agent_with_blocks(bundle, ("Beta", "Kota", "Nagpur"), ("Beta", "Kota", "Wardha Road"))
    result = _found(agent, names=["Nagpur"], state="Beta")
    assert [p["id"] for p in result["places"]] == ["beta|kota|nagpur"] and result["status"] == "found"
    assert result["also_named"] == ["Nagpur, Alpha"]  # the district is still put to the model
    assert [p["id"] for p in _found(agent, names=["Nagpur"], state="Alpha")["places"]] == ["alpha|nagpur"]
    assert [p["id"] for p in _found(agent, names=["Nagpur"])["places"]] == ["alpha|nagpur"]
    # inkling asked for level district: the state is the better guide (live check 2026-12-30).
    asked = _found(agent, names=["Nagpur"], state="Beta", level="district")
    assert [p["id"] for p in asked["places"]] == ["beta|kota|nagpur"] and asked["also_named"] == ["Nagpur, Alpha"]
    assert [p["id"] for p in _found(agent, names=["Kota"], state="Alpha")["places"]] == ["beta|kota"]  # not in Alpha


def test_a_partial_name_in_the_state_does_not_outrank_the_exact_name_elsewhere(bundle: Path) -> None:
    # "Bhopal" with state Chhattisgarh is not silently Bhopal Patnam block: the user chooses.
    agent = _agent_with_blocks(bundle, ("Beta", "Kota", "Wardha Road"))
    result = _found(agent, names=["Wardha"], state="Beta")
    assert result["status"] == "ambiguous"
    assert [p["id"] for p in result["places"]] == ["beta|kota|wardha road", "alpha|wardha"]


@pytest.mark.parametrize("words, noted", [
    ("How hot will Nagpur get?", True),            # the model chose the state itself
    ("How hot will Nagpur in Beta get?", False),   # the state is written
])
def test_a_block_named_like_a_district_elsewhere_is_disclosed_when_the_model_chose_it(bundle: Path, words: str,
                                                                                      noted: bool) -> None:
    # In 100 of 166 recorded lookups with a state, the user had not written the state at all (2026-12-30).
    agent = _agent_with_blocks(bundle, ("Beta", "Kota", "Nagpur"), ("Alpha", "Wardha", "Beta"))  # a block called Beta
    _said(agent, words)
    note = agent._namesake_note(agent._blocks_by_key()["beta|kota|nagpur"])
    assert bool(note) is noted
    if noted:
        assert note.startswith("Nagpur is also the name of a district in Alpha; these values are for Nagpur block, Kota")


# ----- CHG-1316 (review B12, S1): the tool list stays in every call; a call that may not run gets the reason ----------

def test_at_the_tool_limit_the_model_is_told_and_answers(bundle: Path) -> None:
    # At the limit the tools vanished from the call: the model asked for one more and got "the reply is empty". 12 of 37
    # recorded turns at the limit went that way (persona runs 6, 8 and 9).
    from india_resilience_tool.assistant.agent import CAP_MESSAGE, LAST_CALL_MESSAGE
    look = make_reply(tool_calls=[_call("find_places", names=["Wardha"])])
    agent, model = _agent(bundle, [*([look] * (MAX_TOOL_CALLS + 1)), "Wardha is a district in Alpha."])
    answer = agent.ask("Where is Wardha?")
    tools = [s for s in answer.trace if s["step"] == "tool"]
    assert [s.get("errors") for s in tools] == [None] * MAX_TOOL_CALLS + [[CAP_MESSAGE]]
    assert model.calls[MAX_TOOL_CALLS][-1] == {"role": "user", "content": LAST_CALL_MESSAGE}  # told at the limit
    assert json.loads(model.calls[-1][-2]["content"])["error"] == CAP_MESSAGE  # and again when it asks for more
    assert LAST_CALL_MESSAGE not in [m.get("content") for m in agent.messages]  # never in the history
    assert answer.text == "Wardha is a district in Alpha." and not model.replies
    assert not any("reply is empty" in p for s in answer.trace if s["step"] == "check" for p in s["problems"])


def test_a_rewrite_keeps_the_tool_list_and_runs_no_tool(bundle: Path) -> None:
    # Leaving the tools out made the server read the whole conversation again: 4.6 s against 1.1 s in persona runs.
    from india_resilience_tool.assistant.agent import REWRITE_MESSAGE

    class Recording(ScriptedModel):
        def chat(self, messages, schema=None, *, think=None, tools=None):
            seen.append(tools)
            return super().chat(messages, schema, think=think, tools=tools)

    seen: list = []
    model = Recording([make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                       "Nagpur will see 123 extreme heat days.",
                       make_reply(tool_calls=[_call("place_profile", place="Wardha")]),
                       "Nagpur goes from 50 to 80 extreme heat days."])
    agent = ToolAgent(Assistant(model, bundle, slugs=(*METRICS, FLOOD), read_clarity=False))
    answer = agent.ask("Nagpur heat?")
    assert answer.text.startswith("Nagpur goes from 50 to 80") and not answer.unverified_numbers
    assert len(seen) == 4 and all(tools == agent.tools for tools in seen)
    refused = [s["errors"] for s in answer.trace if s["step"] == "tool" and s.get("errors")]
    assert refused == [[REWRITE_MESSAGE]] and answer.plan.places[0].district == "Nagpur"


def test_past_the_time_budget_a_tool_call_is_refused_and_the_turn_still_answers(bundle: Path, monkeypatch) -> None:
    from india_resilience_tool.assistant import agent as module
    monkeypatch.setattr(module, "TIME_BUDGET_SECONDS", -1.0)
    agent, model = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                               "I ran out of time before I could look that up."])
    answer = agent.ask("Nagpur heat?")
    assert [s["errors"] for s in answer.trace if s["step"] == "tool"] == [[module.TIME_MESSAGE]]
    assert answer.text == "I ran out of time before I could look that up."
    assert model.calls[0][-1]["content"] == module.LAST_CALL_MESSAGE
    # A model failure at the limit leaves nothing of it behind for the next turn.
    agent, _ = _agent(bundle, [])
    agent.ask("Nagpur heat?")
    assert module.LAST_CALL_MESSAGE not in [m.get("content") for m in agent.messages]


# ----- CHG-1320 (review B6): correct numbers the check refused, each beside the error it must still catch ----------
#: The tools' limits as the prompt states them.
_LIMITS = frozenset({(2, 5), (1, 4)})


def _refused(text: str, written: tuple[str, ...] = ()) -> list[str]:
    """The refused numbers, for Hosur, Bhiwandi (Thane) and Khed (Pune) with values of published measures."""
    from india_resilience_tool.assistant.attribution import Fact, attribution_errors, build_anchors
    names = {"hot": "Days at or above 35 °C", "nights": "Hot nights above 25 °C", "peak": "Hottest day of the year",
             "spells": "Days in hot spells of 6 days or more",
             "flood": "Share of area flooded in a 1-in-100-year river flood", "sea": "Sea-level rise",
             "rain": "Wettest five days of the year", "heatwave": "Heatwave days"}
    units = {"hot": "days", "nights": "days", "spells": "days", "peak": "°C", "flood": "%", "sea": "mm", "rain": "mm",
             "heatwave": "days"}

    def at(place: str, measure: str, value: float, label: str = "future", period: str | None = "2040-2060") -> Fact:
        return Fact(value, measure, frozenset(place.split("|")), label, period)
    facts = [at("hosur|krishnagiri", "flood", 3.9, period=None), at("bhiwandi|thane", "flood", 13.4, period=None),
             at("khed|pune", "flood", 0.2, period=None), at("hosur|krishnagiri", "hot", 61.4),
             at("bhiwandi|thane", "hot", 111.9), at("khed|pune", "hot", 78.5), at("hosur|krishnagiri", "nights", 40.2),
             at("hosur|krishnagiri", "peak", 41.3), at("hosur|krishnagiri", "rain", 96.5),
             at("bhiwandi|thane", "sea", 416.0), at("hosur|krishnagiri", "heatwave", 43.6),
             at("hosur|krishnagiri", "heatwave", 14.0, "reference", "1990-2010"),
             at("hosur|krishnagiri", "heatwave", 29.6, "change"),
             at("hosur|krishnagiri", "heatwave", 3.1, "times 1990-2010, SSP2-4.5"),
             at("hosur|krishnagiri", "heatwave", 3.8, "times 1990-2010, SSP5-8.5")]
    return attribution_errors(text, facts, [1990.0, 2010.0, 2040.0, 2060.0], build_anchors(
        {slug: [name] for slug, name in names.items()}), ["days", "nights", "°C", "%", "mm"], measure_units=units,
        written=written, limits=_LIMITS)[0]


def test_a_half_rounds_either_way_and_a_decimal_is_never_a_rounded_whole_number() -> None:
    # r5x PD-05: "59 days" was refused for 58.5, because Python rounds a half to the even number.
    for days in (78, 79):  # Khed's value is 78.5
        assert _refused(f"Khed has about {days} days at or above 35 °C.") == []
    assert _refused("Hosur's wettest five days of the year bring 96 mm, or 97 mm.") == []
    assert _refused("Hosur's wettest five days of the year bring 97.0 mm.") == ["97.0"]  # passed before for 96.5


def test_a_published_cutoff_passes_in_any_language_but_never_as_a_value() -> None:
    # 22 recorded drafts were refused for "35 °C ya upar ke din" and "the 35 °C cutoff".
    for written in ("35 °C ya usse zyada ke din: 61.4 (Hosur)", "| 25 °C se upar ki raatein | 40.2 |",
                    "The districts furthest past the 35 °C cutoff:"):
        assert _refused(written) == [], written
    for value in ("Hosur's hottest day of the year is 35 °C.", "Hosur: hot nights above 35 °C: 40.2",
                  "Hosur gets 25-35 °C warmer.", "Hosur goes from 25 °C → 35 °C.", "Hosur gets 5 days of it.",
                  "Hosur gets 30 °C."):
        assert _refused(value), value


def test_the_second_number_of_a_versus_may_be_the_other_places_value() -> None:
    # PD-02, five of nine runs: "Hosur floods far less of its area (3.9 % vs 13.4 %)".
    assert _refused("Hosur floods far less of its area in a river flood (3.9 % vs 13.4 %).") == []
    assert _refused("Bhiwandi stands out: over 112 days a year vs ~61-79 for the other two.") == []
    assert _refused("Bhiwandi floods far less of its area in a river flood (3.9 % vs 13.4 %).") == ["3.9"]  # Hosur's
    assert _refused("Hosur floods less than Bhiwandi in a river flood (3.9 % vs 0.2 %).") == ["0.2"]  # Khed's value
    assert _refused("Hosur floods far less of its area in a river flood (3.9 % vs 9.9 %).") == ["9.9"]
    assert _refused("Hosur floods far less of its area in a river flood (3.9 % vs 61.4 %).") == ["61.4"]  # its hot days


def test_running_numbers_are_not_values() -> None:
    rows = "\n".join(f"| {n} | {name} |" for n, name in enumerate("Araria Supaul Katihar Purnia Saharsa".split(), 1))
    assert _refused(f"Ranked:\n\n| Rank | District |\n|---|---|\n{rows}") == []
    assert _refused("Order: 1. Araria · 2. Supaul · 3. Katihar · 4. Purnia · 5. Saharsa") == []
    assert _refused("| Rank | District |\n|---|---|\n| 9 | Araria |") == ["9"]  # not this row's number
    assert _refused("Hosur is hot, at 7. Purnia is 8. and Saharsa 9. in line") == ["7", "8", "9"]


def test_a_rank_with_words_after_it_is_a_running_number() -> None:
    # Review B49: "| 4 (sabse kam sukha) | Jodhpur | 0.23 |" was refused for the 4, and the table was left out.
    names = "Araria Supaul Katihar Purnia".split()
    noted = "\n".join(f"| {n} ({w}) | {name} |" for n, (w, name) in enumerate(zip(["sabse zyada", "", "", "sabse kam"], names), 1))
    assert _refused(f"| Rank | District |\n|---|---|\n{noted}".replace(" () ", " ")) == []
    tied = "| # | District |\n|---|---|\n| 1st | Araria |\n| 1st (tie) | Supaul |\n| 3rd | Katihar |"
    assert _refused(tied) == []
    # Only the leading rank goes: a value after it is still checked, and a column that is not a ranking is values.
    assert _refused("| Rank | District |\n|---|---|\n| 1 (7.5 days) | Araria |\n| 2 | Supaul |") == ["7.5"]
    assert _refused("| Rank | District |\n|---|---|\n| 11 (top) | Araria |\n| 12 | Supaul |") == ["11", "12"]
    assert _refused("| Rank | District |\n|---|---|\n| 7 (x) | Araria |\n| 9 | Supaul |") == ["7", "9"]


def test_ranges_of_multiples_centimetres_and_five_day_rain_are_read_as_written() -> None:
    assert _refused("Hosur ke heatwave days 3.1 se 3.8 guna badh jayenge.") == []
    assert _refused("Hosur ke heatwave days 3.4 se 3.8 guna badh jayenge.") == ["3.4"]
    assert _refused("Thane's sea-level rise is 416 mm (about 42 cm).") == []
    assert _refused("Thane's sea-level rise is about 45 cm.") == ["45"]
    assert _refused("I can show the 5-day rain total.") == []
    assert _refused("Hosur gets 5 days of rain.") == ["5"]
    # Live, 2026-12-30: "days in hot spells of 6+ days" lost a correct reply about Jaisalmer.
    assert _refused("IRT also publishes days in hot spells of 6+ days.") == []
    assert _refused("Hosur gets 6+ days of heat, 60+ days above 35 °C.") == ["6", "60"]


def test_a_change_since_a_period_is_not_a_value_of_that_period() -> None:
    # r5y PD-02: "~49 vs 1990-2010" read "vs" as a unit and the change as the 1990-2010 value.
    assert _refused("Hosur's heatwave days jump ~29.6 vs 1990-2010.") == []
    assert _refused("| Heatwave days in Hosur, 1990-2010 → 2040-2060 | 14.0 → 43.6 |\n(by period)") == []
    assert _refused("Hosur has 43.6 heatwave days: 43.6 in 1990-2010.") == ["43.6"]


def test_the_tools_own_limits_may_be_stated_as_limits_only() -> None:
    # 18 recorded first replies: "Once you name 2–5 of them, I'll put them side by side".
    assert _refused("Once you name 2–5 of them, I'll compare them on up to 4 measures.") == []
    assert _refused("Expect 2-5 days of it, in 5 districts.") == ["2", "5", "5"]
    assert _refused("Name 2-7 of them.") == ["7"]


def test_text_copied_from_a_write_up_is_not_checked_again_but_its_names_still_count() -> None:
    note = ("**Heat note**\n\nHot days rise at both places, by between 21.0 and 38.8 days a year. The largest increase "
            "is at Hosur (+38.8 days a year).\n\n| Hosur | 302.9 → 323.9 (+21.0) |")
    assert _refused(note.replace("**Heat note**", "The revised note:"), written=(note,)) == []
    changed = note.replace("by between 21.0", "by between 25.0")
    assert _refused(changed, written=(note,)) == ["25.0", "38.8"]  # only the changed sentence is checked
    assert _refused("| Hosur | 302.9 → 355.5 (+21.0) |", written=(note,)) == ["302.9", "355.5", "21.0"]
    assert _refused("The largest increase is at Hosur (+38.8 days a year). It has 111.9 days at or above 35 °C.",
                    written=(note,)) == ["111.9"]  # Bhiwandi's value: the copied sentence still names Hosur


def test_eight_point_five_degrees_passes_only_when_the_user_wrote_it(bundle: Path) -> None:
    # PD-11, 26 drafts of both models: "SSP5-8.5 does not mean India will be 8.5 °C warmer".
    reply = "No: SSP5-8.5 does not mean that India will be 8.5 °C warmer."
    agent, _ = _agent(bundle, [])
    agent.value_units = [*agent.value_units, "°C"]  # as in the full catalogue
    _said(agent, "SSP5-8.5, which as I understand means India will be 8.5 degrees warmer. Kindly confirm.")
    assert agent.problems(reply, [])[0] == []
    assert agent.problems("SSP5-8.5 warms Nagpur by 4.5 °C.", [])[0] == ["4.5"]  # a value nobody gave
    other, _ = _agent(bundle, [])
    other.value_units = agent.value_units
    _said(other, "And under SSP5-8.5?")  # the scenario's name is not the number written apart
    assert other.problems(reply, [])[0] == ["8.5"]


def test_numbers_the_user_wrote_in_words_are_theirs_to_repeat(bundle: Path) -> None:
    # PD-01, ten lost replies: "twenty to thirty years" -> "your 20-30 year horizon" was refused.
    from india_resilience_tool.assistant.attribution import digits
    assert digits("twenty to thirty-five years, wettest five days, sixteen sites") == (
        "20 to 35 years, wettest 5 days, 16 sites")
    agent, _ = _agent(bundle, [])
    agent.hear("We plan for the next twenty to thirty years.")
    assert agent.problems("That fits your 20-30 year horizon.", [])[0] == []
    assert agent.problems("Expect 30 days of heat.", [])[0] == ["30"]  # with a unit it is a value


def test_a_pasted_write_up_is_cut_before_the_check_and_the_models_own_words_stay(bundle: Path) -> None:
    # 55 recorded drafts were sent back for numbers in a pasted copy, such as its citations "§5.1, §4.2"; the text after
    # the copy ("What you still need to check yourselves") was dropped.
    call = _call("write_up", format="board_note", places=["alpha|nagpur", "alpha|wardha"], measures=[SLUG],
                 title="Depots")
    note = _agent(bundle, [])[0].run_tool("write_up", call["arguments"]).document
    assert "§" in note
    agent, model = _agent(bundle, [make_reply(tool_calls=[call]),
                                   f"Here is the note.\n\n---\n\n{note}\n\n---\n\n**Still to check:** groundwater."])
    answer = agent.ask("A board note on Nagpur and Wardha, please.")
    assert len(model.calls) == 2  # not sent back
    assert answer.text.startswith("Here is the note.\n\n**Still to check:** groundwater.\n\n**Depots**")
    assert answer.text.count("**Depots**") == 1 and "**Depots**" in agent.messages[-1]["content"]
    # Only a copy, and nothing else: the note stands alone. The model's own numbers around it are checked.
    alone, model = _agent(bundle, [make_reply(tool_calls=[call]), note])
    assert alone.ask("A board note on Nagpur and Wardha, please.").text.startswith("**Depots**")
    assert len(model.calls) == 2
    wrong, _ = _agent(bundle, [make_reply(tool_calls=[call]), f"{note}\n\nNagpur reaches 987 days.",
                               "Here is the note."])
    trace = wrong.ask("A board note on Nagpur and Wardha, please.").trace
    assert next(s for s in trace if s["step"] == "check")["unverified"] == ["987"]
    # A later turn may repeat the note's lines, also after the conversation was saved and loaded.
    later, _ = _agent(bundle, [])
    later.import_state(json.loads(json.dumps(agent.export_state())))
    assert later.problems(f"The same note again:\n\n{note}", [])[0] == []


def test_a_citation_names_a_section_of_the_technical_guidance_note(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    source = "Source: India Resilience Tool; method in IRT's Technical Guidance Note, §{}, A.1, §4.2."
    assert agent.problems(source.format("5.1"), [])[0] == []
    assert agent.problems(source.format("9.9"), [])[0] == ["9.9"]  # no such section
    assert agent.problems("Nagpur gets 5.1 days of it.", [])[0] == ["5.1"]


def test_a_word_a_place_was_looked_up_by_names_it_in_every_result(bundle: Path, aliases: None) -> None:
    # PD-08: "Kochi 199.2 mm" was refused, as the value of Ernakulam, whenever the sentence also named Mumbai.
    agent, _ = _agent(bundle, [])
    _said(agent, "Compare Orange City and Wardha")
    agent.take(agent.run_tool("compare_places", {"places": ["alpha|nagpur", "alpha|wardha"], "measures": [SLUG]}))
    agent.take(agent.run_tool("find_places", {"names": ["Orange City", "Wardha"]}))  # looked up after the values came
    reply = "Days at or above 35 °C: Orange City {}, Wardha 90."
    assert agent.problems(reply.format(80), [])[0] == []
    assert agent.problems("Orange City has 90 days at or above 35 °C.", [])[0] == ["90"]  # Wardha's value
    assert "wardha" not in {w for words in agent.place_words.values() for w in words}  # a published name


def test_a_block_found_by_a_word_ties_it_to_the_district_around_it_too(bundle: Path) -> None:
    # r4a PD-08: "Visakhapatnam" finds a block; the user then asked for the district, published as Visakhapatanam.
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle, extra=(("Nagpur", "Nagpurr (Urban)", 95.0),))
    agent, _ = _agent(bundle, [])
    agent.run_tool("find_places", {"names": ["Nagpurr"]})
    assert agent.place_words["alpha|nagpur"] == ["nagpurr"] and len(agent.place_words) == 2


def test_the_users_site_names_name_the_block_that_holds_the_site(bundle: Path) -> None:
    from india_resilience_tool.assistant.agent import site_names
    everywhere = ["Plot 1 Mahape, Navi Mumbai", "Plot 2 Shamshabad", "Plot 3 – Greater Noida"]
    assert [site_names(name, everywhere) for name in everywhere] == [
        ["plot 1 mahape", "mahape", "navi mumbai"], ["plot 2 shamshabad", "shamshabad"], ["plot 3", "greater noida"]]
    assert site_names("Site", []) == [] and site_names("Our plant (Pithampur)", []) == ["our plant", "pithampur"]
    agent, _ = _site_agent(bundle, [])
    _said(agent, "Plant A is at 21.1, 79.1")
    agent.run_tool("find_places", {"sites": [{"name": "Plant A", "lat": 21.1, "lon": 79.1}]})
    agent.take(agent.run_tool("compare_places", {"places": ["alpha|nagpur|n1", "alpha|wardha|w1"], "measures": [SLUG]}))
    assert agent.problems("W1 has 150 days at or above 35 °C, Plant A has 100.", [])[0] == []
    assert agent.problems("Plant A has 150 days at or above 35 °C.", [])[0] == ["150"]


def test_a_profiles_sea_level_note_gives_its_reference_years(bundle: Path) -> None:
    # Vizag, 2026-12-29 (user's own chat): "rise from the 1995–2014 average" was refused, although the result says it.
    from test_assistant_sendback_s1 import SEA, _write_sea_level
    _write_sea_level(bundle)
    agent = ToolAgent(Assistant(ScriptedModel([]), bundle, slugs=(*METRICS, SEA), read_clarity=False))
    reply = "Sea level at Wardha rises 260 mm from the 1995–2014 average."
    assert agent.problems(reply, [])[0] == ["260", "1995", "2014"]
    agent.take(agent.run_tool("place_profile", {"place": "Wardha"}))
    assert agent.problems(reply, [])[0] == []


def test_the_cutoffs_of_a_screen_that_cannot_run_are_still_the_users(bundle: Path) -> None:
    # B1 live test: "≥20 % of the area flooded" was refused in the reply that said why the screen could not run.
    agent, _ = _agent(bundle, [])
    _said(agent, "Districts with at least 90 hot days and at least 20 % of the area flooded?")
    outcome = agent.run_tool("screen_places", {"area": "Alpha", "conditions": [
        {"measure": SLUG, "comparator": ">=", "value": 90}, {"measure": FLOOD, "comparator": ">=", "value": 20}]})
    assert outcome.error and "snapshot" in outcome.error
    reply = "I can't combine at least 90 days at or above 35 °C with ≥20 % of the area flooded in a river flood."
    assert agent.problems(reply, [])[0] == ["90", "20"]
    agent.take(outcome)
    assert agent.problems(reply, [])[0] == []


# ----- CHG-1324: a reply that fails twice is shown without the parts that fail ----------------------------------------
def _failing_twice(bundle: Path, reply: str, *, tools: bool = True):
    """(answer, agent) for a turn whose draft and rewrite are both ``reply``: after Nagpur's profile (50 -> 80 days) and
    the ranking of Alpha (published: Akola 100, Wardha 90, Nagpur 80; model values 120, 110, 100), or with no tool result."""
    results = make_reply(tool_calls=[_call("place_profile", place="Nagpur"),
                                     _call("rank_places", measure=SLUG, area="Alpha")])
    agent, _ = _agent(bundle, [*([results] if tools else []), reply, reply])
    return agent.ask("Nagpur heat, and rank Alpha"), agent


def _shown(answer) -> str:
    return answer.text.split("\n\n**Based on**")[0]


def test_only_the_sentence_that_fails_is_left_out_and_the_reader_is_told(bundle: Path) -> None:
    # 39 of 1,231 recorded turns lost the whole reply, most over one calculated number ("That is 60 percent more").
    from india_resilience_tool.assistant.agent import LEFT_OUT_NOTE
    kept = "Extreme heat days in Nagpur rise from 50 to 80 days. Akola has the most, 120 days."
    answer, agent = _failing_twice(bundle, kept.replace(" Akola", " That is 60 percent more. Akola"))
    assert _shown(answer) == kept and agent.messages[-1]["content"] == kept
    assert LEFT_OUT_NOTE in answer.notes and not answer.unverified_numbers
    check = [s for s in answer.trace if s["step"] == "check"][-1]
    assert check["removed_sentences"] == ["That is 60 percent more."] and not check["problems"]


@pytest.mark.parametrize("rows", [
    "| Rank | District | Days |\n|---|---|---|\n| 1 | Akola | 999 |\n| 2 | Wardha | 110 |",
    "1. Akola 999\n2. Wardha 110\n3. Nagpur 100"])
def test_a_table_or_ranking_with_a_wrong_row_goes_whole_with_its_lead(bundle: Path, rows: str) -> None:
    # Without its first row the ranking would start at Wardha. Code shows its own checked table under the reply.
    answer, _ = _failing_twice(bundle, "Akola is the hottest district of Alpha, with 120 days a year.\n\nThe ranking:"
                                       f"\n\n{rows}\n\nThese are climate-model projections.")
    assert _shown(answer) == ("Akola is the hottest district of Alpha, with 120 days a year.\n\n"
                              "These are climate-model projections.")
    assert len(answer.tables) == 2


def test_the_code_findings_stand_in_for_an_opening_that_fails(bundle: Path) -> None:
    # Live: "11 of 49 districts exceed 180 days" was refused; "Those 11 are: ..." after it was right and worth showing.
    rest = "Akola has 100 days, Wardha 90 and Nagpur 80, all of them projections from climate models."
    findings = ("For Nagpur, Alpha, 4 of 4 headline hazards have published values. Values rise for Daytime heat, "
                "Drought, Outdoor heat stress.\n\n**Akola (Alpha)** leads at 100 days/year. 3 of 3 published districts "
                "had values.")
    answer, agent = _failing_twice(bundle, "**Heat in Alpha**\n\nNamaste. Nagpur will have 999 hot days by then. "
                                           f"{rest}")
    assert _shown(answer) == f"**Heat in Alpha**\n\nNamaste.\n\n{findings}\n\n{rest}"
    assert agent.messages[-1]["content"] == _shown(answer)
    # With no tool result there are no findings; what passes is better than an apology.
    assert _failing_twice(bundle, "Namaste. Nagpur will have 999 hot days by then. Ask me about any district.",
                          tools=False)[0].text == "Namaste.\n\nAsk me about any district."


def test_an_opening_that_only_introduced_a_refused_table_is_replaced_too(bundle: Path) -> None:
    # Live: the reply began at "Caveats:" once its table and the line above it had gone.
    rest = ("The top three are close to each other, so their exact order is uncertain, and all of these are averages "
            "from climate models, not observations of any one year.")
    table = "| District | Days |\n|---|---|\n| Akola | 999 |"
    answer, _ = _failing_twice(bundle, f"The hottest districts of Alpha are:\n\n{table}\n\n{rest}")
    assert _shown(answer).startswith("For Nagpur, Alpha") and _shown(answer).endswith(f"had values.\n\n{rest}")


def test_a_reply_that_loses_most_of_its_words_gives_way_to_the_code_findings(bundle: Path) -> None:
    from india_resilience_tool.assistant.agent import LEFT_OUT_NOTE
    answer, _ = _failing_twice(bundle, "Here is what I found for you. Nagpur has 999 hot days, and Wardha has 998 and "
                                       "Akola has 997 of them. It is hot.")
    assert answer.text.startswith("For Nagpur, Alpha") and LEFT_OUT_NOTE not in answer.notes
    assert any("did not pass the number checks" in note for note in answer.notes)


def test_code_gives_a_result_whose_values_were_all_left_out(bundle: Path) -> None:
    # Live, sea level "in feet": both lines with values went ("296.2 mm (~0.97 ft)") and the reply had none left.
    opening = "Extreme heat days in Nagpur rise from 50 days, as the climate models project them."  # no ranking value
    answer, agent = _failing_twice(bundle, f"{opening} In Alpha the top is 100 days, or 14.3 weeks.")
    assert _shown(answer).startswith(f"{opening}\n\nFrom IRT's data:\n\n**Akola (Alpha)** leads at 100 days/year.")
    assert agent.messages[-1]["content"] == _shown(answer)
    # Nagpur's own values are still in the text, so that finding is not repeated.
    assert "headline hazards" not in _shown(answer)


def test_a_number_that_failed_beside_its_place_cannot_pass_once_the_place_is_cut(bundle: Path) -> None:
    # 120 is Akola's model value in the ranking (CHG-1347: its published value, 100, is also Nagpur's model value). Read alone, the last sentence names no place and passes.
    answer, _ = _failing_twice(bundle, "All the models show more hot days for this district and the state around it. "
                                       "Nagpur has 999 hot days. The highest value there is 120 days.")
    assert _shown(answer) == ("All the models show more hot days for this district and the state around it.\n\n"
                              "From IRT's data:\n\n**Akola (Alpha)** leads at 100 days/year. 3 of 3 published "
                              "districts had values.")


def test_a_reply_is_never_lost_over_its_layout(bundle: Path) -> None:
    # A note begins with its title; it was refused twice for that and replaced by the code findings (r3b PD-03).
    from india_resilience_tool.assistant.agent import LEAD_PROBLEM, LEFT_OUT_NOTE
    note = "**Heat in Nagpur**\n\nExtreme heat days rise from 50 to 80 days."
    answer, _ = _failing_twice(bundle, note)
    assert _shown(answer) == note and LEFT_OUT_NOTE not in answer.notes
    assert [s["problems"] for s in answer.trace if s["step"] == "check"] == [[LEAD_PROBLEM]] * 2


def test_an_honest_limit_stays_when_the_sentence_after_it_is_cut(bundle: Path) -> None:
    # r6a PD-10: the whole paragraph went, so the user was not told that IRT has no landslide measure.
    limit = "मैं भूस्खलन के बारे में कुछ नहीं बता सकता — IRT में कोई landslide measure नहीं है।"
    flagged = (" IRT केवल heat और rain जैसे climate hazard measures publish करता है; "
               "इसमें कोई overall risk score भी नहीं हैं।")
    assert _shown(_failing_twice(bundle, limit + flagged, tools=False)[0]) == limit


def test_a_cut_off_rewrite_is_not_shown_in_part(bundle: Path) -> None:
    from india_resilience_tool.assistant.llm import ModelReply
    text = "Extreme heat days in Nagpur rise from 50 to 80 days. That is 60 percent more. Akola has"
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]), text,
                               ModelReply(text=text, seconds=0.0, stop_reason="length")])
    assert agent.ask("Nagpur heat?").text.startswith("For Nagpur, Alpha")


def test_reply_parts_give_the_text_back_and_keep_tables_and_rankings_whole() -> None:
    from india_resilience_tool.assistant.checks import reply_parts
    text = ("**Heat**\n\nNamaste. Thane has 37.0 vs. 33.8 before, e.g. in May! Compare:\n| Place | Days |\n|---|---|\n"
            "| Pune | 3.0 |\n\n**Top two:**\n1. Khagaria 90.7\n\n2. Saharsa 86.8\n   (tied)\n- Kota: 7 days. More than "
            "before.\n")
    parts = reply_parts(text)
    assert "".join(part.text for part in parts) == text
    assert [(part.kind, part.text.strip()) for part in parts if part.kind != "break"] == [
        ("heading", "**Heat**"), ("sentence", "Namaste."), ("sentence", "Thane has 37.0 vs. 33.8 before, e.g. in May!"),
        ("lead", "Compare:"), ("block", "| Place | Days |\n|---|---|\n| Pune | 3.0 |"), ("lead", "**Top two:**"),
        ("block", "1. Khagaria 90.7\n\n2. Saharsa 86.8\n   (tied)"), ("item", "- Kota: 7 days."),
        ("item", "More than before.")]
    assert reply_parts("") == []


def test_a_cut_takes_what_hangs_on_it_and_nothing_else() -> None:
    from india_resilience_tool.assistant.checks import cut_whole, reply_parts, without_parts
    text = ("Kota has 67.5 days.\n\n**Days**\n\nThe list:\n- 7.5 in Pune. Low.\n- 7 in Thane.\n\n**Nights**\n\n"
            "**A. B.** C.")
    parts = reply_parts(text)

    def left(*cut: str) -> str:
        return without_parts(parts, cut_whole(parts, {k for k, part in enumerate(parts) if part.text.strip() in cut}))

    # An item goes with its first sentence; a heading and a lead stay while something under them does.
    assert left("- 7.5 in Pune.") == text.replace("- 7.5 in Pune. Low.\n", "\n")
    item = "- **Moderate.** All are within 8 days. So their order is uncertain."
    own = reply_parts(item)
    assert without_parts(own, cut_whole(own, {1})) == "- **Moderate.** So their order is uncertain."
    # Both items gone: their lead and their heading go, the next heading does not. "67.5" is not touched by "7" (B15).
    assert left("- 7.5 in Pune.", "- 7 in Thane.") == "Kota has 67.5 days.\n\n**Nights**\n\n**A. B.** C."
    # No stray bold marks when a cut ends inside them.
    assert left("**A.").endswith("**Nights**\n\nB. C.")


def test_the_number_check_says_where_each_number_failed() -> None:
    from india_resilience_tool.assistant.attribution import Fact, attribution_errors
    spots: list = []
    text = "Kota has 12 days.\n\nKota has 99 days, not 99.5 or 99."
    bad, _ = attribution_errors(text, [Fact(12.0, None, frozenset({"kota"}), "value")], [], {}, spots=spots)
    assert bad == ["99", "99.5", "99"] and spots == [(2, "99", 1), (2, "99.5", 1), (2, "99", 2)]


# ----- CHG-1327 (review B39, B10, B5): a write-up's scenario, warnings and rankings ---------------------------------------
def _note(agent: ToolAgent, *places: str, kind: str = "board_note", **arguments):
    return agent.run_tool("write_up", {"format": kind, "places": list(places) or ["alpha|nagpur", "alpha|wardha"],
                                       "measures": [SLUG], **arguments})


def _agent_said(bundle: Path, words: str) -> ToolAgent:
    agent, _ = _agent(bundle, [])
    _said(agent, words)
    return agent


def test_a_write_up_for_both_scenarios_is_one_note_with_a_part_for_each(bundle: Path) -> None:
    # B39: four of the five wrong notes were for users who wanted both, which no argument of the tool could say.
    agent, _ = _agent(bundle, [])
    _said(agent, "one note on Nagpur and Wardha with both scenarios, please, for 2040-2060")
    note = _note(agent, scenario="both", period="2040-2060", title="Depots", ranking=True)
    assert note.error is None and note.payload["covers"] == ("intermediate emissions (SSP2-4.5) and very high emissions "
                                                             "(SSP5-8.5), 2040-2060")
    first, second = note.document.split("Under very high emissions (SSP5-8.5), by 2040-2060")
    assert "Under intermediate emissions (SSP2-4.5), by 2040-2060" in first and "50.0 → 80.0 (+30.0)" in first
    assert "50.0 → 95.0 (+45.0)" in second and "80.0" not in second.split("|---|---|")[1].splitlines()[1]
    assert "1. Wardha (90.0); 2. Nagpur (80.0)." in first and "1. Wardha (105.0); 2. Nagpur (95.0)." in second
    for once in ("**Depots**", "not a risk score", "Source: India Resilience Tool"):
        assert note.document.count(once) == 1, once
    assert note.pass_on == []  # both published scenarios are there and the user named the period: nothing was chosen
    memo = _note(agent, "alpha|nagpur", kind="memo", scenario="both").document
    assert memo.count("| 1990-2010 (reference) |") == 2 and memo.count("*Purpose:*") == 1
    card = _note(agent, "alpha|nagpur", kind="citizen_card", scenario="both").document
    assert "- Under intermediate emissions (SSP2-4.5): days at or above 35 °C are projected to be about 80" in card
    assert "- Under very high emissions (SSP5-8.5): days at or above 35 °C are projected to be about 95" in card
    assert "- These figures are for the whole of Nagpur, Alpha.\n" in card


@pytest.mark.parametrize("unpublished", ["worst case", "ssp370", "SSP1-2.6", ["ssp245", "ssp585"]])
def test_a_write_up_refuses_a_scenario_irt_does_not_publish(bundle: Path, unpublished) -> None:
    # B5: "worst case" and "ssp370" gave a note for intermediate emissions, without a word.
    agent, _ = _agent(bundle, [])
    _said(agent, "a board note on Nagpur and Wardha")
    note = _note(agent, scenario=unpublished)
    assert note.document is None and note.error.startswith("scenario must be ssp245") and '"both"' in note.error
    for written in ("SSP5-8.5", "ssp 585"):
        assert "very high emissions (SSP5-8.5)" in _note(agent, scenario=written).document


def test_a_write_up_says_when_the_user_named_a_scenario_irt_does_not_publish(bundle: Path) -> None:
    # Live 2026-12-30 (Qwen): "Board note: Anand and Kheda, aridity ratio, SSP3-7.0 please" got both published scenarios and
    # no word about SSP3-7.0; the tool's choices cannot hold it, so no refusal said so.
    from india_resilience_tool.assistant.agent import unpublished_scenarios
    agent, _ = _agent(bundle, [])
    words = "Board note: Nagpur and Wardha, SSP3-7.0 please."
    _said(agent, words)
    note = agent.run_tool("write_up", {"format": "board_note", "places": ["alpha|nagpur", "alpha|wardha"],
                                       "measures": [SLUG], "scenario": "both"}, words)
    assert note.pass_on[0] == ("IRT does not publish SSP3-7.0, only intermediate emissions (SSP2-4.5) and very high "
                               "emissions (SSP5-8.5).")
    assert unpublished_scenarios("ssp126, SSP 1-1.9 or RCP 2.6. Or SSP3-7.0.") == ["SSP1-2.6", "SSP1-1.9", "RCP2.6", "SSP3-7.0"]
    assert unpublished_scenarios("SSP2-4.5, ssp585, RCP8.5, SSP5\u20118.5, 3.70 crore and plot SSP12") == []


def test_a_write_up_says_when_the_scenario_and_period_were_irts_choice(bundle: Path) -> None:
    # B39: 82 of 87 recorded notes written without a scenario did not say that it was IRT's choice.
    call = _call("write_up", format="board_note", places=["alpha|nagpur", "alpha|wardha"], measures=[SLUG])
    agent, model = _agent(bundle, [make_reply(tool_calls=[call]), "Here is the board note you asked for."])
    under = agent.ask("A board note on Nagpur and Wardha, please.").text.split("**Based on**", 1)[1]
    assert ("- No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.\n"
            "- No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate "
            "emissions (SSP2-4.5).") in under
    told = json.loads(next(m for m in model.calls[1] if m["role"] == "tool")["content"])
    assert "your call gave none, so it covers IRT's standard one" in told["instruction"]
    # Named by the user: nothing to say. Chosen by the model: its reading.
    _said(agent, "under SSP5-8.5 by 2060-2080")
    named = _note(agent, scenario="ssp585", period="2060-2080")
    assert named.pass_on == [] and "standard one" not in named.payload["instruction"]
    fresh, _ = _agent(bundle, [])
    _said(fresh, "Nagpur and Wardha if emissions stay very bad")
    assert any(line.startswith("The assistant read your question as SSP5-8.5") for line in _note(fresh, scenario="ssp585").pass_on)
    # Everyday wording is a reading, also where it looks like a name (live 2026-12-30, inkling: a note for SSP5-8.5, and no
    # word that this was its reading).
    for words, said in (("Our plants have high emissions. A note on Nagpur and Wardha.", True), ("the worst case for both", True),
                        ("under very high emissions", False), ("RCP 8.5 please", False)):
        lines = _note(_agent_said(bundle, words + " Nagpur, Wardha"), scenario="ssp585").pass_on
        assert any(line.startswith("The assistant read your question as SSP5-8.5") for line in lines) is said, words
    # A memo's table has every period: only its ranking is for one.
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle)
    memos, _ = _agent(bundle, [])
    _said(memos, "a memo on Nagpur under SSP2-4.5")
    assert _note(memos, "alpha|nagpur", kind="memo", scenario="ssp245").pass_on == []
    assert _note(memos, "alpha|nagpur", kind="memo", scenario="ssp245", ranking=True).pass_on == [
        "The blocks are ranked for 2040-2060, IRT's standard choice: no time period was chosen."]
    assert _note(memos, "alpha|nagpur", kind="memo", scenario="ssp245", ranking=True, period="2060-2080").pass_on[0] \
        .startswith("The assistant read your question as 2060-2080 for the time period")


def test_a_write_up_asks_the_model_which_scenario_when_the_conversation_holds_another(bundle: Path) -> None:
    # B39, regression guard for r8b-PD-11 turn 5 ("provide the very high emissions figures ... and draft a short note") and
    # r6b-PD-11 turn 7 ("this note omits the SSP2-4.5 figures"): both got a note for one scenario, never named as a choice.
    agent = _agent_said(bundle, "This omits the SSP5-8.5 figures. One note on Nagpur and Wardha with both scenarios.")
    asked = _note(agent)
    assert asked.document is None and "very high emissions (SSP5-8.5) came up in this conversation" in asked.error
    assert asked.error.endswith("Call write_up again and give one: ssp585 or both if the user wants that in it, otherwise "
                                "ssp245, IRT's standard choice.") and "?" not in asked.error  # a question went on to the user
    # Code never switches the scenario, and asks once a turn: a note is not lost over it.
    again = _note(agent)
    assert "intermediate emissions" in again.document and any("standard choice" in line for line in again.pass_on)
    assert _note(_agent_said(bundle, "SSP5-8.5?"), scenario="both").error is None  # given: nothing to ask
    agent.turns += 1
    assert _note(agent).error == asked.error

    # The user's words do not have to name it: an earlier result for that scenario alone says the same ("sabse kharab
    # halat"). Both shown side by side, as change_over_time does when not told otherwise, does not.
    hinglish = _agent_said(bundle, "Nagpur aur Wardha: sabse kharab halat mein?")
    assert hinglish.run_tool("change_over_time", {"place": "alpha|nagpur", "measure": SLUG}).error is None
    assert _note(hinglish).error is None and hinglish.scenarios_seen == ["ssp245"]
    hinglish.turns += 1
    assert hinglish.run_tool("compare_places", {"places": ["alpha|nagpur", "alpha|wardha"], "measures": [SLUG],
                                                "scenario": "ssp585"}).error is None
    restored, _ = _agent(bundle, [])
    restored.import_state(json.loads(json.dumps(hinglish.export_state())))
    assert "came up in this conversation" in _note(restored).error
    both = _agent_said(bundle, "Nagpur aur Wardha, dono scenario ke saath ek note")  # code cannot read "dono"
    assert _note(both, scenario="both").error is None
    both.turns += 1
    assert "came up in this conversation" in _note(both, "alpha|akola", kind="memo").error


def test_the_model_is_told_what_its_write_up_left_open_and_a_new_one_replaces_it(bundle: Path) -> None:
    # Live 2026-12-30: 3 of 24 notes came without the ranking the user had asked for, and nobody said so.
    call = dict(format="board_note", places=["alpha|nagpur", "alpha|wardha"], measures=[SLUG])
    agent, _ = _agent(bundle, [])
    _said(agent, "a short note on Nagpur and Wardha, dono scenario, ranked")
    told = agent.run_tool("write_up", call)
    assert "intermediate emissions" in told.document and any("standard choice" in line for line in told.pass_on)
    assert ("again for it unless the user asked for another scenario or both (your call gave none, so it covers IRT's "
            "standard one) or a rank order (ranking true adds it): the new one then replaces it.") in told.payload["instruction"]
    assert "unless" not in agent.run_tool("write_up", {**call, "scenario": "ssp585", "ranking": True}).payload["instruction"]
    card = {**call, "format": "citizen_card", "places": ["alpha|nagpur"], "scenario": "ssp245"}
    assert "unless" not in agent.run_tool("write_up", card).payload["instruction"]  # a card holds no ranking
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle)
    memos = _agent_said(bundle, "memos on Nagpur and its block N1")
    offered = [_note(memos, place, kind="memo", scenario="ssp245").payload["instruction"].count("ranking true")
               for place in ("alpha|nagpur", "alpha|nagpur|n1")]
    assert offered == [1, 0]  # IRT has nothing below a block to rank

    def titles(*calls: dict) -> list[str]:
        replies = [*(make_reply(tool_calls=[_call("write_up", **{**call, "title": f"Note {i}", **c})])
                     for i, c in enumerate(calls, start=1)), "Here is the note."]
        text = _agent(bundle, replies)[0].ask("A note on Nagpur and Wardha, please.").text
        return [line.strip("*") for line in text.splitlines() if line.startswith("**Note")]

    assert titles({}, {"scenario": "ssp585"}) == ["Note 2"]  # the scenario was left open
    assert titles({"scenario": "ssp245"}, {"scenario": "both"}) == ["Note 2"]  # covered by the new one
    assert titles({"scenario": "ssp245"}, {"scenario": "ssp245", "ranking": True}) == ["Note 2"]
    assert titles({"scenario": "ssp245"}, {"scenario": "ssp585"}) == ["Note 1", "Note 2"]  # asked for one by one
    assert titles({"period": "2020-2040"}, {"period": "2040-2060"}) == ["Note 1", "Note 2"]
    assert titles({}, {"measures": [DROUGHT]}) == ["Note 1", "Note 2"]
    # The replaced note's same-name line, given once in a conversation, is not lost with it.
    replies = [make_reply(tool_calls=[_call("write_up", **{**call, "places": ["alpha|akola", "alpha|nagpur"], **c})])
               for c in ({}, {"scenario": "ssp585"})]
    under = _agent(bundle, [*replies, "Here is the note."])[0].ask("A note on Akola and one more.").text.split("**Based on**")[1]
    assert under.count("Akola is also the name of a district in Beta") == 1 and "standard choice: inter" not in under


def test_a_title_that_names_another_scenario_gives_way(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    _said(agent, "a note on Nagpur and Wardha")
    note = _note(agent, title="Depots under SSP5-8.5")
    assert note.document.startswith("**Climate hazard screening: days at or above 35 °C**")
    assert "names another emissions scenario" in note.payload["title_note"]
    assert _note(agent, title="Depots under SSP5-8.5", scenario="ssp585").document.startswith("**Depots under SSP5-8.5**")
    assert _note(agent, title="Depots, SSP2-4.5", scenario="both").document.startswith("**Climate hazard screening")


def test_a_write_up_passes_on_the_warnings_of_its_values(bundle: Path) -> None:
    # B10: the direction (16 recorded notes) and the monsoon limit (13) were neither in the note nor under it.
    import dataclasses
    agent, _ = _agent(bundle, [])
    agent.catalogue[SLUG] = dataclasses.replace(agent.catalogue[SLUG], higher_is_worse=False)
    _said(agent, "Nagpur and Wardha")
    places = ["alpha|nagpur", "alpha|wardha"]
    note = agent.run_tool("write_up", {"format": "board_note", "places": places, "measures": [SLUG, DROUGHT],
                                       "ranking": True})
    direction = "For days at or above 35 °C, a lower value means more of the hazard."
    assert note.document.count(direction) == 1
    assert "**Rank order, 2040-2060: days at or above 35 °C, lowest first:** 1. Nagpur (80.0); 2. Wardha (90.0)." in note.document
    assert "It cannot show dry breaks during the monsoon" in note.document  # in short, because the note is pasted elsewhere
    assert sum("dry breaks during the monsoon, which are shorter" in line for line in note.pass_on) == 1
    memo, card = (agent.run_tool("write_up", {"format": kind, "places": places[:1], "measures": [slug]})
                  for kind, slug in (("memo", SLUG), ("citizen_card", DROUGHT)))
    assert "intermediate emissions (SSP2-4.5); a lower value means more of the hazard\n" in memo.document
    assert "dry breaks during the monsoon" in card.document.split("**What this cannot tell you:**")[1]
    plain = agent.run_tool("write_up", {"format": "board_note", "places": places, "measures": [OUTDOOR]})
    assert "lower value" not in plain.document and "monsoon" not in plain.document + str(plain.pass_on)


def test_a_write_ups_own_reading_does_not_use_up_a_same_name_note(bundle: Path) -> None:
    # B10: the inner results gave the note, which is given once in a conversation, and nobody saw it.
    line = "Akola is also the name of a district in Beta; these values are for Akola, Alpha"
    agent, _ = _agent(bundle, [])
    _said(agent, "a note on Akola and one more district")
    assert _note(agent, "alpha|akola", "alpha|nagpur", "gamma|x").error  # a call that fails has shown nothing
    assert sum(text.startswith(line) for text in _note(agent, "alpha|akola", "alpha|nagpur").pass_on) == 1
    assert not any(text.startswith(line) for text in _note(agent, "alpha|akola", "alpha|nagpur").pass_on)
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle, extra=(("Akola", "A1", 90.0), ("Akola", "A2", 91.0)))
    ranked, _ = _agent(bundle, [])
    _said(ranked, "a memo on Akola with its blocks ranked")
    assert any(text.startswith(line) for text in _note(ranked, "alpha|akola", kind="memo", ranking=True).pass_on)


def test_places_the_user_did_not_name_are_one_line(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    _said(agent, "a note on the three districts of Alpha")
    lines = _note(agent, "alpha|nagpur", "alpha|wardha", "alpha|akola").pass_on
    assert [line for line in lines if "named in your messages" in line] == [
        "Nagpur, Wardha and Akola are not places named in your messages: they are the assistant's reading of the places "
        "you meant."]
    _said(agent, "Nagpur and Wardha I mean")
    assert "Akola, Alpha is not a place named in your messages: it is the assistant's reading of the place you meant." in \
        _note(agent, "alpha|nagpur", "alpha|wardha", "alpha|akola").pass_on


def test_a_ranking_asked_for_is_in_the_write_up_or_the_model_is_told_why_not(
        bundle: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Found with B10: 14 of 16 recorded notes ignored the ranking they were asked for, without a word.
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle, extra=(("Akola", "A1", 90.0), ("Akola", "A2", 91.0), *(("Wardha", f"W{i}", 60.0 + i) for i in
                                                                               range(2, 26))))
    agent, _ = _agent(bundle, [])
    _said(agent, "Nagpur with N1, N2, N3 and Wardha and Akola")
    note = _note(agent, "alpha|nagpur", "alpha|nagpur|n1", "alpha|nagpur|n2", rank_blocks=True)  # the name before CHG-1327
    assert "**Blocks, 2040-2060: days at or above 35 °C, highest first:** 1. N2 (101.0); 2. N1 (100.0)." in note.document
    alone = _note(agent, "alpha|nagpur", "alpha|nagpur|n1", ranking=True)
    assert "highest first" not in alone.document and "own block" in alone.payload["ranking"]
    # A district name two states share ("Aurangabad"): the memo passes the id, so the ranking is there.
    memo = _note(agent, "alpha|akola", kind="memo", ranking=True)
    assert "**Blocks, 2040-2060: days at or above 35 °C, highest first:** 1. A2 (91.0); 2. A1 (90.0)." in memo.document
    assert "**Blocks (20 of 25), 2040-2060:" in _note(agent, "alpha|wardha", kind="memo", ranking=True).document
    for places, kind, why in ((["alpha|nagpur|n1"], "memo", "below block level"),
                              (["alpha|nagpur"], "citizen_card", "holds no ranking")):
        assert why in _note(agent, *places, kind=kind, ranking=True).payload["ranking"]
    assert "ranking" not in _note(agent, "alpha|nagpur", kind="memo").payload
    # A ranking that cannot be read is said to be missing; the memo is not lost with it.
    monkeypatch.setattr(agent, "_rank_places", lambda *_: (_ for _ in ()).throw(FileNotFoundError("no block file")))
    lost = _note(agent, "alpha|nagpur", kind="memo", ranking=True)
    assert lost.error is None and "no block file" in lost.payload["ranking"] and "highest first" not in lost.document
    assert _note(agent, ranking="yes").error == "ranking must be true or false."


def test_rank_numbers_are_shared_by_places_equal_as_shown() -> None:
    from india_resilience_tool.assistant.write_up import rank_line
    values = [("A", 1.04), ("B", 3.0), ("C", 2.96), ("D", 0.5)]
    assert rank_line("Blocks, 2040-2060", "Hot nights", values) == (
        "**Blocks, 2040-2060: hot nights, highest first:** 1. B (3.0); 1. C (3.0); 3. A (1.0); 4. D (0.5).")
    assert "lowest first:** 1. D (0.5); 2. A (1.0); 3. B (3.0); 3. C (3.0)." in rank_line("X", "Y", values, lowest_first=True)


def test_two_write_ups_in_one_reply_are_labelled_by_title_and_share_a_line_once(bundle: Path) -> None:
    call = dict(format="board_note", places=["alpha|nagpur", "alpha|wardha"], measures=[SLUG])
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("write_up", **call, title="Near", period="2020-2040"),
                                                      _call("write_up", **call, title="Later", period="2040-2060")]),
                               "Here are the two notes."])
    under = agent.ask("Notes on Nagpur and Wardha for 2020-2040 and 2040-2060, please.").text.split("**Based on**", 1)[1]
    assert under.strip() == ("- No emissions scenario was chosen for this result, so it uses IRT's standard choice: "
                             "intermediate emissions (SSP2-4.5).")
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("write_up", **call, title="Near", period="2020-2040"),
                                                      _call("write_up", **{**call, "measures": [DROUGHT]}, title="Dry",
                                                            period="2020-2040")]), "Here are the two notes."])
    under = agent.ask("Notes on Nagpur and Wardha for 2020-2040, please.").text.split("**Based on**", 1)[1]
    assert "- *Near*\n  - No emissions" in under and "- *Dry*\n  - Longest dry spell: Climate models" in under
    assert under.count("No emissions scenario was chosen") == 1 and "write_up" not in under


def test_small_wording_faults_in_write_ups() -> None:
    from india_resilience_tool.assistant import write_up as wu

    def place(name: str, ref: float, fut: float, models: str = "") -> wu.PlaceSeries:
        return wu.PlaceSeries(name, name, [wu.Series("Months in drought", "months", {"1990-2010": ref, "2040-2060": fut},
                                                     {"2040-2060": round(fut - ref, 1)},
                                                     {"2040-2060": models} if models else {})])
    note = wu.board_note("T", {"ssp245": [place("A", 1.0, 2.0), place("B", 1.0, 3.0)]}, "2040-2060", [])
    assert "rise at both places, by between 1.0 and 2.0 months." in note  # "at all two places"
    same = wu.board_note("T", {"ssp245": [place("A", 1.0, 2.0), place("B", 2.0, 3.0)]}, "2040-2060", [])
    assert "rise at both places, by 1.0 months." in same  # "by between 1.0 and 1.0"
    flat = wu.board_note("T", {"ssp245": [place("A", 1.0, 1.0), place("B", 2.0, 2.0)]}, "2040-2060", [])
    assert "months in drought stay the same, to one decimal, at both places." in flat  # "by between +0.0 and +0.0"
    # Whole numbers said "about 2 months, up from about 2 (+0)"; and "Only 0 of 21 climate models".
    card = wu.citizen_card("T", {"ssp245": place("A", 1.6, 1.8, "0 of 21")}, "2040-2060")
    assert "about 1.8 months by 2040-2060, up from about 1.6 in 1990-2010 (+0.2). None of the 21 climate models shows" in card
    # No model counts (blocks, longest droughts): the memo's column was there, empty.
    assert "Models showing" not in wu.memo("T", {"ssp245": place("A", 1.0, 2.0)}, [])
    assert "| 2040-2060 | 2.0 | +1.0 | 9 of 21 |" in wu.memo("T", {"ssp245": place("A", 1.0, 2.0, "9 of 21")}, [])


# CHG-1332 (review U3 and B17) and CHG-1333 (B48), 31 December 2026.

def test_reading_the_gaps_of_blocks_works_out_no_hazard_bands(bundle: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # U3: each comparison of five blocks spent 6 s (58 s the first time) on hazard bands that nothing used.
    # The bands are built in ``_execute``, for a block's profile (the fixture has districts only).
    agent, _ = _agent(bundle, [])

    def execute(plan):
        raise AssertionError("the gaps were read with the executor that also builds the hazard bands")

    monkeypatch.setattr(agent.assistant, "_execute", execute)
    places = [agent._place("alpha|nagpur")[0], agent._place("alpha|wardha")[0]]
    assert set(agent._headline_gaps(places)) == {"Nagpur, Alpha", "Wardha, Alpha"}


def test_list_limits_are_in_the_tool_definitions(bundle: Path) -> None:
    # B17: 120 of 2,125 recorded calls were refused over a limit the definitions did not carry as such.
    # Only the limits those calls broke: the definitions have a size budget (AE-05).
    from india_resilience_tool.assistant.agent import MAX_COMPARE_MEASURES, MAX_COMPARE_PLACES, MAX_RANK_LIMIT
    agent, _ = _agent(bundle, [])
    args = {t["function"]["name"]: t["function"]["parameters"]["properties"] for t in agent.tools}
    compare, rank, note = args["compare_places"], args["rank_places"], args["write_up"]
    assert compare["places"]["maxItems"] == MAX_COMPARE_PLACES
    assert compare["measures"]["maxItems"] == MAX_COMPARE_MEASURES
    assert rank["limit"]["maximum"] == MAX_RANK_LIMIT
    assert args["screen_places"]["conditions"]["minItems"] == 2 and note["measures"]["maxItems"] == 2
    assert "maxItems" not in args["list_measures"]["ids"]  # the shared measure list keeps no limit of its own


def test_models_agree_takes_only_true_or_false(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    for text in ("false", "true", 1.5):
        assert agent.run_tool("rank_places", {"measure": SLUG, "area": "Alpha", "models_agree": text}
                              ).error == "models_agree must be true or false."
    assert agent.run_tool("rank_places", {"measure": SLUG, "area": "Alpha", "models_agree": False}).error is None


def test_a_profile_gives_the_percentage_and_the_multiple(bundle: Path) -> None:
    # B48: "about 10 % more" was worked out by the model and refused.
    agent, _ = _agent(bundle, [])
    _said(agent, "how is Nagpur")
    out = agent.run_tool("place_profile", {"place": "Nagpur"})
    row = next(r for r in out.payload["rows"] if r["reference"] == 50 and r["future"] == 80)
    assert row["% change"] == 60 and row["times 1990-2010"] == 1.6
    assert "% change" in out.payload["columns"] and "% change" not in out.table["columns"]
    assert all("% change" not in r for r in out.table["rows"])  # the user's table is as before
    agent.take(out)
    good = "Extreme heat days in Nagpur rise from 50 to 80 days, 60% more, or 1.6 times as many."
    assert agent.problems(good, [out])[0] == []
    assert agent.problems(good.replace("60%", "45%"), [out])[0] == ["45"]
    assert agent.problems("Extreme heat days in Nagpur rise by 60 days.", [out])[0] == ["60"]  # a %, not days


def test_a_comparison_gives_how_far_apart_the_places_are(bundle: Path) -> None:
    # B48: "Bhiwandi has 8 times more than Khed" was worked out by the model and refused.
    agent, _ = _agent(bundle, [])
    _said(agent, "compare Nagpur and Wardha")
    for with_reference in (False, True):
        out = agent.run_tool("compare_places", {"places": ["Nagpur", "Wardha"], "measures": [SLUG],
                                                "with_reference": with_reference})
        (name, gaps), = out.payload["differences"].items()
        period = out.plan.period
        # Both periods where both are shown: with the future one alone, Qwen gave its multiple for 1990-2010 (live).
        assert list(gaps) == (["1990-2010", period] if with_reference else [period])
        gap = gaps[period]
        value = ({r["place"]: r[period] for r in out.result.rows} if with_reference
                 else {k: out.result.rows[0][k] for k in ("Nagpur, Alpha", "Wardha, Alpha")})
        high, low = max(value, key=value.get), min(value, key=value.get)
        assert gap["highest"] == [high] and gap["others"][low]["difference"] == round(value[high] - value[low], 1)
        assert gap["others"][low]["times"] == round(value[high] / value[low], 1)
        assert "differences" not in out.table and out.payload["differences_note"].startswith("differences:")
        fresh, _ = _agent(bundle, [])
        fresh.take(out)
        times, apart = gap["others"][low]["times"], gap["others"][low]["difference"]
        first, second = high.split(",")[0], low.split(",")[0]
        assert fresh.problems(f"{first} has {apart:g} more days than {second}, {times:g} times as many.", [out])[0] == []
        assert fresh.problems(f"{first} has {times + 3:g} times as many as {second}.", [out])[0]


def test_sums_are_given_only_where_they_mean_something() -> None:
    from india_resilience_tool.assistant.agent import relative_change
    assert relative_change(80.0, 50.0, "days") == {"% change": 60.0, "times 1990-2010": 1.6}
    assert relative_change(35.0, 32.0, "°C") == {} == relative_change(0.7, 0.6, "ratio") == relative_change(9.0, 3.0, "%")
    assert relative_change(207.3, 0.1, "days") == {}  # over a rounded base
    assert relative_change(None, 5.0, "days") == {} == relative_change(5.0, None, "days")


def test_a_year_that_follows_from_the_users_own_numbers_passes(bundle: Path) -> None:
    # B48: "2028-2058" for a design life of thirty years from 2028 was refused in 7 turns.
    from india_resilience_tool.assistant.agent import years_after
    assert years_after("Design life is thirty years from commissioning in 2028") == [2058.0]
    assert years_after("commissioned in 2028 with a 30-year life") == [2058.0]
    assert years_after("2030 se 25 saal") == [2055.0]
    assert years_after("plants 5 and 30, commissioned 2028") == []  # no number of years
    assert years_after("2040-2060 for the next 30 years") == [] == years_after("2020 to 2040, 20 years")
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                               "Your plant runs from 2028 to 2058, and Nagpur goes from 50 to 80 extreme heat days."])
    answer = agent.ask("Nagpur heat for a plant from 2028 with a thirty year life?")
    assert "2028 to 2058" in answer.text and not answer.unverified_numbers
    assert agent.problems("Your plant runs until 2061.", [])[0] == ["2061"]
    assert agent.problems("Nagpur has 2058 days of extreme heat.", [])[0] == ["2058"]


def test_ten_places_are_compared_and_a_long_result_gives_up_its_differences(bundle: Path,
                                                                            monkeypatch: pytest.MonkeyPatch) -> None:
    # CHG-1335 (review B17): with a limit of five, seven named places were refused and two could go missing. Ten places
    # on four measures are longer than one result may be; the differences go, not the values.
    from india_resilience_tool.assistant import agent as module
    assert module.MAX_COMPARE_PLACES == 10 and "2-10 named places" in module.SYSTEM_PROMPT
    agent, _ = _agent(bundle, [])
    call = {"places": ["Nagpur", "Wardha"], "measures": [SLUG], "with_reference": True}
    assert "Give 2 to 10 different places" in agent.run_tool(
        "compare_places", {**call, "places": [f"place {i}" for i in range(11)]}).error
    full = agent.run_tool("compare_places", call)
    size = len(json.dumps(full.payload, ensure_ascii=False, default=str))
    monkeypatch.setattr(module, "MAX_RESULT_CHARS", size - 1)
    short = agent.run_tool("compare_places", call)
    assert short.error is None and "differences" in full.payload and "differences" not in short.payload
    assert short.payload["rows"] == full.payload["rows"] and "left out" in short.payload["differences_note"]
    assert not any(f.label in ("difference", "times another place") for f in short.facts)
    assert any(f.label == "% change" for f in short.facts)


def test_a_comparison_of_many_places_is_shown_with_a_row_per_place() -> None:
    from india_resilience_tool.assistant.cli import places_as_rows
    places = [f"P{i}, Alpha" for i in range(6)]
    table = {"title": "t", "columns": ["indicator", "units", *places],
             "rows": [{"indicator": "Hot days", "units": "days/year", **{p: float(i) for i, p in enumerate(places)}},
                      {"indicator": "Rain", "units": "mm", **{p: None for p in places}}]}
    turned = places_as_rows(table)
    assert turned["columns"] == ["place", "Hot days (days/year)", "Rain (mm)"] and len(turned["rows"]) == 6
    assert turned["rows"][3] == {"place": "P3, Alpha", "Hot days (days/year)": 3.0, "Rain (mm)": None}
    few = {**table, "columns": table["columns"][:7]}
    assert places_as_rows(few) is few  # five places keep their columns
    ranked = {"title": "t", "columns": ["rank", "district", "value", "a", "b", "c", "d", "e"], "rows": []}
    assert places_as_rows(ranked) is ranked


# CHG-1344 (review B42): at one decimal the aridity ratio did not change in 429 of 783 districts, and places that differ
# were shown as equal.

def test_a_ratio_is_shown_ranked_and_compared_with_two_decimals() -> None:
    import pandas as pd

    from india_resilience_tool.assistant import operations as ops
    assert ops.decimals("ratio") == 2 and {ops.decimals(u) for u in ("days", "°C", "mm", "%", "events", "")} == {1}
    frame = pd.DataFrame({"state": "Alpha", "district": ["A", "B", "C", "D"], "v": [0.642, 0.602, 0.619, float("nan")]})
    run = lambda units: ops.rank(frame, "v", limit=2, higher_is_worse=False, label="Aridity", units=units,  # noqa: E731
                                 scope_label="districts")
    fine, coarse = run("ratio"), run("days")
    assert [(r["district"], r["value"], r["rank"]) for r in fine.rows] == [("B", 0.6, 1), ("C", 0.62, 2)]
    assert "2 decimal places" in fine.method and fine.coverage["units_missing"] == 1
    assert len(coarse.rows) == 3 and "1 decimal place." in coarse.method  # other measures are ranked as before
    out = ops.change_over_time({("ssp245", "2040-2060"): 0.619}, 0.602, reference_period="1990-2010",
                               periods=["2040-2060"], scenarios=["ssp245"], units="ratio", metric_label="Aridity",
                               place_label="Satna")
    assert out.rows[1]["SSP2-4.5"] == 0.62 and out.rows[1]["change, SSP2-4.5"] == 0.02


def test_a_ratio_written_with_two_decimals_must_be_right_to_the_second() -> None:
    from india_resilience_tool.assistant.attribution import Fact, attribution_errors, build_anchors
    anchors = build_anchors({"dry": ["Aridity ratio"], "hot": ["Hot days"]})
    facts = [Fact(0.62, "dry", frozenset({"satna"})), Fact(80.0, "hot", frozenset({"satna"}))]
    bad = lambda text: attribution_errors(text, facts, [], anchors, ["ratio", "days"],  # noqa: E731
                                          measure_units={"dry": "ratio", "hot": "days"})[0]
    assert bad("The aridity ratio of Satna is 0.62.") == [] == bad("The aridity ratio of Satna is about 0.6.")
    assert bad("The aridity ratio of Satna is 0.65.") == ["0.65"]  # passed while the check allowed 0.05 either way
    assert bad("Hot days in Satna: 80.04 days.") == []  # other units keep their tolerance


def test_write_ups_and_charts_give_a_ratio_two_decimals() -> None:
    from india_resilience_tool.assistant import write_up as wu
    from india_resilience_tool.assistant.chart_text import _label_units, _number

    def place(name: str, then: float, now: float) -> wu.PlaceSeries:
        return wu.PlaceSeries(name, name, [wu.Series("Aridity", "ratio", {"1990-2010": then, "2040-2060": now},
                                                     {"2040-2060": round(now - then, 2)}, {}, lower_is_worse=True)])

    text = wu.board_note("T", {"ssp245": [place("Satna", 0.60, 0.62), place("Rewa", 0.56, 0.60)]}, "2040-2060", [],
                         ranking=True)
    assert "0.60 → 0.62 (+0.02)" in text and "by between 0.02 and 0.04 ratio" in text
    assert "1. Rewa (0.60); 2. Satna (0.62)" in text and "largest increase is at Rewa (+0.04 ratio)" in text
    same = wu.board_note("T", {"ssp245": [place("Satna", 0.6, 0.6), place("Rewa", 0.5, 0.5)]}, "2040-2060", [])
    assert "the same, to two decimals, at both places" in same
    assert _number(0.619, "ratio") == "0.62" and _number(80.04, "days") == "80.0"
    assert _label_units("Aridity (ratio)") == "ratio" and _label_units("Hot days (days/year)") == ""


# CHG-1347 (review B3, rulings 2026-12-29 and 2027-01-01; review B43).

def test_a_ranking_orders_places_by_their_published_value(bundle: Path) -> None:
    # B3: the ranking gave Akola 120, the median of the models complete in every place, where every other tool gives the
    # published 100. Each place's range comes from its own models; the agreement line needs 10 models in every place.
    agent, _ = _agent(bundle, [])
    out = agent.run_tool("rank_places", {"measure": SLUG, "area": "Alpha", "limit": 2})
    rows = {r["district"]: r for r in out.result.rows}
    assert [r["district"] for r in out.result.rows] == ["Akola", "Wardha"] and rows["Akola"]["value"] == 100.0
    compared = agent.run_tool("compare_places", {"places": ["alpha|akola", "Wardha"], "measures": [SLUG]})
    assert compared.result.rows[0]["Akola, Alpha"] == rows["Akola"]["value"]
    assert rows["Akola"]["Model minimum"] == 120.0 and out.payload["statistic"] == "median"
    assert "Models selecting this place" not in out.payload["columns"] and "models_in_rank" not in out.result.coverage
    assert any(n.startswith("Each place's model range comes from its own") for n in out.payload["notes"])
    assert "Median across models" not in out.result.title
    agent.take(out)
    assert agent.problems("Akola leads Alpha with 100 days at or above 35 °C.", [out])[0] == []


def test_named_districts_are_ranked_against_each_other(bundle: Path) -> None:
    # B43: 32 recorded calls asked to rank districts the user named and were refused ("to rank inside districts use
    # level block"); the models then ordered the list themselves, once 58.2 above 58.7.
    agent, _ = _agent(bundle, [])
    run = lambda **a: agent.run_tool("rank_places", {"measure": SLUG, **a})  # noqa: E731
    named = run(areas=["Nagpur", "alpha|akola", "Wardha"], level="district")
    assert named.error is None and [r["district"] for r in named.result.rows] == ["Akola", "Wardha", "Nagpur"]
    assert named.plan.limit == 3 and "the named districts" in named.result.title  # all of them without a limit
    assert [r["district"] for r in run(areas=["Nagpur", "Wardha", "alpha|akola"], limit=1).result.rows] == ["Akola"]
    mixed = run(areas=["Beta", "Nagpur"], level="district", limit=10)
    assert {(r["district"], r["state"]) for r in mixed.result.rows} == {("Akola", "Beta"), ("Kota", "Beta"),
                                                                       ("Nagpur", "Alpha")}
    one = run(area="Nagpur").error
    assert "to rank named districts against each other, give them all in areas" in one
    screened = agent.run_tool("screen_places", {"area": "Nagpur", "level": "district", "conditions": [
        {"measure": SLUG, "comparator": ">=", "value": 1}, {"measure": FLOOD, "comparator": ">=", "value": 1}]})
    assert "use level block" in screened.error  # screens keep their rule


def test_a_ranking_chart_survives_a_value_outside_its_model_range(tmp_path: Path) -> None:
    # CHG-1347: the range comes from each place's own models, and a published value can lie outside it (block aridity still
    # holds the two excluded models); a negative whisker stopped the image.
    pytest.importorskip("matplotlib")
    from india_resilience_tool.assistant.chart_image import save_chart
    from india_resilience_tool.assistant.charts import ChartSpec, Panel, Series
    panel = Panel("Hot days (days)", "days", ("A", "B"), (Series("Hot days", (100.0, 90.0), (120.0, 80.0), (130.0, 95.0)),))
    assert save_chart(ChartSpec("rank", "t", (panel,), (), "x"), tmp_path, "png").stat().st_size > 1000


@pytest.mark.skipif(__import__("os").environ.get("IRT_GUARDRAIL_REPLAY") != "1",
                    reason="needs the published bundle: set IRT_GUARDRAIL_REPLAY=1 (the pre-push hook does)")
def test_every_ranked_value_is_the_published_value() -> None:
    # B3 regression guard: in Arunachal Pradesh a ranking rested on 2 models (Anjaw 1.3 where 0.8 is published).
    import pandas as pd

    from india_resilience_tool.assistant.agent import ToolAgent
    agent = ToolAgent(Assistant(ScriptedModel([]), interface="replay", warm_up=False, read_clarity=False))
    for measure in ("txge35_extreme_heat_days", "spi6_count_events_lt_minus1", "aridity_index_p_over_pet"):
        out = agent.run_tool("rank_places", {"measure": measure, "area": "Arunachal Pradesh", "limit": 20})
        entry = agent.catalogue[measure]
        master = agent.assistant.reader.master(measure, "Arunachal Pradesh").set_index("district")
        published = pd.to_numeric(master[entry.column("ssp245", "2040-2060", "median")])
        for row in out.result.rows:
            assert row["value"] == round(float(published[row["district"]]), 2 if entry.units == "ratio" else 1), row


def test_the_fixed_start_of_every_request_is_cached_in_the_background(bundle: Path) -> None:
    # CHG-1355 (review S10): the first question after a model load spent 3.0 s reading the prompt, a cached call 0.2 s.
    import threading

    from india_resilience_tool.assistant.llm import ScriptedModel

    class Priming(ScriptedModel):
        def __init__(self) -> None:
            super().__init__([])
            self.primed: list[tuple[list, list]] = []
            self.done = threading.Event()

        def prime(self, messages, tools=None) -> float:
            self.primed.append((messages, tools))
            self.done.set()
            return 0.0

    model = Priming()
    ToolAgent(Assistant(model, bundle, slugs=(*METRICS, FLOOD), read_clarity=False))
    assert not model.primed  # scripts and evaluation runs ask at once: no priming unless asked for
    agent = ToolAgent(Assistant(model, bundle, slugs=(*METRICS, FLOOD), read_clarity=False), prime=True)
    assert model.done.wait(10)
    messages, tools = model.primed[0]
    # The chat template refuses a request without a user message, so a one-character one follows the system prompt.
    assert messages[:-1] == agent.messages and [m["role"] for m in messages] == ["system", "user"] and tools == agent.tools
    agent.reset()  # a new conversation has the same start: no second call
    assert len(model.primed) == 1
    _agent(bundle, [])  # a model without prime (tests, hosted APIs) is not called


def test_the_assistant_does_not_load_the_spi_code_it_never_uses() -> None:
    # CHG-1355 (review S6): the compute package loaded its SPI adapter (SciPy statistics, xarray: 2.1 s of a 4.1 s
    # import) for any submodule; the pipeline's package-level names still work.
    import subprocess
    import sys
    code = ("import sys, india_resilience_tool.assistant.agent as a; "
            "print('india_resilience_tool.compute.spi_adapter' in sys.modules, 'scipy.stats' in sys.modules); "
            "from india_resilience_tool.compute import compute_spi_for_unit, SPIResult; print(SPIResult.__name__)")
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout.split()
    assert out == ["False", "False", "SPIResult"]


def _listed_check(text: str, grouped: bool = True) -> list[str]:
    """Attribution over one result that listed five plants (heat-stress change) and six blocks (drought episodes)."""
    from india_resilience_tool.assistant.agent import result_groups
    from india_resilience_tool.assistant.attribution import Fact, attribution_errors, build_anchors
    plants = {"ariyalur": 22.5, "satna": 30.1, "chandrapur": 35.0, "jaggayyapeta": 40.2, "chittorgarh": 44.5}
    blocks = {"bargarh": 1.0, "attabira": 0.9, "bhatli": 0.9, "sohella": 0.9, "barpali": 0.9, "loisinga": 0.8}
    facts = ([Fact(v, "sun", frozenset({p}), "change", "2040-2060") for p, v in plants.items()]
             + [Fact(v, "spi", frozenset({b}), "value", "2040-2060") for b, v in blocks.items()])
    return attribution_errors(text, facts, [2040.0, 2060.0], build_anchors(
        {"sun": ["Heat-stress days in the sun"], "spi": ["3-month rainfall drought episodes"]}), ["days", "events"],
        groups=result_groups(facts) if grouped else ())[0]


def test_a_range_over_the_listed_places_and_a_shared_value_beside_its_count_pass_as_pairs() -> None:
    # CHG-1357 (speed rank 2; run 10 r10c-PD-01.6, r10c-PD-04.3): correct replies were sent back for these.
    ranged = "Heat-stress days in the sun rise at all five plants, by between 22.5 and 44.5 days; most at Chittorgarh (44.5)."
    assert _listed_check(ranged, grouped=False) == ["22.5"] and _listed_check(ranged) == []
    assert _listed_check(ranged.replace("between 22.5 and 44.5", "22.5-44.5")) == []
    # Not the lowest and highest, or one end alone beside another place: refused as before.
    assert _listed_check(ranged.replace("22.5 and", "30.1 and")) == ["30.1"]
    assert _listed_check("Heat-stress days in the sun rise by 22.5 days at Chittorgarh.") == ["22.5"]
    tied = "3-month rainfall drought episodes: Bargarh leads at 1.0, and 4 other blocks sit at 0.9."
    assert _listed_check(tied, grouped=False) == ["4", "0.9"] and _listed_check(tied) == []
    # The count must be exact, and the shared value alone beside a place is still that place's or nothing.
    assert _listed_check(tied.replace("4 other", "5 other")) == ["5", "0.9"]
    assert _listed_check("3-month rainfall drought episodes: Bargarh has 0.9.") == ["0.9"]
    # The count comes first, with no number, bracket or place between: "0.9, 4th of six" and "the top 4 (Bargarh 0.9" are no tie.
    assert _listed_check("3-month rainfall drought episodes: Bargarh has 0.9, 4th of six.") == ["0.9", "4"]
    assert _listed_check("3-month rainfall drought episodes: the top 4 (Bargarh 0.9) lead.") == ["4", "0.9"]


def test_a_ranking_says_how_many_listed_places_share_a_value(bundle: Path) -> None:
    # CHG-1357: run 10 PD-04 wrote "21 more blocks sit at 0.9" where its table listed 25.
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle, extra=(("Nagpur", "N4", 100.0), ("Nagpur", "N5", 100.0)))
    agent, _ = _agent(bundle, [])
    _said(agent, "rank the blocks of Nagpur on extreme heat days")
    outcome = agent.run_tool("rank_places", {"measure": SLUG, "area": "alpha|nagpur", "level": "block", "limit": 5})
    assert outcome.error is None and outcome.payload["ties"] == "3 blocks share 100 days"
    agent.take(outcome)
    state = agent.export_state()
    again, _ = _agent(bundle, [])
    again.import_state(json.loads(json.dumps(state)))
    assert again.groups == agent.groups and agent.groups  # a resumed conversation keeps its listed sets
