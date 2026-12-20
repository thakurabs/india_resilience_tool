"""N2 phase 0 (CHG-1188): the model calls IRT tools, code validates them and checks every number in the reply.

No network and no model: a ScriptedModel replays tool calls and replies over the synthetic bundle of
``test_assistant_loop`` (state Alpha: Nagpur, Wardha, Akola; state Beta: Akola, Kota).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from india_resilience_tool.assistant.agent import MAX_TOOL_CALLS, ToolAgent, make_reply
from india_resilience_tool.assistant.llm import OllamaModel, ScriptedModel
from india_resilience_tool.assistant.loop import Assistant
from test_assistant_loop import FLOOD, METRICS, SLUG, bundle  # noqa: F401 - fixture reuse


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


def test_misspelt_place_is_read_and_disclosed(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("place_profile", {"place": "Nagpurr"})
    assert outcome.error is None and outcome.pass_on[0] == 'I read "Nagpurr" as Nagpur, Alpha.'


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


def test_a_stated_scenario_is_the_users_choice_not_a_default(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("place_profile", {"place": "Wardha", "scenario": "ssp585", "period": "2060-2080"})
    assert outcome.error is None and not any("standard choice" in line for line in outcome.pass_on)
    assert outcome.plan.scenario == "ssp585" and outcome.plan.period == "2060-2080"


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
    assert len([s for s in answer.trace if s["step"] == "tool"]) == MAX_TOOL_CALLS
    assert answer.text == "Wardha is a district in Alpha."


def test_scenario_codes_in_the_reply_are_sent_back(bundle: Path) -> None:
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("place_profile", place="Nagpur")]),
                               "Under ssp245 Nagpur reaches 80 days.",
                               "Under SSP2-4.5 (intermediate emissions) Nagpur reaches 80 days."])
    answer = agent.ask("Nagpur heat?")
    assert answer.text.startswith("Under SSP2-4.5")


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
