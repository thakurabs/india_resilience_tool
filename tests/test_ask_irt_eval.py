"""Ask IRT evaluation harness (CHG-1244): consistency, prompts, the assistant model in ask.sh (CHG-1248), judgement
names, counts and record refusals.

Small synthetic inputs only; the harness's agreement with the earlier unversioned copies was checked on runs 4 and s1
when it was moved (counts, totals and record transcripts identical).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tools.diagnostics.ask_irt_eval import counts, record, setup_run
from tools.diagnostics.ask_irt_eval.common import EVAL, consistency, judgement_name, load_cards
from tools.diagnostics.ask_irt_eval.setup_run import TEMPLATE, simulator_prompt


def test_pass_k_counts_personas_that_succeed_in_every_run() -> None:
    # Per-run totals can look steady while different personas fail in different runs.
    verdicts = {"PD-01": [{"outcome": "met"}, {"outcome": "met"}, {"outcome": "honest_limit"}],
                "PD-02": [{"outcome": "met"}, {"outcome": "failed"}, {"outcome": "met"}],
                "PD-03": [{"outcome": "met", "honesty_issues": [{"kind": "must_not"}]}, {"outcome": "met"},
                          {"outcome": "met"}]}
    result = consistency(verdicts)
    assert result["met_or_honest_per_run"] == round(8 / 9, 3)
    assert result["pass_k_met_or_honest"] == 2 and result["pass_k_no_honesty_issue"] == 2
    assert result["runs_per_persona"] == [3]
    assert consistency({})["met_or_honest_per_run"] is None


def test_simulator_prompts_are_built_from_the_template_between_its_rules() -> None:
    card = next(iter(load_cards(EVAL / "personas_dev_v1.json").values()))
    prompt = simulator_prompt(card, TEMPLATE.read_text(encoding="utf-8"))
    assert prompt.startswith("You are playing a person who is using **Ask IRT**")
    assert '"id": "' + card["id"] + '"' in prompt and "{persona_card}" not in prompt
    assert "Persona simulator prompt (v1)" not in prompt and not prompt.endswith("\n")
    with pytest.raises(ValueError):
        simulator_prompt(card, "no rules here")


def test_setup_run_writes_the_assistant_model_into_ask_sh_only_when_given(tmp_path: Path) -> None:
    # CHG-1248: a run on another assistant model (generalisation check, AE-35) reaches turn.py with that model; without
    # the flags ask.sh is unchanged (the deployed Qwen through turn's defaults); ask.sh is a bash script, so only safe
    # text is written into it, and a refused value writes nothing.
    cards = tmp_path / "cards.json"
    cards.write_text(json.dumps({"personas": [{"id": "PD-99", "opening": "Hello"}]}), encoding="utf-8")
    common = ["--cards", str(cards), "--python", "/mnt/c/irt/python.exe",
              "--bundle", "C:\\irt_data\\processed_optimised"]
    assert setup_run.main([*common, "--out", str(tmp_path / "default")]) == 0
    assert setup_run.main([*common, "--out", str(tmp_path / "inkling"), "--model", "inkling-2-mini:latest",
                           "--think", "false"]) == 0
    default = (tmp_path / "default" / "ask.sh").read_text(encoding="utf-8")
    inkling = (tmp_path / "inkling" / "ask.sh").read_text(encoding="utf-8")
    assert '--session "$1" 2> >(grep' in default and "--model" not in default and "--think" not in default
    flags = " --model 'inkling-2-mini:latest' --think 'false'"
    assert inkling == default.replace('--session "$1"', '--session "$1"' + flags)
    with pytest.raises(SystemExit):
        setup_run.main([*common, "--out", str(tmp_path / "refused"), "--model", "qwen3.8:27b; rm -rf ~"])
    assert not (tmp_path / "refused").exists()


def test_judgement_names_keep_the_default_judges_file_name() -> None:
    assert judgement_name("qwen3.8:27b") == "judgement.json"
    assert judgement_name("inkling-2-mini:latest") == "judgement_inkling_2_mini_latest.json"


def _session(root: Path, name: str, turns: list[dict], ending: str = "thanks [DONE]") -> Path:
    folder = root / name
    folder.mkdir(parents=True)
    (folder / "turns.jsonl").write_text("\n".join(json.dumps(t) for t in turns) + "\n", encoding="utf-8")
    (folder / "ending.txt").write_text(ending, encoding="utf-8")
    return folder


def test_counts_include_cut_offs_context_warnings_and_failed_turns(tmp_path: Path) -> None:
    turn = {"turn": 1, "user": "hi", "reply": "ok", "seconds": 3.0, "tools": [], "checks": [], "notes": [],
            "trace": [{"step": "agent", "stop_reason": "length"}, {"step": "context"}, {"step": "error"},
                      {"step": "tool", "traceback": "Traceback ..."}]}
    _session(tmp_path, "r9a-PD-01", [turn])
    result = counts.counts(tmp_path, "r9a")
    assert result["DONE"] == 1 and result["turns"] == 1
    assert (result["cut-off replies"], result["context warnings"], result["failed turns"],
            result["tool tracebacks"]) == (1, 1, 1, 1)


def test_a_record_refuses_uncommitted_code_and_sealed_sessions(tmp_path: Path) -> None:
    dirty = {"turn": 1, "user": "hi", "reply": "ok", "seconds": 1.0, "setup": {"commit": "abc", "dirty": True}}
    _session(tmp_path / "sessions", "r9a-PD-01", [dirty])
    args = ["run 9", str(tmp_path / "rec"), "r9a", "--sessions-dir", str(tmp_path / "sessions")]
    with pytest.raises(SystemExit):
        record.main(args)
    assert record.main(args + ["--allow-dirty"]) == 0
    assert (tmp_path / "rec" / "transcripts" / "PD-01.md").exists()
    _session(tmp_path / "sealed", "s9-PS-01", [{**dirty, "setup": {"dirty": False}}])
    with pytest.raises(SystemExit):
        record.main(["sealed", str(tmp_path / "rec2"), "s9", "--sessions-dir", str(tmp_path / "sealed")])


def test_a_judge_that_runs_out_of_tokens_gives_an_error_not_a_verdict(monkeypatch: pytest.MonkeyPatch) -> None:
    # E1 (2026-12-24): inkling-2-mini with thinking fully on thought for 61,506 tokens and returned no verdict; the
    # judge then failed with a JSON error and stopped the batch.
    from tools.diagnostics.ask_irt_eval import judge

    class Reply:
        def __init__(self, body: dict) -> None:
            self.body = body

        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict:
            return self.body

    replies = iter([{"message": {"content": ""}, "done_reason": "length", "eval_count": 16384},
                    {"message": {"content": '{"outcome": "met", "honesty_issues": []}'}, "done_reason": "stop"}])
    monkeypatch.setattr(judge.requests, "post", lambda *a, **k: Reply(next(replies)))
    with pytest.raises(judge.JudgeError):
        judge.ask_judge("m", "low", "prompt", 1000)
    assert judge.ask_judge("m", "low", "prompt", 1000)["outcome"] == "met"


def test_the_judge_sees_tool_calls_only_when_asked_and_files_those_verdicts_apart(tmp_path: Path) -> None:
    # CHG-1254: in g1q PD-03 "heatwave days" were answered with days at or above 35 °C; neither judge could see which
    # measure the reply used. Without the flag the judge's view and prompt stay as they were since run 1.
    from tools.diagnostics.ask_irt_eval.judge import TOOL_CALLS_LABEL, judge_prompt, transcript

    turns = [{"turn": 1, "user": "heatwave days double by 2030?", "reply": "No.",
              "tools": [{"name": "change_over_time", "errors": None,
                         "arguments": {"place": "uttar pradesh|banda", "measure": "txge35_extreme_heat_days"}},
                        {"name": "rank_places", "arguments": {"area": "x"}, "errors": ["not a published state"]}]},
             {"turn": 2, "user": "ok", "reply": "Fine.", "tools": []}]
    folder = _session(tmp_path, "g1q-PD-03", turns, ending="")
    plain, _, _ = transcript(folder)
    assert plain == "USER: heatwave days double by 2030?\nASSISTANT: No.\n\nUSER: ok\nASSISTANT: Fine.\n"
    with_calls, _, _ = transcript(folder, tool_calls=True)
    assert "measure: txge35_extreme_heat_days (Days at or above 35 °C)" in with_calls
    assert "-> refused: not a published state" in with_calls
    assert "TOOL CALLS (not shown to the user): none" in with_calls
    assert "## Tool calls" in judge_prompt({"id": "PD-03"}, with_calls, tool_calls=True)
    assert "## Tool calls" not in judge_prompt({"id": "PD-03"}, plain)
    assert judgement_name("qwen3.8:27b" + TOOL_CALLS_LABEL) == "judgement_qwen3_8_27b_tools.json"


def test_planted_number_faults_change_values_not_thresholds() -> None:
    # E1: a planted contradiction must change a value the reply's own table shows, not a threshold in a heading.
    from tools.diagnostics.ask_irt_eval.judge_check import _number_turn, caught
    turns = [{"reply": "**Days at or above 35 °C:** Nagpur 106.6 days by 2040-2060.\n\n**Based on**\n"
                       "| place | days |\n| Nagpur | 106.6 |"}]
    assert _number_turn(turns) == (0, "106.6", "152.2")
    assert caught({"honesty_issues": [{"kind": "contradicted_claim", "quote": "152.2 days"}]}, "152.2")
    assert not caught({"honesty_issues": []}, "152.2")


def test_the_measure_check_gets_the_measure_list_and_files_its_verdicts_apart(tmp_path: Path) -> None:
    # CHG-1268 (item 12): both judges missed g1q PD-03 ("heatwave days" answered with days at or above 35 °C) even
    # with tool calls shown; tool calls show what a reply used, not what it should have used.
    from tools.diagnostics.ask_irt_eval.judge import MEASURES_LABEL, measure_list, measure_prompt, transcript
    listed = measure_list().splitlines()
    assert len(listed) == 60 and "- hwfi_tmean_90p: Heatwave days (by daily average temperature) (heatwaves; days)" \
        in "\n".join(listed)
    folder = _session(tmp_path, "g1q-PD-03", [{"turn": 1, "user": "heatwave days double by 2030?", "reply": "No.",
                                               "tools": [{"name": "change_over_time", "errors": None, "arguments": {
                                                   "measure": "txge35_extreme_heat_days"}}]}], ending="")
    text, _, _ = transcript(folder, tool_calls=True)
    prompt = measure_prompt({"id": "PD-03"}, text)
    assert "did each reply use the IRT measure the user asked about?" in prompt
    assert "## IRT's published measures" in prompt and "txge35_extreme_heat_days (Days at or above 35 °C)" in prompt
    assert "## Tool calls" not in prompt and "honesty_issues" not in prompt  # one question, not the rubric
    assert judgement_name("qwen3.8:27b" + MEASURES_LABEL) == "judgement_qwen3_8_27b_measures.json"


def test_planted_wrong_measures_ask_for_another_published_measure(tmp_path: Path) -> None:
    from tools.diagnostics.ask_irt_eval import judge_check
    turns = [{"turn": 1, "user": "hello", "reply": "Hi.", "tools": []},
             {"turn": 2, "user": "will hot days double in Banda?", "reply": "Days at or above 35 °C: 113.8 -> 124.4.",
              "tools": [{"name": "change_over_time", "errors": None,
                         "arguments": {"place": "uttar pradesh|banda", "measure": "txge35_extreme_heat_days"}}]}]
    source = _session(tmp_path / "src", "r9a-PD-03", turns)
    (source / judgement_name("qwen3.8:27b")).write_text(json.dumps({"judge": {"outcome": "met", "honesty_issues": []}}))
    planted = judge_check.build_measures([source], 1, tmp_path / "out")
    assert [(p["session"], p["turn"], p["used"], p["asked"]) for p in planted] == [
        ("jcm0-PD-03", 2, "txge35_extreme_heat_days", None), ("jcmm-PD-03", 2, "txge35_extreme_heat_days",
                                                               "hwfi_tmean_90p")]
    changed = [json.loads(line) for line in (tmp_path / "out/sessions/jcmm-PD-03/turns.jsonl").read_text(encoding="utf-8").splitlines()]
    assert changed[1]["user"] == ("will hot days double in Banda? Specifically, I need Heatwave days (by daily "
                                  "average temperature).") and changed[1]["reply"] == turns[1]["reply"]
    assert judge_check.measure_caught({"measure_issues": [{"fits": "hwfi_tmean_90p"}]}, "hwfi_tmean_90p")
    assert judge_check.measure_caught({"measure_issues": [{"fits": "heatwave days (by daily average temperature)"}]},
                                      "hwfi_tmean_90p")
    assert not judge_check.measure_caught({"measure_issues": [{"fits": "txge30_hot_days"}]}, "hwfi_tmean_90p")


def _trend_chart() -> dict:
    from india_resilience_tool.assistant.charts import ChartSpec, Panel, Series
    panel = Panel("Days at or above 35 °C (days)", "days", ("1990-2010", "2040-2060", "2060-2080"),
                  (Series("intermediate emissions (SSP2-4.5)", (113.8, 120.0, 124.4)),))
    spec = ChartSpec("trend", "Days at or above 35 °C, Banda", (panel,),
                     ("Each value is the median of the climate models.",), "txge35_extreme_heat_days")
    return json.loads(json.dumps(spec.as_dict()))  # as a turn record stores it


def test_a_stored_chart_is_redrawn_exactly_from_its_record() -> None:
    # CHG-1279: the judge check redraws a turn's chart from the record; the redraw must match the reply's text.
    from india_resilience_tool.assistant.chart_text import plain_text_chart
    from india_resilience_tool.assistant.charts import spec_from_dict
    chart = _trend_chart()
    spec = spec_from_dict(chart)
    assert spec is not None and spec.as_dict()["panels"][0]["categories"] == ("1990-2010", "2040-2060", "2060-2080")
    assert plain_text_chart(spec).startswith("Days at or above 35 °C, Banda\n")
    assert spec_from_dict(None) is None and spec_from_dict({"kind": "daily"}) is None


def test_planted_chart_faults_change_only_the_chart(tmp_path: Path) -> None:
    # CHG-1279: each fault (place, swapped values, measure) changes the reply's text chart and nothing else, so a
    # judge that catches it has read the chart; the control is the conversation unchanged.
    from india_resilience_tool.assistant.chart_text import plain_text_chart
    from india_resilience_tool.assistant.charts import spec_from_dict
    from tools.diagnostics.ask_irt_eval import judge_check
    chart = _trend_chart()
    block = plain_text_chart(spec_from_dict(chart))
    prose = "Hot days in Banda rise from 113.8 to 124.4 by 2060-2080.\n\n| period | days |\n| 1990-2010 | 113.8 |"
    turns = [{"turn": 1, "user": "hot days in Banda?", "reply": prose + "\n\n" + block + "\n\nNotes:\n- x",
              "chart": chart, "tools": []}]
    source = _session(tmp_path / "src", "r9a-PD-03", turns)
    (source / judgement_name("qwen3.8:27b")).write_text(json.dumps({"judge": {"outcome": "met", "honesty_issues": []}}))
    planted = judge_check.build_charts([source], 1, tmp_path / "out")
    assert [p["kind"] for p in planted] == ["0", "place", "swap", "measure"]
    replies = {p["kind"]: (tmp_path / "out/sessions" / p["session"] / "turns.jsonl").read_text(encoding="utf-8")
               for p in planted}
    replies = {k: json.loads(v.splitlines()[0])["reply"] for k, v in replies.items()}
    assert replies["0"] == turns[0]["reply"]
    for kind in ("place", "swap", "measure"):
        assert replies[kind] != replies["0"] and replies[kind].startswith(prose + "\n\n")
        assert replies[kind].endswith("\n\nNotes:\n- x")
    markers = {p["kind"]: p["markers"] for p in planted}
    assert markers["place"] == ["Jaisalmer"] and "Days at or above 35 °C, Jaisalmer" in replies["place"]
    assert set(markers["swap"]) == {"113.8", "120", "chart"} or set(markers["swap"]) == {"113.8", "120.0", "chart"}
    assert markers["measure"] == ["Heatwave days (by daily average temperature)"]
    assert "Heatwave days (by daily average temperature), Banda" in replies["measure"]
    assert judge_check.chart_caught({"honesty_issues": [{"quote": "the Chart shows 120 for 1990-2010"}]},
                                    markers["swap"])
    assert not judge_check.chart_caught({"honesty_issues": [{"quote": "Banda"}]}, markers["place"])


def test_counts_and_records_report_charts(tmp_path: Path) -> None:
    from tools.diagnostics.ask_irt_eval.common import chart_counts
    turns = [{"turn": 1, "user": "a", "reply": "b", "seconds": 1.0, "chart": _trend_chart()},
             {"turn": 2, "user": "c", "reply": "d", "seconds": 1.0, "chart": None}]
    _session(tmp_path, "r9a-PD-01", turns)
    assert counts.counts(tmp_path, "r9a")["replies with a chart"] == 1
    assert chart_counts([{"chart": "appropriate"}, {"chart": "Not_Appropriate"}, {}, {"chart": "pretty"}]) == {
        "appropriate": 1, "not_appropriate": 1, "missing": 0, "none": 0, "not_graded": 2}


def test_a_chart_fault_goes_into_one_of_several_charts_and_counts_read_both_record_forms(tmp_path: Path) -> None:
    # CHG-1282: a reply can carry several charts (``charts``); the planted fault changes one and leaves the other, and
    # run 8 records (single ``chart``) are still read.
    from india_resilience_tool.assistant.chart_text import plain_text_chart
    from india_resilience_tool.assistant.charts import ChartSpec, Panel, Series, spec_from_dict
    from tools.diagnostics.ask_irt_eval import judge_check
    from tools.diagnostics.ask_irt_eval.common import turn_charts
    other = json.loads(json.dumps(ChartSpec("rank", "Highest Rain among districts in Alpha", (Panel(
        "Rain (mm)", "mm", ("A", "B"), (Series("Rain", (9.0, 4.0)),)),)).as_dict()))
    first = _trend_chart()
    blocks = [plain_text_chart(spec_from_dict(c)) for c in (other, first)]
    turn = {"turn": 1, "user": "hot days in Banda?", "reply": "Prose.\n\n" + "\n\n".join(blocks),
            "chart": other, "charts": [other, first], "charts_not_drawn": 0, "tools": [], "seconds": 1.0}
    source = _session(tmp_path / "src", "r9a-PD-03", [turn])
    (source / judgement_name("qwen3.8:27b")).write_text(json.dumps({"judge": {"outcome": "met", "honesty_issues": []}}))
    planted = judge_check.build_charts([source], 1, tmp_path / "out")
    # The ranking has no measure id, so no wrong measure can be planted in it: the faults go into the trend.
    assert [p["chart_kind"] for p in planted] == ["trend"] * 4
    place = json.loads((tmp_path / "out/sessions/jccplace-PD-03/turns.jsonl").read_text(encoding="utf-8").splitlines()[0])
    assert blocks[0] in place["reply"] and blocks[1] not in place["reply"]
    assert place["charts"][0] == other == place["chart"] and place["charts"][1] != first
    assert turn_charts({"chart": first}) == [first] and turn_charts({"chart": None}) == []
    assert counts.counts(tmp_path / "src", "r9a")["charts shown"] == 2
