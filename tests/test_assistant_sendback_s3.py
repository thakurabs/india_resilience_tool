"""Send-back simplification S3 (CHG-1164, design `assistant/design_sendback_simplification.md` §4.2).

Places, level and task shape are repaired by code from the published names instead of being sent back, and
misspelt place and state names match the published ones (plan principle P6: typo tolerance only where code
owns the vocabulary). The synthetic bundle has Alpha (Nagpur, Wardha, Akola) and Beta (Akola, Kota).
"""

from __future__ import annotations

from pathlib import Path

from india_resilience_tool.assistant.data import close_names
from test_assistant_loop import SLUG, _assistant, _choose, _task, bundle  # noqa: F401 - fixture reuse


def _task_errors(answer) -> list[str]:
    return [e for s in answer.trace if s["step"] == "task" for e in s.get("errors") or []]


def test_a_misspelt_district_is_matched_and_disclosed(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_task("compare_periods", places=["Nagpure"]), _choose(SLUG), "ok"])
    answer = assistant.ask("How will extreme heat days change in Nagpure?")
    assert answer.kind == "analysis" and not _task_errors(answer) and not model.replies
    assert answer.plan.places[0].district == "Nagpur"
    assert 'I read "Nagpure" as Nagpur' in answer.text  # disclosed in the answer, not silently corrected


def test_a_misspelt_state_is_matched_and_disclosed(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("rank", state="Alphaa", limit=2), _choose(SLUG), "ok"])
    answer = assistant.ask("Top 2 hottest districts in Alphaa?")
    assert answer.kind == "analysis" and not _task_errors(answer)
    assert answer.plan.state == "Alpha" and 'I read "Alphaa" as Alpha' in answer.text


def test_a_misspelling_close_to_several_places_is_asked_about(bundle: Path) -> None:
    # "Akolaa" is close to Akola in Alpha and in Beta: the user chooses; code never picks one silently.
    assistant, _ = _assistant(bundle, [_task("compare_periods", places=["Akolaa"])])
    answer = assistant.ask("How will extreme heat days change in Akolaa?")
    assert answer.kind == "clarify" and answer.plan.clarify_question == "Which place do you mean?"
    assert len(answer.plan.clarify_options) == 2


def test_short_names_are_never_matched_loosely() -> None:
    assert close_names("Kot", ["Kota"]) == []          # below the length floor
    assert close_names("Kotaa", ["Kota"]) == ["Kota"]


def test_a_block_ranking_with_no_area_is_asked_about_by_code(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_task("rank", level="block")])
    answer = assistant.ask("Which blocks get the most extreme heat days?")
    assert answer.kind == "clarify" and not _task_errors(answer) and not model.replies
    assert answer.plan.clarify_question == "Which state or district should the block ranking cover?"


def test_a_district_task_at_block_level_goes_to_district(bundle: Path) -> None:
    # threshold_crossing works on districts only: code sets the level (was a send-back).
    plan = _task("threshold_crossing", places=["Nagpur"], level="block")
    assistant, _ = _assistant(bundle, [plan, _choose(SLUG, threshold={"comparator": "≥", "value": 100}), "ok"])
    answer = assistant.ask("When will Nagpur first reach 100 extreme heat days?")
    assert not _task_errors(answer) and answer.plan.level == "district"


def test_a_district_written_in_the_question_scopes_a_block_ranking(bundle: Path) -> None:
    # J3-05 (S3 gate 2026-12-18): the model left out the district the user wrote; code must not ask for it again.
    from test_assistant_loop import _write_blocks

    _write_blocks(bundle)
    assistant, _ = _assistant(bundle, [_task("rank", level="block"), _choose(SLUG), "ok"])
    answer = assistant.ask("Which blocks in Nagpur district will have the most extreme heat days?")
    assert answer.kind == "analysis" and not _task_errors(answer)
    assert answer.plan.scope_district == "Nagpur" and answer.plan.state == "Alpha"


def test_a_district_put_in_the_state_field_is_read_as_a_place(bundle: Path) -> None:
    # W2-13: the model wrote "Nagpur" as the state.
    assistant, _ = _assistant(bundle, [_task("compare_periods", state="Nagpur"), _choose(SLUG), "ok"])
    answer = assistant.ask("How will extreme heat days change in Nagpur?")
    assert answer.kind == "analysis" and not _task_errors(answer)
    assert answer.plan.places[0].district == "Nagpur"


def test_snapshot_cards_are_not_offered_to_a_task_that_cannot_run_them() -> None:
    # W2-16 (S3 gate): with rainfall standing in for river flooding, the measure step was still shown the flood
    # snapshot cards and chose them. CHG-1160 (narrow): unnamed snapshots are left out for such tasks.
    from india_resilience_tool.assistant.catalogue import ALL_METRICS
    from india_resilience_tool.assistant.planner import shortlist_cards
    from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG

    catalogue = {slug: type("E", (), {"label": METRICS_BY_SLUG[slug].label, "name": METRICS_BY_SLUG[slug].label,
                                      "is_snapshot": slug.startswith("jrc_flood")})() for slug in ALL_METRICS}
    question = "Flooding mostly, how will it change in Wardha?"
    open_cards = [c.slug for c in shortlist_cards(question, ["extreme rainfall"], catalogue)]
    shut_cards = [c.slug for c in shortlist_cards(question, ["extreme rainfall"], catalogue, allow_snapshots=False)]
    assert any(s.startswith("jrc_flood") for s in open_cards)
    assert not any(s.startswith("jrc_flood") for s in shut_cards)


def test_a_state_never_hides_a_place_published_in_another_state(bundle: Path) -> None:
    # W3-13 (S3 gate 2026-12-18): "The one near Pune" set state Maharashtra, and the comparison's places in other
    # states stopped matching. A state narrows an ambiguous name only.
    assistant, _ = _assistant(bundle, [_task("compare_places", places=["Kota", "Wardha"], state="Alpha"),
                                       _choose(SLUG), "ok"])
    answer = assistant.ask("Compare extreme heat days in Kota and Wardha.")
    assert answer.kind == "analysis" and not _task_errors(answer)
    assert [(p.district, p.state) for p in answer.plan.places] == [("Kota", "Beta"), ("Wardha", "Alpha")]


def test_a_state_still_settles_a_name_published_in_two_states(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("compare_periods", places=["Akola"], state="Beta"), _choose(SLUG), "ok"])
    answer = assistant.ask("How will extreme heat days change in Akola?")
    assert answer.kind == "analysis" and answer.plan.places[0].state == "Beta"


# ----- S4 (CHG-1165): offer only valid answers ---------------------------------------------------------------
def test_s4_one_named_hazard_offers_choose_only_and_risk_offers_clarify_only(bundle: Path) -> None:
    from india_resilience_tool.assistant.planner import metric_schema

    assistant, model = _assistant(bundle, [_task("compare_periods", places=["Nagpur"], families=["daytime heat"]),
                                           _choose(SLUG), "ok"])
    assistant.ask("How will extreme heat days change in Nagpur?")
    schema = next(c for c in model.calls if "CARDS:" in c[-1]["content"])
    assert schema  # the measure call happened
    assert metric_schema("compare_periods", [SLUG], kinds=("choose",))["properties"]["kind"]["enum"] == ["choose"]
    single = metric_schema("compare_periods", [SLUG])
    assert single["properties"]["metrics"]["maxItems"] == 1 and single["properties"]["conditions"]["maxItems"] == 0
    assert metric_schema("rank", [SLUG])["properties"]["conditions"]["maxItems"] == 4


def test_s4_several_named_blocks_to_order_are_compared(bundle: Path) -> None:
    # W3-01 and W3-03 ended in errors on "a block ranking covers one named district".
    from test_assistant_loop import _write_blocks

    _write_blocks(bundle)
    assistant, _ = _assistant(bundle, [_task("rank", places=["N1", "W1"], level="block"), _choose(SLUG), "ok"])
    answer = assistant.ask("N1 or W1: which gets fewer extreme heat days?")
    assert answer.kind == "analysis" and not _task_errors(answer)
    assert answer.plan.task == "compare_places" and [p.block for p in answer.plan.places] == ["N1", "W1"]


def test_s4_a_one_place_view_of_several_places_compares_them(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("compare_periods", places=["Nagpur", "Wardha"]), _choose(SLUG), "ok"])
    answer = assistant.ask("How do extreme heat days compare in Nagpur and Wardha?")
    assert answer.kind == "analysis" and not _task_errors(answer) and answer.plan.task == "compare_places"
