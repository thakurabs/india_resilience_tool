"""Wave 3 site input (C-07): placement of coordinates in published blocks (CHG-1153)."""

from __future__ import annotations

import json
from pathlib import Path

from india_resilience_tool.assistant.data import Place
from india_resilience_tool.assistant.sites import (OUTSIDE, Site, SiteLocator, numbers_in_words, same_block_notes)


def _square(x0: float, y0: float, size: float = 1.0) -> dict:
    return {"type": "Polygon", "coordinates": [[[x0, y0], [x0 + size, y0], [x0 + size, y0 + size], [x0, y0 + size],
                                                [x0, y0]]]}


def _locator(tmp_path: Path) -> SiteLocator:
    features = [{"type": "Feature", "properties": {"block_key": "alpha|nagpur|n1", "block_name": "N1"},
                 "geometry": _square(79.0, 21.0)},
                {"type": "Feature", "properties": {"block_key": "alpha|nagpur|n2", "block_name": "N2"},
                 "geometry": _square(80.0, 21.0)}]
    (tmp_path / "state=Alpha.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": features}))
    blocks = [Place("Alpha", "Nagpur", "alpha|nagpur|n1", block="N1"), Place("Alpha", "Nagpur", "alpha|nagpur|n2", block="N2")]
    return SiteLocator([tmp_path / "state=Alpha.geojson"], blocks)


def test_a_site_is_placed_in_the_block_that_contains_it(tmp_path: Path) -> None:
    placed = _locator(tmp_path).locate([Site("Plant A", 21.5, 79.5), Site("Plant B", 21.5, 80.5)])
    assert [p.place.block for p in placed] == ["N1", "N2"]
    assert "N1 block, Nagpur district" in placed[0].sentence()


def test_a_point_outside_every_block_is_refused_not_moved(tmp_path: Path) -> None:
    placed = _locator(tmp_path).locate([Site("At sea", 15.0, 70.0), Site("Swapped", 79.5, 21.5),
                                        Site("Bad", 120.0, 79.0)])
    assert placed[0].place is None and placed[0].reason == OUTSIDE
    assert placed[1].place is None and "wrong way round" in placed[1].reason  # swapped: reported, no guess
    assert placed[2].place is None and "not valid" in placed[2].reason


def test_sites_in_one_block_share_values_and_the_answer_says_so(tmp_path: Path) -> None:
    placed = _locator(tmp_path).locate([Site("Depot", 21.2, 79.2), Site("Office", 21.8, 79.8), Site("Yard", 21.5, 80.5)])
    notes = same_block_notes(placed)
    assert len(notes) == 1 and "Depot and Office" in notes[0] and "same values" in notes[0]


def test_coordinates_must_be_written_in_the_users_words() -> None:
    words = "Our depot is at 21.15, 79.09 near Nagpur."
    assert numbers_in_words(Site("Depot", 21.15, 79.09), words)
    assert not numbers_in_words(Site("Depot", 21.15, 79.9), words)


# ----- sites in a conversation (loop and planner) -----------------------------------------------------------
from test_assistant_loop import FLOOD, METRICS, SLUG, _RoutingModel, _write_blocks, bundle  # noqa: E402,F401
from india_resilience_tool.assistant.loop import Assistant  # noqa: E402
from india_resilience_tool.assistant.sites import Placement  # noqa: E402


class _FakeLocator:
    def __init__(self, blocks: dict) -> None:
        self.blocks = blocks

    def locate(self, sites):
        return [Placement(s, self.blocks.get(s.name)) if s.name in self.blocks else
                Placement(s, None, OUTSIDE) for s in sites]


def _site_assistant(bundle, replies, sites):  # noqa: F811
    _write_blocks(bundle)
    model = _RoutingModel(replies, {"clarity": "clear", "need": None, "families": [], "term": None, "sites": sites})
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False)
    blocks = {p.block: p for p in assistant.planner.blocks()}
    assistant._site_locator = _FakeLocator({"Plant A": blocks["N1"], "Plant B": blocks["N2"]})
    return assistant, model


def test_two_sites_with_coordinates_are_compared_on_their_blocks(bundle) -> None:  # noqa: F811
    sites = [{"name": "Plant A", "lat": 21.1, "lon": 79.1}, {"name": "Plant B", "lat": 21.2, "lon": 79.3}]
    assistant, _ = _site_assistant(bundle, [{"task": "compare_places", "places": ["Plant A", "Plant B"],
                                             "families": []}], sites)
    answer = assistant.ask("Plant A at 21.1, 79.1 or Plant B at 21.2, 79.3: which faces less climate hazard?")
    assert answer.kind == "analysis" and [p.block for p in answer.plan.places] == ["N1", "N2"]
    assert answer.plan.all_hazards and answer.text.startswith("**Your sites**")
    assert "Plant A (21.1, 79.1) is in N1 block" in answer.text and "whole block" in answer.text


def test_coordinates_not_in_the_users_words_are_ignored(bundle) -> None:  # noqa: F811
    sites = [{"name": "Plant A", "lat": 21.1, "lon": 79.1}]
    assistant, _ = _site_assistant(bundle, [{"task": "profile", "places": ["Nagpur"]}], sites)
    answer = assistant.ask("What are the main hazards in Nagpur?")
    assert not answer.plan.site_placements and answer.plan.places[0].district == "Nagpur"


def test_a_site_outside_every_block_is_declined_honestly(bundle) -> None:  # noqa: F811
    sites = [{"name": "Offshore rig", "lat": 15.0, "lon": 70.0}]
    assistant, _ = _site_assistant(bundle, [{"task": "profile", "places": ["Offshore rig"]}], sites)
    answer = assistant.ask("How will climate change affect our offshore rig at 15.0, 70.0?")
    assert answer.kind == "unsupported" and "not inside any published Indian block" in answer.text


def _three_plots(bundle, replies):  # noqa: F811
    sites = [{"name": "Plant A", "lat": 21.1, "lon": 79.1}, {"name": "Plant B", "lat": 21.2, "lon": 79.3},
             {"name": "Plant C", "lat": 21.5, "lon": 80.5}]
    first = {"task": "compare_places", "places": ["Plant A", "Plant B", "Plant C"], "families": []}
    assistant, model = _site_assistant(bundle, [first, *replies], sites)
    blocks = {p.block: p for p in assistant.planner.blocks()}
    assistant._site_locator = _FakeLocator({"Plant A": blocks["N1"], "Plant B": blocks["N1"], "Plant C": blocks["N2"]})
    opener = assistant.ask("Plant A at 21.1, 79.1, Plant B at 21.2, 79.3 and Plant C at 21.5, 80.5: compare them.")
    return assistant, model, opener


def test_a_follow_up_naming_earlier_sites_reads_them_as_their_block(bundle) -> None:  # noqa: F811
    # W3-07 regression (2026-12-12): "Plot A or Plot B?" came back as "which blocks do you mean?". Both sites are in
    # one block, so the comparison is sent back and the answer is for that block, repeating where each site fell.
    replies = [{"task": "compare_places", "places": ["Plant A", "Plant B"], "families": ["extreme heat"]},
               {"task": "compare_periods", "places": ["Plant A", "Plant B"], "families": ["extreme heat"]},
               {"kind": "choose", "metrics": [SLUG], "reason": "It fits."}, "Both plants share N1's values."]
    assistant, _, opener = _three_plots(bundle, replies)
    answer = assistant.ask("Does Plant A or Plant B get more extreme heat?", previous=opener.plan)
    sent_back = [s for s in answer.trace if s["step"] == "task" and s.get("errors")]
    assert sent_back and "both in" in sent_back[0]["errors"][0]
    assert answer.kind == "analysis" and [p.block for p in answer.plan.places] == ["N1"]
    assert [p.site.name for p in answer.plan.site_placements] == ["Plant A", "Plant B"]
    assert answer.same_block_groups and "Plant A" in answer.text


def test_a_write_up_after_a_turn_on_some_sites_covers_every_site(bundle) -> None:  # noqa: F811
    replies = [{"task": "compare_periods", "places": ["Plant A", "Plant B"], "families": ["extreme heat"]},
               {"kind": "choose", "metrics": [SLUG], "reason": "It fits."}, "Both plants share N1's values.",
               "Both plants share N1's values.", {"task": "briefing", "places": [], "families": []},
               "The memo compares the plants."]
    assistant, _, opener = _three_plots(bundle, replies)
    narrowed = assistant.ask("How does extreme heat change at Plant A and Plant B?", previous=opener.plan)
    assert [p.block for p in narrowed.plan.places] == ["N1"]
    memo = assistant.ask("Put the three plants into a site comparison memo.", previous=narrowed.plan)
    assert memo.kind == "briefing"
    assert [p.block for p in memo.plan.places] == ["N1", "N2"]
    assert [p.site.name for p in memo.plan.site_placements] == ["Plant A", "Plant B", "Plant C"]


def test_a_reply_naming_one_options_district_picks_that_option(bundle) -> None:  # noqa: F811
    # W3-13 regression (2026-12-13 run): "The one near Pune" did not settle which Khed, so the question repeated.
    from test_assistant_loop import _write_blocks
    _write_blocks(bundle, extra=(("Wardha", "N1", 140.0),))  # a second block named N1, in Wardha district
    task = {"task": "compare_places", "places": ["N2", "N1"], "level": "block", "families": []}
    model = _RoutingModel([task, task], {"clarity": "clear", "need": None, "families": [], "term": None, "sites": []})
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False)
    first = assistant.ask("Compare N2 and N1 block across every hazard.")
    assert first.kind == "clarify" and first.plan.clarify_question == "Which place do you mean?"
    second = assistant.ask("The one in Wardha.", pending=first.pending)
    assert second.kind == "analysis" and [(p.block, p.district) for p in second.plan.places] == [
        ("N2", "Nagpur"), ("N1", "Wardha")]
