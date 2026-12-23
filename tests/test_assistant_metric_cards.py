"""Guards for CHG-1014: one draft card per permitted metric, with valid cross-references."""

from __future__ import annotations

from india_resilience_tool.assistant.metric_cards import CARDS, CARDS_BY_SLUG, DRAFT, PLANNED_REFERENCE_NOTE
from india_resilience_tool.assistant.permitted_metrics import PERMITTED_METRICS
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG


def test_every_permitted_metric_has_exactly_one_card() -> None:
    assert len(CARDS) == len(CARDS_BY_SLUG)
    assert set(CARDS_BY_SLUG) == PERMITTED_METRICS


def test_cards_are_complete_and_cross_references_are_permitted() -> None:
    for card in CARDS:
        assert card.family and card.measures and card.use_for and card.not_for, card.slug
        for slug, distinction in card.related:
            assert slug in PERMITTED_METRICS and slug != card.slug and distinction, (card.slug, slug)


def test_cards_on_the_old_reference_period_say_it_will_change() -> None:
    # Option A (2026-11-25): state the period the code uses; flag every metric not yet on 1990–2010.
    on_old_period = {slug for slug in PERMITTED_METRICS
                     if tuple(METRICS_BY_SLUG[slug].params.get("baseline_years", (1990, 2010))) != (1990, 2010)}
    flagged = {card.slug for card in CARDS if PLANNED_REFERENCE_NOTE in card.notes}
    assert on_old_period <= flagged
    assert all("1981–2010" in f"{card.measures} {card.not_for}" for card in CARDS if card.slug in on_old_period)


def test_cards_stay_draft_until_reviewed() -> None:
    assert {card.status for card in CARDS} == {DRAFT}


def test_concern_defaults_use_permitted_metrics_and_stay_draft() -> None:
    from india_resilience_tool.assistant.metric_cards import CONCERN_DEFAULTS
    for item in CONCERN_DEFAULTS:
        assert {item.default, *item.alternatives} <= PERMITTED_METRICS, item.concern
        assert item.default not in item.alternatives and item.status == DRAFT
    assert not any("risk" in item.concern for item in CONCERN_DEFAULTS)  # broad risk always asks
