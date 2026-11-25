"""Guards for CHG-1014: one draft card per permitted metric, with valid cross-references."""

from __future__ import annotations

from india_resilience_tool.assistant.metric_cards import CARDS, CARDS_BY_SLUG, DRAFT
from india_resilience_tool.assistant.permitted_metrics import PERMITTED_METRICS


def test_every_permitted_metric_has_exactly_one_card() -> None:
    assert len(CARDS) == len(CARDS_BY_SLUG)
    assert set(CARDS_BY_SLUG) == PERMITTED_METRICS


def test_cards_are_complete_and_cross_references_are_permitted() -> None:
    for card in CARDS:
        assert card.family and card.measures and card.use_for and card.not_for, card.slug
        for slug, distinction in card.related:
            assert slug in PERMITTED_METRICS and slug != card.slug and distinction, (card.slug, slug)


def test_cards_stay_draft_until_reviewed() -> None:
    assert {card.status for card in CARDS} == {DRAFT}
