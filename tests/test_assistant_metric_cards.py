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


def test_every_card_states_the_1990_2010_reference_and_no_planned_move() -> None:
    # CHG-1270 regression guard: ten percentile cards said "1981–2010 reference" with "IRT plans to move it ... which
    # will change the values" (baseline audit 2026-12-10, row 9), and the SPI cards said 1981–2010 while the
    # explain_term SPI record said 1990–2010, so users got both answers. The assistant states 1990–2010 everywhere
    # (user rulings 2026-12-23 and 2026-12-27; for SPI it follows the Technical Guidance Note).
    for card in CARDS:
        text = f"{card.measures} {' '.join(card.use_for)} {card.not_for} {card.notes}"
        assert "1981" not in text and "plans to move" not in text, card.slug
    assert "1990–2010" in CARDS_BY_SLUG["spi3_max_spell_lt_minus1"].not_for + \
        CARDS_BY_SLUG["spi3_max_spell_lt_minus1"].measures + CARDS_BY_SLUG["tx90p_hot_days_pct"].measures


def test_cards_stay_draft_until_reviewed() -> None:
    assert {card.status for card in CARDS} == {DRAFT}


def test_concern_defaults_use_permitted_metrics_and_stay_draft() -> None:
    from india_resilience_tool.assistant.metric_cards import CONCERN_DEFAULTS
    for item in CONCERN_DEFAULTS:
        assert {item.default, *item.alternatives} <= PERMITTED_METRICS, item.concern
        assert item.default not in item.alternatives and item.status == DRAFT
    assert not any("risk" in item.concern for item in CONCERN_DEFAULTS)  # broad risk always asks
