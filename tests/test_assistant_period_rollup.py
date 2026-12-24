"""CHG-1253: per-model figures only where they describe the published value (persona run g1q PD-07).

rank_places ranked the SPI longest-spell measures on per-model period means of yearly values (Kodagu's longest
12-month drought: 0.9 months) while the published value is the period maximum (6.2 months). Small synthetic inputs.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from india_resilience_tool.assistant.catalogue import (PERIOD_MAX_NOTE, PROFILE_ROW_NOTES, build_catalogue,
                                                       yearly_models_match_published)
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG

SPELLS = ("spi3_max_spell_lt_minus1", "spi6_max_spell_lt_minus1", "spi12_max_spell_lt_minus1")


def test_only_measures_rolled_up_by_their_mean_use_yearly_model_figures() -> None:
    # The registry's declared rollup decides, not the name: the longest dry spell is a yearly mean.
    assert not any(yearly_models_match_published(slug) for slug in SPELLS)
    for slug in ("pr_consecutive_dry_days_lt1mm", "spi12_count_events_lt_minus1", "aridity_index_p_over_pet",
                 "txge35_extreme_heat_days"):
        assert yearly_models_match_published(slug), slug


def test_every_period_maximum_measure_carries_the_note() -> None:
    period_max = {slug for slug, spec in METRICS_BY_SLUG.items()
                  if (spec.params or {}).get("period_rollup") == "period_max"}
    assert period_max == set(SPELLS)  # a new period-maximum measure needs its own reviewed note
    assert all(PROFILE_ROW_NOTES[slug] == PERIOD_MAX_NOTE for slug in SPELLS)


def test_the_catalogue_withholds_yearly_model_figures_for_a_period_maximum_measure(tmp_path: Path) -> None:
    slugs = ("spi12_max_spell_lt_minus1", "pr_consecutive_dry_days_lt1mm")
    for slug in slugs:
        prefix = METRICS_BY_SLUG[slug].periods_metric_col
        master = tmp_path / "metrics" / slug / "masters" / "admin" / "district" / "state=Alpha.parquet"
        master.parent.mkdir(parents=True)
        pd.DataFrame({"state": ["Alpha"], "district": ["One"], "district_key": ["alpha|one"],
                      f"{prefix}__ssp245__2040-2060__median": [1.0]}).to_parquet(master)
        (tmp_path / "metrics" / slug / "yearly_models" / "admin" / "district").mkdir(parents=True)
    entries = build_catalogue(tmp_path, slugs)
    assert not entries["spi12_max_spell_lt_minus1"].has_yearly_models
    assert entries["pr_consecutive_dry_days_lt1mm"].has_yearly_models
