"""Guards for CHG-1013: Ask IRT uses only metrics published in the web tool."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from india_resilience_tool.assistant import catalogue, loop, plan
from india_resilience_tool.assistant.catalogue import build_catalogue
from india_resilience_tool.assistant.data import BundleReader
from india_resilience_tool.assistant.permitted_metrics import PERMITTED_METRICS, MetricNotPermitted
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG
from tools.optimized.assistant_permitted_metrics import compare, delivery_metrics

UNPUBLISHED = next(slug for slug in sorted(METRICS_BY_SLUG) if slug not in PERMITTED_METRICS)


def test_permitted_list_matches_the_delivery_size_and_registry() -> None:
    assert len(PERMITTED_METRICS) == 60
    assert PERMITTED_METRICS <= set(METRICS_BY_SLUG)


def test_every_metric_the_assistant_names_is_permitted() -> None:
    named = {
        *catalogue.HEAT_METRICS, *catalogue.SHORTLIST_METRICS, catalogue.SCREEN_HEAT_METRIC,
        catalogue.SCREEN_DROUGHT_METRIC, catalogue.HEATWAVE_DAYS, loop.BRIEF_RAIN_METRIC,
        plan.OUTDOOR_WORK_METRIC, plan.TROPICAL_NIGHTS_METRIC, *loop.TEMPERATURE_METRICS,
        *(slug for item in catalogue.INTERPRETATIONS for slug in (item.metric, *item.alternatives)),
    }
    assert named - PERMITTED_METRICS == set()


def test_reader_and_catalogue_refuse_an_unpublished_metric(tmp_path: Path) -> None:
    prefix = METRICS_BY_SLUG[UNPUBLISHED].periods_metric_col
    path = tmp_path / "metrics" / UNPUBLISHED / "masters" / "admin" / "district" / "state=Alpha.parquet"
    path.parent.mkdir(parents=True)
    pd.DataFrame({"state": ["Alpha"], "district": ["One"], "district_key": ["alpha|one"],
                  f"{prefix}__ssp245__2040-2060__mean": [1.0]}).to_parquet(path)
    with pytest.raises(MetricNotPermitted):
        BundleReader(tmp_path).master(UNPUBLISHED, "Alpha")
    with pytest.raises(MetricNotPermitted):
        build_catalogue(tmp_path, (UNPUBLISHED,))


def test_delivery_check_reports_both_directions(tmp_path: Path) -> None:
    for slug in ("txx_annual_max", "new_metric"):
        (tmp_path / "metrics" / slug).mkdir(parents=True)
    extra, missing = compare(delivery_metrics(tmp_path), frozenset({"txx_annual_max", "retired_metric"}))
    assert extra == ["new_metric"] and missing == ["retired_metric"]
