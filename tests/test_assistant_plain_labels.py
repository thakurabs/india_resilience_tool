"""CHG-1116: user-facing metric names are complete, code-free and distinct."""

from __future__ import annotations

import re

from india_resilience_tool.assistant.permitted_metrics import PERMITTED_METRICS
from india_resilience_tool.assistant.plain_labels import PLAIN_LABELS

# Index codes users should never see in a metric name (user decision 2026-12-10).
_CODE = re.compile(r"\b(?:TX|TN|TR|TM|SPI\d*|Rx\d|R\d+(?:mm|p)|CDD|CWD|CSDI|WSDI|HWFI)\w*|\bp\d{2}\b|P/PET|#")


def test_every_published_metric_has_one_plain_name() -> None:
    assert set(PLAIN_LABELS) == set(PERMITTED_METRICS)


def test_plain_names_carry_no_index_codes() -> None:
    assert [slug for slug, label in PLAIN_LABELS.items() if _CODE.search(label.name)] == []


def test_plain_names_are_distinct() -> None:
    names = [label.name.lower() for label in PLAIN_LABELS.values()]
    assert len(names) == len(set(names))
