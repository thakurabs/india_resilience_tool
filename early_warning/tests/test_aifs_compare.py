"""AIFS vs IFS comparison (CHG-1052): window maths, file paths, scores."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

ac = pytest.importorskip("early_warning.aifs_compare")


def test_window_from_6h_is_exact_for_uniform_rain_and_never_negative():
    rate = 0.5                                                   # mm per hour, uniform
    acc = {s: np.array([rate * s]) for s in (12, 15, 18, 36, 39, 42)}
    w = ac.window_from_6h(acc[12], acc[18], acc[36], acc[42])
    assert w[0] == pytest.approx(acc[39][0] - acc[15][0]) == pytest.approx(12.0)
    assert ac.window_from_6h(np.array([5.0]), np.array([5.0]), np.array([4.9]), np.array([4.9]))[0] == 0.0


def test_window_from_6h_splits_a_burst_inside_a_step_evenly():
    # 6 mm falls between 12 and 18 UTC-step: the estimate counts half of it (exact value 0 to 6)
    w = ac.window_from_6h(np.array([0.0]), np.array([6.0]), np.array([6.0]), np.array([6.0]))
    assert w[0] == pytest.approx(3.0)


def test_paths_point_at_the_previous_days_12_utc_run():
    run = pd.Timestamp("2026-11-26T12:00Z")
    assert ac.aifs_paths(run, 36) == ["20261126/12z/aifs-ens/0p25/enfo/20261126120000-36h-enfo-cf",
                                      "20261126/12z/aifs-ens/0p25/enfo/20261126120000-36h-enfo-pf"]
    assert ac.ifs_paths(run, 12) == ["20261126/12z/ifs/0p25/enfo/20261126120000-12h-enfo-ef"]


def test_roc_area_matches_brute_force_with_ties():
    rng = np.random.default_rng(6)
    p = rng.choice([0.0, 0.1, 0.5, 0.9], 200)
    ev = rng.random(200) < p
    pos, neg = p[ev], p[~ev]
    brute = np.mean([(a > b) + 0.5 * (a == b) for a in pos for b in neg])
    assert ac.roc_area(p, ev) == pytest.approx(brute)
    assert np.isnan(ac.roc_area(p, np.zeros(200, bool)))


def test_ensemble_features_crps_matches_definition():
    rng = np.random.default_rng(7)
    r = rng.gamma(0.6, 6.0, size=(50, 4))
    f = ac.ensemble_features(r, 1, np.array([0, 1, 2]), obs=7.0)
    x = r[:, 1]
    brute = np.abs(x - 7.0).mean() - 0.5 * np.mean(np.abs(x[:, None] - x[None, :])) * 50 / 49
    assert f["crps"] == pytest.approx(brute)
    assert f["nmep"] == pytest.approx(np.percentile(r[:, :3].max(axis=1), 90))
    assert f["p2.5"] >= f["p10"] >= f["p20"]


def test_combine_pools_members_on_common_days():
    a = {"d1": np.ones((51, 3)), "d2": np.ones((51, 3))}
    b = {"d1": np.zeros((50, 3))}
    c = ac.combine(a, b)
    assert list(c) == ["d1"] and c["d1"].shape == (101, 3)
