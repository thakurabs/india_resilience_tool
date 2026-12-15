"""Rainfall post-processing study, EMOS+ (CHG-1050): neighbourhood predictors, wider links, seasons."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("scipy.stats")  # research code: runs in ~/.venvs/postproc, skipped in the job's env
pe = pytest.importorskip("early_warning.postproc_emos")
pp = pytest.importorskip("early_warning.postproc_emos_plus")

STEP = 0.25


def _grid(rows: int, cols: int, drop: tuple = ()) -> tuple[np.ndarray, np.ndarray]:
    cells = [(r, c) for r in range(rows) for c in range(cols) if (r, c) not in drop]
    lat = np.array([12.0 + r * STEP for r, _ in cells])
    lon = np.array([78.0 + c * STEP for _, c in cells])
    return lat, lon


def test_block_neighbourhood_matches_brute_force_including_edges_and_holes():
    lat, lon = _grid(5, 6, drop=((2, 3),))
    rain = np.random.default_rng(3).gamma(0.5, 6.0, size=(20, len(lat)))
    q90, md = pp.neighbourhood_stats(rain, pp.block_neighbours(lat, lon))
    for n in range(len(lat)):
        blk = [m for m in range(len(lat)) if abs(lat[m] - lat[n]) < STEP * 1.5 and abs(lon[m] - lon[n]) < STEP * 1.5]
        wettest = rain[:, blk].max(axis=1)
        assert q90[n] == pytest.approx(np.percentile(wettest, 90))
        brute = np.mean([abs(a - b) for i, a in enumerate(wettest) for b in np.delete(wettest, i)])
        assert md[n] == pytest.approx(brute)


def test_corner_point_block_has_four_cells():
    lat, lon = _grid(3, 3)
    nb = pp.block_neighbours(lat, lon)
    assert len(set(nb[0])) == 4 and len(set(nb[4])) == 9


def test_wider_links_reduce_to_phase_one_when_new_terms_are_zero():
    rng = np.random.default_rng(4)
    X = {"m": rng.gamma(0.6, 5, 50), "pop": rng.uniform(0, 1, 50), "md": rng.gamma(0.6, 3, 50),
         "c_obs": np.full(50, 4.0), "c_fc": np.full(50, 3.5), "nb_q90": rng.gamma(0.8, 9, 50), "nb_md": rng.gamma(0.6, 4, 50)}
    p1 = pe.P0
    p_plus = np.r_[p1[:4], 0.0, p1[4:6], 0.0, 0.0, p1[6]]
    k1, t1, d1, _mu, _s = pe.csgd_params(p1, X)
    k2, t2, d2 = pp.params(p_plus, X)
    assert k2 == pytest.approx(k1) and t2 == pytest.approx(t1) and d2 == d1


def test_spread_grows_with_neighbourhood_gap():
    X = {"m": np.array([2.0, 2.0]), "pop": np.array([0.5, 0.5]), "md": np.array([2.0, 2.0]), "c_obs": np.array([4.0, 4.0]),
         "c_fc": np.array([4.0, 4.0]), "nb_q90": np.array([2.0, 30.0]), "nb_md": np.array([2.0, 2.0])}
    p = pp.P0.copy()
    p[7] = 0.5                                                     # b3
    k, theta, _d = pp.params(p, X)
    sigma = np.sqrt(k) * theta
    assert sigma[1] > sigma[0]
    # Note: at fixed mu a larger sigma moves mass towards zero AND stretches the tail, so q90 can fall;
    # in this case the far tail (P(>= 20 mm)) gains.
    q = pp.predict(p, X)
    assert q["p20"][1] > q["p20"][0]


def test_season_boundaries():
    days = pd.Series(["20250531", "20250601", "20250930", "20251001", "20251231", "20260101"])
    assert pp.season_of(days).tolist() == ["dry", "sw", "sw", "ne", "ne", "dry"]


def test_predict_quantiles_ordered_and_probabilities_monotone():
    rng = np.random.default_rng(5)
    X = {"m": rng.gamma(0.6, 5, 40), "pop": rng.uniform(0, 1, 40), "md": rng.gamma(0.6, 3, 40),
         "c_obs": np.full(40, 4.0), "c_fc": np.full(40, 4.0), "nb_q90": rng.gamma(0.8, 9, 40), "nb_md": rng.gamma(0.6, 4, 40)}
    p = pp.predict(pp.P0, X, y=np.zeros(40))
    assert np.all(p["q25"] <= p["q75"]) and np.all(p["q75"] <= p["q90"]) and np.all(p["q90"] <= p["q95"])
    assert np.all((p["p2.5"] >= p["p10"]) & (p["p10"] >= p["p20"]))
    assert np.all(np.isfinite(p["crps"])) and np.all(p["crps"] >= 0)


def test_heavy_day_exceedance_ignores_dry_days():
    R = pd.DataFrame({"obs": [0.0, 0.0, 25.0, 30.0], "q90_raw": [0.0, 0.0, 10.0, 40.0], "crps_raw": 1.0,
                      "q90_nmep": [0.0, 0.0, 10.0, 40.0]})
    s = pp.scores(R).set_index("method")
    assert s.loc["raw", "heavy>q90_%"] == 50.0
