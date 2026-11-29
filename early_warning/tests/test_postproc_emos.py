"""Rainfall post-processing study (phase 1): the CSGD maths is checked against brute force."""
from __future__ import annotations

import numpy as np
import pytest

stats = pytest.importorskip("scipy.stats")  # research code: runs in ~/.venvs/postproc, skipped in the job's env
pe = pytest.importorskip("early_warning.postproc_emos")


@pytest.mark.parametrize("k,theta,delta,y", [(0.5, 8.0, -1.0, 0.0), (0.5, 8.0, -1.0, 12.0), (2.0, 3.0, -0.2, 4.0),
                                            (0.3, 20.0, -2.0, 60.0), (5.0, 1.0, -0.01, 0.0)])
def test_closed_form_crps_matches_monte_carlo(k, theta, delta, y):
    rng = np.random.default_rng(1)
    x = np.maximum(0.0, delta + stats.gamma.rvs(k, scale=theta, size=400_000, random_state=rng))
    x2 = rng.permutation(x)
    mc = np.mean(np.abs(x - y)) - 0.5 * np.mean(np.abs(x - x2))      # CRPS = E|X-y| - 0.5 E|X-X'|
    assert pe.csgd_crps(np.array([y]), k, theta, delta)[0] == pytest.approx(mc, rel=0.02, abs=0.02)


def test_mean_absolute_difference_formula_used_for_the_ensemble_spread():
    r = np.random.default_rng(2).gamma(0.6, 5.0, size=(50, 3))
    n = len(r)
    srt = np.sort(r, axis=0)
    md = (2 * np.arange(1, n + 1) - n - 1) @ srt * 2 / (n * (n - 1))
    brute = np.array([np.mean([abs(a - b) for i, a in enumerate(r[:, j]) for b in np.delete(r[:, j], i)]) for j in range(3)])
    assert md == pytest.approx(brute)


def test_predict_gives_ordered_quantiles_and_sane_probabilities():
    X = {"m": np.array([0.0, 2.0, 15.0]), "pop": np.array([0.0, 0.6, 1.0]), "md": np.array([0.0, 2.0, 10.0]),
         "c_obs": np.array([3.0, 3.0, 3.0]), "c_fc": np.array([3.0, 3.0, 3.0])}
    p = pe.predict(pe.P0, X)
    assert np.all(p["q25"] <= p["q75"]) and np.all(p["q75"] <= p["q90"])
    assert np.all((p["p2.5"] >= p["p10"]) & (p["p10"] >= p["p20"]))
    assert p["p2.5"][2] > p["p2.5"][0]                                  # wetter ensemble, higher chance
