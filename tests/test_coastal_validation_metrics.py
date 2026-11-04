"""Scientific scores must not manufacture observations or hide missing support."""
# ruff: noqa: E402 -- optional dependency guards precede imports.

import pytest

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
from tools.coastal.validation_metrics import (
    error_scores,
    gauge_scores,
    depth_scores,
    extent_scores,
    review_numerics,
)


def test_numerical_review_cannot_overwrite_existing_evidence(tmp_path):
    target = tmp_path / "accepted_evidence.json"
    target.write_text('{"original":true}')
    with pytest.raises(FileExistsError):
        review_numerics(tmp_path / "missing_spec.yml", target)
    assert target.read_text() == '{"original":true}'


def test_known_errors_and_missing_pairs():
    s = error_scores(np.array([0, 1, np.nan]), np.array([1, 0, 100]))
    assert s["paired_count"] == 2
    assert s["rmse_m"] == 1 and s["bias_m"] == 0 and s["mae_m"] == 1
    assert s["p90_absolute_error_m"] == 1
    assert error_scores(np.array([]), np.array([]))["rmse_m"] is None
    assert error_scores(np.array([np.nan]), np.array([2]))["paired_count"] == 0
    assert error_scores(np.array([1]), np.array([1]))["rmse_m"] == 0
    assert error_scores(np.array([0, 0]), np.array([1e308, 1e308]))["rmse_m"] == 1e308


@pytest.mark.parametrize(
    "a,b", [([1], [1, 2]), ([[1]], [[1]]), ([np.inf], [1]), ([1], [-np.inf])]
)
def test_invalid_error_inputs_fail(a, b):
    with pytest.raises(ValueError):
        error_scores(np.array(a), np.array(b))


def _gauge():
    t = pd.date_range("2013-10-12", periods=11, freq="h", tz="UTC")
    a = np.array([0, 0.1, 0.3, 0.5, 0.8, 1, 0.8, 0.5, 0.3, 0.1, 0])
    return pd.DataFrame(dict(time=t.astype(str), observed_m=a, simulated_m=a, qc=1))


def _score(f):
    return gauge_scores(f, "2013-10-12T00:00:00Z", "2013-10-12T10:00:00Z", 3600)


def test_gauge_missing_rows_count_against_fixed_window_and_no_demeaning():
    f = _gauge()
    assert _score(f)["metric_status"] == "PASS"
    assert _score(f.drop(index=[0, 1]))["metric_status"] == "INCOMPLETE"
    f.simulated_m += 0.2
    s = _score(f)
    assert s["bias_m"] == pytest.approx(0.2)
    assert s["metric_status"] == "FAIL"  # no fitting away the datum error


def test_peaks_use_full_series_not_only_overlapping_valid_observations():
    f = _gauge()
    f.loc[0, "observed_m"] = np.nan
    f.loc[0, "simulated_m"] = 2
    s = _score(f)
    assert s["paired_coverage"] == pytest.approx(10 / 11)
    assert s["rmse_m"] == 0
    assert s["absolute_peak_error_m"] == 1
    assert s["absolute_peak_timing_error_hours"] == 5
    assert s["metric_status"] == "FAIL"
    f.observed_m = np.nan
    assert _score(f)["metric_status"] == "INCOMPLETE"


def test_qc_exclusions_are_not_interpolated_or_treated_as_zero():
    f = _gauge()
    f.loc[:2, "qc"] = 9
    assert _score(f)["paired_count"] == 8
    assert _score(f)["metric_status"] == "INCOMPLETE"


@pytest.mark.parametrize(
    "mutation", ["naive", "duplicate", "reversed", "off_grid", "outside"]
)
def test_gauge_clock_errors_fail(mutation):
    f = _gauge()
    if mutation == "naive":
        f.loc[0, "time"] = "2013-10-12T00:00:00"
    if mutation == "duplicate":
        f.loc[1, "time"] = f.loc[0, "time"]
    if mutation == "reversed":
        f = f.iloc[::-1]
    if mutation == "off_grid":
        f.loc[0, "time"] = "2013-10-12T00:01:00Z"
    if mutation == "outside":
        f.loc[0, "time"] = "2013-10-11T00:00:00Z"
    with pytest.raises(ValueError):
        _score(f)


@pytest.mark.parametrize("cadence", [0, -1, True, 3600.5])
def test_invalid_cadence_fails(cadence):
    with pytest.raises(ValueError):
        gauge_scores(_gauge(), "2013-10-12T00:00:00Z", "2013-10-12T10:00:00Z", cadence)


def _marks(n=20):
    return pd.DataFrame(
        dict(
            sample_id=[f"H{i}" for i in range(n)],
            x=np.arange(n),
            y=0,
            land_class=(["wetland", "settlement", "floodplain"] * 7)[:n],
            observed_m=1.0,
            simulated_m=1.1,
        )
    )


def test_depth_requires_20_spatially_independent_marks_and_land_classes():
    assert depth_scores(_marks())["metric_status"] == "PASS"
    assert depth_scores(_marks(19))["metric_status"] == "INCOMPLETE"
    f = _marks()
    f.land_class = "wetland"
    assert depth_scores(f)["metric_status"] == "INCOMPLETE"
    f = _marks()
    f.simulated_m += 1
    assert depth_scores(f)["metric_status"] == "FAIL"
    f = _marks()
    f.simulated_m = np.nan
    assert depth_scores(f)["metric_status"] == "INCOMPLETE"
    f = _marks()
    f.loc[1, "x"] = f.loc[0, "x"]
    with pytest.raises(ValueError, match="distinct"):
        depth_scores(f)
    f = _marks()
    f.loc[1, "sample_id"] = f.loc[0, "sample_id"]
    with pytest.raises(ValueError, match="unique"):
        depth_scores(f)
    f = _marks()
    f.loc[0, "observed_m"] = -1
    with pytest.raises(ValueError, match="nonnegative"):
        depth_scores(f)


def test_extent_metrics_use_areas_and_preserve_unknown_pixels():
    a = np.array([[1, 1, 0, np.nan]])
    b = np.array([[1, 0, 1, 1]], dtype=float)
    w = np.array([[6, 2, 1, 100]])
    s = extent_scores(a, b, w)
    assert s["hits_m2"] == 6 and s["misses_m2"] == 2 and s["false_alarms_m2"] == 1
    assert s["csi"] == pytest.approx(6 / 9)
    assert s["pod"] == pytest.approx(6 / 8)
    assert s["far"] == pytest.approx(1 / 7)
    assert s["paired_valid_area_m2"] == 9 and s["metric_status"] == "PASS"
    b[0, 1] = np.nan
    assert extent_scores(a, b, w)["metric_status"] == "INCOMPLETE"


@pytest.mark.parametrize("value", [0, np.nan])
def test_all_dry_or_unknown_extent_is_not_perfect_flood_skill(value):
    a = np.full((2, 2), value)
    s = extent_scores(a, a, np.ones((2, 2)))
    assert s["csi"] is None and s["metric_status"] == "INCOMPLETE"


def test_missing_all_observed_flood_is_a_failure_not_incomplete():
    s = extent_scores(np.ones((1, 1)), np.zeros((1, 1)), np.ones((1, 1)))
    assert s["pod"] == 0 and s["csi"] == 0 and s["far"] is None
    assert s["metric_status"] == "FAIL"
    s = extent_scores(np.empty((0, 0)), np.empty((0, 0)), np.empty((0, 0)))
    assert s["metric_status"] == "INCOMPLETE"


@pytest.mark.parametrize(
    "a,b,w",
    [
        ([[2]], [[1]], [[1]]),
        ([[1]], [[np.inf]], [[1]]),
        ([[1]], [[1]], [[-1]]),
        ([[1]], [[1, 0]], [[1]]),
    ],
)
def test_invalid_extent_support_fails(a, b, w):
    with pytest.raises(ValueError):
        extent_scores(np.array(a), np.array(b), np.array(w))
