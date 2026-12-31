"""Guard numerical fitting, missing-data handling and historical source semantics."""
import math
from pathlib import Path

import netCDF4
import numpy as np
import pandas as pd
import pytest

from early_warning.calibration import fit_logistic, probability_scores
from early_warning.gfs_history import VARIABLE, parse_subset
from early_warning.sites import Site
from early_warning.gefs_daily import parse_daily
from early_warning.noaa_rain_field import accumulation_range
from early_warning.probability_replay import ensemble_features, out_of_fold, purged_split, replay_probability, warning_burden
from early_warning import probability_replay as study


def test_logistic_is_symmetric_monotone_and_handles_constant_predictors():
    x = np.array([[-2, 1], [-1, 1], [1, 1], [2, 1]], dtype=float)
    model = fit_logistic(x, np.array([0, 0, 1, 1]))
    p = model.predict(x)
    assert np.all(np.diff(p) > 0)
    assert np.allclose(p, 1-p[::-1])
    assert model.predict(np.array([[0, 1]]))[0] == pytest.approx(0.5)
    assert np.isfinite(model.coefficients).all()


def test_stronger_regularisation_reduces_separation_confidence():
    x, y = np.array([[-10], [-1], [1], [10.0]]), np.array([0, 0, 1, 1])
    weak, strong = fit_logistic(x, y, 0.1), fit_logistic(x, y, 100)
    assert 0.5 < strong.predict(x)[-1] < weak.predict(x)[-1] < 1
    # Prediction must retain the training transform, not refit to the test data.
    assert strong.predict(np.array([[1.0]]))[0] == pytest.approx(strong.predict(x)[2])


@pytest.mark.parametrize("x,y", [([], []), ([[float('nan')]], [1]), ([[1]], [1]),
                                 ([[1], [2]], [0, 0]), ([[1], [2]], [0, 2])])
def test_unusable_training_samples_are_rejected(x, y):
    with pytest.raises(ValueError):
        fit_logistic(np.asarray(x), np.asarray(y))


def test_probability_scores_keep_missing_rows_and_exact_endpoint_probabilities():
    result = probability_scores(np.array([0, 1, 1]), np.array([0.1, 0.9, np.nan]))
    assert result['rows'] == 2 and result['missing_rows'] == 1
    assert result['brier'] == pytest.approx(0.01)
    assert result['log_loss'] == pytest.approx(-math.log(0.9))
    perfect = probability_scores(np.array([0, 1]), np.array([0, 1]))
    assert perfect['brier'] == 0 and sum(b['rows'] for b in perfect['reliability']) == 2
    assert probability_scores(np.array([]), np.array([]))['brier'] is None
    tenths = probability_scores(np.zeros(11), np.arange(11)/10)
    assert sum(b['rows'] for b in tenths['reliability']) == 11


def _subset(path: Path, value: float = 12.0, wrong_bounds: bool = False) -> bytes:
    with netCDF4.Dataset(path, 'w', format='NETCDF3_CLASSIC') as source:
        for name, size in [('time', 2), ('bounds', 2), ('latitude', 2), ('longitude', 2)]:
            source.createDimension(name, size)
        reference = source.createVariable('reftime', 'f8')
        reference.units = 'hours since 2024-11-30 00:00:00'
        reference[...] = 0
        axis = source.createVariable('time', 'f8', ('time',))
        axis.units, axis.bounds = reference.units, 'time_bounds'
        axis[:] = [12, 21]
        bounds = source.createVariable('time_bounds', 'f8', ('time', 'bounds'))
        bounds[:] = [[6 if wrong_bounds else 0, 24], [18, 24]]
        source.createVariable('latitude', 'f8', ('latitude',))[:] = [13.5, 13.25]
        source.createVariable('longitude', 'f8', ('longitude',))[:] = [80, 80.25]
        rain = source.createVariable(VARIABLE, 'f4', ('time', 'latitude', 'longitude'))
        rain.units = 'kg.m-2'
        rain[0] = value
        rain[1] = 999
    return path.read_bytes()


@pytest.mark.parametrize('value', [12.0, float('nan'), 10000.0])
def test_historical_subset_uses_run_accumulation_and_preserves_missing_cells(tmp_path, value):
    payload = _subset(tmp_path/'rain.nc', value)
    site = Site('GUM', 'Gummidipoondi', 'Tamil Nadu', 13.417504, 80.109967)
    row = parse_subset(payload, pd.Timestamp('2024-11-30', tz='UTC'), 24, [site])[0]
    assert (math.isnan(row['tp_mm_since_run_start']) if math.isnan(value)
            else row['tp_mm_since_run_start'] == value)
    assert row['grid_lat'] == 13.5 and row['grid_lon'] == 80
    with pytest.raises(ValueError, match='reference time'):
        parse_subset(payload, pd.Timestamp('2024-12-01', tz='UTC'), 24, [site])
    with pytest.raises(ValueError, match='run-start accumulation'):
        parse_subset(payload, pd.Timestamp('2024-11-30', tz='UTC'), 36, [site])


def test_shorter_accumulation_is_not_a_run_total(tmp_path):
    payload = _subset(tmp_path/'rain.nc', wrong_bounds=True)
    site = Site('GUM', 'Gummidipoondi', 'Tamil Nadu', 13.417504, 80.109967)
    with pytest.raises(ValueError, match='run-start accumulation'):
        parse_subset(payload, pd.Timestamp('2024-11-30', tz='UTC'), 24, [site])


def test_old_noaa_day_labels_select_the_same_interval_as_hours():
    index = ('1:0:d=2024113000:APCP:surface:18-24 hour acc fcst:\n'
             '2:100:d=2024113000:APCP:surface:0-1 day acc fcst:\n'
             '3:300:d=2024113000:TMP:surface:24 hour fcst:\n')
    assert accumulation_range(index, 0, 24) == (100, 299)
    assert accumulation_range(index, 18, 24) == (0, 99)
    with pytest.raises(ValueError, match='found 0'):
        accumulation_range(index, 0, 48)


def test_daily_gefs_flux_conversion_requires_complete_members_and_known_time_support(tmp_path):
    path = tmp_path/'gefs.nc'
    with netCDF4.Dataset(path, 'w', format='NETCDF3_CLASSIC') as source:
        for name, size in [('S', 1), ('M', 31), ('L', 7), ('Y', 1), ('X', 1)]:
            source.createDimension(name, size)
        time_var = source.createVariable('S', 'f8', ('S',))
        time_var.units = 'days since 1960-01-01'
        time_var[:] = [23710]
        source.createVariable('M', 'f4', ('M',))[:] = np.arange(31)
        lead = source.createVariable('L', 'f4', ('L',))
        lead.units, lead.pointwidth = 'days', 1.0
        lead[:] = np.arange(1.5, 8)
        source.createVariable('Y', 'f4', ('Y',))[:] = [13]
        source.createVariable('X', 'f4', ('X',))[:] = [80]
        rain = source.createVariable('pr', 'f8', ('S', 'M', 'L', 'Y', 'X'))
        rain.units, rain.standard_name, rain.missing_value = 'kg m-2 s-1', 'precipitation_flux', -9999.0
        rain[:] = 65/86400
        rain[0, 0, 0, 0, 0] = -9999
    runs = pd.date_range('2024-11-30', '2024-11-30', tz='UTC')
    site = Site('GUM', 'Gummidipoondi', 'Tamil Nadu', 13.417504, 80.109967)
    rows = parse_daily(path.read_bytes(), site, runs)
    assert rows.member.nunique() == 31 and len(rows) == 217
    assert rows.window_start.min() == runs[0]+pd.Timedelta(hours=24)
    assert rows.window_end.max() == runs[0]+pd.Timedelta(hours=192)
    assert rows.rain_mm_24h.isna().sum() == 1
    assert rows.rain_mm_24h.dropna().min() == pytest.approx(65)
    features = ensemble_features(rows, 'gefs', 31, 65)
    assert len(features) == 6  # The incomplete first window cannot supply a probability.


def test_whole_period_holdout_excludes_all_sites_and_neighbouring_run_horizons():
    dates = pd.date_range('2024-10-01', '2024-12-24', tz='UTC')
    frame = pd.DataFrame([{'site_id': site, 'window_end': date,
                           'window_start': date-pd.Timedelta(days=1),
                           'run_time': date-pd.Timedelta(days=2)} for date in dates for site in ['GUM', 'JAJ', 'HAL']])
    start, end = pd.Timestamp('2024-11-24', tz='UTC'), pd.Timestamp('2024-12-03', tz='UTC')
    train, test = purged_split(frame, start, end)
    assert set(frame.loc[test, 'site_id']) == {'GUM', 'JAJ', 'HAL'}
    assert not (train & test).any()
    assert not (set(frame.loc[train, 'run_time']) & set(frame.loc[test, 'run_time']))
    assert ((frame.loc[train, 'window_end'] < start-pd.Timedelta(days=8)) |
            (frame.loc[train, 'window_start'] >= end+pd.Timedelta(days=8))).all()


def test_changing_withheld_outcomes_cannot_change_that_periods_fit():
    dates = pd.date_range('2024-10-02', '2024-12-24', tz='UTC')
    features = pd.DataFrame({'site_id': ['GUM']*len(dates), 'window_end': dates,
                            'window_start': dates-pd.Timedelta(days=1), 'run_time': dates-pd.Timedelta(days=2),
                            'ifs_deterministic_mm': np.where(np.arange(len(dates)) % 3 == 0, 80., 10.),
                            'ifs_fraction': np.where(np.arange(len(dates)) % 3 == 0, .6, .1),
                            'lead_days': np.ones(len(dates))})
    features['ifs_deterministic_scaled'] = np.log1p(features.ifs_deterministic_mm/65)
    observed = features[['site_id', 'window_end']].copy()
    observed['rain_mm_24h'] = np.where(np.arange(len(dates)) % 5 == 0, 100., 0.)
    first, _, _ = out_of_fold(features, observed, 1.0, 65)
    withheld = (observed.window_end >= pd.Timestamp('2024-11-24', tz='UTC')) & (observed.window_end < pd.Timestamp('2024-12-03', tz='UTC'))
    observed.loc[withheld, 'rain_mm_24h'] = 100-observed.loc[withheld, 'rain_mm_24h']
    second, _, _ = out_of_fold(features, observed, 1.0, 65)
    test = first.fold == 'Fengal'
    assert np.allclose(first.loc[test, 'p__logistic_ifs'], second.loc[test, 'p__logistic_ifs'])
    assert np.allclose(first.loc[test, 'p__logistic_ifs_with_deterministic'], second.loc[test, 'p__logistic_ifs_with_deterministic'])


def test_probability_alerts_can_trigger_without_a_deterministic_exceedance_and_use_stage_cutoffs():
    run = pd.Timestamp('2024-11-01', tz='UTC')
    frame = pd.DataFrame({'site_id': ['GUM', 'GUM'], 'run_time': [run, run],
                          'window_start': [run+pd.Timedelta(hours=h) for h in [24, 120]],
                          'window_end': [run+pd.Timedelta(hours=h) for h in [48, 144]],
                          'ifs_available_time': [run+pd.Timedelta(hours=9)]*2,
                          'ifs_deterministic_mm': [0.0, 0.0], 'probability': [.15, .15]})
    events, notices = replay_probability(frame, 'probability', .1, None)
    assert events.first_preparation_at.notna().sum() == 1
    assert 'preparation_email' in set(notices.action)
    events, notices = replay_probability(frame, 'probability', .1, None, preparation_cutoff=.2)
    assert events.first_preparation_at.notna().sum() == 0
    assert set(notices.action) == {'outlook_flag'}


def test_warning_burden_unions_overlapping_intervals_and_clips_to_the_study_period():
    start = pd.Timestamp('2024-11-01', tz='UTC')
    end = start+pd.Timedelta(days=2)
    notices = pd.DataFrame({'site_id': ['GUM', 'GUM', 'JAJ'],
                            'interval_start': [start-pd.Timedelta(days=1), start+pd.Timedelta(hours=12), start+pd.Timedelta(days=1)],
                            'interval_end': [start+pd.Timedelta(days=1), start+pd.Timedelta(hours=36), end+pd.Timedelta(days=1)]})
    result = warning_burden(notices, start, end)
    assert result['warning_site_days'] == 2.5
    assert result['warning_time_fraction'] == pytest.approx(2.5/6)


def test_missing_gefs_cycle_requires_opt_in_and_is_removed_from_every_model(monkeypatch, tmp_path):
    runs = pd.date_range('2024-10-01', '2024-12-15', tz='UTC')
    rows = [{'site_id': site, 'run_time': run, 'window_start': run+pd.Timedelta(days=day),
             'window_end': run+pd.Timedelta(days=day+1), 'rain_mm_24h': 0., 'member': 0}
            for site in study.SITES for run in runs for day in range(8)]
    deterministic = pd.DataFrame(rows)
    ensemble = pd.concat([deterministic.assign(member=i) for i in range(51)], ignore_index=True)
    monkeypatch.setattr(study, 'load_forecast', lambda model, *_: deterministic if model == 'ifs_oper' else ensemble)
    monkeypatch.setattr(study, 'forecast_rolling_24h', lambda frame: frame)
    monkeypatch.setattr(study, 'run_availability', lambda _: pd.DataFrame({
        'run_time': runs, 'available_time': runs+pd.Timedelta(hours=9)}))
    gefs = ensemble[(ensemble.member < 31) & (ensemble.window_start > ensemble.run_time)].copy()
    missing_run = runs[14]
    gefs.loc[gefs.run_time == missing_run, 'rain_mm_24h'] = np.nan
    path = tmp_path/'gefs.parquet'
    gefs.to_parquet(path)
    with pytest.raises(ValueError, match='explicitly opt into'):
        study.build_features(None, path, True, 65)
    frame, coverage = study.build_features(None, path, True, 65, allow_missing_gefs_runs=True)
    assert missing_run not in set(frame.run_time)
    assert len(frame) == 75*3*7
    assert coverage['paired_runs'] == 75
    assert coverage['excluded_gefs_run_dates'] == [missing_run.isoformat()]
    assert coverage['covered_daily_target_ends'] == dict.fromkeys(study.SITES, 82)
