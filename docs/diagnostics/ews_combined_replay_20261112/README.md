# Frozen combined-forecast pilot outputs — CHG-0841

Open `report.html` locally for the interactive comparison. Read
[the results guide](../../../early_warning/COMBINED_REPLAY_RESULTS.md) for source
qualification, methods, interpretation and reproduction commands.

- `coverage.json`: common cohort, missing GEFS dates, member counts and windows.
- `source_qualification.json`: measured retrieval/parity checks, including the
  coarse/native GEFS mismatch; transport summaries and bytes.
- `results.json`: all probability scores and reliability bins; held-out folds,
  training transforms and fitted coefficients; declared timing/threshold limits.
- `probability_scores.csv`: compact common-sample Brier/log-loss comparisons.
- `predictions_imerg.csv`, `predictions_cmorph.csv`: auditable held-out targets
  and candidate probabilities, using each reference separately.
- `alert_scores.csv`, `case_scores.csv`: warning outcomes for every declared
  cutoff/reference/case, with warning duration alongside event-overlap hits.
- `original_ifs_screening.csv`: existing twice-daily IFS rule on its original
  cadence; do not treat it as the same daily common-window cohort.
- `sensitivity_24h/`: 24-hour assumed GEFS availability with 10% outlook and
  20% preparation. Changes both timing and thresholds, not latency alone.

The main report assumes 12-hour GEFS availability and sweeps 10%, 20%, 30%, 50%
cutoffs at both stages. Publication timing and business thresholds are
unqualified. The 1-degree GEFS feed is not native quarter-degree GEFS. Nine
missing cycles are excluded from every candidate. The study is retrospective
period-held-out validation, not a calibrated model available operationally in
2024. It does not change the live rule or send messages.
