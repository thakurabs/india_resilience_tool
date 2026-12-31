# Daily combined-forecast pilot: October–December 2024

CHG-0841, executed 12 November 2026. **The fitted logistic combination did not
improve on the raw ensemble probabilities in this pilot.** An equal model-weight
mixture is a useful combined benchmark to investigate further, not an adopted
industrial warning rule. No live rule, operational replay, dashboard or emails
were changed by this experiment.

[Open the offline comparison report](../docs/diagnostics/ews_combined_replay_20261112/report.html).
Its selectors show both training references, four verification sources, the
declared probability cutoffs and all six weather cases. Full fitted transforms,
coefficients, reliability bins, predictions and score tables accompany it.

## What the four products contribute

| Product | Forecasts per run in this study | Interpretation |
| --- | ---: | --- |
| ECMWF IFS deterministic | 1 | A single predicted weather evolution and rainfall amount. |
| ECMWF IFS ensemble | 51 | Control plus 50 perturbed forecasts; their spread and threshold fractions describe uncertainty. |
| NOAA GFS deterministic | 1 | A second single weather evolution, potentially different from IFS. |
| NOAA GEFS ensemble | 31 | Control plus 30 perturbed forecasts from the NOAA ensemble system. |

GFS deterministic and GEFS are distinct products. A deterministic forecast is
neither a probability of 100% nor necessarily the ensemble mean or control.
Ensemble members are correlated. We calculate each model's fraction separately,
not 82 independent votes; otherwise IFS would get more weight solely because it
has more members. NOAA's [GEFS configuration](https://www.emc.ncep.noaa.gov/emc/pages/numerical_forecast_systems/gefs.php)
documents the 31-member system. The locally extracted 2024 IFS data contain all
51 members; the separate saved 2026 snapshot has only 50.

For a common site and 24-hour window, let `q_IFS` and `q_GEFS` be fractions
predicting **at least 65 mm / 24 h**. The simple mixture is
`p = 0.5*q_IFS + 0.5*q_GEFS`. It combines probabilities rather than averaging
rainfall totals, and is not automatically calibrated.

The full logistic candidate estimates:

```
p = sigmoid(b0 + b1*z(q_IFS) + b2*z(q_GEFS)
            + b3*z(log1p(IFS_deterministic_mm/65))
            + b4*z(log1p(GFS_deterministic_mm/65)) + b5*z(lead_days))
```

`z` standardises predictors using training rows only. The coefficients are
learned against observed threshold exceedances. The sigmoid maps the result to
0–1. L2 regularisation penalises large coefficients, limiting extreme fitted
responses to a few storms. This implementation minimises summed binary log loss
plus `1/2 * sum(b1..b5 squared)`; the intercept is unpenalised. Penalty 1 was fixed
before scoring, not selected using the held-out cases. There is no class
reweighting. Simpler logistic variants isolate each product's contribution.

The model learns when a raw fraction such as 40% historically behaves more like
20% or 60%, conditional on its other predictors. Calling it a *calibration
candidate* describes the intention, not a proven result. It predicts the chance
of crossing one rainfall threshold; it does not provide a best rainfall amount
or a calibrated rainfall range. [Ensemble model output statistics](https://npg.copernicus.org/articles/27/473/2020/)
provides methodological context; this small implementation is not a reproduction
or validation of that study.

## Actual scope and exclusions

- Original sites: Gummidipoondi (GUM), Jajpur (JAJ), Haldia (HAL).
- Original IFS archive: 152 runs at 00/12 UTC, 1 October–15 December 2024.
  This pilot uses **daily 00 UTC** runs only. It is not all of December.
- GFS deterministic: all 76 daily runs retrieved, native quarter-degree fields.
  Rainfall-only indexed byte ranges downloaded about 443 MB; values were
  extracted at the three sites. One native-vs-NCAR transport check matched all
  three points exactly, not a claim of archive-wide independent parity.
- GEFS: provider-published **one-degree daily IRI/CPC product**, all 31 members,
  windows +24..48 through +168..192 hours. Flux is multiplied by 86,400 to obtain
  mm per 24 hours. There is no +0..24-hour window in this extraction. The
  [IRI catalogue](https://iridl.ldeo.columbia.edu/SOURCES/.Models/.SubX/.EMC/.GEFSv12_CPC/.forecast/)
  describes the feed. The 33 point requests downloaded 251,748 bytes.
- Nine GEFS run dates contain missing values: 15, 22, 29 and 31 October;
  1–5 November. Those entire cycles were removed from **every** comparison.
  Missing forecasts were not treated as dry weather. The explicit
  `--allow-missing-gefs-runs` flag accepts this incomplete update sequence.
- Common sample: **67 runs, 1,407 site/run/window targets**. Multiple runs predict
  the same weather: these are only 246 distinct site/day targets, 82 per site,
  with daily window ends 3 October–23 December. All target days still have
  coverage from other runs, despite the nine missing update dates.

The coarse GEFS product is **not numerically equivalent to native GEFS**. For
the 30 November control, +24..48 hours, the nominal 13N/80E cell gives 22.03 mm
in the published coarse feed versus 17.90 mm from native quarter-degree
six-hour fields. The provider's spatial processing is unqualified. This is a
distinct coarse product, not a lossless subset. Its own NetCDF and DAP interfaces
matched on 217 tested values; that is transport parity, not native equivalence.
See [source qualification](../docs/diagnostics/ews_combined_replay_20261112/source_qualification.json).

## Validation design

Each contiguous weather period is withheld at all three sites. An eight-day
exclusion margin removes adjacent training targets and overlapping forecast
horizons; train/test forecast initialisations are disjoint. Quiet periods are
also scored. Transform statistics and coefficients use training rows only.
This retrospective cross-validation can train on other dates **later** in the
season: it is not a simulation of a calibrated model available in 2024.

Separate fits use final IMERG and CMORPH 24-hour totals ending exactly with the
forecast target. Final observations are retrospective labels, not contemporary
forecast inputs. Daily IMD and GSOD use different windows and are checked
separately for warning events, not silently substituted as training labels.
Probability scores compare every candidate on the same finite held-out rows.

## Probability results

Brier score is mean squared probability error; lower is better. Raw fractions
are useful benchmarks, not certified probabilities. No uncertainty interval or
statistical superiority is claimed from this small, dependent sample.

| Candidate | IMERG Brier | CMORPH Brier |
| --- | ---: | ---: |
| IFS ensemble fraction | 0.02095 | 0.01820 |
| Coarse GEFS ensemble fraction | 0.01974 | 0.01690 |
| Equal model-weight mixture | 0.01983 | 0.01703 |
| Logistic, both ensembles | 0.02532 | 0.01959 |
| Logistic, all four products | 0.02440 | 0.01981 |
| Training-only climatology | 0.02278 | 0.01821 |

GEFS has the lowest aggregate Brier score here, but the difference from the
mixture is small and includes grid/product effects. It does not establish a
generally best provider. The full logistic fit is worse than both raw ensemble
fractions and, against both references, training climatology. Adding deterministic
predictors did not rescue the combined fit. The current sample does not support
deploying it.

## Consumable warning outcomes

The system, rather than the coordinator, would map a chosen probability to an
outlook or preparation action. These experiments test that mapping without a
deterministic veto. Outlook uses the existing 48-hour–seven-day stage; preparation
uses the existing up-to-48-hour stage. They retain the old event merging and
overlap scoring, with warning duration also exposed because broad intervals
can inflate hits. Notice hours measure time before the observed 24-hour
threshold was first reached, **not before rainfall began**.

Illustrative preparation results below use IMERG training and verification,
the same probability threshold at both stages and a **12-hour assumed GEFS
availability**. All candidates use the same joint source clock. These are
potential warning outcomes; historical IRI subset publication times are unknown.

| Candidate | Cutoff | Hits / 5 observed spells | Misses | False alarms | Site-days under warning |
| --- | ---: | ---: | ---: | ---: | ---: |
| IFS ensemble | 10% | 4 | 1 | 0 | 9 |
| Equal mixture | 10% | 4 | 1 | 1 | 13 |
| All-four logistic | 10% | 2 | 3 | 2 | 9 |
| IFS ensemble | 20% | 2 | 3 | 0 | 5 |
| Equal mixture | 20% | 2 | 3 | 0 | 3 |
| All-four logistic | 20% | 2 | 3 | 1 | 6 |

At the illustrative 20% threshold:

| Held-out case | IMERG preparation findings |
| --- | --- |
| 15–16 October rain, GUM | All four highlighted candidates miss the observed threshold spell. |
| Dana, 22–27 October | IFS, mixture and full logistic hit JAJ; GEFS misses it. GEFS hits HAL; those other three miss HAL. |
| 11–13 November rain | No IMERG threshold spell at GUM in this case; check the other verification sources separately. |
| Fengal, 24 November–2 December | IFS, GEFS, mixture and full logistic all hit GUM, with different warning timing and interval lengths. |
| 11–13 December rain, GUM | All four miss the observed spell; some also generate a false warning at a different time. |
| 19–21 December rain | No IMERG threshold spell at JAJ in this case; verification sources differ. |

Thus the disagreement is consequential: a combination that captures Jajpur can
still lose Haldia. Brier accuracy alone does not establish an acceptable warning
policy. The report retains all four verification sources and all declared
10%, 20%, 30%, 50% cutoffs rather than picking a favourable storm or source.

A separate [24-hour availability scenario](../docs/diagnostics/ews_combined_replay_20261112/sensitivity_24h/report.html)
uses 10% for outlook and 20% for preparation. IFS and the mixture each have
2 hits, 3 misses, 0 false alarms against IMERG; the full logistic has 2 hits,
3 misses and 1 false alarm. Probabilities are unchanged, but warning durations
change. The two experiments do not isolate latency from stage thresholds.
Neither scenario qualifies real publication timing or validates these cutoffs.

## Decision and next work

Keep the existing identifiable IFS action rule while the combined rule is
evaluated. The simplest combined benchmark merits further testing, but this
pilot does not justify replacing that rule or choosing a universal probability
cutoff. The industrial output should ultimately be one instruction with site,
hazard, expected window, preparation deadline and next update; model comparison
belongs in its supporting evidence.

Before adoption: qualify native GEFS and publication timing, extend to several
seasons and independent storms, agree the observation target and costs of
misses/false alarms with operators, select thresholds within training data,
and validate on untouched periods. Validate warning changes and withdrawal as
well as first notices. IMD forecast access and wind/gust alert definitions remain
separate dependencies; this is a rainfall-only experiment.

Normalised source inputs and full experimental outputs are preserved outside git
under `/mnt/d/projects/emergency_warning_system/data/experiments/combined_forecasts_20261112/`,
with SHA-256 manifest. Frozen report files and per-target probability CSVs are
under `docs/diagnostics/ews_combined_replay_20261112/`. Reproduction commands are
in [the pilot README](README.md#combined-forecast-replay-experiment-chg-0841).

Validation: `~/.venvs/ews/bin/python -m pytest early_warning/tests -q` — **70
passed**. Local Chromium checks passed for both reports, all selectors and a
390-pixel viewport, with no JavaScript errors. Re-running from preserved inputs
exactly reproduced six probability/prediction/warning/baseline CSVs. SHA-256
checks confirmed 112 operational replay/demo files unchanged during that run;
the original IFS screening baseline also matched its existing parquet table.
README and MANIFEST were updated for the new isolated workflow. No dependency
or environment changes were needed. The code knowledge graph was refreshed.
