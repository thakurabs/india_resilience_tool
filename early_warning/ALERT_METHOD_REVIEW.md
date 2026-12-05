# Combining forecast evidence into consumable alerts

Research checked 12 November 2026 (CHG-0839). This records the original method
proposal. The subsequent [executed daily pilot](COMBINED_REPLAY_RESULTS.md)
(CHG-0841) retrieved historical GFS and coarse daily GEFS and evaluated these
ideas; it did not justify adopting the fitted combination. The tables below
describe access before that download, not the latest local inventory. No
validated replacement for the existing IFS notice rule has been adopted. The
scope is Gummidipoondi, Jajpur and Haldia. The coordinator must receive a single
actionable outlook/preparation message; resolving model disagreement belongs
inside the warning system, not with the industrial user.

## 2024 archives and actual ensemble membership

The existing replay period is **1 October–15 December 2024**, with 00 and 12 UTC
initialisations: 152 cycles. This is a sequence of operational forecasts, not
weekly reforecasts or observations used as forecast substitutes.

| Product | Local 2024 coverage at each of the three sites | Provider archive evidence |
| --- | --- | --- |
| IFS deterministic | All 152 cycles; one forecast per cycle | Already extracted locally; leads extend to +192 h. |
| IFS ensemble | All 152 cycles; 51 members with finite rainfall in each cycle | Members 0–50, control plus 50 perturbed; locally sampled every 12 h through +192 h. This member count does not itself certify every lead value. |
| NOAA GFS deterministic | None; the saved GFS run is 11 November 2026 00 UTC | The NCAR historical catalogue explicitly covers 2024. Eight public AWS +168 h objects passed HEAD checks: 00/12 UTC on 1 October, 24 October, 30 November and 15 December 2024. |
| NOAA GEFS ensemble | None downloaded | NOAA describes 31 weather members, control c00 plus p01–p30, for GEFS v12. All 31 +24 h objects passed HEAD checks for 30 November 2024 00 UTC. Control/p30 +168 h objects also passed for the eight sampled date/cycle combinations above. |

Sources: [GFS historical catalogue](https://gdex.ucar.edu/datasets/d084001/),
[GFS public archive](https://registry.opendata.aws/noaa-gfs-bdp-pds/),
[NOAA GEFS configuration](https://www.emc.ncep.noaa.gov/emc/pages/numerical_forecast_systems/gefs.php),
[GEFS public archive](https://registry.opendata.aws/noaa-gefs/).

The NOAA checks comprise 55 successful object HEADs and two small GRIB indexes;
no forecast grids were downloaded. They establish sampled file access, not
complete coverage of all 152 cycles, leads and member values at the three sites.
The metadata audit is saved in `/tmp/ews_archive_probe.json` for this session.
Public file examples can be independently checked:

- [GFS 30 November 2024, 00 UTC, +168 h](https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.20241130/00/atmos/gfs.t00z.pgrb2.0p25.f168).
- [GEFS control +24 h rainfall index](https://noaa-gefs-pds.s3.amazonaws.com/gefs.20241130/00/atmos/pgrb2sp25/gec00.t00z.pgrb2s.0p25.f024.idx).
- [GEFS member 30 +24 h rainfall index](https://noaa-gefs-pds.s3.amazonaws.com/gefs.20241130/00/atmos/pgrb2sp25/gep30.t00z.pgrb2s.0p25.f024.idx).

The AWS registry's GEFS description still says 21 members. For 2024, NOAA's
version-specific configuration and the actual 31 sampled member files are the
more specific evidence. GEFS-Aerosol is a separate special run and is not a
32nd weather member. GFS deterministic is also not the GEFS control or an
additional interchangeable ensemble member.

The current **11 November 2026** local IFS ensemble is different from our 2024
archive: it contains members 1–50 only. Control member 0 is absent. The page now
counts the available 50 members in its displayed period instead of hard-coding
51. The historical scorecards and notice rules are unchanged.

The GEFS retrospective/reforecast collection must not be confused with these
as-issued operational files: NOAA documents a 2000–2019 reforecast collection
with five daily members and eleven on weekly runs. That collection is not the
31-member operational 2024 archive.
[NOAA reforecast documentation](https://noaa-gefs-retrospective.s3.amazonaws.com/Description_of_reforecast_data.pdf).

## Rainfall and timing gates before probabilities

The two sampled GEFS +24 h indexes list `APCP:surface:18-24 hour acc fcst`.
The current GFS adapter instead selects accumulation from run start. Reusing its
rainfall logic for GEFS would be incorrect. Qualify GRIB units, start/end steps,
grid cells, members and run identity, then combine four contiguous six-hour
increments into a 24-hour total at supported endpoints. Missing increments stay
unassessed; never sum an incomplete window or treat missing rain as zero.

For training, both models and observations must describe the same location
support and exact 24-hour period. Current IFS ensemble endpoints are 00/12 UTC.
Hourly IMERG/CMORPH can support matching 24-hour observed windows. IMD daily
observations end at 08:30 IST (03 UTC); they cannot be silently substituted for
00/12 UTC targets. Qualify a higher-frequency forecast extraction if IMD's fixed
daily window becomes the primary calibration target. Do not interpolate heavy
rain across unsupported intervals to manufacture agreement.

Replay must use the forecasts actually available at the decision time, including
source-specific publication latency. A newly arrived GEFS run may update the
assessment independently; a later run must never be inserted into an earlier
replay decision. Track model versions before transferring a 2024 calibration to
a later operational product.

## Candidate probability methods

For one agreed rainfall window W and threshold T (currently 65 mm/24 h), start
with two separate member fractions:

`q_IFS(W) = IFS members with rain(W) >= T / valid IFS members for W`

`q_GEFS(W) = GEFS members with rain(W) >= T / valid GEFS members for W`

These are raw ensemble fractions, not automatically reliable probabilities.
Member completeness needs a declared acceptance gate; a tiny surviving subset
must not stand in for a full ensemble. An absent model is unknown, not zero.
Control inclusion/exclusion must be fixed consistently for training and use.

Do not pool all 82 members as equal independent votes: that automatically gives
IFS 51/82 of the model weight, and members share model errors. Do not calculate
an independent-union probability from the two systems either. For a probability
of any exceedance within an event interval, count each member's event occurrence
once. A maximum of window probabilities, or a sum of probabilities for
overlapping windows, is not that event probability.

Evaluate the following candidates against the same held-out cases:

| Candidate | Purpose / limitation |
| --- | --- |
| Each ensemble alone | Establish whether a combination actually improves the warning task. |
| Equal model-weight mixture: `0.5*q_IFS + 0.5*q_GEFS` | Transparent baseline giving each model equal influence; does not establish calibration. |
| Calibrated weighted mixture | Learn model weights and an additional calibration mapping using training data only; potentially vary by lead band if the sample supports it. |
| Regularised logistic model | Estimate one exceedance probability from both ensemble fractions and lead time. Assess deterministic IFS/GFS amounts or spread as additional predictors only if held-out results justify the extra complexity. |
| Precipitation EMOS / Bayesian model averaging | Candidates for a full rainfall distribution and multiple thresholds, with greater fitting/qualification requirements. |

Statistical combination for warning support has operational precedent: DWD's
Ensemble-MOS uses ensemble statistics in logistic regression for event
probabilities, and combines postprocessed models into consistent warning
guidance. Its paper also explains why raw member frequencies and combinations
need calibration. This is supporting methodology, not evidence of skill at our
Indian sites.
[Hess (2020)](https://npg.copernicus.org/articles/27/473/2020/npg-27-473-2020.html).

EMOS for precipitation estimates a predictive rainfall distribution, allowing
threshold probabilities to be derived from that distribution. It warrants a
later comparison if sufficient training data are available; it is not a reason
to fit a complex method to a few cyclone cases.
[Scheuerer, precipitation EMOS](https://arxiv.org/abs/1302.0893) (abstract checked).

**Recommendation:** benchmark an equal model-weight mixture, then test a small
regularised logistic combination. Select the simplest model that improves both
probability reliability and useful warning outcomes on genuinely held-out data.
Neither the mixture nor fitted coefficients are adopted by this review.

## Turning probability into a ready-to-use alert

The eventual interface should emit one stage and one instruction, for example
`Outlook: plan for heavy rain during [period]` or
`Preparation: complete the agreed site readiness steps by [deadline]`.
Specific site actions and deadlines must come from an agreed operating playbook.
It must not ask the coordinator to interpret IFS/GFS disagreement.

Proposed stage structure, retaining the present timing convention:

- **Outlook:** the qualifying rainfall window starts more than 48 h and no more
  than seven days ahead, and the combined probability passes an outlook threshold.
- **Preparation:** the window starts within 48 h or is ongoing, and the combined
  probability passes a preparation threshold.
- Track event identity across updates, avoid duplicate notices, and qualify
  update/withdrawal and hysteresis rules. Requiring consecutive confirming runs
  is a candidate to test, not a default: it can delay fast-developing warnings.

The outlook and preparation probability cutoffs are **not selected yet**. Choose
them using held-out warning outcomes and the costs of the actual industrial
actions versus avoidable losses. Under the simple cost-loss model, protective
action is justified when calibrated event probability exceeds C/L. Different
actions can therefore warrant different thresholds; there is no universal
justification for choosing 20%, 30% or 50% in advance.
[ECMWF decision-value explanation](https://www.ecmwf.int/en/about/media-centre/media-resources/tim-palmer-festschrift/Evaluation-of-ensemble-forecasts).

Forecast failures should go to service monitoring with an explicit unavailable
assessment. They must not silently become a no-warning result. Any one-model
fallback must be separately defined and evaluated. The source-specific forecasts
remain available as supporting detail; the main message is the system's action.

## Evaluation and next executable scope

The current 76-day, three-site sample includes only a few major weather events.
Overlapping windows, successive runs and ensemble members are correlated;
hundreds of site/cycle rows do not provide hundreds of independent storms. The
current data cannot establish a stable site-specific statistical calibration.

1. Produce a complete 2024 NOAA archive manifest, checking all required cycles,
   leads and members, with variable/interval metadata and publication provenance.
2. Qualify one bounded GEFS rainfall extraction at all three sites, including
   six-hour-to-24-hour accumulation, before downloading a full training archive.
3. Assemble matched forecasts and observed windows, retaining missingness and
   keeping IMD/GSOD checks distinct from hourly satellite verification.
4. Evaluate deterministic GFS and GEFS separately, along with IFS. Include quiet
   periods as well as storms so false alarms are measurable.
5. Compare candidate combinations using chronological/event-held-out folds;
   purge overlapping valid periods and group the same storm across all sites.
   Fit weights, calibration and alert cutoffs only inside each training fold.
6. Assess reliability, Brier skill against a training-only climatology, precision/
   recall or hit/false-alarm rates, missed and late events, and useful notice
   time. Report event-level uncertainty; overall dry-day accuracy is insufficient.
7. Extend historical coverage before adopting learned thresholds. Demonstration
   results must be labelled exploratory if the event sample remains small.
8. Adopt the chosen rule only after review and tests covering an ensemble-only
   exceedance, source disagreement, missing members/models, overlapping events,
   source latency, no-event periods and update/withdrawal behaviour.

At the CHG-0839 research stage, no new alert method, GEFS downloader, bulk
historical download, live scheduler or dashboard reorganisation was implemented.
CHG-0841 subsequently added an isolated downloader and retrospective experiment;
see the execution report linked above for coverage and results.

## Presentation correction applied separately (CHG-0838)

The page builder now clips rainfall curves and recomputes their peak over
`snapshot generated_at < window_end <= generated_at + 7 days`. Labels explicitly
say **mm / 24 h**, show the period end, and explain that these are not seven-day
accumulated totals. Rolling windows can begin before the snapshot. Gummidipoondi's
saved IFS headline changes from 12.9 to **2.8 mm/24 h**; GFS stays **0.06 mm/24 h**
(displayed as 0.1). Member exceedance counts are recomputed over the same period
from the raw ensemble; an unavailable raw ensemble leaves the count unknown.
Snapshot source files, thresholds, alert rules and historical scores are retained.
