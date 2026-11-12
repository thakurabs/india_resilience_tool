# EWS discussion consolidation — 12 November 2026

CHG-0843. Saved at the user's request before returning to demo-page polishing.
This note records decisions, experiments and open proposals; it does not adopt
a new warning method, start a downloader or change the page.

The repository copy is in `india_resilience_tool/early_warning/`.
A matching dated snapshot is saved in
`/mnt/d/projects/emergency_warning_system/DISCUSSION_NOTES_20261112.md`.

## Immediate priority: polish the three-site demo

Focus now on the demo and its web page, retaining the visual theme already
developed. The user chose the original **three sites** — Gummidipoondi (GUM),
Jajpur (JAJ), Haldia (HAL) — rather than expanding the short-notice demo to six.
The registry still contains all six sites; the saved historical replay covers
the original three. A three-site presentation has not yet been implemented.

The intended audience is an industrial site coordinator. The page must provide
readily consumable priorities and actions, not ask the operator to decide
between competing forecasts. The user specifically rejected separate IFS and
GFS result blocks that leave that decision with the coordinator.

Design direction to carry into polishing:

- Organise around **site → hazard → forecast period**. Each site appears once.
- Make the highest-priority site/hazard combinations easy to find, with expected
  timing, the action and its reason, freshness, missing inputs and coverage.
- Present rainfall evidence from IFS/GFS on a comparable timeline with matched
  units and accumulation windows. Preserve provider identities and disagreement.
- Put forecast detail behind a clear site assessment; the coordinator-facing
  instruction should specify what to do, where, when and the next update.
- The user wants automatically updated priorities. The present page is a saved
  snapshot with no automatic refresh; ingestion, reevaluation, refresh frequency
  and stale-data behaviour are still to be implemented and qualified. Do not
  describe a saved snapshot as a functioning live service.
- Keep Hindcast Replay and Performance coherent with the same site/hazard
  language. Replay must reveal only evidence available at the selected time.
  Distinguish warning outcomes from numerical forecast accuracy.
- Making Forecast the landing tab was suggested, but not agreed.

Presentation consolidation does not itself authorise forecast averaging or
replacement of the existing IFS alert rule. The next page work should make the
demo coherent while keeping the current action basis identifiable and stating
unavailable evidence honestly. Detailed layout changes still need a concrete
scope; this note alone applies no UI changes.

## Presentation correction already completed

The reported 12.9 mm at Gummidipoondi was a **peak 24-hour total** on 18–19
November, outside the labelled seven-day display period. It was not seven-day
accumulated rainfall. The page builder now clips the rainfall display to the
stated period and recomputes the peak and assessed member counts consistently.
The checked saved snapshot then showed 2.8 mm / 24 h. This is a correction of
that snapshot, not a current forecast claim for the date this note is reopened.

Committed as part of `1afa5ca` (CHG-0838). Existing historical scores and action
states were preserved. Wind/gust retains its separately stated sampled horizon.

## Forecast products and unresolved combination method

| Product | Members in the 2024 study | Role |
| --- | ---: | --- |
| IFS deterministic | 1 | One rainfall evolution and amount. |
| IFS ensemble | 51 | Control plus 50 perturbed members. |
| GFS deterministic | 1 | A separate NOAA deterministic evolution. |
| GEFS ensemble | 31 | NOAA control plus 30 perturbed members. |

GFS and GEFS are distinct products. A deterministic exceedance is not a 100%
event probability, and the deterministic product is not automatically the
ensemble mean or an extra interchangeable member. Members within an ensemble
are correlated. The saved November 2026 IFS ensemble feed contains only the 50
perturbed members; availability must be counted, not hard-coded as 51.

For a matched 24-hour window, each ensemble can supply the fraction of members
predicting at least the existing **65 mm / 24 h** threshold. Model fractions
must be normalised separately; combining 51+31 members as 82 independent votes
would give IFS more weight merely because of its larger member count.

We explored an equal model-weight mixture, `p = (q_IFS + q_GEFS)/2`, and ridge
logistic candidates. The full logistic candidate uses both ensemble fractions,
`log1p(deterministic_mm/65)` for IFS and GFS, and forecast lead time. It learns
one threshold probability from observed exceedances. Standardisation is fitted
on training rows only; L2 penalises large slope coefficients, with an
unpenalised intercept and fixed penalty 1. It predicts an exceedance probability,
not a best rainfall amount or rainfall uncertainty interval. Fitting a logistic
model does not establish that its probabilities are calibrated.

The goal remains one system-generated outlook/preparation instruction. Asking
industrial operators to "review GFS" does not meet the product requirement.
Source disagreement must be handled by a tested decision policy, with its
evidence available for explanation. No multi-source operational rule or business
probability threshold has been adopted. Wind/gust thresholds and actions also
remain undefined. Missing forecasts remain unassessed, not dry or all-clear.

## Executed replay experiment: results and limits

The user approved a **daily pilot using the coarser GEFS product**, with limits
explicit. CHG-0841 is committed in `9475778`.

- Original IFS archive: 152 runs at 00/12 UTC, 1 October–15 December 2024. The
  pilot uses daily 00 UTC runs; it is not full October–December run coverage.
- Historical GFS: 76 daily runs retrieved. GEFS: published one-degree daily
  IRI/CPC feed, all 31 members, intervals +24..48 through +168..192 hours.
- Nine GEFS run dates are missing: 15, 22, 29, 31 October and 1–5 November.
  The same cycles were excluded from every candidate and benchmark.
- Common cohort: **67 runs, 1,407 site/run/window targets**, representing only
  246 distinct site/day targets. All 82 assessed daily target ends per site
  still have coverage from other runs; window ends span 3 October–23 December.
- Entire weather periods are held out at all sites, with an eight-day training
  exclusion margin. Retrospective training may use other, later dates in the
  season: this is not a calibrated model that operated in 2024.
- Separate fits use final IMERG and CMORPH totals with matching windows. IMD
  and GSOD are separate warning-verification references with different daily
  windows. Final observations are retrospective labels, not forecast inputs.

Lower Brier score is better:

| Candidate | IMERG | CMORPH |
| --- | ---: | ---: |
| IFS ensemble fraction | 0.02095 | 0.01820 |
| Coarse GEFS ensemble fraction | 0.01974 | 0.01690 |
| Equal model-weight mixture | 0.01983 | 0.01703 |
| Logistic, both ensembles | 0.02532 | 0.01959 |
| Logistic, all four products | 0.02440 | 0.01981 |

**The combined logistic candidates did not improve on the raw ensemble
fractions.** The equal mixture is a useful combined probability benchmark for
further work, not an approved warning rule. Small score differences do not
establish a generally best provider, especially with different grid products.

Cases evaluated: 15–16 October rain, Dana, 11–13 November rain, Fengal,
11–13 December rain and 19–21 December rain. At an illustrative 20% preparation
cutoff against IMERG, IFS, mixture and full logistic catch Dana at Jajpur but
miss Haldia; GEFS catches Haldia but misses Jajpur. All four catch Fengal at GUM,
while other rainfall spells are missed. At 10%, the mixture catches four of
five IMERG spells with one false alarm and 13 site-days under warning; at 20%,
it catches two, misses three, has no false alarms and three site-days under
warning. These are tradeoffs, not validated operator thresholds.

Warning timing uses assumed GEFS availability scenarios of 12 and 24 hours;
the original subset publication time is unqualified. The second scenario also
changes stage thresholds, so it does not isolate latency. Existing event-overlap
scoring can reward broad warning intervals; duration is reported alongside
hits. Notice time is before the observed 24-hour threshold was first reached,
not before rainfall began.

The coarse GEFS product is not native-grid equivalent: one tested control
window gave 22.03 mm on the published one-degree feed versus 17.90 mm from
native quarter-degree fields at the nominal cell. Its spatial processing is
unqualified. The user is considering native **0.25° GEFS** next, but a bulk
download has not been started or authorised by this consolidation request.

Existing validation: 70 EWS tests passed, browser checks passed and six saved
tables reproduced exactly from preserved inputs; the operational replay/demo
was unchanged during reproduction. No experimental rule was promoted to live.

## Daily download commitment — clarified question

The user's question concerns **recurring daily ingestion**, not a forecast for
70 days. All figures below cover the three sites together. Decimal MB/GB are
used. Additional variables, changed compression, retries and protocol overhead
affect the totals.

| Product and assumed route | One update/day | Two updates/day |
| --- | ---: | ---: |
| IFS deterministic, global rainfall messages | ~31 MB | ~62 MB |
| IFS ensemble, global rainfall messages | ~416 MB | ~832 MB |
| GFS deterministic, regional rain/wind/gust subset | <1 MB | <1 MB |
| Proposed 0.25° GEFS, global rainfall messages | ~250 MB | ~500 MB |
| Combined planning estimate | **~0.7 GB/day** | **~1.4 GB/day** |

Suggested bandwidth allowance with variation/retries: **1 GB/day** for one
update, **2 GB/day** for two. These are estimates, not a measured operational
service commitment. Native GEFS needs a full-run qualification and budget.

IFS figures were calculated from every requested lead's published index for
11 November 2026 00 UTC: 446.93 MB including indexes through +192 h; through
exactly +168 h it is 385.10 MB. The measured ensemble has 50 perturbed members;
an additional comparable control would add roughly 8 MB through +192 h if a
separate retrieval were required and qualified. Four checked 2024 runs with
51 ensemble members cost 812–835 MB through +192 h, so historical backfill
must not be budgeted using current packing sizes.

With the current coarse daily GEFS point feed instead of native GEFS, the
combined estimate is about 450 MB/day for one IFS/GFS update or 900 MB/day for
two, plus one daily GEFS feed. It does not provide two daily GEFS cycles.

## Current processing and storage behaviour

Download volume and retained disk size are different:

- **IFS:** select whole global total-precipitation messages by byte range,
  decode in memory, extract nearest cells for all sites, convert to mm and save
  member/lead site tables. Raw global fields are not written to disk. The 152
  original three-site deterministic+ensemble run pairs occupy only 4.02 MB.
  Adding sites in the same ingestion does not multiply network volume; adding
  historical sites later currently requires downloading fields again.
- **Current GFS snapshot:** NOAA clips rain/wind/gust to a regional rectangle.
  The measured six-site snapshot transferred 258,518 bytes. The code retains
  site tables and provenance, not the raw regional messages.
- **Historical GFS pilot:** used global rainfall-only byte ranges: 442.74 MB
  across 76 runs, averaging 5.83 MB/run. About 417 MB of raw GRIB messages remain
  in `/tmp/ews_combined_replay/gfs_daily_range/`; those files are temporary,
  not a durable raw archive. Normalised site inputs and results were preserved.
- **Coarse GEFS pilot:** 33 point-subset requests transferred 251,748 bytes for
  the study. Downloaded NetCDF subsets and member/window site tables were both
  preserved. Missing values remain missing even when a request succeeds.
- **Native GEFS 0.25°:** only four control-member rainfall messages were tested.
  The tentative 230–260 MB/run, or roughly 17–20 GB for 76 daily runs, is an
  extrapolation from those samples, not a completed native ensemble inventory.
  NOAA regional filtering may reduce transfer, but historical access, pacing,
  latency and numerical equivalence need qualification.

CHG-0842 is **SUGGESTED**, not implemented: centralise ingestion once per
run/member/lead/variable; retain a durable India-wide gridded archive; derive
all site forecasts from it; retain member-level site histories and issued
notices with source/availability times, units, windows, cell mapping and
checksums. Define temporary/global and regional retention explicitly. This
avoids per-site redownloads and supports later site additions and reprocessing.
It still incurs global IFS transfer on the current route. For pan-India,
regional NOAA ingestion should replace repeated per-site requests where
qualified; bandwidth and request latency both matter.

## IMD, research preferences and work to resume later

The user requires **IMD forecasts**, not observations alone. Numerical forecast
access, permission and pricing remain to be confirmed. Applicable official
district/area warnings should retain issuing time, validity and categorical
meaning alongside numerical guidance. Existing IMD observations do not satisfy
the forecast requirement. IFS wind/gust integration and wind verification also
remain unresolved; the scratch inventory is not an integrated forecast feed.

Use built-in web search first. Use Firecrawl only if normal search is unusable
or more depth is needed; the user has limited free credits. This preference was
committed with the earlier documentation/display work.

After demo polishing, resume in order: qualify native GEFS transport, intervals,
members, timing and measured size; agree retention and India-wide ingestion;
extend independent historical weather coverage; resolve IMD forecast access;
then test combined probabilities and operator action thresholds on untouched
cases. Account for false alarms, misses, duration, useful notice, stale/missing
inputs and update/withdrawal behaviour. Do not force a more complex model merely
because it combines more products.

## Where to resume

Repository: `/mnt/d/projects/india_resilience_tool`, branch `add_flood_depth`,
baseline `9475778`. Six commits were local/unpushed at this snapshot. Unrelated
working-tree changes must be preserved. This note and its navigation links are
documentation changes made after that commit.

Repository references, relative to its root:

- `early_warning/PROVIDER_ACCESS.md`: provider research and demo discussion.
- `early_warning/ALERT_METHOD_REVIEW.md`: archive checks and method proposal.
- `early_warning/COMBINED_REPLAY_RESULTS.md`: executed study, cases and limits.
- `docs/diagnostics/ews_combined_replay_20261112/report.html`: offline report.
- `early_warning/README.md`: workflow and reproducibility commands.
- `early_warning/page_template.html`, `build_page.py`: demo presentation code.

Durable external inputs/results:
`/mnt/d/projects/emergency_warning_system/data/experiments/combined_forecasts_20261112/`
with SHA-256 manifest. Temporary size-audit evidence:
`/tmp/ews_transfer_size_audit.json` and `/tmp/ews_ifs_cached_index_sizes.json`;
the numerical conclusions are captured above so the note survives /tmp cleanup.

Relevant ledger: CHG-0836 demo consolidation suggested; CHG-0838 display fix
applied; CHG-0839 method proposal, no adopted operational rule; CHG-0840 web-first
research preference applied; CHG-0841 experiment applied/committed;
CHG-0842 ingestion/retention design suggested; CHG-0843 this note applied.
`docs/HANDOFF.md` remains unchanged under its explicit-confirmation rule.

**Next active task: polish the existing three-site demo experience. Forecast
methodology, bulk native GEFS and operational ingestion are deferred for a later
discussion.**
