# Outdoor WBGT by city tier

## Historical versus future preview (CHG-0005 / CHG-0006)

Open [`comparison/without_note/wbgt_historical_future.png`](comparison/without_note/wbgt_historical_future.png)
for the two-panel preview, with PDF and SVG alongside it. The previously approved
single-panel versions remain in their existing folders.
The current exports remove the requested grey/paired-support caption (CHG-0006);
coverage information remains documented below and in the audit files.

Each city occupies exactly the same position in both panels, inherited from
`grouped/city_values.csv`. Future class ordering is retained for both panels;
historical colours are not independently sorted. The numerical colour boundaries
are identical, taken from the grouped figure's provenance, and are not recalculated
per period. This makes each dot's colour change comparable.

- Historical: 1990–2010, published ensemble mean annual exceedance days.
- Future: 2060–2080, SSP5-8.5, same metric and units.
- Headline: **67 → 696 cities with at least 150 days/year** with outdoor WBGT
  ≥32°C, comparing the same 965 cities with valid values in both periods.
- Both panels retain all 1,000 city positions; 35 have no data in either period.
- The 150-day benchmark is an editorial frequency comparison, not a medical
  category. It differs from the old High + Very high boundary of 151.549 days/year,
  so 696 need not equal the earlier count of 685.
- Values remain block-area proxies, not city-boundary or point estimates. These
  are ensemble means, not a count of models agreeing on a change.

Rebuild from the repository root in the existing irt environment (reads published
tables; overwrites only comparison exports, with no downloads or climate compute):

```powershell
Get-Item docs/figures/wbgt_city_tiers/grouped/city_values.csv, docs/figures/wbgt_city_tiers/grouped/provenance.json
Get-ChildItem D:/projects/irt_data/processed_optimised/metrics/wbgt_outdoor_route_b_days_ge_32/masters/admin/block/*.parquet
python -m tools.diagnostics.plot_wbgt_city_comparison --bundle D:/projects/irt_data/processed_optimised --output docs/figures/wbgt_city_tiers/comparison/without_note
```

`comparison/without_note/city_comparison.csv` records per-city historical and future values,
colours/classes and unchanged coordinates. `summary.csv` records paired-support
counts and medians; `provenance.json` fingerprints the city audit, shared scale
and all source masters. The builder refuses changed future values relative to
the approved grouped audit instead of silently mixing versions.

Manual validation: confirm equal-sized panels, legible period/scenario labels,
identical city positions, identical numerical colour limits, 35 grey dots in each
panel and headline counts matching the comparison CSV. Suggested future pytest:
`tests/test_wbgt_city_comparison.py`, asserting shared-bin boundary behaviour,
unchanged city coordinates, paired-support counts when only one period is missing,
and explicit rejection of empty, all-NaN or stale-source inputs. Single-city data
must retain its coordinate; 0/366 days are valid and out-of-range values must fail.

Completed validation: successful build and `--help`; visual preview review; all
1,000 city identities and positions retained within floating-point round-trip
precision; all future colours/classes identical to the grouped figure; 965 paired
values, counts 67 and 696 at >=150 days/year, and 35 grey dots in each panel;
PNG/SVG/PDF files present. `git diff --check` passed. Full application tests were
not rerun for this isolated figure exporter.

## Single-panel figures

CHG-0001 / CHG-0002 / CHG-0003. One equal-sized dot per row in the supplied tier CSVs: Tier 1 in the
central circle (8), Tier 2 in the middle annulus (65), Tier 3 in the outer annulus
(927). Positions are schematic and reproducible, with no geographical meaning.
Ring radii are chosen for legibility, not as a quantitative area encoding.

Open [`grouped/wbgt_city_tiers_ssp585_2060-2080.png`](grouped/wbgt_city_tiers_ssp585_2060-2080.png);
SVG and PDF exports are also included in `grouped/`. Use that folder for the
current figure and its matching audit tables. `refined/` retains the previous,
ungrouped arrangement for comparison; root-level exports are superseded.

The refined layout (CHG-0002) uses curved perimeter labels containing only
“Tier 1”, “Tier 2” and “Tier 3”, equally spaced circular dot tracks, clearer
boundaries, a horizontal five-colour legend and a compact caption. All values,
city counts, missing-value handling and class edges are unchanged.

The grouped version (CHG-0003) retains the exact dot-position set within each
tier. It assigns cities to those positions in clockwise angular order starting
at noon, across all tracks together: Very low, Low, Moderate, High, Very high,
then No data. Equal-angle positions are ordered from the inner track outward;
same-class cities use their original CSV row order. This forms contiguous colour
sectors with small stepped boundaries between tracks. Each tier's sector sizes
reflect its own class counts; boundaries need not align between tiers. An exact
count table below the legend includes every class and no-data cities.

## Data and interpretation

- Metric: outdoor WBGT ≥32°C (Route B), mean annual exceedance days.
- Scenario: pessimistic SSP5-8.5; period: **2060–2080**, the project's last future
  window (not 2081–2100).
- Each city inherits its CSV-listed **administrative block** value. This is a
  block-area proxy, not a city-boundary or city-point climate extraction.
- Published multi-model ensemble means are used without recomputing WBGT.
  Annual counts are thresholded per grid cell and then area weighted; fractional
  days are expected. `city_values.csv` retains each city's available model count.
- All 1,000 rows match a block using normalized state, district and block names;
  no nearest-block or district fallback is used. Multiple cities can share a block.
- 965 cities have finite values. 35 retain no-data grey: Tier 1 = 1, Tier 2 = 4,
  Tier 3 = 30. Published exclusions remain missing, not zero or a low class.
- Colours follow the existing five-bin dashboard display rule with the requested
  YlOrRd palette: equal intervals between national block p2 and p98 for this
  scenario/period, with extremes clipped into the end classes. These are relative
  display classes, **not independently validated health-impact categories**.
- Full-precision edges (days/year): 0.7058626198768616, 50.98691848945617,
  101.26797435903549, 151.54903022861478, 201.8300860981941, 252.11114196777342.
  Values exactly on an internal edge enter the higher class. The figure rounds
  legend values to one decimal place.

`grouped/city_values.csv` provides original city rows, joined values, classes, no-data
reasons and plot coordinates. `grouped/class_counts.csv` summarizes each tier.
`grouped/provenance.json` records scenario, class edges and SHA-256 hashes of all city
lists and source masters. Source CSVs remain in the user's Downloads folder.

## Reproduce (from repository root in the existing irt environment)

1. Verify the inputs (read only):

   ```powershell
   Get-Item C:\Users\22015611\Downloads\India_Tier1_Cities_pp.csv, C:\Users\22015611\Downloads\India_Tier2_Cities_pp.csv, C:\Users\22015611\Downloads\India_Tier3_Cities_pp.csv
   Get-ChildItem D:\projects\irt_data\processed_optimised\metrics\wbgt_outdoor_route_b_days_ge_32\masters\admin\block\*.parquet
   ```

2. Build the figure (reads existing masters; overwrites exports in `grouped/`,
   audit CSVs and provenance; downloads and climate pipelines are not needed):

   ```powershell
   python -m tools.diagnostics.plot_wbgt_city_tiers --bundle D:/projects/irt_data/processed_optimised --city-dir C:/Users/22015611/Downloads
   ```

## Validation

Completed: successful figure build and CLI `--help`; visual PNG review; checks
of all 1,000 row/tier counts, all joins, missing-value colours, ring containment,
non-overlap, and existence of all three exports. A comparison against the first
build confirms every city's value/class, class counts and input-hash provenance
are identical. Minimum dot-centre distance is 0.04855 plot units for a dot
diameter of 0.026. Empty and single-city track layouts are checked as well.
`git diff --check` passed. The
full application pytest suite was not needed for this offline figure export.

For the grouped version, additionally compare the per-tier coordinate sets with
`refined/city_values.csv`, confirm hazard-class rank never decreases in clockwise
angular order (ties by radius), and reconcile every table entry to the exported
city rows. Empty and single-position ordering must return the same positions.
These grouped checks passed for all 1,000 cities, including identical class-count
CSVs and source provenance. Visual review confirms the perimeter labels and table
are legible; the PNG, SVG and PDF exports were regenerated together.

Check that tier counts total 8 / 65 / 927, all 1,000 dots stay inside their tier
boundaries without overlaps, 35 no-data dots remain grey, and the exported SVG/PDF
have the same labels and colours as the PNG. Confirm missing values against
`city_values.csv` rather than interpreting them as zero.

For a future automated test, use `tests/test_wbgt_city_tiers.py`: assert that
clockwise position ordering preserves the input coordinate set and creates
monotone class groups (including all-no-data and single-class cases); assert that
identically named blocks in different states do not join to each other; empty
city lists and all-NaN source values fail clearly; a single finite block produces
a usable padded scale; exact class edges enter the higher bin; and 0 / 366 days
are accepted while out-of-range values fail. These checks do not change climate
methodology.
