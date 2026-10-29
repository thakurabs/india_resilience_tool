# Historical and future outdoor WBGT across city tiers

The sole maintained figure is [`wbgt_historical_future.png`](wbgt_historical_future.png),
with PDF and SVG alongside it. CHG-0007 rounds the colour bins and introduces
Computer Modern mathematical labels; CHG-0008 consolidates the approved figure,
inputs and renderer and removes superseded exports. Older versions remain in Git
history, not in the current figure directory.

## Interpretation

- Metric: mean annual days with outdoor WBGT ≥32°C (Route B).
- Historical: 1990–2010; future: 2060–2080, SSP5-8.5 (pessimistic).
- One dot per city: 8 Tier 1, 65 Tier 2 and 927 Tier 3 cities.
- Each city occupies the same schematic position in both panels. Positions are
  frozen from the approved clockwise future-class layout; neither panel is
  independently reordered. Circle sizes provide space, not a hazard-area encoding.
- Values are published ensemble means for the listed administrative block, not
  city-boundary or point estimates. Fractional days reflect grid-cell thresholding
  followed by area-weighted aggregation.
- Both panels use actual shared colour boundaries at 50, 100, 150 and 200 days/year.
  A boundary enters the higher class; end classes include extremes. The original
  p2–p98-derived edges are retained in provenance, rounded to the nearest ten for
  this figure. These are display-frequency classes, not medical safety categories.
- Headline: **67 → 696 cities with at least 150 days/year**, comparing the same
  965 cities with valid values in both periods. The median city changes from
  101.93 to 179.39 days/year on that paired support.
- All 1,000 cities match their blocks; 35 remain grey because their blocks fail
  the published reference-coverage gate. Missing values are never zero-filled.
  Coverage exclusions are documented in the audit data; the requested grey-data
  sentence is absent from the figure.

## Files

- `wbgt_historical_future.png`, `.svg`, `.pdf`: the single approved design in three formats.
- `city_comparison.csv`: city identities, historical/future values, rounded
  classes/colours and fixed coordinates.
- `summary.csv`: paired counts, missing counts and medians.
- `provenance.json`: shared rounded and unrounded edges plus SHA-256 input hashes.
- `inputs/city_values.csv`: frozen city roster, coordinates and future-value
  checkpoint. It is an input audit, not another figure version.
- `inputs/provenance.json`: original source-scale and city-input provenance.
- Renderer: `tools/diagnostics/plot_wbgt_city_comparison.py` (self-contained).

## Rebuild

Run from the repository root in the existing `irt` environment. No downloads,
new dependencies or climate computation are needed.

1. Verify the inputs (read only):

   ```powershell
   Get-Item docs/figures/wbgt_city_tiers/inputs/city_values.csv, docs/figures/wbgt_city_tiers/inputs/provenance.json
   Get-ChildItem D:/projects/irt_data/processed_optimised/metrics/wbgt_outdoor_route_b_days_ge_32/masters/admin/block/*.parquet
   ```

2. Build the figure (overwrites only the canonical exports and output audits):

   ```powershell
   python -m tools.diagnostics.plot_wbgt_city_comparison --bundle D:/projects/irt_data/processed_optimised
   ```

The builder refuses changed future source values relative to the frozen audit;
refresh the input checkpoint deliberately before using a revised data release.
Close open output files before rebuilding, since Windows can lock PDFs or CSVs.

## Validation

The canonical PNG is byte-identical to the approved rounded preview. All 1,000
city identities and coordinates, raw values, classes and summary counts were
preserved during consolidation. Rounded classes were checked for all 2,000
city-period dots; exact boundaries enter the higher bin, extremes clip and NaNs
stay grey. Source input hashes match the relocated inputs. The renderer builds
without the retired single-panel module or any superseded folder.

Manual check: confirm equal panel sizes, legible mathematical labels, shared
50/100/150/200-day breaks, fixed positions, 35 grey dots per panel and 67 → 696
headline counts matching `summary.csv`.

Suggested future pytest: `tests/test_wbgt_city_comparison.py` should cover missing
one-period values (paired denominator), exact bin edges, a single valid city,
empty/all-NaN input rejection, stale future checkpoints and 0/366-day extremes.
Full application tests are not needed for this isolated figure/export cleanup.
