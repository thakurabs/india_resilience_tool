# Run v6 with people placed on land cells (CHG-1253, 24 December 2026)

Same flooding as `../national_india_20261123_v6/`; only the people columns differ. People in each 1 km WorldPop cell
are now spread over its land cells only, not over open water. Made with `python -m tools.coastal.recount_people`.

- `districts.csv`: district table with the new people columns (block table: scratch run folder).
- `summary.csv`: area and people per run, before and after. The recounted areas match v6 in all 18 runs.
- `terrain_sensitivity_summary.csv`: the same for the terrain sensitivity run.
- `climate_central_comparison.csv`: people at the annual flood level against Kulp & Strauss (2019).
- `recount.json`: input and output hashes.
