# Terrain sensitivity run on v8 settings (CHG-1259)

25 December 2026. The same as run v8 except that DeltaDTM is lowered or raised by the ICESat-2 correction field (CHG-0961).
Not the main result, and not adopted. 29 tiles (Gujarat to Mumbai) were flooded again; the other 67 were copied from the v6
sensitivity run, whose water levels are the same there. Results and reading: `docs/coastal/national-run.md`.

| File | What it is |
|---|---|
| `districts.csv`, `run_summary.json`, `run.log` | District table, settings and log of the run |
| `terrain_states.csv` | Area and people by state |
| `compare.py`, `gsw_test_v8.csv` | Comparison with v8, and the test against land Landsat has seen wet |
| `checks.py`, `checks.txt` | Ordering, copied states, Gujarat districts |
| `climate_central_comparison.csv` | People at the annual flood level |
