# National coastal run at 1, 10, 100 and 500 years, lower estimate (CHG-1267)

27 December 2026. Run v8's method and settings (`examples/coastal/national_india_return_periods.yml`), lower estimate only, for
today and SSP2-4.5 / SSP5-8.5 in 2030, 2050 and 2070. Not published. Results and reading: `docs/coastal/national-run.md`.

| File | What it is |
|---|---|
| `coast_rp_india_all_rp.csv`, `make_points.py` | COAST-RP levels at the 270 Indian points for all ten return periods (the first table lacked 2, 5, 25, 50, 250 and 500 years) |
| `districts.csv`, `levels.csv`, `run_summary.json`, `run.log` | District table, water levels, settings and log |
| `checks.py`, `checks.txt` | Comparison with v8, ordering, state totals |

- **100 years equals v8:** every block total is identical. Between 50 and 1,932 cells per scenario differ by more than 1 mm. In the scenario
  with the most (SSP2-4.5, 2070) they lie on tile edges, differ by at most 1 cm (the tolerance of the water exchange), and none changes
  between wet and dry.
- **Ordering:** no block floods less at a longer return period or in a later year.
- **Stopped once:** after pass 1, the boundary water passed between processes reached 2-3.6 GB per tile and Windows refused it. It is now
  packed without loss (about 0.3 MB per run), and the run was continued with `--resume`. `run_summary.json` therefore shows 0 s for pass 1;
  it took about 28 minutes. Passes 2-4 took 36 minutes (20 processes).
