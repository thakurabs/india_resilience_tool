# AGENTS.md — Analysis Layer (metrics, ranking, portfolio, case studies)

Applies to: `india_resilience_tool/analysis/`

Goal: protect scientific correctness and make analytical logic testable.

## Scientific guardrails

- In non-trivial data functions, document the missing-data policy in the
  docstring. Specify whether the function raises, returns NaNs, or returns
  partial results with a warning or log.
- Document unit conversions, projection periods, rolling windows, calendar
  assumptions, CRS, and grid versus polygon aggregation when they affect outputs.
- For ranking or scoring changes, add or adjust a small synthetic pytest.
  Assert ordering and expected ties when the output includes a ranking.

## Engineering guidance
- Prefer pure functions for computations; separate I/O from compute where possible.

## Validation
- Provide a manual sanity-check plan (e.g., one known district/block; expected monotonicity).
