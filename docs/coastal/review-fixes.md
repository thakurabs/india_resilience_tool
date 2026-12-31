# CHG-0785 review fixes — 2026-11-01

> **Status (6 November 2026, CHG-0814): historical record.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This SFINCS-pilot document is kept for provenance; its open next steps are closed.

The three reproduced review findings were resolved sequentially, with regression
tests run before and after each fix. Original smoke-test evidence is unchanged.
No dependencies or flood/aggregation methodology changed.

| Change | Resolution | Status |
|---|---|---|
| CHG-0786 | Require non-empty strings for citations, vertical references/evidence, event metadata and connectivity rationale. Reject null, non-text and unresolved datum placeholders before comparison. | Applied under the user's instruction to resolve the review issues |
| CHG-0787 | Check terrain/roughness band units and dataset/band unit tags against the configuration. Reject conflicting declarations without conversion; retain explicit configuration assertions for untagged sources. | Applied under the user's instruction to resolve the review issues |
| CHG-0788 | Require the output interval to divide event duration exactly, before creating model files, so the final ordinary depth output reaches event end. | Applied under the user's instruction to resolve the review issues |

Code/tests: `tools/coastal/pipeline.py`, `tests/test_coastal_pipeline.py`.
The [operator guide](README.md) records the stricter contracts. The root README
and MANIFEST were reviewed: existing links, entry points and architecture remain
accurate, so no additional root edits were needed. `docs/HANDOFF.md` is unchanged.

## Verification

Before the fixes, the new test groups reproduced:

- Metadata: 37 failures, including null datums, null event/source metadata,
  whitespace-only datum evidence and non-text type errors.
- Raster units: 13 failures, including terrain tagged `ft`/`cm`, incompatible
  roughness units and a conflicting tag alongside a metre band unit.
- Output intervals: 3 failures for 700, 1000 and 3599 seconds in a 3600-second
  event; these configurations previously reached model preparation.

Final command from the repository root, with the verified solver environment:

```bash
IRT_SFINCS_EXECUTABLE=/tmp/irt-coastal-solver-verified/usr/local/bin/sfincs IRT_SFINCS_LOADER=/tmp/irt-coastal-solver-verified/usr/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2 IRT_SFINCS_LIBRARY_PATH=/tmp/irt-coastal-solver-verified/usr/lib/x86_64-linux-gnu:/tmp/irt-coastal-solver-verified/usr/local/lib /tmp/irt-coastal-env/bin/python -m pytest -q -o cache_dir=/tmp/irt-chg0788-pytest tests/test_coastal_pipeline.py
```

**108 passed, no skips, 11.12 seconds.** Two tests executed the actual solver and
exported COGs/admin tables at 300- and 900-second intervals. Metre georeferencing,
dry/NoData handling, non-negative depths, thresholds, area reconciliation and
direct district aggregation passed. The [test log](evidence/review-fixes-pytest.log)
retains upstream warnings; they are not evidence of scientific validation.

Separate CLI checks confirmed exit code **1**, a clear error and **no model
directory** for all-null datums, null shape source, terrain band units `ft`, and
a 700-second interval. See [CLI evidence](evidence/review-fixes-cli.json).

`ruff check tools/coastal tests/test_coastal_pipeline.py`, module `--help` and
`git diff --check` passed. No dashboard runtime code changed; the main dashboard
suite was not run. The local graph refresh was invoked after the code edits.

## Manual regression checklist

Generate a fresh disposable synthetic case using the guide; preserve its valid
config and source raster to restore between checks.

1. Set all four datum declarations to YAML/JSON `null`. Validation must exit 1
   with `Unresolved vertical datum` before creating a work directory. Null
   `event.shape_source` must likewise fail with a forcing-metadata error.
2. Restore the valid config. Tag the terrain band `ft`, leaving config units `m`.
   Validation must exit 1 with a raster-unit error; no conversion is performed.
3. Restore metre terrain. Set the one-hour event's output interval to 700 seconds.
   Validation/preparation must fail before model files exist.
4. Set the interval to 900, then prepare, run and export in a new work directory.
   All stages must succeed with a final ordinary map sample at event end.

NaN numeric declarations, empty/blank metadata, non-text datums, missing inputs,
and the existing all-missing/single-point/extreme-depth cases remain covered.
Production inputs, datum audits and observational validation remain outstanding.
