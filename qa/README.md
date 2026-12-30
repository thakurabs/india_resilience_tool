# QA harness — India Resilience Tool (vendor UAT app)

Agent-assisted QA for the vendor web app at `dev.resilience.org.in` (a full
reimplementation of the IRT, separate from this repo's Streamlit tool).

Scope is driven by **`Resilience Actions User Stories (v1.3)`** (US 01–17) and
covers functional, data-correctness, visual/responsive, and accessibility/perf
checks.

## How it works (three layers)

1. **Harness (deterministic, no LLM)** — Playwright scenarios drive each user
   story and auto-capture evidence: console errors, failed/HTTP-error requests,
   multi-viewport screenshots, an interactive-DOM map, a NaN/blank scan, and
   axe-core violations. See `harness/lib/evidence.mjs`.
2. **Reviewer (cheap model)** — a Haiku subagent reads one charter's expected
   outcome + its evidence and returns pass/fail/blocked + observations. It judges
   over concrete artifacts; it never free-drives the browser.
3. **Triage (Opus)** — dedupe, drop false positives, assign severity, write the
   report under `reports/`.

## Layout

```
charters/   one folder per user story: spec.md (steps+expected) + scenario.mjs
harness/    capture-session.mjs, explore.mjs, run helpers, lib/
runs/       per-run evidence (gitignored)
reports/    triaged bug reports
.auth/      saved login session (gitignored — credentials-equivalent)
```

## First-time setup

```bash
# 1. Install the OS libs Playwright's chromium needs (one-time, needs sudo)
sudo node_modules/.bin/playwright install-deps chromium

# 2. Capture a logged-in session (opens a real window; log in + 2FA by hand)
node qa/harness/capture-session.mjs

# 3. Verify the session reaches the dashboard + do recon
node qa/harness/explore.mjs / dashboard-root
```

When a run reports "bounced to login", the session expired — re-run step 2.

## Environment

- `IRT_QA_URL` — override the target base URL (default `https://dev.resilience.org.in`).
- `QA_SOFTWARE_GL` — set to `1` to launch chromium with software GL (SwiftShader:
  `--use-gl=angle --use-angle=swiftshader --enable-unsafe-swiftshader --ignore-gpu-blocklist`).
  Needed for map probes that rely on deck.gl WebGL hit-testing headless (e.g. the
  map-interactivity probe). Default (unset) launches with no extra GL args.

### Data coverage Phase 0 preflight

```bash
node qa/harness/data-coverage-runner.mjs --check-selectors
node qa/harness/data-coverage-runner.mjs --dry-run
node qa/harness/data-coverage-runner.mjs --discover-only --states Telangana --levels district,block
node qa/harness/data-coverage-runner.mjs --discover-only --states Telangana --levels district,block --max-discovery-paths 50 --stratified-discovery
node qa/harness/data-coverage-runner.mjs --estimate-only --run-dir qa/runs/<id>_data-coverage
node qa/harness/data-coverage-runner.mjs --pilot --run-dir qa/runs/<id>_data-coverage --max-units 1
node qa/harness/data-coverage-runner.mjs --pilot --run-dir qa/runs/<id>_data-coverage --max-units 50 --sample-strategy stratified
node qa/harness/data-coverage-runner.mjs --audit-only --run-dir qa/runs/<id>_data-coverage --max-units 1
```

`--check-selectors` verifies saved auth reaches the dashboard, dismisses
visitor-guide and feedback overlays, checks canonical `IRT_DATA_DIR` roster
files, and writes `run_metadata.json` plus `selector_preflight.json` under
`qa/runs/`.

`--dry-run` builds the Phase 1 local expected roster CSVs from
`districts_4326.geojson` and `blocks_4326.geojson` without probing the vendor
app.

`--discover-only` runs Phase 2 exposed-option cascade discovery for the selected
states/levels and writes `filter_universe.jsonl`, `filter_universe.csv`, and
`filter_universe_summary.json`. Add `--stratified-discovery` with
`--max-discovery-paths` to spread the terminal-row cap across requested
state/level pairs and shallow selector branches instead of exhausting the first
deep cascade branch.

`--estimate-only` reads an existing discovered `filter_universe.csv` and writes
`coverage_plan_summary.csv` plus `coverage_plan_summary.json`. Add
`--max-units`, `--shard N/M`, or `--confirm-large-run` to record the safety gate
that a later probe run will require.

`--pilot` replays selected cascade rows from `filter_universe.csv`, records
relevant network calls, runs first-pass map/ranking/profile checks, and writes
`coverage_attempts.jsonl`, `coverage_observations.jsonl`, and
`coverage_observations.csv`. Ranking-count evidence prefers API response totals
or row arrays, then visible UI totals, with virtualized DOM rows retained only as
a triage fallback.

Add `--sample-strategy stratified` to round-robin selected probe rows across
`state_name`, `admin_level`, `risk_domain`, and `metric` groups from the
discovered universe.

`--audit-only` reads an existing probe run without opening the browser and writes
`coverage_run_audit.json`. It verifies that each selected universe row has one
terminal observation, observation keys are unique, terminal observations link to
attempts, and skipped/blocked observations carry explicit reasons.

### Map-interactivity probe (dropdown-gating + portfolio commutativity)

```bash
node --check qa/harness/add-to-analysis-map-interactivity.mjs   # syntax check first
node qa/harness/capture-session.mjs                             # refresh session if >~24h old
QA_SOFTWARE_GL=1 node qa/harness/add-to-analysis-map-interactivity.mjs
```

The probe emits **no Claim verdict unless three hard gates pass** (`stateNormalized`,
`interactionCalibrated`, `mapPopoverScopedAdd`); otherwise it records `BLOCKED (<gate>)`.
Evidence lands in `runs/<id>_us-map-interactivity/` with a machine-generated
`automated-summary.md` (not a vendor report — the triaged report is authored by hand). If
calibration surfaces nothing even with `QA_SOFTWARE_GL=1`, deck.gl likely needs a real GL
context — fall back to a headed / `xvfb-run` invocation.

### Map-label zoom probes (label thresholds + disappearing names)

```bash
node qa/harness/map-label-thresholds.mjs      # per-mode on/off zoom of state, district and block names
node qa/harness/map-label-zoom-sweep.mjs      # out-and-back zoom sweep + high-zoom pan grid
node qa/harness/map-label-zoom-sweep.mjs fix  # same sweep with an in-page polygon-label layer (candidate fix)
```

Both read the map through the app's `window.__debugMap`. Evidence lands in
`runs/2026-11-24_map-label-zoom/`, and the triaged report is `reports/us-map-label-zoom.md`. Each
run takes about 10–20 minutes. Run one at a time, because concurrent runs rotate the refresh token.

## Website case studies

`node qa/harness/case-study-check.mjs <page.html> <out_dir>` opens a built case study page from disk at desktop, tablet and phone width. It reports
script errors, sideways overflow, broken images and map or figure points with no name, and saves full-page screenshots. No login needed.

## Video tutorials (CHG-1123)

`tutorial-recorder.mjs`, `tutorial_tts.py` and `tutorial_compose.py` turn a
`docs/tutorials/<id>/script.yaml` into a narrated MP4. The steps, commands and
dependencies are in [`docs/tutorials/README.md`](../docs/tutorials/README.md#rendering-a-video).
The full ffmpeg lives in the gitignored `qa/.venv-video/` (static build from
imageio-ffmpeg; only `qa/.venv-video/ffbin/` goes on PATH). `tutorial_accent_check.py` scores
which English accent a voice clip sounds like; it runs from the gitignored GPU venv `qa/.venv-tts/`.
The same venv runs the cloned voices: `tutorial_tts.py --clone` (Qwen3-TTS, best of 4 per
sentence), `tutorial_asr.py` (Whisper check against expected text), `tutorial_ref_search.py`
(choose each speaker's reference segment) and `tutorial_voice_audition.py` (compare speakers on
unseen lines). `tutorial_premium.py` is the premium look and music mix; `tutorial_music.py` makes
music cues with ACE-Step 1.5 (its own venv). Voice recordings (`qa/voices/`) and music
(`qa/music/`) keep only their READMEs in git: recordings are personal data. `tutorial_audit.py`
checks a capture for sections left off-screen, error messages on screen, and highlights or clicks
outside the camera's framing; run it before rendering.

## Auth scope note

The saved-session approach covers the dashboard (US 09–17) and post-login
visitor stories (US 05–08) plus the public landing page (US 01). The auth
*flows* themselves (US 02–04: sign-in/2FA, signup+email-verify, password reset)
need an email inbox and are handled semi-manually, out of the autonomous path.
