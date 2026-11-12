# AGENTS.md — India Resilience Tool (IRT)

This repository is a climate-oriented risk/resilience assessment tool (Python-heavy; Streamlit UI; geospatial + climate analytics).
This file defines **how Codex should work here**.

Design principle: keep root instructions **short, command-first**, and put domain-specific rules in **nested** `AGENTS.md` files
near the code they govern.

Source-of-truth docs:
- `README.md` (human-facing setup/run/test)
- `MANIFEST.md` (AI-facing repo map: modules, entry points, file structure)

---

## 0) Non-negotiable: Approval Gate

**Do only tasks explicitly approved by the user.**

Allowed without extra approval (read-only):
- reading files
- `ls`, `find`, `rg`, `cat`, `sed -n`, `python -c`
- `git status`, `git diff`, `git log -1`, `git rev-parse --short HEAD`
- proposing patches (diffs/replace-blocks), explaining code, writing test plans

Requires explicit approval:
- modifying any files
- running expensive/long pipelines
- adding/upgrading dependencies
- creating commits/branches/tags/pushing

If approval is unclear: produce a patch + plan, but **do not apply changes**.

Common approval phrases to accept:
- “approved”, “go ahead”, “apply”, “implement”, “make the changes”, “do it”

Tip to reduce ambiguity: ask the user to use one of:
- `APPROVED: APPLY`
- `APPROVED: RUN TESTS`

---

## 1) Always start by establishing current state

Before code edits:
1) Read `README.md` and `MANIFEST.md` for repo-specific commands and navigation.
2) Determine snapshot + working tree:

Suggested commands:
- `git status --short --branch`
- `git rev-parse --short HEAD` (if git checkout)
- `git diff --name-only` (if needed)

In every technical response, include a **Status Header**:

- **Working Snapshot:** `GIT:<branch>@<sha>` or `ZIP:<name>` or `UNKNOWN`
- **Working Tree:** clean/dirty (+ changed files if dirty)
- **Assumptions:** only if needed

---

## 2) Patch / edit standards (production-ready)

For any modified function/class/module:
- Provide complete, runnable code (no placeholders)
- Preserve existing structure; avoid drive-by refactors
- Keep diffs minimal and task-scoped
- Include required imports; remove unused imports introduced by your change
- Use type hints for non-trivial functions and public APIs
- Add docstrings for public functions/classes
- Treat I/O robustly (clear exceptions / warnings)

When not applying changes directly, output patches as:
- **Unified diff**, or
- **Targeted Replace Blocks** with clear anchors.

---

## 3) Tests & validation

Tests live in `tests/`.

Preferred fast command:
- `python -m pytest -q`

If additional checks are configured, prefer whatever `README.md` specifies (do not guess).

For non-trivial logic changes, always include:
- a short manual test plan
- a suggested pytest test (path + assertion)
- edge cases: empty inputs, all-NaN, single-point, extremes

If you cannot run tests (env/data missing), say exactly what blocked you and provide a manual validation checklist.

After any **accepted/applied** code, contract, or workflow change, explicitly check whether:
- `README.md` needs updating
- `MANIFEST.md` needs updating

In your response, either:
- update them, or
- state clearly why no update is needed

---

## 4) Climate / geospatial / risk guardrails

- Assume NaNs/masked values; document behavior (error vs NaN vs partial+warning)
- Be explicit about units, baselines, aggregation windows
- Do not change methodology silently (ranking, thresholds, baselines, aggregation)
- Any methodology-impacting change must be called out and tested

See nested instructions:
- `india_resilience_tool/analysis/AGENTS.md`
- `india_resilience_tool/viz/AGENTS.md`
- `india_resilience_tool/app/AGENTS.md`

---

## 5) Change IDs + Ledger (CHG-xxxx)

Every proposed change gets a Change ID: `CHG-0001`, `CHG-0002`, ...

Maintain an **in-chat ledger** in every code-change response:
- Change ID
- file(s)
- 1–2 line summary
- status: `SUGGESTED` / `APPLIED (user-confirmed)` / `REJECTED` / `SUPERSEDED`

---

## 6) Persistent HANDOFF ledger: docs/HANDOFF.md

The persistent ledger lives in `docs/HANDOFF.md`.

**Critical rule**
- Do **not** update `docs/HANDOFF.md` unless the user explicitly confirms:
  - `Applied CHG-xxxx`
  - `Applied: CHG-0007, CHG-0008; Rejected: CHG-0006`

Before that, keep updates in-chat only.

## 7) Persistent BACKLOG ledger: docs/BACKLOG.md

The durable deferred-work list lives in `docs/BACKLOG.md`.

Use it for:
- long-lived deferred work
- shelved follow-ups that should be picked up later
- larger initiatives that are not the current execution priority

Do not use it for:
- session handoff details
- applied-change history
- transient debugging observations with no durable follow-up value

Update `docs/BACKLOG.md` when the user explicitly asks to capture or revise deferred work.

## 8) Git handoff after applied work

After **accepted/applied** repo changes, Codex should proactively help the user finish the git handoff by:
- checking or reviewing `git status`
- providing a one-line `git add ...`
- providing a short, crisp one-line `git commit -m "..."`

Important:
- this is guidance to provide commands, not permission to run commits automatically
- skip this only if the user explicitly says they do not want git help yet

Formatting requirement for git handoff commands:
- the `git add` command must be on **one physical line**
- it must be directly copy-pasteable into the VS Code terminal with no edits
- do not use shell continuations or wrapped multi-line formatting
- be mindful that visual line wrapping in chat can introduce confusion; the command itself must remain a single literal line
- the `git commit -m "..."` command should also be provided on one physical line

---

## 9) Operator command clarity

When giving the user commands for data downloads, builds, or pipelines:
- Provide steps in strict chronological order.
- Avoid ambiguous prerequisite language such as "assuming X exists."
- Instead, give explicit verification commands or concrete file checks before the next step.
- Clearly state whether each command downloads data, validates data, writes manifests, builds derived artifacts, or publishes outputs.

---

## 10) PERFECT HANDOFF POINT (mandatory on session end)

Whenever the user indicates they are ending / pausing the session (examples: “wrap up”, “pause”, “handoff”, “end”, “stop”, `/quit`, `/new`),
append a copy-paste-ready section titled:

**PERFECT HANDOFF POINT**

It must include:
- Objective / task context
- Working Snapshot + working tree status
- CHG ledger excerpt (relevant items)
- Files touched (if any)
- Tests run (commands + results) or why not
- Exact next steps (ordered)
- Open questions / risks

Important:
- This handoff is produced **in chat** even if you only suggested patches.
- `docs/HANDOFF.md` is updated only after “Applied CHG-xxxx”.

---

## 11) Geospatial environment hygiene (PROJ / GDAL stack)

This repo's geo stack (`pyproj`, `rasterio`, `fiona`, `shapely`, `geopandas`) is fragile on Windows because each package can bundle its own PROJ/GDAL native libraries. Mixing conda-forge and pip installs causes DLL/`proj.db` version mismatches that surface as cryptic runtime errors.

### Rules

- **Install geo packages via conda-forge only.** Never `pip install` `pyproj`, `rasterio`, `fiona`, `shapely`, `geopandas`, `cartopy`, or `gdal` into this env.
- **Never set `PROJ_LIB` or `PROJ_DATA`** as user/system environment variables. Modern pyproj resolves its own data dir; setting these globally pins all envs to one location and breaks version-skewed envs.
- If a user reports geo errors, **diagnose before reinstalling**. Reinstall-first wastes time when the real cause is leftover files or env vars.

### Known-bad symptoms

- `pyproj.exceptions.CRSError: Invalid projection: EPSG:4326: (Internal Proj Error: proj_create: no database context specified)`
- `UserWarning: pyproj unable to set PROJ database path`
- `rasterio` / `fiona` import errors mentioning `proj.db`, `PROJ`, or missing DLLs
- GDAL "Cannot find proj.db" at runtime

### Diagnostic block (read-only; run first)

```bash
python -c "import pyproj, os; print('pyproj:', pyproj.__version__, 'PROJ:', pyproj.proj_version_str); print('data_dir:', pyproj.datadir.get_data_dir()); print('proj.db exists:', os.path.exists(os.path.join(pyproj.datadir.get_data_dir(),'proj.db'))); print('PROJ_LIB=', os.environ.get('PROJ_LIB')); print('PROJ_DATA=', os.environ.get('PROJ_DATA')); from pyproj import CRS; print(CRS('EPSG:4326'))"
conda list | grep -iE "^(proj|pyproj|proj-data|rasterio|fiona|shapely|geopandas|gdal) "
pip list --format=columns | grep -iE "^(pyproj|rasterio|fiona|shapely|geopandas|gdal) "
```

### Triage decision tree

1. **`pyproj.datadir.get_data_dir()` points inside `site-packages/pyproj/proj_dir/...`** → leftover from a previous `pip install pyproj`. `pip uninstall` does not always remove this directory. Delete it, then re-test:
   - Windows: `Remove-Item -Recurse -Force "<env>/Lib/site-packages/pyproj/proj_dir"`
   - Linux/macOS: `rm -rf "<env>/lib/python*/site-packages/pyproj/proj_dir"`
   Conda-forge `pyproj` does NOT ship a `proj_dir` directory; if it exists, it is stale.

2. **`PROJ_LIB` or `PROJ_DATA` is set** → check Windows env vars, `~/.bashrc`, `~/.zshrc`, conda `etc/conda/activate.d/*.sh|*.bat`, and the PowerShell `$PROFILE`. Unset and re-test.

3. **Same package appears in both `conda list` and `pip list`** → pip has shadowed conda. Resolve:
   ```bash
   pip uninstall -y <pkg>
   conda install -n <env> -c conda-forge --force-reinstall <pkg>
   # then re-check for leftover bundled data dirs (proj_dir, gdal_data, ...) under site-packages
   ```

4. **Version skew between `proj` and `pyproj`** → force-reinstall both from conda-forge together:
   ```bash
   conda install -n <env> -c conda-forge --force-reinstall pyproj proj proj-data
   ```

### When suggesting fixes to users

- Always run the diagnostic block first; do not propose reinstalls without seeing its output.
- Treat `--force-reinstall` as the minimum for conda repair (plain `conda install` no-ops if metadata still claims the package is present after a pip uninstall).
- After any reinstall, verify by deleting leftover `proj_dir` / `gdal_data` directories under `site-packages` if present, and re-running `CRS('EPSG:4326')`.

### Do not

- Do not `pip install pyproj` (or other geo packages) into this env, even as a "quick fix".
- Do not advise users to `export PROJ_LIB=...` as a workaround — it masks the real problem and breaks other envs on the same machine.
- Do not edit `environment.yml` to pin around a broken install; fix the install first.

---

## 12) Nested AGENTS.md

This repo uses nested `AGENTS.md` files to improve agent performance. Apply the closest applicable instructions when working in subdirectories.

Current nested scopes include:
- `india_resilience_tool/analysis/AGENTS.md`
- `india_resilience_tool/app/AGENTS.md`
- `india_resilience_tool/config/AGENTS.md`
- `india_resilience_tool/compute/AGENTS.md`
- `india_resilience_tool/data/AGENTS.md`
- `india_resilience_tool/viz/AGENTS.md`
- `tests/AGENTS.md`
- `tools/AGENTS.md`
- `notebooks/AGENTS.md`

## 13) Web research and Firecrawl credits

- Use built-in web search and page reading first for external research.
- Use Firecrawl only when built-in retrieval does not produce usable evidence, or a specific remaining question requires deeper retrieval. A research skill mentioning Firecrawl does not by itself justify spending credits.
- The user has a free Firecrawl account. Reuse collected evidence, keep fallback calls narrowly scoped, and avoid speculative parallel searches, crawls or autonomous research jobs.
- Once the required evidence is available, stop retrieval. If Firecrawl reports exhausted credits, do not retry it; continue with built-in tools when possible.

## graphify

This project has a knowledge graph at graphify-out/ with god nodes, community structure, and cross-file relationships.

When the user types `/graphify`, invoke the `skill` tool with `skill: "graphify"` before doing anything else.

Rules:
- For codebase questions, first run `graphify query "<question>"` when graphify-out/graph.json exists. Use `graphify path "<A>" "<B>"` for relationships and `graphify explain "<concept>"` for focused concepts. These return a scoped subgraph, usually much smaller than GRAPH_REPORT.md or raw grep output.
- Dirty graphify-out/ files are expected after hooks or incremental updates; dirty graph files are not a reason to skip graphify. Only skip graphify if the task is about stale or incorrect graph output, or the user explicitly says not to use it.
- If graphify-out/wiki/index.md exists, use it for broad navigation instead of raw source browsing.
- Read graphify-out/GRAPH_REPORT.md only for broad architecture review or when query/path/explain do not surface enough context.
- After modifying code, run `graphify update .` to keep the graph current (AST-only, no API cost).
