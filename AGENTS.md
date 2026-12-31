# AGENTS.md — India Resilience Tool (IRT)

Read [README.md](README.md) for setup, operation, and tests, and
[MANIFEST.md](MANIFEST.md) for the repo map. Apply the closest applicable nested
`AGENTS.md` when working in a subdirectory.

## Approval and working state

Do only tasks explicitly approved by the user. Read-only inspection, explanations,
test plans, and proposed patches need no further approval. File edits, expensive
or long-running jobs, dependency changes, commits, branches, tags, and pushes
require explicit approval. Ordinary language such as “go ahead” or “implement”
counts when its scope is clear. If approval is unclear, give a plan and a unified
diff or anchored replacement blocks for review.

Before editing, check `git status --short --branch` and `git rev-parse --short HEAD`
when available. In every technical response give the **Working Snapshot**
(`GIT:<branch>@<sha>`, `ZIP:<name>`, or `UNKNOWN`) and **Working Tree**
(clean or dirty, with changed files if dirty). State any material assumptions.

## Edits and validation

- Keep changes small, runnable, and within scope. Preserve existing structure,
  include required imports, and remove unused imports introduced by the change.
- Use type hints for non-trivial functions and public APIs. Add docstrings to
  public functions and classes. Report I/O failures clearly.
- Runtime code in `india_resilience_tool/` must not import `tools/`. Keep
  `analysis/`, `compute/`, `data/`, and `viz/` free of Streamlit imports.
- Start with [focused tests](README.md#tests). Follow README for additional
  checks and the full suite. For non-trivial logic, give a short manual check and
  a pytest path and assertion. Consider empty inputs, all-NaN data, single points,
  and extremes where relevant. If tests are blocked, say why and give a manual
  checklist.
- After an applied code, contract, or workflow change, check README and MANIFEST.
  Update the affected guidance or explain why an update is unnecessary.

## Scientific and geospatial safeguards

- Document missing and masked data behavior. State units, baselines, and
  aggregation windows. Call out and test all methodology changes, including
  ranking, thresholds, baselines, calendar handling, and aggregation.
- **Baseline periods are settled; do not re-raise them** (user decision 2026-12-10,
  audit `docs/diagnostics/baseline_period_audit_20261210.md`). Published percentile
  metrics (TX90p, TN90p, WSDI, the heatwave metrics, R95p, R99p, R95pTOT, TX10p,
  TN10p, CSDI) use 1990–2010; the seven SPI metrics use 1981–2010 by choice
  (30-year fits). The registry's `baseline_years = (1981, 2010)` on nine of those
  metrics is unused configuration (the compute overrides or hard-codes 1990–2010),
  and doc lines that state other baselines are known; both are left as they are.
- Install geospatial packages through conda-forge. Keep `PROJ_LIB` and
  `PROJ_DATA` unset at the user and system level. Diagnose before repairing
  an environment. See [geospatial troubleshooting](README.md#geospatial-environment-troubleshooting).
- Present operator commands in execution order. Verify prerequisites with
  explicit checks and say whether each command downloads, validates, writes
  manifests, builds artifacts, or publishes outputs.

## Agentic AI engineering

Work on Ask IRT (`india_resilience_tool/assistant/`, `tools/diagnostics/ask_irt_eval/`, `assistant/evaluations/`)
and any other agent in this repository follows
[assistant/AGENTIC_ENGINEERING.md](assistant/AGENTIC_ENGINEERING.md). Read its rules before proposing a change, cite
the rule IDs a proposal touches, run its checklists, and update it in the same commit when an enforcement is added,
removed or weakened. Install its pre-push gate (`cp tools/git_hooks/pre-push .git/hooks/pre-push`) in any working
copy that pushes.

## Change records and Git handoff

- Identify applied changes by commit hash; the hash is the record of identity.
  Give a proposed change a short `CHG-xxxx` label so it can be discussed and
  approved in chat. Pick the next number after the highest one seen in
  `git log`; do not search further or renumber. A label used by two sessions
  is harmless because each commit hash differs.
- In code-change responses list the label, files, brief summary, and status:
  `SUGGESTED`, `APPLIED (user-confirmed)`, `REJECTED`, or `SUPERSEDED`. Put the
  label(s) in the commit message.
- The user's approval to commit is the confirmation; no separate "Applied" step.
  When a commit carries an approved change, record it in
  [docs/HANDOFF.md](docs/HANDOFF.md) in the same commit: update the affected
  section's state, decisions and open threads, and add a ledger row with the
  label, commit hash, and one-line summary. Record `REJECTED` or `SUPERSEDED`
  only when the user says so. Keep uncommitted proposals in chat.
- Update [docs/BACKLOG.md](docs/BACKLOG.md) only when the user asks to capture
  or revise deferred work. Follow its inclusion criteria.
- After applied changes, review Git status and give copy-pasteable `git add`
  and `git commit -m` commands, each on one line, unless the user declines Git help.

## PERFECT HANDOFF POINT

When the user ends or pauses a session, append a copy-paste-ready section
titled **PERFECT HANDOFF POINT** in chat, including for proposed work:

- Objective and current state, including snapshot and working tree
- Relevant CHG ledger entries and files touched
- Test commands and results, or the reason they could not run
- Ordered next steps and any open questions or risks

The persistent ledger follows the update rule above.

## Knowledge graph and external research

- For codebase questions, start with the graph when `graphify-out/graph.json`
  exists. Use `graphify affected "X" --depth 1` for callers, importers and
  impact, `graphify explain "X"` for one symbol, and `graphify path "A" "B"`
  for a link. If a name is ambiguous, pass the node ID that `explain` prints.
  Use `graphify query "<2-4 code terms>" --budget 8000` only to find names,
  never with a full sentence. Local graph changes are normal. Use the
  installed graphify skill for `/graphify`, targeted queries, and navigation.
  Use the wiki index for broad navigation when present and consult the full
  report when the focused views leave gaps. Check graph findings against the
  source when freshness matters.
- Use a single refresh mechanism after code changes. Let the post-commit hook
  refresh the graph when it will run. Otherwise, use `graphify update .` only
  when refresh is in scope. Honor explicit skips, including
  `GRAPHIFY_SKIP_HOOK=1` for commits covered by a user request to skip rebuilds.
- Start external research with built-in web search and page reading. Use
  Firecrawl only for a specific gap built-in retrieval could not fill. Reuse
  evidence, stop when it answers the question, and skip further Firecrawl calls
  if credits are exhausted.
