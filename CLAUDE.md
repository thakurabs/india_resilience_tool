# CLAUDE.md — India Resilience Tool (IRT)

@AGENTS.md

Apply the closest `CLAUDE.md` alongside the applicable `AGENTS.md`.

- Wait for the user's answer when a decision is pending. `APPROVED: APPLY`
  and `APPROVED: RUN TESTS` are accepted approval signals.
- Add or update pytest coverage for scientific compute and data-contract changes.
  Add a regression guard for known bugs. Use existing tests for configuration
  changes and refactors, and add coverage when validation logic changes or a
  relevant gap remains. Use focused manual checks for presentation-only changes
  and a dry run for script-only changes where supported.
- Keep `tools/legacy/` reference-only. Use the pipeline to modify processed
  outputs under `IRT_DATA_DIR`. Confirm before running `--full-rebuild` or
  `--overwrite`, and follow the scoped pipeline rules in `tools/CLAUDE.md`.
- For structural questions about callers, imports, artifact readers, or the
  impact of a change, query the graph before using `grep` or `find`. Use text
  search only for exact literals, absence checks, or Markdown wording, and
  state which case applies. If `graphify query` returns a node dump, retry
  with `affected`, `explain` or `path` (see `AGENTS.md`) before reporting
  that the graph did not help.
- Report graphify staleness or schema warnings and verify affected claims
  against the source. Graph rebuilds require explicit approval.
- A claim about what is currently published, displayed, defaulted or decided
  must cite a repo file read in this session; memory is not a source.
- Write the **PERFECT HANDOFF POINT** when a chat message clearly asks to
  end or pause the session, such as "wrap up", "handoff", or "stop here for
  today". `/quit` and `/new` never reach Claude, so a handoff must be
  requested in chat before using them.
- Save every artifact you publish (page, design canvas, mockup, deck) on disk
  under `docs/artifacts/<short_name>/`, or `docs/presentations/<name>/` for
  decks, and publish from those files rather than the scratchpad. Add a
  `README.md` with the title, artifact URL and slug. Before a republish,
  update the disk copy first so the two match.
- At master publication, `IRT_ROSTER_GATE` defaults to `warn`, which drops
  stale admin rows and logs them. `strict` blocks affected masters and fails
  the run after clean bundles publish. `off` disables the gate. Unrecognized
  values emit a warning and fall back to `strict`. The planned default is
  `strict` once the boundary-migration roster audit is clean.
