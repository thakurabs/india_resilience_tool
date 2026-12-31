"""Ask IRT evaluation harness (CHG-1244): persona simulation, judging, counts, records, replay, phase 0 and probe runs.

Moved into the repository on 2026-12-24 from ``D:\\projects\\irt_n2_phase0\\`` (not a git repository), where runs 1-4,
the sealed run s1 and the phase 0 and messy-probe runs used unversioned copies. Run outputs (sessions, transcripts,
judgements, sealed material) stay outside the repository; only the code and the reviewed records live here.

Modules (each runnable as ``python -m tools.diagnostics.ask_irt_eval.<module> --help``):

- ``setup_run``: write a persona run folder outside the repository (prompts, ask.sh, run scripts, simulator wrapper).
- ``turn``: one turn of an agent conversation from saved state (called by a run folder's ``ask.sh``).
- ``judge``: judge recorded conversations with a local model and the rubric; ``--totals-only`` for sealed sets.
- ``counts``: code counts per run prefix (endings, tool calls, cap refusals, send-backs, cut-offs, failed turns).
- ``record``: copy a run's transcripts and verdicts into a score record; report pass^k; refuse uncommitted code.
- ``totals``: totals per user type, trait and style only (sealed sets).
- ``replay``: re-run recorded tool calls on the real data and re-check the replies; snapshot and compare (CHG-1245).
- ``phase0``, ``probe``, ``side_by_side``: the phase 0 conversation set, the messy-language probe, and a comparison
  of two phase 0 runs.

Practice these follow: ``assistant/AGENTIC_ENGINEERING.md``.
"""
