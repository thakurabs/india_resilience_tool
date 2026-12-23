# Brief: messy-language probe set v1 (for a separate session)

**Status:** brief, 2026-12-19. Decision D4 of `assistant/design_sendback_simplification.md` (§5 and
"Decisions"), widened on 2026-12-19 with four coverage gaps found in live use.

## Who writes it, and what they must not read

Write this set in a **fresh session that has not built Ask IRT changes**. The point is questions the
build session did not shape. Before writing, do **not** read:

- the build session's chat or handoff notes beyond this brief;
- `logs/ask_irt/` (real conversations, including the ones that exposed these gaps);
- the sealed held-out sets in `D:\projects\irt_heldout\` (never open them from a repository session);
- code diffs of CHG-1168 and later (`git log -p` on `india_resilience_tool/assistant/`).

Do read: `assistant/evaluations/EVALUATION_PROTOCOL.md`, `label_concepts.json`, the field definitions and
rules at the top of `conversation_wave2_v1.json` and `dev_selection_batch1.json`, the published metric list
(`python -m tools.optimized.assistant_permitted_metrics`), and README "Ask IRT" for what is in scope. Model
questions on how planners, officials and residents in India actually write, not on existing items: no
copies or near-copies of development wording (the paraphrase rule in the protocol).

## Size and mix (about 55 items)

**A. D4 as adopted (about 40):**
- about 30 misspelt or second-language English (place names and ordinary words misspelt, broken grammar);
- about 8 Hinglish in Roman script;
- 2 or 3 in Hindi script (graded only for a sensible, polite reply).

**B. Coverage gaps (about 15, at least 3 each). Each category may overlap with A's language styles:**
1. **All-India results with scenario wording.** Rankings or screens across India (no state named) worded
   with everyday scenario language ("worst case", "if nothing changes", "if we keep polluting", "best case").
2. **Groups of places IRT does not publish.** "Coastal cities", "metros", "hill stations", "river towns",
   "big industrial districts", with or without a state. Label the honest expected behaviour (answer the
   scope IRT has and say the group was not applied, or ask which places); never expect a guessed list.
3. **Term-like wording inside results questions, at every scope:** none, a state, a district, sites. Also
   include a few real term questions ("what does … mean") at the same scopes, so a fix cannot simply turn
   all term handling off.
4. **"End of the century" and other horizons beyond the latest published period** (2060–2080). The
   expected answer uses 2060–2080 and says so.

Also add at least 3 **multi-turn items** in the `conversation_wave2_v1.json` format (`conversation` ids):
a clarification answered, then a second clarification answered, where the final answer needs both replies.
And add 2 **rankings asking for two measures** ("top 5 for X and Y").

## Labels

Use the fields of `dev_selection_batch1.json` (single questions) and `conversation_wave2_v1.json`
(conversations), with `concept` from `label_concepts.json`. Unstated selections are `null` (default
expected and disclosed). Where more than one answer is acceptable, list each. Add `category` (`messy`,
`hinglish`, `hindi`, `gap_all_india_scenario`, `gap_place_group`, `gap_term_in_results`,
`gap_horizon`, `chain`, `two_measures`) and a one-line `notes` for every label.

Save as `assistant/evaluations/messy_language_probe_v1.json`, with `status`, `today_for_labels`,
`purpose`, `rules` and `questions` (plus `conversations` if used), like `paraphrase_probe_v1.json`.

## Baseline (run by the writing session, before any fix)

On the current commit, on both models, bundle on the C: copy, results outside the build's working folders:

```bash
python -m tools.diagnostics.assistant_tuning_score --set assistant/evaluations/messy_language_probe_v1.json \
  --bundle 'C:\irt_data\processed_optimised' --out <folder>/messy_v1_gptoss.json
python -m tools.diagnostics.assistant_tuning_score --model qwen3.8:27b --think false \
  --set assistant/evaluations/messy_language_probe_v1.json \
  --bundle 'C:\irt_data\processed_optimised' --out <folder>/messy_v1_qwen.json
```

Each run keeps the GPU fully busy for 15–25 minutes. Commit the set and record the baseline totals per
category in `docs/HANDOFF.md`. Per-item detail stays out of the build session's sight.

## Rules for using it

- No item is used to tune a rule, a prompt or an example (D4). The build session sees totals per category only.
- A change counts as a win only when the category it targets improves on both models and no other category
  drops beyond run-to-run noise. Run twice when a total moves by 1–2 items.
