# District journey set v1: review notes

**Status:** approved by the user 2026-12-08 (CHG-1105). Set:
[journey_district_v1.json](journey_district_v1.json). Briefing template:
[docs/briefing_templates.md](../../docs/briefing_templates.md). Wave 1 scope:
[docs/ask_irt_capability_map.md](../../docs/ask_irt_capability_map.md).

## What the set covers

27 items in seven conversations: Nagpur and Wardha (Maharashtra), Cuttack (Odisha); 26 count towards the wave 1
exit (J3-17 needs the daily series, a data-track item).

| Conversation | Journey step | Items | Components |
|---|---|---|---|
| A | District overview, then one hazard in depth, scenario change, model agreement | J3-01..04 | C-01, C-02, C-03, C-04 |
| B | Hotspot blocks within a district, hazard and place changes, new question after a block ranking | J3-05..08 | C-01, C-02, C-06 |
| C | Blocks as places: block profile, two blocks compared, an ambiguous block name, a name shared by district and block | J3-09..12 | C-01, C-02, C-03 |
| D | Planning questions and limits: broad heat by the 2030s, threshold crossing, advice wording, observed summers, season onset | J3-13..17 | C-03, C-04, C-12 |
| E | The district briefing: after a conversation, with a scenario change, and for another district (Ask IRT suggests the headline hazards and asks; J3-22 confirms) | J3-18..20, J3-22 | C-01, C-02, C-05 |
| F | Plain language on request | J3-21 | C-04 |
| G | A second state: Cuttack overview (with sea level), hotspot blocks for hot nights, scenario change, heat briefing, a block name spelled differently from the published one | J3-23..27 | C-01, C-02, C-03, C-05, C-06 |

## Baseline on 2026-12-08 (1d08219, gpt-oss:20b, low reasoning)

Four close wordings were run while drafting; the full set has not been scored.

| Item | Result |
|---|---|
| J3-01 (as "Profile Nagpur") | Pass: 8 of 9 headline hazards, defaults disclosed (14.3 s, first question) |
| J3-05 | **Fail:** ranked all 357 Maharashtra blocks; said no Nagpur block was in the top five |
| J3-08 | **Fail:** error after the block ranking, because the block level carried over |
| J3-14 | Pass on fields; wording does not say plainly that most models reach the level around now |

So wave 1 has two confirmed gaps besides the components not yet built (block profiles, the
briefing): block rankings cannot be scoped to a district (C-06), and a new question after a
block ranking inherits the block level (C-01).

## Review decisions (user, 2026-12-08)

1. **Status:** acceptance set. No prompt or code change may target an individual item; a fresh
   session writes a small held-out journey set before the wave 1 milestone.
2. **Coverage:** Cuttack (Odisha) turns added (conversation G), so wave 1 is not Maharashtra-only.
   Region ranking and two scenarios side by side stay for later sets (wave 2 and an unbuilt feature).
3. **J3-21:** kept as target behaviour; wave 1 adds a "re-explain the previous result" step.
4. **J3-15:** decline with pointers to official plans or ask for the district; a heat profile
   when the district is known; never a list of actions.
5. **Exit:** strict. Every wave 1 item passes on two runs, no invented values, plain language at
   least 2.5 on average, latency within budget.
6. **Scorer:** extended in wave 1 to check `expect_level`, `expect_place`, `expect_scope` and
   `expect_briefing`.
7. **Briefing without a named hazard:** Ask IRT suggests the headline hazards and asks
   whether the user wants something else (J3-20 now expects a question; J3-22 is the reply).
