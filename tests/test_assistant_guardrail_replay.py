"""Guardrail replay (CHG-1245): recorded development replies and sent-back drafts keep their check verdicts.

The fixture holds 44 recorded development conversations (persona runs r4a/r4b/r4c and r5x/r5y): 205 replies users
saw and 124 drafts the checks sent back. ``tools.diagnostics.ask_irt_eval.replay`` runs their tool calls again on
the real bundle and checks the texts with the current ``ToolAgent.problems``; the snapshot is what the checks said
when it was last reviewed. A check made stricter flips a shown reply (a new false flag); a check made looser
flips a draft (a hole). Either fails here until the diff is reviewed and the snapshot updated on purpose
(``replay check ... --update``). Eight drafts are known by hand to hold real errors (``ERRORS``): the snapshot may never
accept those numbers.

The full replay takes about three minutes and needs the bundle, so it runs only with ``IRT_GUARDRAIL_REPLAY=1`` (the
pre-push hook sets it when the bundle is configured). The structural checks always run.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from tools.diagnostics.ask_irt_eval import replay

FIXTURES = Path(__file__).parent / "fixtures"
FIXTURE = FIXTURES / "ask_irt_replay_dev.json"
SNAPSHOT = FIXTURES / "ask_irt_replay_dev_snapshot.json"
ERRORS = FIXTURES / "ask_irt_replay_dev_errors.json"


def test_the_replay_fixture_is_development_only_and_matches_its_snapshot_keys() -> None:
    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    snapshot = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
    assert not any("-PS-" in s["id"] for s in fixture["sessions"])  # sealed material never enters the repository
    expected = set()
    for session in fixture["sessions"]:
        for n, turn in enumerate(session["turns"], 1):
            if turn["skip"] is None:
                expected.add(f"{session['id']}.{n}")
            expected |= {f"{session['id']}.{n}.draft{k}" for k in range(1, len(turn.get("drafts") or []) + 1)}
    assert set(snapshot) == expected


def test_the_snapshot_still_refuses_every_number_known_to_be_wrong() -> None:
    # CHG-1320 (review 7.1): at least 95% of the sent-back drafts had to fail, which also held the check's false alarms
    # in place (44 of the 124 held only correct numbers). Holes are guarded by the drafts read by hand instead.
    snapshot = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
    errors = json.loads(ERRORS.read_text(encoding="utf-8"))["drafts"]
    accepted = {key: [n for n in entry["numbers"] if n not in snapshot[key]["unverified"]]
                for key, entry in errors.items()}
    assert errors and not any(accepted.values()), accepted


def test_problem_kinds_are_stable_and_unknown_messages_keep_their_words() -> None:
    assert replay.problem_kind("Each number must be the value of the place ...") == "number"
    assert replay.problem_kind("Your reply was cut off at the length limit: ...") == "cut_off"
    assert replay.problem_kind("Something new the checks say") == "other: Something new the checks say"
    assert replay.model_text("Reply text.\n\n**Based on**\n- a line") == "Reply text."


@pytest.mark.skipif(os.environ.get("IRT_GUARDRAIL_REPLAY") != "1",
                    reason="slow and needs the bundle: set IRT_GUARDRAIL_REPLAY=1 (the pre-push hook does)")
def test_recorded_replies_and_drafts_keep_their_check_verdicts() -> None:
    verdicts = replay.replay(json.loads(FIXTURE.read_text(encoding="utf-8")))
    differences = replay.compare(json.loads(SNAPSHOT.read_text(encoding="utf-8")), verdicts)
    assert not differences, (f"{len(differences)} recorded texts changed verdict; review, then update the snapshot "
                             "with `replay check --update`:\n" + "\n".join(differences[:40]))
