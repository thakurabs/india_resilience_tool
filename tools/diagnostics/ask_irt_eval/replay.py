"""Re-run recorded tool calls on the real data and re-check the replies with the current checks (CHG-1245).

A guardrail regression gate. The checks decide what users see; a change to a check, or to a tool's output, can flip
replies that were fine (CHG-1193 removed honest caveats; CHG-1212 found an invented-value hole; persona run 5 found a
translated measure name flagged), and persona runs find such changes late, slowly and noisily. Replay needs no
model: each recorded development turn's tool calls run again on the bundle, facts and allowed numbers accumulate as
in a live turn, and the reply the user saw (the model's text, before the code-written "Based on" lines) is checked
with ``ToolAgent.problems``, and so are the drafts the checks sent back at the time (kept in each turn's trace). Shown
replies guard against new false flags (a check made stricter); sent-back drafts guard against holes (a check made
looser). The verdicts (numbers not traced to a tool result, and the kinds of problem) are compared with a committed
snapshot; any difference fails until it is reviewed and the snapshot is updated on
purpose. This follows "Demystifying evals for AI agents" (Anthropic, 2026): evals that pass reliably graduate into a
regression suite run on every change.

Run with the Windows irt python and the bundle available (``IRT_PROCESSED_OPTIMISED_ROOT``)::

    # once, from recorded development sessions (never sealed ones)
    python -m tools.diagnostics.ask_irt_eval.replay build --sessions-dir D:/projects/irt_n2_phase0/personas/sessions \\
        --prefix r4a --prefix r4b --prefix r4c --out tests/fixtures/ask_irt_replay_dev.json
    # compare with the snapshot (exit 1 on any difference); --update rewrites it after review
    python -m tools.diagnostics.ask_irt_eval.replay check --fixture tests/fixtures/ask_irt_replay_dev.json \\
        --snapshot tests/fixtures/ask_irt_replay_dev_snapshot.json [--update]
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from tools.diagnostics.ask_irt_eval.common import REPO, persona_of, read_turns, session_folders

sys.path.insert(0, str(REPO))

#: Problem kinds, by the start of the check's message (``ToolAgent.problems``); the message wording may change
#: without churning the snapshot, a new kind of problem may not.
PROBLEM_KINDS = (("Your reply was cut off", "cut_off"), ("The reply is empty", "empty"),
                 ("Write plain sentences, not JSON", "json"), ("Each number must be", "number"),
                 ("The user asked about", "period"), ("Lead with two or three", "order"),
                 ("Do not describe the values as risk", "risk_wording"),
                 ("The values come from climate models", "observed_wording"),
                 ("Write scenarios and periods in words", "jargon"))


def model_text(reply: str) -> str:
    """The model's part of a shown reply: everything before the code-written "Based on" lines."""
    return reply.split("**Based on**", 1)[0].strip()


def problem_kind(message: str) -> str:
    """A short kind for a check message; an unknown message keeps its first words."""
    for start, kind in PROBLEM_KINDS:
        if message.startswith(start):
            return kind
    return "other: " + " ".join(message.split()[:8])


def build_fixture(folders: list[Path]) -> dict[str, Any]:
    """Recorded development turns: the user's message, the tool calls that ran, and the model's text.

    Turns whose reply was not the model's own text (code findings after a failed check, an apology, a failed
    turn) or held a code-written write-up keep their tool calls, so later turns see the same facts, but are not
    checked (``skip``).
    """
    sessions = []
    for folder in folders:
        if persona_of(folder).startswith("PS-"):
            raise ValueError("sealed sessions never enter a fixture")
        turns = []
        for turn in read_turns(folder):
            tools = [{"name": t["name"], "arguments": t.get("arguments") or {}} for t in turn.get("tools") or []
                     if not (t.get("errors") and any("Not run" in e for e in t["errors"] or []))]
            notes, reply = turn.get("notes") or [], turn.get("reply") or ""
            skip = ("fallback" if any("did not pass the number checks" in n for n in notes)
                    or reply.startswith("Sorry, I could not") else
                    "failed" if any(s.get("step") == "error" for s in turn.get("trace") or []) else
                    "write_up" if any(t["name"] == "write_up" for t in tools) else None)
            drafts = [s["draft"] for s in turn.get("trace") or []
                      if s.get("step") == "check" and s.get("problems") and s.get("draft")]
            turns.append({"user": turn["user"], "tools": tools, "text": model_text(reply), "skip": skip,
                          "drafts": list(dict.fromkeys(drafts))})
        sessions.append({"id": folder.name, "turns": turns})
    return {"about": "Recorded Ask IRT development turns for the guardrail replay (CHG-1245); built by "
                     "tools.diagnostics.ask_irt_eval.replay build.", "sessions": sessions}


def replay(fixture: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Run every recorded turn again on the bundle and check its text; verdicts by ``<session>.<turn>``."""
    from india_resilience_tool.assistant.agent import ToolAgent
    from india_resilience_tool.assistant.llm import ScriptedModel
    from india_resilience_tool.assistant.loop import NUMBER_RE, Assistant

    agent = ToolAgent(Assistant(ScriptedModel([]), interface="replay", warm_up=False, read_clarity=False))
    verdicts: dict[str, dict[str, Any]] = {}
    for session in fixture["sessions"]:
        agent.reset()
        for n, turn in enumerate(session["turns"], 1):
            agent.turns += 1
            agent.allowed += [float(x) for x in NUMBER_RE.findall(turn["user"].replace(",", ""))]
            agent.messages.append({"role": "user", "content": turn["user"]})
            outcomes = []
            for call in turn["tools"]:
                outcome = agent.run_tool(call["name"], call["arguments"], turn["user"])
                outcomes.append(outcome)
                agent.allowed += outcome.allowed
                agent.facts += outcome.facts
                agent.quoted += outcome.quoted
            checked = ([(f"{session['id']}.{n}", turn["text"])] if turn["skip"] is None else [])
            checked += [(f"{session['id']}.{n}.draft{k}", draft) for k, draft in enumerate(turn.get("drafts") or [], 1)]
            for key, text in checked:
                bad, problems = agent.problems(text, outcomes)
                verdicts[key] = {"unverified": sorted(bad), "problems": sorted({problem_kind(p) for p in problems})}
            agent.messages.append({"role": "assistant", "content": turn["text"]})
    return verdicts


def compare(snapshot: dict[str, Any], verdicts: dict[str, Any]) -> list[str]:
    """Differences between a snapshot and new verdicts, one line each."""
    lines = []
    for key in sorted(set(snapshot) | set(verdicts)):
        old, new = snapshot.get(key), verdicts.get(key)
        if old != new:
            lines.append(f"{key}: {json.dumps(old, ensure_ascii=False)} -> {json.dumps(new, ensure_ascii=False)}")
    return lines


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Guardrail replay of recorded Ask IRT turns (no model).")
    sub = parser.add_subparsers(dest="command", required=True)
    build = sub.add_parser("build", help="write a fixture from recorded development sessions")
    build.add_argument("--sessions-dir", required=True)
    build.add_argument("--prefix", action="append", required=True)
    build.add_argument("--out", required=True)
    check = sub.add_parser("check", help="replay a fixture and compare with its snapshot")
    check.add_argument("--fixture", required=True)
    check.add_argument("--snapshot", required=True)
    check.add_argument("--update", action="store_true", help="rewrite the snapshot (after reviewing the diff)")
    args = parser.parse_args(argv)
    if args.command == "build":
        folders = [f for p in args.prefix for f in session_folders(args.sessions_dir, p)]
        fixture = build_fixture(folders)
        Path(args.out).write_text(json.dumps(fixture, ensure_ascii=False, indent=1), encoding="utf-8")
        turns = [t for s in fixture["sessions"] for t in s["turns"]]
        print(f"fixture: {len(fixture['sessions'])} sessions, {len(turns)} turns, "
              f"{sum(t['skip'] is None for t in turns)} shown replies and {sum(len(t['drafts']) for t in turns)} "
              "sent-back drafts checked")
        return 0
    fixture = json.loads(Path(args.fixture).read_text(encoding="utf-8"))
    verdicts = replay(fixture)
    snapshot_file = Path(args.snapshot)
    if args.update or not snapshot_file.exists():
        snapshot_file.write_text(json.dumps(verdicts, ensure_ascii=False, indent=1, sort_keys=True) + "\n",
                                 encoding="utf-8")
        flagged = sum(bool(v["unverified"] or v["problems"]) for v in verdicts.values())
        drafts = sum(".draft" in k for k in verdicts)
        print(f"snapshot written: {len(verdicts)} texts ({drafts} sent-back drafts), {flagged} with a problem")
        return 0
    differences = compare(json.loads(snapshot_file.read_text(encoding="utf-8")), verdicts)
    if differences:
        print(f"{len(differences)} replies changed verdict (review, then --update if intended):")
        print("\n".join(differences))
        return 1
    print(f"replay: {len(verdicts)} replies, verdicts unchanged")
    return 0


if __name__ == "__main__":
    sys.exit(main())
