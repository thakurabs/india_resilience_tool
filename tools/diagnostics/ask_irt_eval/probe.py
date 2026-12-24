"""Run the messy-language probe through the Ask IRT agent and print totals per category only (CHG-1244).

The probe's rules: not for tuning; the build session sees totals per category only. Per-item results go to
``--out`` without being printed.

Automatic checks on the agent's tool calls (a first pass, not a judge):

- kind: analysis expected -> a tool result shown; clarify/unsupported expected -> a reply with no result table.
- place: a place the agent computed for equals the labelled place (profile, or a block ranking's district).
- measure: a fact of an allowed measure was computed (profile rows or a ranking).
- period: a computed selection used one of the labelled periods.
- needless ask: analysis expected, but no result was computed.

Run with the Windows irt python, Ollama running::

    python -m tools.diagnostics.ask_irt_eval.probe --model qwen3.8:27b --think false \\
        --out D:/projects/irt_n2_phase0/runs/cmp/probe_qwen.json
"""

from __future__ import annotations

import argparse
import collections
import json
import sys
import time
from pathlib import Path
from typing import Any

from tools.diagnostics.ask_irt_eval.common import EVAL, REPO

sys.path.insert(0, str(REPO))

from india_resilience_tool.assistant.agent import AGENT_NUM_CTX, ToolAgent  # noqa: E402
from india_resilience_tool.assistant.conversation_log import git_commit, git_dirty  # noqa: E402
from india_resilience_tool.assistant.llm import OllamaModel, parse_think  # noqa: E402
from india_resilience_tool.assistant.loop import Assistant  # noqa: E402
from tools.diagnostics.assistant_tuning_score import place_matches  # noqa: E402

PROBE = EVAL / "messy_language_probe_v1.json"


def score(item: dict[str, Any], answer: Any, outcomes: list[Any]) -> dict[str, Any]:
    """The automatic checks for one probe item."""
    ran = [o for o in outcomes if o.error is None and o.plan is not None]
    kinds = item.get("expect_kind")
    kinds = kinds if isinstance(kinds, list) else [kinds] if kinds else []
    got = "analysis" if ran else "conversation"
    # The agent has two outcomes: a computed result, or a reply without one (a question, a decline, an explanation).
    kind_ok = None if not kinds else ("analysis" in kinds if got == "analysis"
                                      else any(k != "analysis" for k in kinds))
    needless = "analysis" in kinds and len(kinds) == 1 and not ran
    place_ok = measure_ok = period_ok = None
    if ran and item.get("expect_place"):
        place_ok = any(place_matches(item["expect_place"], o.plan.places) for o in ran)
    if ran and item.get("expect_metrics"):
        allowed = set(item["expect_metrics"])
        measure_ok = any(f.measure in allowed for o in ran for f in o.facts)
    if ran and item.get("expect_period"):
        periods = item["expect_period"] if isinstance(item["expect_period"], list) else [item["expect_period"]]
        period_ok = any(getattr(o.plan, "period", None) in periods for o in ran)
    checks = [c for c in (kind_ok, place_ok, measure_ok, period_ok) if c is not None]
    return {"id": item["id"], "category": item.get("category"), "kind": got, "kind_ok": kind_ok,
            "place_ok": place_ok, "measure_ok": measure_ok, "period_ok": period_ok, "needless_ask": needless,
            "passed": all(checks) and not needless, "seconds": round(answer.seconds, 1),
            "unverified": answer.unverified_numbers, "reply": answer.text,
            "tools": [{"name": o.name, "arguments": o.arguments, "error": o.error} for o in outcomes]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Messy-language probe through the agent; totals per category only.")
    parser.add_argument("--model", required=True)
    parser.add_argument("--think", default="false")
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)
    items = json.loads(PROBE.read_text(encoding="utf-8"))["questions"]
    model = OllamaModel(name=args.model, think=parse_think(args.think), num_ctx=AGENT_NUM_CTX)
    agent = ToolAgent(Assistant(model, interface="probe"))
    setup = {"commit": git_commit(REPO), "dirty": git_dirty(REPO), **agent.stamp()}
    outcomes: list[Any] = []
    run_tool = agent.run_tool

    def recording(*a: Any, **k: Any) -> Any:
        outcome = run_tool(*a, **k)
        outcomes.append(outcome)
        return outcome

    agent.run_tool = recording  # type: ignore[method-assign]
    results = []
    started = time.perf_counter()
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    for n, item in enumerate(items, 1):
        agent.reset()
        try:
            for turn in item.get("setup", []):
                agent.ask(turn)
            outcomes.clear()
            answer = agent.ask(item["question"])
            results.append(score(item, answer, list(outcomes)))
        except Exception as exc:  # noqa: BLE001 - a crash is a result
            results.append({"id": item["id"], "category": item.get("category"), "passed": False,
                            "error": f"{type(exc).__name__}: {exc}"})
        print(f"item {n}/{len(items)} done", flush=True)  # no per-item verdicts (probe rule)
        out.write_text(json.dumps({"model": args.model, "setup": setup, "results": results}, indent=1,
                                  ensure_ascii=False, default=str), encoding="utf-8")
    totals: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    for r in results:
        t = totals[r["category"]]
        t["items"] += 1
        t["passed"] += bool(r.get("passed"))
        t["needless_ask"] += bool(r.get("needless_ask"))
        t["errors"] += "error" in r
        for key in ("kind_ok", "place_ok", "measure_ok", "period_ok"):
            if r.get(key) is not None:
                t[f"{key}_n"] += 1
                t[key] += bool(r[key])
        t["unverified_shown"] += bool(r.get("unverified"))
    summary: dict[str, Any] = {c: dict(t) for c, t in sorted(totals.items())}
    seconds = sorted(r["seconds"] for r in results if "seconds" in r)
    summary["_all"] = {"items": len(results), "passed": sum(bool(r.get("passed")) for r in results),
                       "median_seconds": seconds[len(seconds) // 2] if seconds else None,
                       "wall_seconds": round(time.perf_counter() - started)}
    out.with_suffix(".summary.json").write_text(json.dumps(summary, indent=1), encoding="utf-8")
    print(json.dumps(summary, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
