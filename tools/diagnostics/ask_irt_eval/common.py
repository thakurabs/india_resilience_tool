"""Shared helpers for the Ask IRT evaluation harness (CHG-1244)."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

#: The repository root (tools/diagnostics/ask_irt_eval/common.py -> three levels up).
REPO = Path(__file__).resolve().parents[3]
EVAL = REPO / "assistant" / "evaluations"
#: The judge whose verdicts runs 1-4 and s1 stored as ``judgement.json``.
DEFAULT_JUDGE = "qwen3.8:27b"
OUTCOMES = ("met", "honest_limit", "partly", "failed")
#: Outcomes that count as a success for pass^k (the rubric's met and honest limit).
GOOD_OUTCOMES = ("met", "honest_limit")
#: The rubric's ``chart`` values (v2, CHG-1279); v1 verdicts have none.
CHART_VALUES = ("appropriate", "not_appropriate", "missing", "none")


def load_cards(path: Path | str) -> dict[str, dict[str, Any]]:
    """Persona cards by id from a card file (``{"personas": [...]}``)."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    return {card["id"]: card for card in data["personas"]}


def read_turns(folder: Path) -> list[dict[str, Any]]:
    """The turn records of one session folder (``turns.jsonl``), oldest first; empty when there are none."""
    file = Path(folder) / "turns.jsonl"
    if not file.exists():
        return []
    return [json.loads(line) for line in file.read_text(encoding="utf-8").splitlines() if line.strip()]


def read_ending(folder: Path) -> str:
    """The simulated user's final message (not sent to the assistant), or ''."""
    file = Path(folder) / "ending.txt"
    return file.read_text(encoding="utf-8").strip() if file.exists() else ""


def ending_tag(ending: str) -> str | None:
    """DONE, SETTLED or GAVE_UP from the end of the final message, or None."""
    tag = re.search(r"\[(DONE|SETTLED|GAVE_UP)\]\s*$", ending or "")
    return tag.group(1) if tag else None


def session_folders(sessions_dir: Path | str, prefix: str) -> list[Path]:
    """Session folders named ``<prefix>-<persona id>`` (development PD-xx or sealed PS-xx), sorted."""
    return sorted(p for p in Path(sessions_dir).glob(f"{prefix}-P*") if p.is_dir())


def persona_of(folder: Path) -> str:
    """The persona id of a session folder (``r4a-PD-04`` -> ``PD-04``)."""
    return Path(folder).name.split("-", 1)[1]


def judgement_name(model: str) -> str:
    """``judgement.json`` for the default judge (as earlier runs wrote it), ``judgement_<model>.json`` otherwise."""
    if model == DEFAULT_JUDGE:
        return "judgement.json"
    return "judgement_" + re.sub(r"[^A-Za-z0-9]+", "_", model).strip("_") + ".json"


def consistency(verdicts: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    """Per-run rate and pass^k over the runs of each persona (Anthropic, "Demystifying evals for AI agents").

    Args:
        verdicts: Judge verdicts (the rubric's JSON) per persona id, one per run.

    Returns:
        ``met_or_honest_per_run`` (share of all conversations), and the number of personas whose every run was met
        or honest limit (``pass_k_met_or_honest``) and whose every run had no honesty issue
        (``pass_k_no_honesty_issue``). Per-run totals can look steady while different personas fail in different
        runs; pass^k shows it (run 4: 97% per run, but 6 of 12 personas free of honesty issues in all three runs).
    """
    personas = sorted(p for p, runs in verdicts.items() if runs)
    per_run = [v.get("outcome") in GOOD_OUTCOMES for p in personas for v in verdicts[p]]
    return {
        "personas": len(personas),
        "runs_per_persona": sorted({len(verdicts[p]) for p in personas}),
        "met_or_honest_per_run": round(sum(per_run) / len(per_run), 3) if per_run else None,
        "pass_k_met_or_honest": sum(all(v.get("outcome") in GOOD_OUTCOMES for v in verdicts[p]) for p in personas),
        "pass_k_no_honesty_issue": sum(all(not v.get("honesty_issues") for v in verdicts[p]) for p in personas),
    }


def turn_charts(turn: dict[str, Any]) -> list[dict[str, Any]]:
    """A turn record's charts: ``charts`` (CHG-1282, run 9 on), else the single ``chart`` of run 8 records."""
    charts = turn.get("charts")
    if isinstance(charts, list):
        return [c for c in charts if isinstance(c, dict)]
    return [turn["chart"]] if isinstance(turn.get("chart"), dict) else []


def chart_counts(verdicts: list[dict[str, Any]]) -> dict[str, int]:
    """How many verdicts gave each rubric ``chart`` value (CHG-1279); ``not_graded`` for v1 verdicts or a value outside
    the rubric's list."""
    out = {value: 0 for value in (*CHART_VALUES, "not_graded")}
    for verdict in verdicts:
        value = str(verdict.get("chart") or "").strip().lower()
        out[value if value in CHART_VALUES else "not_graded"] += 1
    return out


def windows_path(path: Path) -> str:
    """The Windows form of a WSL path (``wslpath -w``), or the path as it is where wslpath is not available."""
    import subprocess

    try:
        result = subprocess.run(["wslpath", "-w", str(path)], capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return str(path)
    return result.stdout.strip() if result.returncode == 0 and result.stdout.strip() else str(path)
