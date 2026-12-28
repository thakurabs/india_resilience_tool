"""Ask IRT conversation log (CHG-1161; every caller since CHG-1172).

Appends one JSON line per conversation turn to ``<log dir>/<UTC date>.jsonl`` so a real
conversation can be retraced afterwards: what the user typed or clicked, every workflow step
(attempts, send-back reasons, model output, timings), the plan, and what the user was shown.
Prompts are not stored; they are rebuilt from the code at the recorded git commit. Since CHG-1243 the
``setup`` also says whether tracked files had uncommitted changes (``dirty``, read once per process, at the
first record), and callers can add their own stamps (the agent adds a hash of its system prompt and tool
definitions and the model's digest), so a turn can be tied to the exact code, prompt and model.

``Assistant.ask`` records every turn, so the CLI, the scorers and scripts are logged; the field
``interface`` says which (``cli``, ``tuning``, ``heldout``, ``python`` for scripts). The Chainlit page
records its own turns with button labels (``interface`` ``chainlit``) and switches the assistant's off.
Held-out runs log next to their detail file, outside the repository.

The log holds what users type, including site coordinates and organisation names. It is a
development record: before production it needs a user notice, a retention period, restricted
access and probably a database (see ``docs/HANDOFF.md``, Ask IRT). No IP address is recorded.

Settings:
    IRT_ASSISTANT_LOG_DIR: folder for the files (default ``logs/ask_irt`` under the working folder).
    IRT_ASSISTANT_LOG: ``off`` (also ``0``, ``false``, ``no``) turns logging off.

Writing never raises: a failure is logged as a warning and the answer goes out as usual.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import math
import os
import subprocess
import threading
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Optional

_LOG = logging.getLogger(__name__)

LOG_DIR_ENV = "IRT_ASSISTANT_LOG_DIR"
LOG_SWITCH_ENV = "IRT_ASSISTANT_LOG"
#: 2 (CHG-1243): ``setup.dirty`` and caller stamps in ``setup`` (``prompt_hash``, ``model_digest``).
SCHEMA_VERSION = 2
_OFF = {"off", "0", "false", "no"}
_REPO_ROOT = Path(__file__).resolve().parents[2]


def jsonable(value: Any, _depth: int = 0) -> Any:
    """Convert answer parts to JSON-safe values: plans by their summary, NaN as null, unknowns as text."""
    if _depth > 30:
        return str(value)
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    summary = getattr(value, "summary", None)
    if callable(summary) and type(value).__name__ == "Plan":
        return jsonable(summary(), _depth + 1)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: jsonable(getattr(value, f.name), _depth + 1) for f in dataclasses.fields(value)}
    if isinstance(value, dict):
        return {str(k): jsonable(v, _depth + 1) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        items = sorted(value, key=str) if isinstance(value, (set, frozenset)) else value
        return [jsonable(v, _depth + 1) for v in items]
    if isinstance(value, (datetime, date, Path)):
        return str(value)
    item = getattr(value, "item", None)  # numpy scalars
    if callable(item):
        try:
            return jsonable(item(), _depth + 1)
        except (TypeError, ValueError):
            pass
    return str(value)


def answer_record(answer: Any) -> dict[str, Any]:
    """Every field of an ``Answer``, JSON-safe; the chart is reduced to its title and point count."""
    record = {f.name: jsonable(getattr(answer, f.name)) for f in dataclasses.fields(answer)
              if f.name not in ("chart", "charts")}
    # CHG-1282: each agent chart reduced as the first one is.
    record["charts"] = [{"title": c.get("title"), "points": c.get("points"), "kind": c.get("kind")}
                        for c in getattr(answer, "charts", None) or []]
    chart = getattr(answer, "chart", None)
    if chart:
        points = chart.get("rows") or chart.get("data") or []
        count = chart.get("points") if isinstance(chart.get("points"), int) else (  # CHG-1277 agent charts
            len(points) if hasattr(points, "__len__") else None)
        record["chart"] = {"title": chart.get("title"), "points": count,
                           **({"kind": chart["kind"]} if chart.get("kind") else {})}
    else:
        record["chart"] = None
    return record


def git_commit(root: Path = _REPO_ROOT) -> Optional[str]:
    """The checked-out commit, read from ``.git`` without running git (absent on some Windows setups)."""
    try:
        git = root / ".git"
        head = (git / "HEAD").read_text(encoding="utf-8").strip()
        if not head.startswith("ref: "):
            return head[:12]
        ref = head[5:]
        ref_file = git / ref
        if ref_file.exists():
            return ref_file.read_text(encoding="utf-8").strip()[:12]
        packed = git / "packed-refs"
        for line in packed.read_text(encoding="utf-8").splitlines():
            if line.endswith(" " + ref):
                return line.split()[0][:12]
    except OSError:
        return None
    return None


def git_dirty(root: Path = _REPO_ROOT) -> Optional[bool]:
    """Whether tracked files differ from the checked-out commit (CHG-1243); None when git cannot be run."""
    try:
        result = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=root,
                                capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return None
    return bool(result.stdout.strip()) if result.returncode == 0 else None


class ConversationLog:
    """Appends conversation turns to daily JSON Lines files; safe to share across threads."""

    def __init__(self, root: Optional[Path] = None, *, enabled: bool = True) -> None:
        """
        Args:
            root: Folder for the daily files; created on the first write.
            enabled: When False, ``record`` writes nothing.
        """
        self.root = Path(root) if root is not None else Path.cwd() / "logs" / "ask_irt"
        self.enabled = enabled
        self._lock = threading.Lock()
        self._commit = git_commit()
        self._dirty: Optional[bool] = None
        self._dirty_read = False

    @classmethod
    def from_env(cls) -> "ConversationLog":
        """Build from ``IRT_ASSISTANT_LOG_DIR`` and ``IRT_ASSISTANT_LOG``."""
        folder = os.environ.get(LOG_DIR_ENV)
        enabled = os.environ.get(LOG_SWITCH_ENV, "").strip().lower() not in _OFF
        return cls(Path(folder) if folder else None, enabled=enabled)

    def record(self, *, session: str, turn: int, source: str, question: str, shown: Optional[str] = None,
               answer: Any = None, error: Optional[str] = None, previous: Any = None, pending: Any = None,
               model: Any = None, interface: str = "chainlit",
               setup_extra: Optional[dict[str, Any]] = None) -> Optional[Path]:
        """Append one turn; return the file written, or None when off or the write failed.

        Args:
            session: Random id of the conversation (a browser session, a CLI run, a scoring run).
            turn: Turn number within the session, from 1.
            source: How the turn arrived: ``typed``, ``clarify`` (an option button) or ``reading``
                (an alternative-reading button).
            question: The text passed to the assistant (for ``clarify``, the option number).
            shown: The words the user saw on the button they clicked, when different from ``question``.
            answer: The ``Answer``; None when the turn failed.
            error: What went wrong when there is no answer.
            previous: The plan carried into this turn as context for a follow-up.
            pending: The clarification this turn replies to.
            model: The model backend; its name and reasoning setting are recorded.
            interface: The caller: ``chainlit``, ``cli``, ``tuning``, ``heldout`` or ``python``.
            setup_extra: Stamps added to ``setup`` (CHG-1243), e.g. ``prompt_hash`` and ``model_digest``.
        """
        if not self.enabled:
            return None
        if not self._dirty_read:
            self._dirty, self._dirty_read = git_dirty(), True
        now = datetime.now(timezone.utc)
        entry = {
            "schema": SCHEMA_VERSION, "time": now.isoformat(timespec="milliseconds"), "interface": interface,
            "session": jsonable(session), "turn": jsonable(turn), "source": jsonable(source),
            "question": jsonable(question), "shown": jsonable(shown),
            "setup": {"model": getattr(model, "name", None), "think": jsonable(getattr(model, "think", None)),
                      "commit": self._commit, "dirty": self._dirty, **jsonable(setup_extra or {})},
            "previous_plan": jsonable(previous),
            "pending": None if pending is None else {"asked": jsonable(getattr(pending, "asked", None)),
                                                    "question": jsonable(getattr(pending, "question", None)),
                                                    "guided": jsonable(getattr(pending, "guided", None))},
            "error": jsonable(error),
        }
        try:
            entry["answer"] = None if answer is None else answer_record(answer)
            line = json.dumps(entry, ensure_ascii=False, allow_nan=False)
            path = self.root / f"{now.date().isoformat()}.jsonl"
            with self._lock:
                self.root.mkdir(parents=True, exist_ok=True)
                with path.open("a", encoding="utf-8") as handle:
                    handle.write(line + "\n")
            return path
        except (OSError, TypeError, ValueError) as exc:
            _LOG.warning("Ask IRT conversation log not written (%s): %s", self.root, exc)
            return None
