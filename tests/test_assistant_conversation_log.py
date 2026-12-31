"""Ask IRT conversation log (CHG-1161): one JSON line per turn, never fails the answer."""

from __future__ import annotations

import json
import math
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from india_resilience_tool.assistant.conversation_log import ConversationLog, jsonable
from india_resilience_tool.assistant.loop import Answer
from india_resilience_tool.assistant.planner import Plan
from tools.diagnostics.ask_irt_log_show import format_turn, main, read_turns


def _answer() -> Answer:
    plan = Plan("analysis", task="profile", reason="Kolkata sea level")
    trace = [
        {"step": "task", "attempt": 1, "seconds": 2.1, "raw": {"task": "profile"}},
        {"step": "metrics", "attempt": 1, "seconds": 1.5, "raw": {"metrics": ["jrc_flood_depth"]},
         "errors": ["flood snapshots have no periods; use rank, compare_places or screen"]},
        {"step": "metrics", "attempt": 2, "seconds": 1.2, "raw": {"metrics": ["slr_m"]}},
    ]
    table = {"title": "Sea level", "columns": ["place", "value"],
             "rows": [{"place": "Kolkata", "value": np.float64(0.21)}, {"place": "Howrah", "value": math.nan}]}
    return Answer("analysis", "Sea level rises about 0.2 m by 2050.", table=table, plan=plan, trace=trace,
                  seconds=4.8, chart={"title": "Annual", "rows": [{"year": 2050, "value": 1.0}] * 3})


def test_record_writes_one_parsable_line_with_trace(tmp_path: Path) -> None:
    log = ConversationLog(tmp_path)
    model = SimpleNamespace(name="gpt-oss:20b", think="low")
    path = log.record(session="s1", turn=1, source="typed", question="will kolkata submerge by 2050?",
                      answer=_answer(), previous=Plan("analysis", task="rank"), model=model)
    assert path is not None and path.parent == tmp_path
    lines = path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    entry = json.loads(lines[0])
    assert entry["question"] == "will kolkata submerge by 2050?"
    assert entry["setup"]["model"] == "gpt-oss:20b"
    answer = entry["answer"]
    assert [s["attempt"] for s in answer["trace"]] == [1, 1, 2]
    assert answer["trace"][1]["errors"]
    assert answer["plan"]["task"] == "profile"            # plans logged by their summary
    assert entry["previous_plan"]["task"] == "rank"
    assert answer["table"]["rows"][0]["value"] == pytest.approx(0.21)
    assert answer["table"]["rows"][1]["value"] is None    # NaN written as null, not invalid JSON
    assert answer["chart"] == {"title": "Annual", "points": 3}


def test_setup_records_uncommitted_changes_and_caller_stamps(tmp_path: Path,
                                                             monkeypatch: pytest.MonkeyPatch) -> None:
    # CHG-1243: a turn is tied to the commit, whether tracked files had uncommitted changes, and the caller's stamps.
    from india_resilience_tool.assistant import conversation_log as module
    asked = []
    monkeypatch.setattr(module, "git_dirty", lambda: asked.append(1) or True)
    log = ConversationLog(tmp_path)
    for turn in (1, 2):
        path = log.record(session="s1", turn=turn, source="typed", question="hi", answer=_answer(),
                          setup_extra={"prompt_hash": "0123456789ab", "model_digest": None})
    setup = json.loads(path.read_text(encoding="utf-8").splitlines()[-1])["setup"]
    assert setup["dirty"] is True and setup["prompt_hash"] == "0123456789ab" and "model_digest" in setup
    assert len(asked) == 1  # read once per log, at the first record
    assert json.loads(path.read_text(encoding="utf-8").splitlines()[0])["schema"] == 2


def test_turns_append_to_the_same_daily_file(tmp_path: Path) -> None:
    log = ConversationLog(tmp_path)
    first = log.record(session="s1", turn=1, source="typed", question="a", answer=_answer())
    second = log.record(session="s1", turn=2, source="clarify", question="2", shown="Kolkata district",
                        error="ValueError('x')")
    assert first == second
    entries = list(read_turns(tmp_path))
    assert [e["turn"] for e in entries] == [1, 2]
    assert entries[1]["answer"] is None and entries[1]["shown"] == "Kolkata district"


def test_switched_off_writes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("IRT_ASSISTANT_LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("IRT_ASSISTANT_LOG", "off")
    log = ConversationLog.from_env()
    assert log.record(session="s", turn=1, source="typed", question="q", answer=_answer()) is None
    assert not (tmp_path / "logs").exists()


def test_unwritable_folder_does_not_raise(tmp_path: Path) -> None:
    blocker = tmp_path / "file"
    blocker.write_text("not a folder", encoding="utf-8")
    log = ConversationLog(blocker / "logs")
    assert log.record(session="s", turn=1, source="typed", question="q", answer=_answer()) is None


def test_unexpected_argument_types_are_written_as_text(tmp_path: Path) -> None:
    # Regression (CHG-1161): a Chainlit Step object reached ``shown`` and the whole line was dropped.
    path = ConversationLog(tmp_path).record(session="s", turn=1, source="typed", question="q",
                                            shown=object(), answer=_answer())
    assert path is not None
    assert isinstance(json.loads(path.read_text(encoding="utf-8"))["shown"], str)


def test_jsonable_handles_sets_numpy_and_unknowns() -> None:
    assert jsonable({"b", "a"}) == ["a", "b"]
    assert jsonable(np.int64(3)) == 3
    assert jsonable(float("inf")) is None
    assert isinstance(jsonable(object()), str)


def test_reader_retraces_send_backs(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    ConversationLog(tmp_path).record(session="abcdef123", turn=1, source="typed", question="q", answer=_answer())
    entry = next(read_turns(tmp_path))
    text = format_turn(entry)
    assert "SENT BACK" in text and "1 step(s) sent back" in text
    assert "Sea level rises" in text
    assert main(["--dir", str(tmp_path), "--last"]) == 0
    assert "USER: q" in capsys.readouterr().out
    assert main(["--dir", str(tmp_path / "missing")]) == 1
