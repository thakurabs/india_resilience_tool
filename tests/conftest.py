"""Shared pytest settings.

Ask IRT logs every ``Assistant.ask`` to ``logs/ask_irt`` under the working folder (CHG-1172).
Tests switch that off so test runs never write conversation logs into the repository; tests of
the log itself pass their own ``ConversationLog`` with a temporary folder.
"""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _no_ask_irt_conversation_log(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("IRT_ASSISTANT_LOG", "off")
