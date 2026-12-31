"""CHG-1101: the dashboard's Ask IRT tab sends each visitor to the Chainlit page on the host they used."""

from __future__ import annotations

import pytest

from india_resilience_tool.app.views.ask_irt_link_view import chainlit_url


@pytest.mark.parametrize(("host", "expected"), [
    ("10.0.0.5:8501", "http://10.0.0.5:8000"),          # a colleague on the network keeps the same host
    ("irt-pc.local:8501", "http://irt-pc.local:8000"),
    ("localhost", "http://localhost:8000"),              # no port in the header
    ("[::1]:8501", "http://[::1]:8000"),                 # IPv6 literal keeps its brackets
    (None, "http://localhost:8000"),                     # no request context
    ("", "http://localhost:8000"),
])
def test_link_uses_the_visitors_host_and_the_chainlit_port(host, expected) -> None:
    assert chainlit_url(host) == expected


def test_port_setting_changes_only_the_port() -> None:
    assert chainlit_url("10.0.0.5:8501", port="8611") == "http://10.0.0.5:8611"
    assert chainlit_url("10.0.0.5:8501", port="  ") == "http://10.0.0.5:8000"


def test_a_full_address_override_wins() -> None:
    assert chainlit_url("10.0.0.5:8501", override=" https://ask.example.org/ ", port="8611") == "https://ask.example.org/"
    assert chainlit_url("10.0.0.5:8501", override="   ") == "http://10.0.0.5:8000"
