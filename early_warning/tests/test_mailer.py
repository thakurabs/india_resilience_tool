"""Gmail API sender (CHG-1031): contacts, headers, once-per-site sending, test mode. No network."""
from __future__ import annotations

import base64
import json
from email import policy
from email.message import EmailMessage
from email.parser import BytesParser

import pytest

from early_warning import mailer as m


class _Resp:
    def __init__(self, status, body):
        self.status_code, self._body = status, body
        self.text = json.dumps(body)

    def json(self):
        return self._body


class FakePost:
    """Stands in for requests.post: token refresh, then sends; records the decoded messages."""

    def __init__(self, token_status=200, send_status=200):
        self.token_status, self.send_status = token_status, send_status
        self.sent, self.token_calls = [], 0

    def __call__(self, url, timeout=None, data=None, headers=None, json=None):
        if url == m.TOKEN_URL:
            self.token_calls += 1
            return _Resp(self.token_status, {"access_token": "AT"} if self.token_status == 200 else {"error": "invalid_grant"})
        assert headers["Authorization"] == "Bearer AT"
        if self.send_status != 200:
            return _Resp(self.send_status, {"error": {"message": "denied"}})
        self.sent.append(BytesParser(policy=policy.default).parsebytes(base64.urlsafe_b64decode(json["raw"])))
        return _Resp(200, {"id": f"g{len(self.sent)}"})


class FakeClock:
    """Replaces time.sleep and time.monotonic in the mailer: sleeping moves the clock, nothing waits."""

    def __init__(self):
        self.t, self.sleeps = 1000.0, []

    def sleep(self, s):
        self.sleeps.append(s)
        self.t += s

    def now(self):
        return self.t


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    c = FakeClock()
    monkeypatch.setattr(m, "_sleep", c.sleep)
    monkeypatch.setattr(m, "_now", c.now)
    return c


class ScriptedPost(FakePost):
    """Answers the sends with the given statuses in order (then 200), each refusal with ``reason``."""

    def __init__(self, statuses, reason="Quota exceeded for quota metric 'Total Query Cost' and limit 'Units per minute per user'"):
        super().__init__()
        self.statuses, self.reason, self.send_calls = list(statuses), reason, 0

    def __call__(self, url, timeout=None, data=None, headers=None, json=None):
        if url != m.TOKEN_URL:
            self.send_calls += 1
            if self.statuses:
                status = self.statuses.pop(0)
                if status != 200:
                    return _Resp(status, {"error": {"code": status, "message": self.reason}})
        return super().__call__(url, timeout=timeout, data=data, headers=headers, json=json)


def _token(tmp_path):
    p = tmp_path / "gmail_token.json"
    p.write_text(json.dumps({"client_id": "c", "client_secret": "s", "refresh_token": "r"}))
    return p


def _outbox(tmp_path, sites=("GUM", "BLR", "MUM")):
    folder = tmp_path / "outbox" / "2026112512"
    folder.mkdir(parents=True)
    for s in sites:
        msg = EmailMessage()
        msg["From"], msg["To"], msg["Subject"] = "placeholder@example.invalid", "manager-not-set@example.invalid", f"ReEWS forecast for {s}"
        msg.set_content(f"text {s}")
        msg.add_alternative(f"<p>html {s}</p>", subtype="html")
        (folder / f"{s}.eml").write_bytes(bytes(msg))
    return tmp_path / "outbox"


def test_load_contacts_groups_addresses_and_skips_comments_and_bad_rows(tmp_path):
    p = tmp_path / "contacts.csv"
    p.write_text("# private\nsite_id,email\nGUM,a@x.org\nGUM,b@x.org\nGUM,A@x.org\nBLR,not-an-address\n,c@x.org\n")
    assert m.load_contacts(p) == {"GUM": ["a@x.org", "b@x.org"]}
    with pytest.raises(m.MailError, match="no contact list"):
        m.load_contacts(tmp_path / "missing.csv")
    bad = tmp_path / "bad.csv"
    bad.write_text("site,mail\nGUM,a@x.org\n")
    with pytest.raises(m.MailError, match="site_id,email"):
        m.load_contacts(bad)


def test_send_run_sets_headers_sends_each_site_once_and_skips_sites_without_contacts(tmp_path, monkeypatch):
    monkeypatch.setattr(m, "MAIL_REPLY_TO", "team@x.org")
    outbox, post = _outbox(tmp_path), FakePost()
    sender = m.GmailSender(_token(tmp_path), post=post)
    contacts = {"GUM": ["a@x.org", "b@x.org"], "BLR": ["c@x.org"]}
    logs = []
    assert m.send_run("2026112512", contacts, sender, outbox, log=logs.append) == {
        "sent": 3, "sites": 2, "already_sent": 0, "no_contacts": 1}
    first = post.sent[0]
    assert first["From"] == m.MAIL_FROM and first["To"] == "c@x.org" and first["Reply-To"] == "team@x.org"
    assert first.get_body(("html",)).get_content().strip() == "<p>html BLR</p>" and "MUM" in logs[0]
    # every recipient gets a separate copy showing only their own address (user ruling 2026-11-28)
    assert [msg["To"] for msg in post.sent] == ["c@x.org", "a@x.org", "b@x.org"]
    assert all(msg["Cc"] is None and msg["Bcc"] is None for msg in post.sent)
    assert post.token_calls == 1  # one refresh for the whole run
    sent = json.loads((outbox / "2026112512" / m.SENT_LOG).read_text())
    assert set(sent) == {"BLR|c@x.org", "GUM|a@x.org", "GUM|b@x.org"}
    # a rerun sends nothing twice; a newly added address gets only its own copy
    assert m.send_run("2026112512", contacts, sender, outbox, log=logs.append)["already_sent"] == 2
    contacts["GUM"].append("new@x.org")
    assert m.send_run("2026112512", contacts, sender, outbox, log=logs.append)["sent"] == 1
    assert len(post.sent) == 4 and post.sent[-1]["To"] == "new@x.org"


def test_send_test_goes_to_one_address_marked_test_and_is_not_recorded(tmp_path):
    outbox, post = _outbox(tmp_path), FakePost()
    m.send_test("2026112512", "GUM", "me@x.org", m.GmailSender(_token(tmp_path), post=post), outbox)
    assert post.sent[0]["To"] == "me@x.org" and post.sent[0]["Subject"] == "[TEST] ReEWS forecast for GUM"
    assert not (outbox / "2026112512" / m.SENT_LOG).exists()
    with pytest.raises(m.MailError, match="no bulletin"):
        m.send_test("2026112512", "XXX", "me@x.org", m.GmailSender(_token(tmp_path), post=post), outbox)


def test_errors_are_reported_and_a_failed_send_records_nothing(tmp_path):
    outbox = _outbox(tmp_path, sites=("GUM",))
    with pytest.raises(m.MailError, match="token refresh failed: HTTP 400"):
        m.GmailSender(_token(tmp_path), post=FakePost(token_status=400)).send(b"x")
    with pytest.raises(m.MailError, match="send failed: HTTP 403"):
        m.send_run("2026112512", {"GUM": ["a@x.org"]}, m.GmailSender(_token(tmp_path), post=FakePost(send_status=403)), outbox)
    assert not (outbox / "2026112512" / m.SENT_LOG).exists()
    with pytest.raises(m.MailError, match="no Gmail token"):
        m.GmailSender(tmp_path / "none.json")
    with pytest.raises(m.MailError, match="no outbox"):
        m.plan("2026010112", {}, outbox)


def test_operator_notice_is_plain_text_from_the_sender(tmp_path):
    post = FakePost()
    m.operator_notice("ops@x.org", "ReEWS FAILED", "Step wait failed", m.GmailSender(_token(tmp_path), post=post))
    msg = post.sent[0]
    assert msg["To"] == "ops@x.org" and msg["From"] == m.MAIL_FROM and msg.get_content().strip() == "Step wait failed"


def test_sends_are_paced_so_a_full_run_stays_under_the_per_minute_limit(tmp_path, clock):
    """CHG-1169 regression: 19 Dec 2026 sent 61 emails in 39 s and Gmail refused the rest."""
    outbox, post = _outbox(tmp_path), FakePost()
    contacts = {"GUM": ["a@x.org", "b@x.org"], "BLR": ["c@x.org"], "MUM": ["d@x.org"]}
    m.send_run("2026112512", contacts, m.GmailSender(_token(tmp_path), post=post), outbox, log=lambda _: None)
    assert len(post.sent) == 4
    # no wait before the first send, then one interval before each later send (the fake clock does not advance on its own)
    assert clock.sleeps == [m.SEND_INTERVAL_S] * 3
    assert 60 / m.SEND_INTERVAL_S <= 30


def test_a_rate_limit_refusal_is_retried_and_nobody_gets_a_duplicate(tmp_path, clock):
    outbox = _outbox(tmp_path, sites=("GUM",))
    post = ScriptedPost([200, 403, 429])  # second email refused twice, then accepted
    sender = m.GmailSender(_token(tmp_path), post=post)
    assert m.send_run("2026112512", {"GUM": ["a@x.org", "b@x.org"]}, sender, outbox, log=lambda _: None)["sent"] == 2
    assert [msg["To"] for msg in post.sent] == ["a@x.org", "b@x.org"] and post.send_calls == 4
    assert m.RETRY_WAITS_S[0] in clock.sleeps and m.RETRY_WAITS_S[1] in clock.sleeps
    assert set(json.loads((outbox / "2026112512" / m.SENT_LOG).read_text())) == {"GUM|a@x.org", "GUM|b@x.org"}


def test_other_refusals_are_not_retried_and_retries_give_up_after_the_last_wait(tmp_path, clock):
    denied = ScriptedPost([403], reason="Request had insufficient authentication scopes.")
    with pytest.raises(m.MailError, match="HTTP 403"):
        m.GmailSender(_token(tmp_path), post=denied).send(b"x")
    assert denied.send_calls == 1 and clock.sleeps == []
    always = ScriptedPost([429] * (len(m.RETRY_WAITS_S) + 1))
    with pytest.raises(m.MailError, match="HTTP 429"):
        m.GmailSender(_token(tmp_path), post=always).send(b"x")
    assert always.send_calls == len(m.RETRY_WAITS_S) + 1
    assert [w for w in clock.sleeps if w >= 60] == list(m.RETRY_WAITS_S)


def test_the_operator_notice_after_a_rate_limited_run_waits_instead_of_failing(tmp_path, clock):
    post = ScriptedPost([403])
    m.operator_notice("ops@x.org", "ReEWS FAILED", "Step send failed", m.GmailSender(_token(tmp_path), post=post))
    assert post.sent[0]["To"] == "ops@x.org" and clock.sleeps == [m.RETRY_WAITS_S[0]]
