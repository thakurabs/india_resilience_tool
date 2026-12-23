"""Send the ReEWS bulletins and the operator notice through the Gmail API (CHG-1031).

ArcGIS Online notebooks can only open outgoing connections on ports 80 and 443, so SMTP is
impossible there (``EMAIL_ROUTE_EVIDENCE.md``). Mail goes over HTTPS instead: the Gmail API, as
the Google Workspace account in ``config.MAIL_FROM`` with the ``gmail.send`` scope only (it can
send, not read or delete mail). SendGrid's web API could replace it later behind the same
``send(raw_bytes)`` call.

Private files, in ``config.SECRETS_DIR`` (``EWS_SECRETS_DIR``; never in the repo or the public
service):

* ``gmail_token.json``: ``client_id``, ``client_secret``, ``refresh_token`` from the one-time
  sign-in (``early_warning.mailer --sign-in --client <client_secret.json>``);
* ``contacts.csv``: ``site_id,email`` (one row per address; a site may have several; lines starting
  with ``#`` are ignored).

Sending a run takes the bulletins already written to ``outbox/<run>/<site_id>.eml``
(:mod:`early_warning.bulletin`), sets From, To and Reply-To, and sends one email per site. Each
accepted email is recorded in ``outbox/<run>/sent.json`` (key "site|address"), so a rerun never sends anyone a duplicate.
Each address gets its own copy (no one sees another recipient). A site without contacts is skipped and listed.
Sends are paced (``SEND_INTERVAL_S`` apart) and a rate-limit refusal (HTTP 429, or 403 "Quota
exceeded" / "rateLimitExceeded") is retried after ``RETRY_WAITS_S`` (CHG-1169: the first full send,
19 Dec 2026, stopped after 61 of 151 emails sent in 39 s on Gmail's per-user per-minute limit). ``--test-to`` sends to one address only, with
"[TEST]" in the subject, and records nothing.

Nothing is sent without ``--send``. Examples:
    python -m early_warning.mailer --run 2026112512                                  # what would be sent
    python -m early_warning.mailer --run 2026112512 --site GUM --test-to me@x --send  # one test email
    python -m early_warning.mailer --run 2026112512 --send                           # every site with contacts
"""
from __future__ import annotations

import argparse
import base64
import csv
import json
import os
import sys
import time
from datetime import datetime, timezone
from email import policy
from email.message import EmailMessage
from email.parser import BytesParser
from email.utils import formatdate, make_msgid
from pathlib import Path
from typing import Callable

import requests

from .bulletin import OUTBOX_DIR
from .config import MAIL_FROM, MAIL_REPLY_TO, SECRETS_DIR

SCOPE = "https://www.googleapis.com/auth/gmail.send"
TOKEN_URL = "https://oauth2.googleapis.com/token"
SEND_URL = "https://gmail.googleapis.com/gmail/v1/users/me/messages/send"
SENT_LOG = "sent.json"
#: Minimum seconds between two sends by one sender, about 30 a minute (CHG-1169; the limit was hit
#: at about 94 a minute).
SEND_INTERVAL_S = 2.0
#: Waits before retrying a send Gmail refused for rate or quota (5 tries in all, about 15 minutes).
RETRY_WAITS_S = (60, 120, 240, 480)
#: Patched in tests.
_sleep = time.sleep
_now = time.monotonic


def _rate_limited(status: int, text: str) -> bool:
    """True if Gmail refused for sending too fast (worth waiting and retrying), not for a real error."""
    t = text.lower()
    return status == 429 or (status == 403 and any(k in t for k in (
        "ratelimitexceeded", "userratelimitexceeded", "quota exceeded", "quotaexceeded", "rate limit")))


class MailError(RuntimeError):
    """Sending failed; the message gives the HTTP status and Google's answer."""


# ---------------------------------------------------------------- contacts
def load_contacts(path: Path) -> dict[str, list[str]]:
    """site_id -> addresses from a private ``site_id,email`` CSV; raises MailError if missing."""
    if not path.exists():
        raise MailError(f"no contact list at {path}")
    out: dict[str, list[str]] = {}
    with open(path, newline="", encoding="utf-8") as fh:
        rows = csv.DictReader(line for line in fh if line.strip() and not line.lstrip().startswith("#"))
        if not rows.fieldnames or {"site_id", "email"} - set(rows.fieldnames):
            raise MailError(f"{path.name} needs the columns site_id,email")
        for r in rows:
            sid, addr = (r["site_id"] or "").strip(), (r["email"] or "").strip()
            if not sid or "@" not in addr:
                continue
            if addr.lower() not in (a.lower() for a in out.get(sid, [])):
                out.setdefault(sid, []).append(addr)
    return out


# ---------------------------------------------------------------- Gmail API
class GmailSender:
    """Sends RFC 822 messages with the Gmail API; refreshes the access token from the stored refresh token."""

    def __init__(self, token_path: Path, post: Callable[..., requests.Response] = requests.post):
        if not token_path.exists():
            raise MailError(f"no Gmail token at {token_path}; run the one-time sign-in")
        self._t = json.loads(token_path.read_text(encoding="utf-8"))
        self._post = post
        self._access: str | None = None
        self._last: float | None = None

    def _token(self) -> str:
        if self._access is None:
            r = self._post(TOKEN_URL, timeout=30, data={
                "client_id": self._t["client_id"], "client_secret": self._t["client_secret"],
                "refresh_token": self._t["refresh_token"], "grant_type": "refresh_token"})
            if r.status_code != 200:
                raise MailError(f"Gmail token refresh failed: HTTP {r.status_code} {r.text[:300]}")
            self._access = r.json()["access_token"]
        return self._access

    def send(self, raw: bytes) -> str:
        """Send one message; returns Gmail's message id.

        Waits so that sends are at least ``SEND_INTERVAL_S`` apart, and retries a rate-limit refusal
        after each wait in ``RETRY_WAITS_S``; any other refusal, or the last one, raises MailError.
        """
        body = {"raw": base64.urlsafe_b64encode(raw).decode()}
        for attempt in range(len(RETRY_WAITS_S) + 1):
            if self._last is not None:
                gap = SEND_INTERVAL_S - (_now() - self._last)
                if gap > 0:
                    _sleep(gap)
            r = self._post(SEND_URL, timeout=60, headers={"Authorization": f"Bearer {self._token()}"}, json=body)
            self._last = _now()
            if r.status_code == 200:
                return r.json().get("id", "")
            if attempt < len(RETRY_WAITS_S) and _rate_limited(r.status_code, r.text):
                wait = RETRY_WAITS_S[attempt]
                print(f"Gmail rate limit (HTTP {r.status_code}); retrying in {wait} s")
                _sleep(wait)
                continue
            raise MailError(f"Gmail send failed: HTTP {r.status_code} {r.text[:300]}")
        raise AssertionError("unreachable")


def default_sender() -> GmailSender:
    return GmailSender(SECRETS_DIR / "gmail_token.json")


# ---------------------------------------------------------------- messages
def address(msg: EmailMessage, to: list[str], test: bool = False) -> bytes:
    """The message with From, To, Reply-To, Date and Message-ID set for sending."""
    for h in ("From", "To", "Reply-To", "Date", "Message-ID"):
        del msg[h]
    msg["From"], msg["To"] = MAIL_FROM, ", ".join(to)
    if MAIL_REPLY_TO:
        msg["Reply-To"] = MAIL_REPLY_TO
    msg["Date"], msg["Message-ID"] = formatdate(), make_msgid(domain=MAIL_FROM.rsplit("@", 1)[-1].rstrip(">"))
    if test and not str(msg["Subject"]).startswith("[TEST]"):
        subject = str(msg["Subject"])
        del msg["Subject"]
        msg["Subject"] = f"[TEST] {subject}"
    return bytes(msg)


def _read(path: Path) -> EmailMessage:
    with open(path, "rb") as fh:
        return BytesParser(policy=policy.default).parse(fh)


def _sent(folder: Path) -> dict:
    p = folder / SENT_LOG
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def _record(folder: Path, sent: dict) -> None:
    tmp = folder / (SENT_LOG + ".part")
    tmp.write_text(json.dumps(sent, indent=1), encoding="utf-8")
    tmp.replace(folder / SENT_LOG)


def _done(sent: dict, sid: str, addr: str) -> bool:
    """True if this site's bulletin already went to this address (``sent.json`` keys are
    "site|address"; a bare site key from before CHG-1031b counts as sent to everyone)."""
    return f"{sid}|{addr.lower()}" in sent or sid in sent


def plan(run: str, contacts: dict[str, list[str]], outbox: Path = OUTBOX_DIR, sites: list[str] | None = None) -> dict:
    """What a send would do: ``send`` (site -> addresses still to send), ``already_sent`` (sites
    sent to every address), ``no_contacts``."""
    folder = outbox / run
    if not folder.exists():
        raise MailError(f"no outbox for run {run} at {folder}")
    done = _sent(folder)
    out = {"send": {}, "already_sent": [], "no_contacts": []}
    for eml in sorted(folder.glob("*.eml")):
        sid = eml.stem
        if sites and sid not in sites:
            continue
        if not contacts.get(sid):
            out["no_contacts"].append(sid)
            continue
        todo = [a for a in contacts[sid] if not _done(done, sid, a)]
        if todo:
            out["send"][sid] = todo
        else:
            out["already_sent"].append(sid)
    return out


def send_run(run: str, contacts: dict[str, list[str]], sender, outbox: Path = OUTBOX_DIR,
             sites: list[str] | None = None, log: Callable[[str], None] = print) -> dict:
    """Send each site's bulletin to each of its addresses separately (every recipient sees only their
    own address; user ruling 2026-11-28), once per run; returns counts. Stops at the first failed
    send; emails already sent stay recorded in ``sent.json``."""
    folder = outbox / run
    p = plan(run, contacts, outbox, sites)
    sent = _sent(folder)
    n = 0
    for sid, addresses in p["send"].items():
        for addr in addresses:
            msg_id = sender.send(address(_read(folder / f"{sid}.eml"), [addr]))
            sent[f"{sid}|{addr.lower()}"] = {"gmail_id": msg_id, "utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}
            _record(folder, sent)
            n += 1
    if p["no_contacts"]:
        log(f"no contacts for {p['no_contacts']}; not sent")
    return {"sent": n, "sites": len(p["send"]), "already_sent": len(p["already_sent"]), "no_contacts": len(p["no_contacts"])}


def send_test(run: str, site: str, to: str, sender, outbox: Path = OUTBOX_DIR) -> str:
    """One site's bulletin to one test address, "[TEST]" in the subject; nothing recorded."""
    path = outbox / run / f"{site}.eml"
    if not path.exists():
        raise MailError(f"no bulletin {path}")
    return sender.send(address(_read(path), [to], test=True))


def operator_notice(to: str, subject: str, body: str, sender) -> str:
    """A plain-text notice to the operator (the daily job's failure message)."""
    msg = EmailMessage()
    msg["Subject"] = subject
    msg.set_content(body)
    return sender.send(address(msg, [to]))


# ---------------------------------------------------------------- one-time sign-in
def sign_in(client_file: str, token_path: Path = SECRETS_DIR / "gmail_token.json") -> Path:
    """Browser sign-in as the sending account (once, on the workstation); saves the refresh token (mode 600).

    Needs ``google-auth-oauthlib`` (not a job dependency; install it only where the sign-in runs).
    """
    from google_auth_oauthlib.flow import InstalledAppFlow

    flow = InstalledAppFlow.from_client_secrets_file(client_file, [SCOPE])
    creds = flow.run_local_server(port=0, open_browser=False, prompt="consent", access_type="offline",
                                  authorization_prompt_message="\nOpen this link and sign in as the sending account:\n{url}\n")
    if not creds.refresh_token:
        raise MailError("no refresh token returned; remove the app at myaccount.google.com/permissions and retry")
    token_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    token_path.write_text(json.dumps({"client_id": creds.client_id, "client_secret": creds.client_secret,
                                      "refresh_token": creds.refresh_token, "scopes": [SCOPE]}, indent=1))
    os.chmod(token_path, 0o600)
    return token_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run", help="forecast run YYYYMMDDHH whose outbox to send")
    parser.add_argument("--site", action="append", help="only these site_ids (repeatable)")
    parser.add_argument("--test-to", help="send one site's bulletin to this address only ([TEST] subject)")
    parser.add_argument("--send", action="store_true", help="really send (default: list what would be sent)")
    parser.add_argument("--sign-in", action="store_true", help="one-time browser sign-in; needs --client")
    parser.add_argument("--client", help="OAuth client JSON (Desktop app) for --sign-in")
    args = parser.parse_args(argv)
    if args.sign_in:
        print(f"saved {sign_in(args.client or parser.error('--client is required'))} (mode 600)")
        return 0
    if not args.run:
        parser.error("--run is required")
    if args.test_to:
        site = (args.site or [None])[0] or parser.error("--test-to needs one --site")
        if not args.send:
            print(f"would send {args.run}/{site}.eml to {args.test_to} only, subject marked [TEST]")
            return 0
        print(f"sent test, Gmail id {send_test(args.run, site, args.test_to, default_sender())}")
        return 0
    contacts = load_contacts(SECRETS_DIR / "contacts.csv")
    p = plan(args.run, contacts, sites=args.site)
    print(f"run {args.run}: to send {len(p['send'])}, already sent {len(p['already_sent'])}, "
          f"no contacts {len(p['no_contacts'])} {p['no_contacts'] or ''}; From {MAIL_FROM}, Reply-To {MAIL_REPLY_TO or 'not set'}")
    if not args.send:
        print("nothing sent (add --send)")
        return 0
    print(send_run(args.run, contacts, default_sender(), sites=args.site))
    return 0


if __name__ == "__main__":
    sys.exit(main())
