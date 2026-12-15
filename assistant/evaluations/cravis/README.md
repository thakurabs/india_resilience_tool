# CRAVIS interaction driver and evaluation framework

This directory contains CHG-0321: a self-contained, human-gated evaluator for one ten-prompt CRAVIS case study. It uses Node 18 and the repository's existing Playwright dependency. It does not share code with `qa/`, and it is not part of the planned IRT assistant runtime.

The campaign is `n=1`. Its results describe only the observed campaign and must not be presented as a general CRAVIS performance estimate.

## Mandatory operator acknowledgement

Before any live command, the operator must independently confirm that they are authorized to evaluate CRAVIS, that the activity complies with CRAVIS terms, quota rules, and account policies, and that the account may be used for this case study. Create the ignored file `.auth/operator-ack.json` only after making those checks:

```json
{
  "authorized": true,
  "termsCompliant": true,
  "quotaUnderstood": true,
  "accountPolicyCompliant": true,
  "acknowledgedBy": "operator identifier",
  "acknowledgedAt": "YYYY-MM-DDTHH:MM:SSZ"
}
```

The driver refuses live sends unless all four booleans are exactly `true`. This acknowledgement records an operator decision; the evaluator does not determine whether access is legally or contractually authorized.

## Commands

Run commands from the repository root:

```text
node assistant/evaluations/cravis/cli.mjs simulate
node assistant/evaluations/cravis/cli.mjs capture-session
node assistant/evaluations/cravis/cli.mjs recon
node assistant/evaluations/cravis/cli.mjs capture-ui --target https://cravis.ai/ask-cravis
node assistant/evaluations/cravis/cli.mjs campaign
node assistant/evaluations/cravis/cli.mjs review --campaign <id>
node assistant/evaluations/cravis/cli.mjs report --campaign <id>
```

Imports are inert: importing the CLI or a library module does not launch a browser, access the network, or create files.

## Live rollout, in order

1. Read `THREAT_MODEL.md`, `config/prompts.json`, `config/rubric.json`, and `config/targets.json`.
2. Verify authorization, terms, quota, and account policy, then create `.auth/operator-ack.json` as above.
3. If CRAVIS requires another origin, inspect it during recon and add it only after explicit local approval to ignored `.auth/origin-approvals.json` as `{"approvedOrigins":["https://approved.example"]}`. Recon discovery never approves an origin.
4. Run `node assistant/evaluations/cravis/cli.mjs simulate`. This starts a loopback-only fixture and exercises the same prompt-observation and quota gates as live mode.
5. Run `node assistant/evaluations/cravis/cli.mjs capture-session`. A headed browser opens for manual login. Authentication capture records no screenshots, video, trace, console, or network evidence. Session state is written beneath `.auth/` only.
6. Run `node assistant/evaluations/cravis/cli.mjs recon`. It sends nothing and must prove unchanged quota, unchanged active-conversation last-user-message hash, zero driver Send activations, and zero ledger records.
7. Run only P01: `node assistant/evaluations/cravis/cli.mjs campaign --campaign <id> --prompt P01`. Read the exact prompt and type exactly `SEND P01`. Scored prompts P01-P08 have no bypass or batch mode; reference probes R01-R10 may instead run under a one-time authorisation (see "Authorised probe batches"). Any legitimately inapplicable rubric dimensions must be declared before this first command with `--na-dimensions <comma-separated-ids>`; they cannot be added after campaign creation.
8. Review privacy, quota, the crash-safe ledger, response evidence, export safety, and P01 quality before considering P02. Never retry a prompt automatically.
9. Continue one prompt at a time. After P01-P08, author A09 and A10 from observed weaknesses; adaptive prompts are immutable once persisted and never affect the fixed score.
10. Populate ignored `runs/<id>/human-review.json` with reviewer identifier, optional `scopePromptIds`, every applicable human-confirmed score, and override notes. Run `review`. A P01-only scope creates a pilot lock; only a complete P01-P08 lock can generate final reports.
11. Populate `classifications.json` with all four independent capability axes, evidence references, and reviewer rationale. Run `report`. It rejects missing, incomplete, mismatched, or post-lock-mutated campaigns.

## User-visible evidence capture (CHG-0818)

Campaign execution now saves a bounded observation timeline and a separate
`evidence/<prompt-id>-ui/capture.json`. The capture covers the loaded conversation,
the latest response, expanded processing disclosures, and independently scoped
results panels. It preserves rendered text and sanitised HTML, table headers and
displayed cells, visible source links (without URL queries/fragments), controls,
screenshots, exposed SQL, map/data views, configured hover tooltips, and available
downloads. SQL is recorded as text; it is never executed by the harness.

The local simulator exercises a separate map/data panel, a processing disclosure,
SQL expansion, 33 synthetic rows over four pages, and a full-precision CSV whose
values differ from the rounded table presentation. These are fictional fixtures,
not CRAVIS observations. No test contacts CRAVIS. Browser tests must run with a
working Chromium installation and permission to bind loopback ports; the new
capture tests fail rather than silently skip when those prerequisites are absent.

**Live selectors remain unverified.** `config/targets.json` contains an explicit
`selectors.evidence` adapter, with fixture-tested hooks. It must be checked
against the signed-in page before live use; no generic whole-page fallback is
used to guess the results panel. Update selectors only after inspecting ordinary
visible UI. Missing surfaces, ambiguous controls, unsupported tooltips, resource
limits, and repeated pagination are recorded as gaps, not successful capture.
Changed selectors invalidate existing campaign configuration hashes, so begin a
new campaign rather than editing a running one.

Before a prompt is sent, the collector fingerprints the result panels. Captures
distinguish new/changed panels, unchanged prior panels, and missing baselines.
Change is evidence of a UI update, not proof of backend execution or causal
attribution. The observation timeline records visible changes at bounded sampling
intervals; it is not an internal reasoning trace. A timed-out response retains
its last observed partial text and HTML.

After response observation, capture may use configured non-submit controls to
expand disclosures, switch views, paginate, hover, and download. It never fills
or sends a chat prompt. Quota and the latest user-message/conversation identity
are checked before and after interactions. Drift aborts collection and blocks
subsequent campaign sends. Missing captures never justify retrying a prompt.

Default bounds are four panels, twenty pages and 5,000 collected table rows
(including headers) per panel pagination pass,
100 timeline events, 100,000 characters and 5,000 nodes per surface, sixteen
screenshots (8 MiB each), and five downloads (25 MiB each). Download streams time
out after ten seconds. Screenshots mask form fields; HTML excludes scripts,
hidden content, form fields, and executable attributes. Download names are
generated, contents hashed, and files are never executed. Saved screenshots,
capture JSON, and exports are file-hashed in the campaign evidence manifest;
review/report validation checks those bytes against their hashes.

For an already existing conversation, `capture-ui` offers the same inspection
without creating a campaign, arming a prompt, or writing a send ledger:

1. Complete the existing operator-acknowledgement and manual `capture-session`
   steps above. Live inspection remains subject to that acknowledgement.
2. Verify the saved session exists:
   `node -e "require('node:fs').accessSync('assistant/evaluations/cravis/.auth/cravis-state.json')"`.
3. Verify the signed-in page's conversation, quota, and evidence selectors.
4. Run `node assistant/evaluations/cravis/cli.mjs capture-ui --target https://cravis.ai/ask-cravis --campaign inspection-example`.
   Use the actual ordinary UI conversation URL as the target when necessary.
   This writes only local inspection evidence under ignored `runs/`; it does not
   publish results. Inspection IDs cannot be reused to overwrite earlier evidence.
5. Read `runs/inspection-example/inspection.json` and the referenced capture;
   check the unchanged-quota guard, snapshots, gaps, and downloaded files.

Existing-conversation inspections have no before-request baseline and only
capture loaded history; they cannot establish which earlier turn produced a
shared panel. Neither inspection nor campaign capture reconstructs hidden data,
off-screen virtualised rows without accessible pagination/export, canvas internals,
or unexposed tool calls. Keep observed UI, product statements, and architecture
inferences distinct. Automated completeness is never claimed.

Manual local validation: run `simulate` with a fresh campaign ID; inspect its
capture JSON and PNGs, confirm four data pages/33 synthetic rows and a 33-row CSV,
and check the unchanged post-send quota. Suggested focused regression:
`node assistant/evaluations/cravis/tests/ui-evidence.test.mjs`; it asserts the
whole campaign path plus empty/missing surfaces, duplicate rows, capture bounds,
stale artifacts, quota drift, timeout retention, and file tampering.

## Reference probes and observation sheets (CHG-0826 to CHG-0831)

`config/probes.json` holds the ten reference probes R01-R10 from
`assistant/REPRESENTATIVE_QUESTIONS.md` section 11. Their purpose is to record how
CRAVIS answers a fixed set of questions. They are not scored: the P01-P08 prompts,
rubric, review lock, and reports are unchanged and do not apply to probes.

Run a probe exactly like a prompt, one at a time, with the same typed confirmation,
ledger, quota proof, and no-retry rule:

```text
node assistant/evaluations/cravis/cli.mjs campaign --campaign <id> --prompt R01
```

- **Conversations.** A probe marked `fresh` is sent from a new chat and is refused if
  the page already shows a conversation. A probe marked `follow` (R04 follows R03)
  reopens its parent's saved conversation address and is refused unless the parent's
  prompt is the last message shown. If CRAVIS gives a conversation no address of its
  own, the follow-up is refused with a message and must be sent by hand.
- **Observation sheet.** Each run writes `runs/<id>/observations/<probe>.json`. Its
  `observed` section is read from the evidence: the stated plan and assumptions, the
  processing-step lists and the order they appeared, every SQL statement shown with
  the tables and operations it uses, the output types, the API endpoints called, and
  labelled values found in streamed responses. Its `reviewer` section is blank, for a
  person to record interpretation and inferences. Seen and inferred are kept apart.
- **API content.** For the configured API origin only, request and response bodies of
  page data requests are saved to `evidence/<probe>-network.json`, including streamed
  responses. Authentication paths are never read. Bodies are redacted for tokens and
  email addresses and are bounded in size and count. This is the operator's own
  session traffic; nothing is replayed.
- **Interface settings.** The chosen model and thinking-mode setting are read from an
  allowlist of two interface settings and recorded with each run.
- **Whole turn.** Every answer block added since the send is captured, not only the
  last, and step labels are tracked on their own timeline.
- **Login state.** The saved login is written back after each live run, because
  CRAVIS replaces its refresh token on use. A login that is loaded and not saved
  stops working.

### Live selectors: checked read-only and by real sends

`config/targets.json` now has two selector sets. `selectors` drives the loopback
simulator and its tests. `liveSelectors` drives the real page. The real page has no
test hooks, so the live set relies on button labels, on the page structure recorded
on 2026-11-09, and on three generated style-class names that can change when CRAVIS
is rebuilt. It has been checked against a fixture that copies the recorded structure, and
on 2026-11-11 against the signed-in page by `inspect-dom` and a zero-send `recon`:
the prompt box, Send button, allowance text, messages, answer blocks, copy
buttons, results panel, and Map and Data tabs all matched.

Before any live send:

1. `capture-session` to sign in again.
2. `inspect-dom --campaign <id> --open-history "<text of an existing conversation>"`.
   This is read-only: it never touches the chat form and aborts every non-GET request
   to CRAVIS except token refresh. It saves the page structure with class names, the
   API responses the page loaded, and a count of what each live selector matched.
3. Correct `liveSelectors` from that output. Still unverified: the download button
   (an unlabelled icon), the Data-tab table and SQL controls, and the busy signal
   while an answer is being written. Settled on 2026-11-11: Send is disabled until
   text is typed, a conversation has its own address (a query string), and
   "Processing Steps" starts closed.
4. `recon` (add `--headless` to run without a window), which must prove zero sends.

First live send (R01, 2026-11-11): the allowance text stayed at its old value for the
whole 33 seconds polled while the answer was being written (the answer took about 51
seconds); it showed one fewer on the next sign-in. The harness aborted on the unchanged
count and lost the in-flight capture; the answer was recovered afterwards with
`inspect-dom`, which is free. Since then the count check keeps polling until the answer
has finished plus a short grace period. If the count still has not moved, the answer and
evidence are kept, the ledger ends at `uncertain`, and further sends in that campaign
are blocked until a person has checked the allowance. Failed runs also save the login.
Not yet known: whether the page updates the count without a reload.

Behaviour while an answer is being written can only be seen during a real send, so the
first probe is also the first test of in-flight capture. When no busy signal is seen,
completion is accepted once a new per-answer copy button exists and the text has
stopped changing.

### What blocks further sends (CHG-0834..0839, 2026-11-12)

R03 was sent and counted, but the campaign then blocked: the SQL control reads "See SQL
script", which was not on the click allowlist, and any capture failure blocked sends even
though nothing had been clicked. A dry run of `capture-ui` against three existing
conversations reproduced it 3/3. The rules are now:

- **Only a page change blocks.** A refused control is skipped with a warning (`not
  clicked`), and a click timeout or re-rendered node ends the capture early as `partial`.
  Neither blocks, provided a final check shows the allowance, conversation and last user
  message unchanged. A change in any of those still blocks.
- **Evidence is always saved once the click is dispatched.** If the page does not show the
  prompt, the outgoing chat request body is accepted as proof (`observedBy:
  network_request`); if neither shows it, the ledger ends at `uncertain`
  (`prompt_not_observed`), the evidence is still saved and later sends block. A timed-out
  answer with no terminal attached (piped confirmation) is recorded as `timed_out` instead
  of waiting for input. Live campaigns wait up to 600 s for an answer.
- **`resolve-block --campaign <id>`** lifts a block after a read-only check (writes to CRAVIS
  aborted) that the blocked prompt is the last message in its conversation and the
  allowance is exactly one below the value recorded when it was armed. The result is
  appended to `block-resolutions.jsonl`; the send ledger is never edited.
- **`--import-parent <campaign>`** lets a follow-up probe run in a new campaign (needed when
  a configuration change invalidates the old one). The source ledger must prove the parent
  was sent, counted and answered; the follow-up still checks that the parent is the last
  message shown.
- **Allowance selector** is scoped to the header row beside "Add dataset", so an answer line
  such as "3/5" cannot be read as a second counter.
- **Agent stream.** CRAVIS streams Google ADK-style events. The observation sheet
  (schema 2) now has `agentTrace`: models, authoring agents, ordered tool calls with
  arguments and result summaries, SQL passed between tools, session-state keys with sizes
  (the `user_profile` value is never copied), agent transfers, and the completion record.
  SQL is merged from the page and the stream (`source`). `reobserve --campaign <id>
  --prompt <id>` rebuilds a sheet from saved evidence after a parser change and sends nothing.

Before a session: `recon --headless`, then for a follow-up in a new campaign
`campaign --campaign <new> --prompt R04 --import-parent <old>`.

### Authorised probe batches and hidden runs (CHG-0840..0843, 2026-11-12)

The operator asked for the remaining probes to run unattended and out of sight, with all
evidence in one place. Live commands now run without a visible window; `--headed` shows it
for debugging. Only `capture-session` (sign-in) is always visible, and is needed only when
the saved login has expired.

1. **Authorise once:** `authorize --campaign <id> --probes R04,R05,... --by <who>` writes
   `runs/<id>/authorization.json`: the exact probe IDs, a hash of each probe's text, who
   authorised it, and an expiry (default 30 days, at most 90). The file is immutable and
   tamper-evident. Scored prompts cannot be authorised.
2. **Run:** `run-probes --campaign <id> [--import-parent <old>]` sends each authorised probe
   in order, each in its own hidden browser, with a 20-second pause between them. Before
   each send it checks the authorisation (listed, unexpired, text unchanged, not sent before)
   and that the allowance covers the rest of the list. It stops at once, sending nothing
   further, on any block, unproven send or error; a probe that cannot start because the page
   is signed out stops the batch with a prompt to run `capture-session`. Probes that already
   have a result are skipped, so a stopped batch resumes where it stopped. Each step is
   appended to `runs/<id>/batch-log.jsonl`, and each ledger click record names the
   authorisation that allowed it. The per-send ledger, allowance proof and no-retry rules are
   unchanged.
3. **History:** after a batch, `run-probes` saves each conversation's stored history
   (`evidence/<probe>-history.json`). CRAVIS serves it, when a conversation is opened, as one
   structured record per answer: datasets, SQL, results, processing-step names,
   visualisation and timing. `history --campaign <id>` does the same on its own. Both are
   read-only: every non-GET request to CRAVIS is aborted.
4. **Digest:** `digest --campaigns <a,b> [--include R01=runs/<dir>/network.json] [--out <id>]`
   writes `runs/digest-<id>/probes.md` and `probes.json`. Per probe: the question, the
   answer, tool calls, SQL and tables, the stored record, outputs, timing, allowance, capture
   gaps and screenshots. `--include` adds a probe recovered by read-only inspection; it is
   marked as having no send record.

## Submission safety

Every safety-critical send transition is appended synchronously and filesystem-synced to `send-ledger.jsonl`. Prompt text and SHA-256 are immutable after `armed_persisted`. `click_dispatched` means only that Playwright returned. A send is proven only when the exact normalized prompt is the active conversation's last user message and quota shows exactly one decrement. Missing, malformed, unchanged, increased, or multi-decrement quota is `uncertain`; no automatic retry occurs. A truncated final ledger tail is quarantined, valid records are preserved, the active prompt is classified uncertain, and further sends are blocked.

Live navigation is HTTPS-only and origin-approved. HTTP is allowed only for loopback simulation. The general network log stores normalized origins and sanitized pathnames, never query strings, fragments, headers, or cookies. Since CHG-0827, request and response bodies are kept for the configured API origin only (see above); bodies from every other origin are still never stored. Authentication endpoints are excluded from both. Raw evidence, session state, videos, screenshots, downloads, and draft reports are ignored locally.

Downloads are inert, generated-name files with SHA-256, detected media type, and a 25 MiB limit; they are never executed or automatically opened. CSV generators retain typed numbers and neutralize formula-leading strings.

## Independent reference data

Official downloads obtained outside the prompt quota may be placed under ignored `reference-data/` before the campaign. Register each file through `lib/reference-data.mjs` with its SHA-256, HTTPS source URL, retrieval date, schema, and calculation worksheet. Without a compatible reference worksheet, analytical correctness is limited to arithmetic and internal consistency, and external numerical correctness remains unverified.

Do not equate CRAVIS RCP 4.5/8.5 with IRT SSP contracts without documented source support. A legitimate scenario or method difference is a `methodology_conflict`, not automatically an IRT gap.

## Verification

```text
node --check assistant/evaluations/cravis/cli.mjs
node --test assistant/evaluations/cravis/tests/*.test.mjs
```

Final locked reports are written atomically beneath `reports/<campaign-id>/` with the required assessment Markdown, scores JSON, prompt-results CSV, timings CSV, and IRT gap matrix.
