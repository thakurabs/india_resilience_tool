# CRAVIS evaluator threat model

This evaluator is a human-gated, `n=1` case-study harness. It is not a crawler, a load test, or a general estimate of CRAVIS performance.

Protected assets are the operator's CRAVIS session, prompt quota, secrets, local files, and integrity of the evidence and human score lock. Principal threats are accidental duplicate submission after a crash, navigation or requests to unapproved origins, authentication evidence capture, prompt/config mutation, secret leakage, path traversal and symlink escape, malicious downloads, CSV formula injection, and post-review evidence changes.

Controls include an exact `SEND <prompt-id>` confirmation; a synchronous append/flush/fsync send ledger; immutable prompt hashes after arming; no automatic retry; quota and active-transcript proof; HTTPS origin approval with loopback-only HTTP; request abortion for unapproved origins; authentication capture without evidence collectors; non-symlink path containment; sanitized network and error evidence; bounded inert downloads; canonical hashes; atomic output writes; and a human review lock that is invalidated by any reviewed-input change.

Residual risks include changes to the live CRAVIS DOM, ambiguous application quota semantics, service-worker traffic Playwright cannot fully interpose, and product behavior not visible in the active response subtree. Such observations are classified `uncertain` or `not_observable`; they must not be upgraded by reviewer confidence.

## Amendment: API content capture (CHG-0827)

The original design stored no request or response bodies. That is reversed for one case: the configured API origin's page data requests, during a prompt run or a read-only inspection. The reason is the harness's revised purpose, which is to record how the product answers a question; the step events, queries, and tool or agent labels are carried in those bodies and are not all rendered on screen.

Added risks are that a body may contain an access token, the operator's email address or name, or conversation identifiers, and that stored bodies are larger than screen evidence. Controls are: an origin and resource-type allowlist; exclusion of authentication paths before any body is read; redaction of bearer tokens, JWTs, key/secret/token/password/session assignments, and email addresses; per-body, per-run count, and per-run total size bounds with truncation recorded; no replay; and storage only under ignored `runs/`. Residual risk: redaction is pattern-based and can miss an unfamiliar secret format, and the operator's display name and conversation text are not redacted. Network evidence must be reviewed before any of it is shared.

The read-only `inspect-dom` command adds a second control: every non-GET request to the product's origins is aborted, token refresh excepted, so a question cannot be submitted during inspection even through an unexpected control.

Saved login state is now rewritten after each live run. This keeps a rotating refresh token usable, and means the session file changes on every run.

## Amendment: authorised probe batches and hidden runs (CHG-0840..0843)

The exact typed `SEND <id>` confirmation remains the control for scored prompts. For the unscored reference probes it may be replaced by a one-time authorisation, because the operator chose to authorise the remaining probe list once rather than per send. Added risks: sending more than intended, sending an altered question, and an unattended run continuing after something went wrong. Controls: the authorisation names exact probe IDs with a hash of each text and an expiry (default 30 days, at most 90); it is immutable and hash-checked; each probe can be sent once; the batch checks that the allowance covers the remaining list before each send and stops at the first block, unproven send or error; every ledger click record names the authorisation used. The single-prompt ledger, allowance proof and no-retry rules are unchanged.

Live runs are now hidden by default, which removes the operator's ability to watch a send as it happens. The ledger, saved video, screenshots and batch log remain the record. Read-only history capture aborts every non-GET request to the product's origins, token refresh excepted.

