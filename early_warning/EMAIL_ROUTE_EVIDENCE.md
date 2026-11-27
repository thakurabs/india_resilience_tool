# Why ReEWS email cannot use SMTP from ArcGIS Online notebooks

Tested 26 Nov 2026 (CHG-1031). Script: `early_warning/smtp_diag.py`. Raw results:
`<EWS_DATA_DIR>/experiments/smtp_check_20261126/smtp_diag_{notebook,workstation}.json`.

## Conclusion

ArcGIS Online notebooks can make outgoing connections **only on ports 80 and 443 (web)**. Every
other outgoing TCP port is refused before it leaves Esri's network, including all mail ports
(25, 465, 587, 2525). Gmail's, SendGrid's and Office 365's mail servers are up and accept the
same connections from our workstation. The block belongs to the ArcGIS Online notebook
environment, not to Gmail, our account, our code or our settings. Esri documents this: *"network
access is constrained ... HTTP requests to non-standard ports or use of protocols such as SMTP ...
are not possible with ArcGIS Online hosted notebooks"* ([ArcGIS Architecture Center, ArcGIS
Notebooks](https://architecture.arcgis.com/en/framework/architecture-pillars/integration/methods/arcgis-notebooks.html)).
An Esri staff reply on the Esri Community says the same about email servers
([thread](https://community.esri.com/t5/arcgis-notebooks-questions/notifications-script-error-oserror-errno-99-cannot/m-p/233748)).

Email from the notebook therefore goes over HTTPS (port 443): the Gmail API (working, test email
sent from `noreply@resilience.org.in` on 26 Nov 2026) or the SendGrid web API.

## The test

The same script ran, minutes apart, on the workstation (office internet) and in an ArcGIS Online
notebook (Standard runtime 15.0, public IP 52.153.253.194, Azure). For each host and port it
opened a raw TCP connection to the host's IPv4 address. `portquiz.net` is a public test server
that accepts connections on **every** port, so a refusal there can only come from the network in
between.

| Host : port (IPv4) | ArcGIS Online notebook | Workstation |
|---|---|---|
| smtp.gmail.com : 25 | **refused** (errno 111, 0 ms) | connected, `220 smtp.gmail.com ESMTP` |
| smtp.gmail.com : 465 | **refused** (errno 111, 0 ms) | connected |
| smtp.gmail.com : 587 | **refused** (errno 111, 0 ms) | connected, `220 smtp.gmail.com ESMTP` |
| smtp.sendgrid.net : 25 / 465 / 587 / 2525 | **refused** (all) | connected (all), `220 SG ESMTP service ready` |
| smtp.office365.com : 587 | **refused** | connected, `220 ... outlook.office365.com` |
| portquiz.net : 25 / 465 / 587 / 2525 | **refused** (all) | connected (all) |
| portquiz.net : 8080 (not a mail port) | **refused** | connected |
| portquiz.net : 80 | connected | connected |
| portquiz.net : 443 | connected | connected |
| gmail.googleapis.com : 443 (Gmail API) | connected | connected |

A full SMTP client (`smtplib`, EHLO + STARTTLS, no login) to `smtp.gmail.com:587` succeeded on the
workstation (`EHLO 250`, `STARTTLS 220`) and failed in the notebook.

## How to read it

- **The servers are fine.** Gmail, SendGrid and Office 365 answered with their SMTP greeting from
  the workstation in the same hour.
- **DNS works in the notebook.** It resolved `smtp.gmail.com` to `173.194.208.109`, so the failure
  is not name lookup.
- **The refusal is immediate (0 ms) and hits every non-web port**, including `portquiz.net:8080`,
  which has nothing to do with email. A remote server cannot refuse in 0 ms; this is a firewall on
  the notebook's side of the network rejecting the connection. Ports 80 and 443 to the same test
  server pass.
- **About "Network is unreachable".** That is the message `smtplib` shows in the notebook, and it
  is misleading. `smtplib` tries the IPv4 address (refused) and then the IPv6 address. Neither
  machine has an IPv6 route, so the IPv6 attempt fails with errno 101, and Python reports that last
  error. The IPv4 result above (errno 111, refused) is the real block.
- **No setting changes this.** Gmail app passwords, OAuth for SMTP, "less secure apps", or another
  port all need the TCP connection to open first, and it never opens.

## Re-running it

```bash
python early_warning/smtp_diag.py      # on any machine; prints RESULT_JSON
```

In an ArcGIS Online notebook, paste the file into one cell and run it.

## "Esri says notebooks cannot reach external servers; how does the Gmail API work?"

The Esri Community reply ("we do not allow ArcGIS Online Notebooks to connect to external servers,
and so we don't allow connections to email servers") is from an older GeoNet thread. Today's rule,
in Esri's Architecture Center, is narrower: network access is constrained so that *non-standard
ports and protocols such as SMTP* are not possible. Ordinary web traffic is allowed. The tests
above show exactly that: everything on ports 80 and 443 (HTTP/HTTPS) gets out (Google, ECMWF,
NOAA, portquiz.net), and everything else is refused, including port 8080, which has nothing to do
with email.

The Gmail API is not SMTP. It is a web service: the notebook sends an HTTPS request to
`gmail.googleapis.com` on port 443, the same kind of request a browser makes, with the message in
the request body. Google's servers then deliver it by SMTP from Google's side. The same Esri reply
recommends SendGrid, which works the same way (an HTTPS API), which is consistent: Esri blocks the
SMTP protocol and ports, not HTTPS services that send mail for you.

## Live demo for IT

A private notebook item (local copy `early_warning/smtp_demo.ipynb`, git-ignored like all notebooks), "SMTP check from ArcGIS Online notebooks (demo, private)" (item
`4c6787ac8d3241a99c75a47f5ce43537`), holds the check in six short cells: DNS lookup, HTTPS, raw
connections to Gmail/Office 365/SendGrid on every mail port, the portquiz.net control, `smtplib`
EHLO/STARTTLS, and an optional cell where the viewer types their own SMTP server and account.
Open it in ArcGIS Online, choose **Kernel > Restart & Clear Output**, and run the cells in front of
the viewer (interactive Standard notebooks use no credits).

To rule out anything in our notebook, the viewer can create a brand-new notebook (Content > Create >
Notebook, Standard) and paste only this:

```python
import smtplib
smtplib.SMTP("smtp.gmail.com", 587, timeout=15)
```

It fails with `OSError: [Errno 101] Network is unreachable` in a notebook and returns an SMTP
connection on any office laptop.
