"""Outgoing-port check: can this machine reach mail servers (SMTP) and ordinary web ports? (CHG-1031)

Run the same file on the workstation and inside an ArcGIS Online notebook and compare. For each
host it resolves DNS, then makes a raw TCP connection to the first IPv4 and IPv6 address on each
port, recording success (with the SMTP server's greeting line), the OS error number, or a
timeout. ``portquiz.net`` is the control: it accepts connections on every TCP port, so a refusal
there comes from the network path, not the server. It also runs ``smtplib`` the way an email script
would (EHLO and STARTTLS only; no login, nothing sent). Prints one ``RESULT_JSON`` line.

Example:  python early_warning/smtp_diag.py
"""
import json, socket, ssl, smtplib, subprocess, time, platform
import requests

R = {"where": platform.node(), "utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
try:
    R["public_ip"] = requests.get("https://api.ipify.org", timeout=15).text
except Exception as e:
    R["public_ip"] = repr(e)


def resolve(host):
    out = {"ipv4": [], "ipv6": []}
    for fam, key in ((socket.AF_INET, "ipv4"), (socket.AF_INET6, "ipv6")):
        try:
            out[key] = sorted({a[4][0] for a in socket.getaddrinfo(host, None, fam, socket.SOCK_STREAM)})
        except Exception as e:
            out[key] = repr(e)
    return out


def tcp(ip, port, fam, timeout=15):
    """Raw TCP connect to one address; returns ok/errno/ms and the server's first line if any."""
    t = time.time()
    s = socket.socket(fam, socket.SOCK_STREAM)
    s.settimeout(timeout)
    try:
        s.connect((ip, port))
        banner = ""
        if port in (25, 587, 2525):
            try:
                banner = s.recv(200).decode(errors="replace").strip()
            except Exception as e:
                banner = repr(e)
        return {"ok": True, "ms": round((time.time() - t) * 1000), "banner": banner[:120]}
    except socket.timeout:
        return {"ok": False, "error": "timeout", "ms": round((time.time() - t) * 1000)}
    except OSError as e:
        return {"ok": False, "errno": e.errno, "error": e.strerror, "ms": round((time.time() - t) * 1000)}
    finally:
        s.close()


TARGETS = {
    "smtp.gmail.com": [25, 465, 587, 443],
    "smtp.sendgrid.net": [25, 587, 2525, 465],
    "smtp.office365.com": [587],
    "portquiz.net": [25, 465, 587, 2525, 8080, 443, 80],   # control: answers on every TCP port
    "gmail.googleapis.com": [443],                         # control: the Gmail API route
}
R["dns"], R["tcp"] = {}, {}
for host, ports in TARGETS.items():
    dns = resolve(host)
    R["dns"][host] = dns
    for key, fam in (("ipv4", socket.AF_INET), ("ipv6", socket.AF_INET6)):
        ips = dns[key] if isinstance(dns[key], list) else []
        if not ips:
            continue
        for port in ports:
            R["tcp"][f"{host} {key} {ips[0]}:{port}"] = tcp(ips[0], port, fam)

# What smtplib (the normal client) reports, i.e. the error a developer would see.
R["smtplib"] = {}
for host, port in (("smtp.gmail.com", 587), ("smtp.gmail.com", 465)):
    t = time.time()
    try:
        s = smtplib.SMTP_SSL(host, port, timeout=15) if port == 465 else smtplib.SMTP(host, port, timeout=15)
        code, _ = s.ehlo()
        res = {"ehlo": code}
        if port == 587:
            res["starttls"] = s.starttls(context=ssl.create_default_context())[0]
        s.quit()
        R["smtplib"][f"{host}:{port}"] = {**res, "ms": round((time.time() - t) * 1000)}
    except Exception as e:
        R["smtplib"][f"{host}:{port}"] = {"error": repr(e), "ms": round((time.time() - t) * 1000)}

for cmd in (["ip", "-4", "route"], ["ip", "-6", "route"]):
    try:
        R[" ".join(cmd)] = subprocess.run(cmd, capture_output=True, text=True, timeout=10).stdout.strip()[:400]
    except Exception as e:
        R[" ".join(cmd)] = repr(e)
print("RESULT_JSON " + json.dumps(R))
