"""Ask IRT tab: a link to the Chainlit chat page (CHG-1101).

The chat itself runs as a separate Chainlit server (``app/chainlit_app.py``). The link is
built from the address the visitor used to reach the dashboard, so a colleague who opened
``http://10.0.0.5:8501`` is sent to ``http://10.0.0.5:8000``. ``IRT_ASK_IRT_URL`` replaces
the whole address; ``IRT_ASK_IRT_PORT`` changes only the port (default 8000, Chainlit's).
"""

from __future__ import annotations

import os
from typing import Optional

import streamlit as st

DEFAULT_PORT = "8000"
START_COMMAND = "python -m chainlit run india_resilience_tool/app/chainlit_app.py --host 0.0.0.0"


def chainlit_url(host_header: Optional[str], *, override: Optional[str] = None,
                 port: Optional[str] = None) -> str:
    """Address of the Chainlit page for a visitor who reached the dashboard at ``host_header``.

    Args:
        host_header: The request's ``Host`` header, e.g. ``"10.0.0.5:8501"`` or ``"[::1]:8501"``.
        override: A full address that wins when set (``IRT_ASK_IRT_URL``).
        port: The Chainlit port (``IRT_ASK_IRT_PORT``); 8000 when unset.
    """
    if override and override.strip():
        return override.strip()
    host = (host_header or "").strip() or "localhost"
    if host.startswith("["):                      # IPv6 literal: keep the brackets, drop the port
        host = host[: host.find("]") + 1] if "]" in host else "localhost"
    elif host.count(":") == 1:                    # name or IPv4 with a port
        host = host.split(":", 1)[0]
    elif ":" in host:                             # bare IPv6 without brackets
        host = f"[{host}]"
    return f"http://{host}:{(port or '').strip() or DEFAULT_PORT}"


def _host_header() -> Optional[str]:
    try:
        return st.context.headers.get("Host")
    except Exception:  # noqa: BLE001 - no request context (tests, old Streamlit): fall back to localhost
        return None


def render_ask_irt_link() -> None:
    """Render the Ask IRT tab: what it is and a button that opens the chat page."""
    url = chainlit_url(_host_header(), override=os.environ.get("IRT_ASK_IRT_URL"),
                       port=os.environ.get("IRT_ASK_IRT_PORT"))
    st.title("Ask IRT")
    st.markdown(
        "Ask questions about published climate hazard indicators for districts and blocks: "
        "rankings, place profiles, comparisons and threshold crossings. Each answer shows the "
        "steps taken, the indicator and scenario used, and the data behind it."
    )
    st.link_button("Open Ask IRT", url, type="primary")  # stateless link: Streamlit takes no key here
    st.caption(f"Opens {url} in a new tab.")
    with st.expander("Page not opening?", expanded=False):
        st.markdown(
            "Ask IRT runs as its own server. Start it from the repository folder in the `irt` "
            "environment (`--host 0.0.0.0` lets other computers on the network reach it):"
        )
        st.code(START_COMMAND, language="bash")
        st.markdown(
            "To use another port, add `--port <number>` and set `IRT_ASK_IRT_PORT` for the "
            "dashboard. If Ask IRT lives at a different address, set `IRT_ASK_IRT_URL`."
        )
