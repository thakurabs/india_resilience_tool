# Ask IRT architecture and N2 design (page for reading on a phone)

- **Title:** Ask IRT architecture and N2 design
- **Artifact URL:** https://claude.ai/artifact/Tpb7Z9cUfZ7GVUaZY3mVo3
- **Slug:** `d93295d2-05b7-42f8-8b13-bf0375a5f33e`
- **Status:** private; built 1 January 2027 from the files at CHG-1352.
- **Sources:** [`assistant/ARCHITECTURE.md`](../../../assistant/ARCHITECTURE.md),
  [`assistant/design_n2_tool_agent.md`](../../../assistant/design_n2_tool_agent.md) and
  [`assistant/design_n2_phase1.md`](../../../assistant/design_n2_phase1.md). The page has the same words; each document is a
  tab, with its sections linked at the top; each wide table row becomes a card on a small screen.
- **Files:** `index.html` (the page), `build_page.py` (makes it from the sources; needs markdown-it-py).

**To update:** edit the source documents, never the page. Then run `python3 docs/artifacts/ask_irt_n2_docs/build_page.py`
and republish `index.html` to the slug above.
