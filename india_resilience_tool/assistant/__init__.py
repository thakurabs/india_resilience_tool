"""IRT data analysis assistant: first prototype (CHG-0860).

Design reference: ``assistant/ARCHITECTURE.md`` section 15 (working notes). The model
proposes a typed plan; deterministic code validates it, runs reviewed operations on the
published ``processed_optimised`` bundle, checks the result, and verifies the explanation.

Scope of this prototype: district level, heat metrics only, command-line interface, a
local Ollama model. Everything marked ``draft`` (interpretations, defaults, usage rules)
is unreviewed and is disclosed as such in answers.
"""
