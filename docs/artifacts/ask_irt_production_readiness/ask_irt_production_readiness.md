# Ask IRT: production readiness plan

Dec 4, 2026 · @Abu Bakar Siddiqui Thakur

## Where Ask IRT stands

Ask IRT works as a prototype, but it has no CI and no production serving yet. The Streamlit view and the CLI are thin layers over a core package (`india_resilience_tool/assistant/`) that does not depend on any UI, so changing the interface is cheap.

- **Model:** the code default is `gpt-oss:20b` on a local Ollama server (`assistant/llm.py`, line 56). The deployment target is GPT-OSS 20B (`assistant/ARCHITECTURE.md`).
- **Quality:** a dev set (84 of 101 at CHG-1069d), a tuning set and a paraphrase probe already exist under `assistant/evaluations/`.
- **CI:** none. The repo has no `.github/workflows/` folder.
- **Snapshot:** branch `add_flood_depth` at commit `1d77e44`.

## UI options to replace Streamlit

Use Chainlit for a better internal prototype now. For the product, use a FastAPI backend with a React chat frontend. A FastAPI layer is needed for both, so build it first.

| Option | Language | Best for | Main limitation |
| --- | --- | --- | --- |
| Chainlit | Python | Internal prototype; streaming and a collapsible step view for the task, metric and check steps | Built for chat; hard to place a map and charts beside it |
| Gradio (`ChatInterface`) | Python | Fastest demo | Custom layouts are clumsy |
| Reflex / NiceGUI / Mesop | Python | Full web app without JavaScript | Smaller communities |
| FastAPI (SSE) + Next.js with Vercel AI SDK or assistant-ui | Python + TypeScript | Production; map, chat and citations on one screen; a web vendor can maintain it | Two codebases |
| CopilotKit | React | An assistant inside the existing app that reads the page's state (for example, the selected district) | Assumes a React app |
| Open WebUI / LibreChat | Off the shelf | Internal chat over a model endpoint | Can't show Ask IRT's own steps; the loop would have to pose as a model |

The vendor web app already calls an API, so Ask IRT could be one more endpoint inside it rather than a separate tool.

## What production needs beyond logs and CI/CD

The biggest gaps are model serving and a quality gate. Grafana and CI/CD are necessary but don't cover how good the answers are.

| Area | What to build | Suggested tools |
| --- | --- | --- |
| Model serving | Replace Ollama, which serves one user at a time, with an inference server that handles many simultaneous requests and enforces JSON schemas. Decide where the GPU runs. Load-test at 10 and 50 users. | vLLM (default choice), SGLang, TGI; or a hosted GPT-OSS 20B provider |
| Answer-quality gate | Rerun the dev set on every change to a prompt, a metric card or the model; block the change if the score drops. Version prompts, cards and model together, and log the versions with each answer. Sample live questions into a review queue. | Existing scorer and `assistant/evaluations/` sets in CI |
| LLM tracing | A trace per question: task step, metric step, checks, send-backs, retries, time per step, user feedback. | Langfuse (self-hostable), Arize Phoenix, OpenTelemetry GenAI conventions |
| Service monitoring | Uptime, response time, errors, GPU use, alerts. | Prometheus + Grafana |
| CI/CD | Pytest plus the quality gate on each pull request; build and deploy containers. | GitHub Actions |
| Security and abuse | Login, rate limits per user and IP, input length cap, prompt-injection tests, a privacy and retention policy (India's DPDP Act). | API gateway or FastAPI middleware |
| Reliability | Timeouts, a clear message when the model is down, caching of repeat questions, the data release recorded with each answer. | Redis or an in-process cache |
| Packaging | Docker images for the API and model server; staging and production; secrets and `IRT_ASSISTANT_*` configuration. | Docker, a secrets store |
| Product and governance | Disclaimer, a "how this answer was made" panel using the quoted evidence (CHG-1084), a feedback button, a model card, an on-call runbook. | Part of the frontend and docs |

## Suggested order

Start with the two cheap steps that protect everything after them. Model serving is the largest decision because it depends on hosting and budget.

1. FastAPI layer over `assistant/loop.py`, and Docker images
2. CI: pytest plus the dev-set quality gate
3. vLLM in place of Ollama, plus a load test
4. Langfuse tracing
5. Login and rate limits
6. Grafana dashboards and alerts
7. Privacy policy and runbook
8. Production frontend (React) or the vendor app integration

## Development model on the workstation

Use **qwen3.8:27b** (option a). The `-mlx` build is for Apple Silicon Macs, and the workstation runs Windows with an NVIDIA RTX 5000 Ada (32 GB of graphics memory), so the MLX build cannot run there.

|  | qwen3.8:27b | qwen3.8:27b-mlx |
| --- | --- | --- |
| Runtime | Ollama with the GGUF format on an NVIDIA GPU (CUDA) | Apple's MLX framework, Macs only |
| Runs on the RTX 5000 Ada | Yes | No |
| Fit in 32 GB | A 4-bit build of a 27B model takes about 16–17 GB, leaving room for the 16,384-token context Ask IRT uses; an 8-bit build (\~29 GB) is too tight (approximate) | Not applicable |

Points to check before switching:

- **Quantization:** pick the 4-bit or 5-bit build (`q4_K_M` or `q5_K_M`) rather than the default tag if Ollama offers both. Check the exact size with `ollama show`.
- **Reasoning setting:** `assistant/llm.py` passes `think` as `"low"`, `"medium"` or `"high"`, which is GPT-OSS's format. Qwen models usually take on/off, so the retry at medium reasoning needs checking.
- **Dev and deployment models differ:** the deployment target is GPT-OSS 20B. Scores from a Qwen model on the workstation may not carry over, so run the quality gate on both before trusting a change.
- **Measure, don't assume:** score qwen3.8:27b against the current model on the dev set and paraphrase probe, and record the median time per question.

qwen3.8 is newer than my training data (mid-2026), so its sizes and settings above are estimated from other 27B models and should be confirmed on the model page.

## Open questions

- [ ] Who uses Ask IRT first: the internal team (Chainlit) or end users in the vendor app (FastAPI + React)?
- [ ] Where does production inference run: our own GPU, a cloud GPU, or a hosted provider? Can Indian user questions leave the country?
- [ ] Is GPT-OSS 20B still the deployment target, or should qwen3.8:27b be evaluated for production too?
- [ ] The code default is `gpt-oss:20b`, but the team runs a quantized Qwen 3.5. Where is that override set, and should the default change?
