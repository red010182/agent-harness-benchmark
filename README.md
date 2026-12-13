# Agent harness benchmark: persistence and task performance

Compares five agent harnesses under identical conditions:

| Short name | Harness |
|---|---|
| DA | deepagents 0.7.41 (LangGraph) |
| SDK | Claude Agent SDK 0.2.187 |
| DSH | DeepSeek harness 0.2.2rc2 |
| ADK | Google ADK 2.15.1 |
| OAI | OpenAI Agents SDK 0.26.0 |

All data is synthetic. Most design notes are in Traditional Chinese.

## Reports

| Report | Link |
|---|---|
| Part 1: persistence (five harnesses plus DAT-step and DAT-run) | <https://claude.ai/artifact/RLXkPcPdiLUpb5oPtCnpb8> |
| DA vs DAT-step vs DAT-run: architecture and write size | <https://claude.ai/artifact/SVMo4sv3hK5LUvEU9LTYGC>, copy in [docs/dat_architecture.html](docs/dat_architecture.html) |
| Part 2: task performance results | [docs/intelligence_benchmark_layerA_results.html](docs/intelligence_benchmark_layerA_results.html) |
| Part 2: benchmark architecture | [docs/intelligence_benchmark_architecture.html](docs/intelligence_benchmark_architecture.html) |

## Part 1: persistence

A scripted fake LLM and a synthetic MCP server with large JSON results measure how each harness
persists a long conversation: bytes written, largest single value, restore time, crash recovery.
Design and findings: [PLAN.md](PLAN.md). Code: `bench/exp_*.py`, `bench/fake_llm`, `bench/fake_mcp`.

## Part 2: task performance

27 e-commerce tasks (25 scored), 5 runs each, all on GLM-5.3-Flash through a gateway that fixes the
model and reasoning effort.

| | Passed / 125 |
|---|---|
| DSH | 111 (88.8%) |
| SDK | 110 (88.0%) |
| DA | 107 (85.6%) |
| ADK | 107 (85.6%) |
| OAI | 96 (76.8%) |

Pairwise Fisher tests are significant only for DSH vs OAI (p = 0.018) and SDK vs OAI (p = 0.030);
there was no correction for multiple comparisons. Read these with the results:

- DA's numbers mix two configurations: 7 tasks were rerun after hiding its virtual file tools, the
  other 20 tasks were not.
- Context compaction was never triggered, so it was not tested. Large tool results are offloaded.
- The shop server's instructions reach only DSH and SDK.

Report: [docs/intelligence_benchmark_layerA_results.html](docs/intelligence_benchmark_layerA_results.html).
Plan: [docs/intelligence_benchmark_plan.md](docs/intelligence_benchmark_plan.md).

## Run part 2

Needs Linux, Docker, [uv](https://docs.astral.sh/uv/), Python 3.12 and a Z.ai API key. Runs cost real money;
the gateway stops at a spending cap (`bench/intel/gateway.py`).

```bash
cp .env.example .env                                 # fill in ZAI_API_KEY
uv sync && uv sync --project envs/openai_agents
docker compose up -d mariadb minio
docker build -t bench-sandbox:1 docker/sandbox
uv run python -m bench.intel.db reset                # drops and recreates every intel_* database
uv run python -m bench.shop.data
uv run pytest -q tests/test_shop_data.py tests/test_shop_tasks.py tests/test_intel_gateway.py
uv run python -m bench.intel.runner --tag pilot --tasks t01 --reps 1 --jobs 3
uv run python -m bench.intel.report --tag pilot
```

The passwords in `docker-compose.yml` are local-only defaults. Do not expose those ports.

## License

[MIT](LICENSE). The harnesses and models are third-party and keep their own licenses.
