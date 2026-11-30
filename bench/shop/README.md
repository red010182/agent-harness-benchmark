# Shop environment (harness intelligence benchmark)

Plan: `docs/intelligence_benchmark_plan.md`.

## Setup

```bash
docker compose up -d mariadb minio
docker build -t bench-sandbox:1 docker/sandbox       # Python sandbox for the analysis tasks
uv run python -m bench.intel.db reset                # intel_* databases from db/schema/mariadb
uv run python -m bench.shop.data                     # synthetic data into intel_shop (fixed seed)
uv run pytest -q tests/test_intel_db.py tests/test_shop_data.py tests/test_shop_tasks.py
```

## Pieces

| File | What |
|---|---|
| `data.py` | Synthetic data generator; planted scenarios go to `scenarios.json` |
| `server.py` | MCP server, one process per run (36 tools; faults, `ask_user` script, offload, sandbox) |
| `env.py` | `RunEnv`: database copy + server process + workspace (+ sandbox container) for one run |
| `clone.py` | Per-run copy of `intel_shop` |
| `sandbox.py` | Docker sandbox: no network, read-only root, 2 CPU / 2 GB, only `/work` mounted |
| `tasks.py` | The 18 tasks and their checkers (ground truth by SQL on `intel_shop`) |
| `oracle.py` | Scripted reference solutions (no LLM), used by the tests |
