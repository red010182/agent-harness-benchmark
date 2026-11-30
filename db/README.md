# DB schemas

Schemas for the harness intelligence benchmark (`docs/intelligence_benchmark_plan.md`), MariaDB 11.4.
Each harness gets its own database; the e-commerce data goes in `intel_shop`.

| File | Database | Tables | Source |
|---|---|---|---|
| `mariadb/da.sql` | `intel_da` | checkpoints, checkpoint_blobs, checkpoint_writes | Our LangGraph saver (`bench/mariadb/da_saver.py`) |
| `mariadb/sdk.sql` | `intel_sdk` | sdk_session_entry, sdk_tool_result | Our SessionStore (`bench/mariadb/sdk_store.py`) |
| `mariadb/dsh.sql` | `intel_dsh` | dsh_session_header, dsh_session_event | Our event mirror (`bench/mariadb/dsh_mirror.py`) |
| `mariadb/adk.sql` | `intel_adk` | sessions, events, app_states, user_states, adk_internal_metadata | ADK 2.15.1 `DatabaseSessionService` (schema v1), plus the `schema_version` row |
| `mariadb/oai.sql` | `intel_oai` | agent_sessions, agent_messages | openai-agents 0.26.0 `SQLAlchemySession`, with our DDL; `message_data` is LONGTEXT (the official TEXT fails above 64 KB) |
| `mariadb/shop.sql` | `intel_shop` | 15 e-commerce tables | Written by hand. Data: `uv run python -m bench.shop.data` (fixed seed; planted scenarios in `bench/shop/scenarios.json`) |

- The five harness files are `mariadb-dump --no-data` output of the tables each harness's code creates.
- `tests/test_intel_db.py` checks that the files still match that code. When a harness upgrade changes its schema, regenerate the file.

```bash
uv run python -m bench.intel.db reset            # drop and recreate every intel_* database
uv run python -m bench.intel.db reset --only shop
uv run python -m bench.intel.db status
```
