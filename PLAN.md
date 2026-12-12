# 實作計畫（待確認）

> 狀態：只完成文件／原始碼查核，尚未寫任何程式。依 readme「先列計畫，確認後再開始」。
> 查核方式：在暫存 venv 安裝最新版後，直接讀已安裝套件的原始碼（2026-11-23）。

## 1. 專案結構（一個 repo，兩套受測 harness）

「2 個 project」的解讀：**一個 repo**，共用 infra，底下兩個 harness（DA-*、SDK-*）。公平性規則要求同一個假 LLM、同一個假 MCP、同一個 PG/MinIO，所以拆成兩個 repo 不划算。

```
checkpoint_benchmark/
  docker-compose.yml        # PG16 + pg_stat_statements、MinIO
  Makefile                  # make up / smoke / bench / report
  pyproject.toml, uv.lock   # uv，版本全部釘死
  bench/
    common/   config.py seed.py metrics.py (WAL/表大小/RSS/計時) db.py
    fake_llm/ server.py      # /v1/messages (+SSE)、/v1/messages/count_tokens，劇本式
    fake_mcp/ server.py      # query_wafer / get_status，streamable HTTP
    mcp_proxy/ server.py     # SDK-offload 用：大結果 → MinIO handle
    da/       runner.py offload_mw.py append_saver.py   # DA-base / DA-offload / DA-append
    sdk/      runner.py pg_session_store.py              # SDK-base / SDK-offload
    run_matrix.py            # variant × N × 分布 × 3 次，輸出 results/*.csv
    report.py                # 圖表 + report.md
  tests/  test_smoke.py test_append_saver_equiv.py test_session_store_conformance.py
  results/  report.md
```

## 2. 版本（PyPI 最新，將釘死）

| 套件 | 版本 |
|---|---|
| deepagents | 0.7.41 |
| langgraph | 1.2.24 |
| langgraph-checkpoint | 4.3.2 |
| langgraph-checkpoint-postgres | 3.2.1 |
| langchain / langchain-core / langchain-anthropic | 1.5.2 / 1.8.4 / 1.7.12 |
| claude-agent-sdk | 0.2.187（內附 Claude Code CLI **2.1.330**） |
| mcp | 2.3.0 |
| psycopg / psycopg-pool | 3.3.9 / 3.3.3 |
| Python / uv | 3.12.3 / 0.12.5 |

機器：WSL2 Linux 6.18，16 核，15GB RAM。

## 3. 已確認的關鍵介面

**claude-agent-sdk 0.2.187**
- `SessionStore` Protocol（`types.py`）：必要 `append(key, entries)`、`load(key)`；選用 `list_sessions`、`list_session_summaries`、`delete`、`list_subkeys`。`SessionKey = {project_key, session_id, subpath?}`。
- **SessionStore 是「鏡像」**：CLI subprocess 仍然把 JSONL 寫到 `CLAUDE_CONFIG_DIR` 本機，store 收到的是副本。所以 SDK 的磁碟用量會是兩份都算。
- append 去重：文件說有 `uuid` 的 entry 要當 idempotency key；沒有 uuid 的（title、tag）照樣 append。
- `session_store_flush`：`"batched"`（預設，每 turn 或 500 筆／1MiB flush 一次）或 `"eager"`。
- conformance：`claude_agent_sdk.testing.run_session_store_conformance(make_store)`，共 14 條契約。
- `ClaudeAgentOptions`：`env`、`mcp_servers`、`allowed_tools`、`permission_mode`、`setting_sources`、`session_store`、`resume`、`cwd`、`cli_path`、`max_buffer_size`。
- **`max_buffer_size` 預設 1MB**（`subprocess_cli.py:_DEFAULT_MAX_BUFFER_SIZE`）。20MB 的工具結果可能還沒碰到 Claude Code 自己的上限，就先撐爆 SDK 的 stdout reader。

**deepagents 0.7.41**
- `create_deep_agent(model, tools, middleware, backend, checkpointer, store, ...)`。
- 預設 `FilesystemMiddleware(tool_token_limit_before_evict=20000)`：約 80KB 以上的結果會被 evict。用預設 StateBackend 時，evict 的內容寫進 **`files` channel，而這個 channel 也會被 checkpoint**。所以 DA-base 會有兩個持續長大的 channel（messages + files），不是一個。
- 預設也會加 Summarization 與 PatchToolCalls middleware。Summarization 的觸發點跟 model profile 有關（`fraction 0.85`，沒有 profile 時退回 `tokens 100000`）。兩邊用**同一個假 model id**。

**langgraph-checkpoint-postgres 3.2.1**
- `PostgresSaver.put()`：primitive 值 inline 存在 `checkpoints.checkpoint`；其他值只要 channel version 變了就寫進 `checkpoint_blobs`。`messages` 每一步都會變，所以每一步寫一整份 → 預期是 O(N²)。`put_writes` 另外寫 `checkpoint_writes`。
- append saver 會包裝 `put/get_tuple/list/put_writes`（同步與 async `aput/aget_tuple/alist`）。

**langchain-anthropic 1.7.12**：`ChatAnthropic(base_url=...)`，`base_url` 是 `anthropic_api_url` 的 alias。

**mcp 2.3.0**：**FastMCP 已經移除**，改名為 `mcp.server.mcpserver.MCPServer`（`mcp.server.fastmcp` 一 import 就會報錯）。

## 4. 公平性／隔離

- 這台機器的 `~/.claude` 有 plugin 和 hook（例如 caveman 的 SessionStart hook）。如果 SDK subprocess 繼承這些設定，每個請求都會被注入額外文字，污染 body size。對策：每個 run 用全新的暫存 `CLAUDE_CONFIG_DIR`，加上 `setting_sources=[]`。這也順便提供「換一個 Pod」的乾淨環境，給 resume 測試用。
- 用 `cli_path` 明確指定內附的 CLI 2.1.330，並記錄版本，不用 `~/.local/bin/claude`。
- 每個 run 前：`TRUNCATE` 所有表、清空 MinIO bucket、`pg_stat_statements_reset()`、記錄 `pg_current_wal_insert_lsn()`。
- compose：`command: postgres -c shared_preload_libraries=pg_stat_statements`。

## 5. 階段

1. docker compose → 2. 假 LLM → 3. 假 MCP → 4. 打通測試（兩邊各跑 N=3；回報 Claude Code 額外送出的請求）→ 5. 各 variant（含 append saver 等價測試、conformance）→ 6. 量測 → 7. 完整矩陣 → 8. report.md

每完成一個階段就回報。

## 6. 需要你決定的問題

見回覆，或見下方「待決」。

### 已決（2026-11-23）
- Docker 已開好（29.1.3 / compose v5.0.1）。
- 一個 repo，兩套 harness。
- 1.5MB 上限用原始 `octet_length` 量。
- SDK `max_buffer_size`：主矩陣維持預設 1MB、照實記錄失敗；另外加跑一組 64MB，觀察 Claude Code 本身的行為。
- MCP：用 mcp 2.3.0 的 `MCPServer`（原 FastMCP 改名）。
- SessionStore 只跑 `batched`。

### 階段 1 結果
- PG 16.10，`pg_stat_statements` 1.10，對外 port **55432**（5432 被既有的 adminer-postgres 佔用）。
- MinIO：Docker Hub 和 quay.io 都拉不到官方 image（Docker Hub 回 repository 不存在，quay.io 回 401）。改用本機已有的 `minio/minio:RELEASE.2024-01-16T16-07-38Z`。在別台機器重跑時，需要先取得這個 image。對外 port 59000（API）、59001（console）。


### 階段 2 結果（假 LLM）
- `bench/fake_llm/server.py`（Starlette + uvicorn，port 18080）：`/v1/messages` 支援串流與非串流、`/v1/messages/count_tokens`、admin 端點 `/_admin/script`、`/_admin/extend`、`/_admin/log`。未知路徑會記錄並回 404。
- 劇本的步數從對話裡的 tool_use id（`toolu_fb{step:06d}_...`）推回來；同一個 body 重送時依 hash 原樣回放，所以重試是冪等的。
- 每個請求記一列到 `results/llm_requests/{run_id}.jsonl`：時間、哪一邊、body bytes、估算 token、訊息數、工具數、上一個 tool_result 的大小與 is_error。
- `tests/test_fake_llm.py`：9 個測試全過（用真的 anthropic client，串流與非串流都測）。
- 探測結果：
  - Claude Code 2.1.330（經 SDK）：hello 只送 1 個請求（串流），body 58,787 B，帶 12 個內建工具，max_tokens 32000；沒有其他背景請求。UA：`claude-cli/2.1.330 (external, sdk-py, agent-sdk/0.2.187)`。
  - deepagents：N=3 共 4 個請求（非串流），第一個 body 10,464 B，帶 9 個工具。UA：`langchain-anthropic/1.7.12`。
  - 兩邊的基線 body 差約 48KB（Claude Code 的 system prompt 和工具定義比較大），報告裡會分開標示。

### 階段 2 補充探測（Claude Code 實際走工具呼叫與 compaction）
- **ToolSearch**：CLI 2.1.330 預設把 MCP 工具放在 `ToolSearch` 後面（deferred），請求裡只有 12 個內建工具，看不到 `mcp__fab__query_wafer`，劇本跑不起來。設 `ENABLE_TOOL_SEARCH=false` 之後，請求直接帶 26 個工具（含目標工具），N=3 能跑完：3 次 tool_use + final，`is_error` 都是 false，回傳大小也對得上。基線 body 從 58.8KB 變成 98.3KB。
- **大結果**：單一結果 50KB 時，Claude Code 會先打 `/v1/messages/count_tokens`，接著把結果存成 `tool-results/toolu_*.json`，對話裡的 tool_result 只剩 2,372 B。20KB 的結果則整份留在對話裡。
- **Compaction 請求照樣帶著全部工具（含 query_wafer）**，靠最後一則 user 訊息「CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.」要求摘要。假 LLM 原本回 tool_use，導致 `summarization produced empty response`，run 失敗。已加摘要偵測（Claude Code 的這段字 + LangChain 的 "Context Extraction Assistant"），回固定的 `<summary>`。
- **Claude Code 的 compaction 只在 API 回 prompt-too-long 時才觸發**：設 `CLAUDE_CODE_AUTO_COMPACT_WINDOW=50000`，跑到 65k token 都沒 compact（看起來是 reactive 模式）。假 LLM 設 `max_context_tokens=60000` 之後：overflow → 摘要請求 → `compact_boundary`（pre 60,289 → post 7,628 token）→ 從 step 7 接著跑到 final。
- **deepagents 的 summarization** 用 LangChain 的 `DEFAULT_SUMMARY_PROMPT`，請求裡不帶 tools。
- **Model id 兩邊一致**：`claude-sonnet-4-5-20250929` 兩邊都是 200k（Claude Code `contextWindow` 200000、langchain profile 200000）；`claude-sonnet-5-5` 兩邊都是 1M。
- **隔離**：暫存 `CLAUDE_CONFIG_DIR` + `setting_sources=[]`，transcript 裡找不到 caveman（0 筆）。
- **Transcript**：10 個 20KB 結果的 transcript 有 1.2MB，含 `api-request-blob` entry（共 14 筆），階段 5 要看這些 entry 會不會進 SessionStore。
- 測試：`tests/test_fake_llm.py` 12 個全過。token 估算改成字元數 ÷ 4（body 以 UTF-8 decode 後計算）。

### 已決（階段 2 之後，2026-11-23）
- 假 model id：`claude-sonnet-5-5`（兩邊 context 都是 1M）。
- 假 LLM 開 prompt-too-long：`max_context_tokens` 預設 = 1,000,000。
- SDK：`ENABLE_TOOL_SEARCH=false`。
- DA 的 MCP client：`langchain-mcp-adapters` 0.3.2 要求 `mcp<2`，所以維持 mcp 2.3.0，自己用 mcp 2.x `Client` 包成 LangChain tool。`max_sse_event_size=None`（預設 1 MiB，關掉）。

### 階段 3 結果（假 MCP）
- `bench/fake_mcp/server.py`：mcp 2.3.0 `MCPServer`，streamable HTTP，`http://127.0.0.1:18081/mcp`。admin 端點：`/_admin/run`、`/_admin/log`。
  - `query_wafer`：die map JSON（x、y、bin、vt、idsat），內容完全由 (seed, wafer_id, size_class) 決定；大小在 size_class 範圍內，最後用 pad 欄位補到精確的目標大小。
  - `get_status`：約 200 B。
  - 兩個工具都設 `structured_output=False`，避免同一份 20MB 在 `structuredContent` 再出現一次。
  - 每次呼叫記到 `results/mcp_calls/{run_id}.jsonl`（bytes、產生時間）。
  - 產生時間：tiny 1ms、medium 20ms、large（6MiB）154ms、huge（14MiB）372ms。最近 6 筆有 LRU 快取。
- `bench/da/mcp_tools.py`：DA 用的 MCP adapter（mcp 2.x `Client` + `StructuredTool`），`max_sse_event_size=None`。
- **發現**：mcp 2.3.0 server 對 `tools/call` 回 `application/json`，不是 SSE，所以 client 的 SSE 單一 event 上限根本不在路徑上（設 1 MiB 時，1.5MB 的結果照樣能過）。關掉上限仍然保留，以防萬一。
- **發現**：結果包進 JSON-RPC 之後，字串裡的引號要跳脫，1.52MB 的文字變成 1.79MB 的 HTTP body（約 +18%）。
- 測試：`tests/test_fake_mcp.py` 8 個全過（決定性、四種大小、HTTP 呼叫、無 structuredContent、20MB 能過）。全部測試共 20 個全過。

### 階段 4 結果（打通測試）
- `bench/common/procs.py`：用 Popen 啟停兩個假 server，保留 handle，不用 pkill。
- `bench/sdk/agent.py`：每個 run 用全新的 `CLAUDE_CONFIG_DIR` 和 cwd，`setting_sources=[]`，`cli_path` 指定內附 CLI，`ENABLE_TOOL_SEARCH=false`，MCP 走 `{"type":"http"}`。
- `bench/da/agent.py`：`create_deep_agent(ChatAnthropic → 假 LLM, tools → FabMCP)`。
- `tests/test_smoke.py`：small 分布、N=3，兩邊都過。判定依據是假 server 的紀錄（3 次 tool_use + final、`is_error` 全是 false、tool_result ≥ MCP 回傳 bytes、wafer_id／size_class 都符合劇本），不是框架自己回報的結果。
- **大結果行為**（seed 356：tiny 14KB、medium 806KB、large 1.6MB、huge 19.6MB）：
  - **SDK / Claude Code**：
    - medium、large → 存成 `<CLAUDE_CONFIG_DIR>/projects/<cwd-key>/<session>/tool-results/mcp-fab-query_wafer-*.txt`。對話裡只留「Error: result (805,572 characters…) exceeds maximum allowed tokens. Output has been saved to **<絕對路徑>**」，約 1.8KB。
    - huge（>16MB）→ `is_error` tool_result：「The response from MCP server "fab" for tool "query_wafer" was larger than 16MB, so it was not read.」不存檔、資料遺失，但 `ResultMessage` 仍然是 success。
    - `max_buffer_size` 1MB 和 64MB 結果完全相同：CLI 在送進 stdout 前就把大結果改寫成路徑，所以 SDK 的緩衝區碰不到大資料。
  - **DA / deepagents**：medium、large、huge 都被預設 eviction 移到 `files` channel（`/large_tool_results/<tool_call_id>`），ToolMessage 只剩 1.6KB。`files` 裡的值比原始資料大，huge 19.6MB → 23.1MB。
- 全部測試 24 個全過。

### 待決（階段 4 之後）
1. SDK 64MB 緩衝區那組：實測跟 1MB 完全相同（原因如上）。還要在完整矩陣裡加跑嗎？還是只在報告裡記這次的實測結果？

### 插入實驗：100 次 × 0.8 MB（使用者要求，2026-11-23）
- 程式：`bench/exp_08mb.py`、`tests/test_exp_08mb.py`、`bench/sdk/pg_session_store.py`（通過 SDK 內附 conformance 的 14 條契約）、`bench/common/dbmetrics.py`。結果：`results/exp_08mb/summary.md`。
- **關鍵發現：deepagents 0.7.41 的 `messages` 和 `files` 都用 `DeltaChannel`（beta，snapshot_frequency=50）**（`deepagents/graph.py:78`、`middleware/filesystem.py:1384`）。原生 PostgresSaver 已經不是每步整份快照：平常只寫增量，每 50 次更新寫一次完整快照。readme 的第一個假設（O(N²)）在這個版本只對快照部分成立（O(N²/50)）。DA-base／DA-append 的設計要重新討論。
- 修正：假 MCP 補位邏輯少補 8 B 的 bug（改成永遠預留補位空間）。

### 已決（2026-11-24）
- DA-base 兩組都跑：`DA-base-delta`（deepagents 預設 DeltaChannel）與 `DA-base-snapshot`（覆寫 state_schema，messages/files 改回每步整份快照）。
- SDK 64MB 緩衝區那組拿掉（實測與 1MB 相同，只在報告記錄這次結果）。
- 使用者要求：公平起見，兩邊都不准 offload 到本機磁碟。

### 探測：SDK 能否關掉 tool-results 落地（2026-11-24，CLI 2.1.330）
- 落地有兩層：
  1. `MAX_MCP_OUTPUT_TOKENS`（預設 25000 tokens）。超過時寫成 `mcp-fab-query_wafer-*.txt`。設很大可以通過這層。
  2. 通用的 tool result 持久化門檻（`<persisted-output>`）。預設 50,000 字元。MCP 工具可以用 `_meta["anthropic/maxResultSizeChars"]` 調高，這是 SDK 的 `ToolAnnotations.maxResultSizeChars` 文件記載的官方機制，**但 CLI 把它上限鎖在 500,000 字元**（`Tde=500000`）。
- 實測（兩者都設到 1e8）：small 結果全部 inline，tool-results 為 0 個檔；0.8MB 結果仍然落地 2/2。
- 唯一能繞過的是遠端 feature flag `tengu_velvet_ibis`。這不是公開 API，不採用。另外 CLI 內部有 diskless 模式，只給雲端 session 用，也沒有公開開關。
- 另外：transcript JSONL 本身一定寫在本機（SessionStore 只是鏡像）。超過 16MB 的 MCP 回應一律被拒。
- fake MCP 已加入環境變數 `FAB_MAX_RESULT_SIZE_CHARS`，未設時行為不變。

### 新增受測方：DeepSeek Harness（dsh），調查結果（2026-11-26，未開工）
- 來源：github.com/deepseek-ai/deepseek-harness（官方 org，MIT，developer preview，README 明說會有不相容變更）。TypeScript/Cordis 外掛架構。
- Python SDK：PyPI `deepseek-harness-sdk==0.2.2rc2` + `deepseek-harness-runtime-bin==0.2.2rc2`（內含 dsh CLI 與 runtime，不需要系統 Node；本機 node 22 也不符合原始碼建置要求 ^24.22）。走 stdio JSON-RPC，結構跟 Claude Agent SDK 類似。
- LLM：`llm-deepseek` 走 **Anthropic Messages wire**（baseURL + `/v1/messages`，`DEEPSEEK_BASE_URL`／`base_url`），現有假 LLM 可以沿用。預設 context 1,048,576。
- MCP：`dsh-mcp-client` 支援 streamable-http。
- 持久化：append-only session event log，`ctx.sessionPersistence` 是可替換的 seam。內建後端只有 JSONL（.jsonl.zstd，本機檔）和 SQLite（本機檔），**沒有 PostgreSQL**。有共用契約測試 `runPersistenceContract`、`runLiveWritePathContract`。
- 大結果：base profile 開了 `spill-local` + `spill-policy maxInlineTokens: 12500`，超過約 50KB 的工具結果寫到本機檔（跟 Claude Code 的 tool-results 同性質）。官方文件：省略 `maxInlineTokens` 就關閉。spill 的儲存後端（`ctx.spillStore`）也是可替換 seam。
- 提議的變體：
  - DSH-base：自寫 PostgreSQL session-persistence 後端外掛（TS，過官方契約測試），關掉 spill → 完全不落地。
  - DSH-offload：同上，再加自寫 MinIO spill 後端。

### 已決（2026-11-26）
- dsh 用 PyPI `deepseek-harness-sdk==0.2.2rc2` / `deepseek-harness-runtime-bin==0.2.2rc2`（runtime 回報 0.2.2-rc.2，對應 git tag `dsh-v0.2.2-rc.2` = ddac96760b6edf8fa0fe17cbdcf0b512f4c12b2c）。
- 持久化：Python 端把 session event 寫進 PG，跟 SDK-base 的 `PostgresSessionStore` 作法一致。
- 變體 DSH-base / DSH-offload（MinIO）。SDK 採 A + B。

### dsh 探測結果（2026-11-26）
- 跑法：`DeepSeekHarness(base_url=假 LLM, patches=(...))`。patch 加入 `dsh-mcp-client`（streamable-http），把 `spill-policy` 的 config 設成 `{}`（關掉落地），環境變數設 `DSH_TELEMETRY_MODE=DISABLED`。假 LLM 用 UA `deepseek-harness/...` 判定 side=dsh。
- Python 收到的 `session.event` notification 和本機 log 的 event **逐筆完全相同**（34/34）。只缺 header 行和 seq 0–2 的 seed event（`permission/preset`、`sandbox/mode`、`approval/policy`），這幾筆不會發 notification。
- 大結果：0.8MB 的結果在 log 中一筆約 0.94MB。huge（12–20MB）也能完整通過 MCP、stdio 和 Python reader，單筆 notification 最大 20MB，沒有 16MB 上限。
- 預設的 `tool-result-pruner` 會在送 LLM 前遮蔽舊的或過大的結果：先寫一筆 `compaction/prune`，再寫一筆約 6.6KB 的影子 `tool/result`。完整結果和影子兩份都留在 log 裡。這是 harness 預設行為，保留不改，但要記錄。
- `session-log-deepseek`（預設開）會在每個 LLM 請求加上 `dsh_session_log` 欄位，內容是 log 的增量。0.8MB 結果時，請求 body 約多 0.95MB。假 LLM 現在會記錄非 Messages API 欄位的大小（`extra_fields_bytes`），而且 token 估算不計入這些欄位。
- patch 停用 `session-persistence-jsonl` 和 `session-projection-cache` 後照常跑完：dsh_home 只剩 `.credentials.yaml` 和 `.anonymous-user-id`，**完全不寫 session 檔**。代價是不能用原生的 `resume_session`。
- 待決：本機 log 怎麼處理、`session-log-deepseek` 要不要關、PG 鏡像的 flush 節奏、resume 怎麼做。

### 已決（2026-11-26，dsh 細節）
- 本機 log 可以落地。log 要留著稽核，不抹除。dsh 保留原生 JSONL，SDK 保留 transcript，兩者都記錄大小。**重點指標是 PG 的寫入次數和大小（DB 壓力）**。工具大結果仍然不准落地：dsh 的 spill 關閉，SDK 超過 500k 的部分照 A 記錄。
- `session-log-deepseek` 保留預設（開啟）。
- dsh 的 PG 鏡像每個 turn 結束（`turn/end`）寫一次，結束時再 flush 剩下的。

### 方案 A 對 SDK 的實際影響（2026-11-26）
- 設定：`MAX_MCP_OUTPUT_TOKENS=1000000`，fake MCP `query_wafer` 的 `_meta` 加 `anthropic/maxResultSizeChars=500000`（`procs.FAB_MAX_RESULT_SIZE_CHARS`）。
- 500k 字元以內的結果 inline 留在 transcript。超過的結果完整寫成 `tool-results/<id>.json`（content blocks 格式），對話裡只留預覽和路徑。**transcript 的 `toolUseResult` 會保留前 500,000 字元**，所以 0.8MB 的結果在 DB 裡每筆約 0.59MB。
- exp_08mb（N=100）：SDK 寫入總量從 0.70MB 變成 59.7MB，append 從 2 次變成 51 次；本機 tool-results 94.4MB。三邊結果見 `results/exp_08mb/summary.md`。

### 更正（2026-11-26）：先前對 flush 節奏的描述不準確
- 我問 dsh 的 flush 節奏時說「每個 turn 結束」跟 Claude SDK 的 batched 模式類似。這是錯的。
- Claude SDK 實際的規則（`claude_agent_sdk/_internal/transcript_mirror_batcher.py`）：回合結束時寫，或累積超過 `MAX_PENDING_ENTRIES=500` 筆或 `MAX_PENDING_BYTES=1 MiB` 就先在背景寫。
- dsh 每個 step 寫一次（N=10、0.8MB）：峰值 1.0MB。每個 turn 寫一次：100 次呼叫的峰值 96MB。差距來自鏡像的寫入節奏，不是 dsh 本身。
- 每個 turn 寫一次時，整個 turn 都暫存在 Python 記憶體。huge-only × N=1000 約 14GB，第 7 階段可能 OOM。這需要使用者重新決定。

### 已決（2026-11-26）：三邊統一每個 step 寫一次 DB；SDK 的完整結果也要進 DB
- 使用者決定：三邊都在每個 agent step 寫一次 DB，各用一個交易，run 結束時再寫一次。SDK 的完整工具結果也寫進 DB，本機磁碟只能放 log 或 cache。
- DA：`bench/da/step_saver.py` `StepBatchedPostgresSaver`。攔下官方 saver 的 SQL 和參數，在 tools push-task 的寫入到達時用一個交易重放。
  - 原本設計等 tools 之後的下一次 put 才提交，但 LangGraph 預設的 async durability 會讓順序交錯：100 步只提交 83 次。改成在 tools 寫入時提交。
  - 測試確認載回的 state 與官方 saver 相同（tool id 正規化後）。
- SDK：`bench/sdk/step_store.py` `StepPgStore`，mirror 開 `session_store_flush="eager"`，PostToolUse hook 取完整結果。
  - hook 輸入經過 CLI 的 stdout，`max_buffer_size` 必須調大，現在用 64MiB；1MiB 預設會讓 SDK 失敗（`JSON message exceeded maximum buffer size`）。
  - 一開始用「hook 觸發就提交」：因為 transcript 比 hook 晚到，同一步的 entry 被拆到下一個交易。改成收到 tool_result transcript entry 時提交，並用 tool_use_id 配對完整結果。
  - 通過 SDK 的 SessionStore 一致性測試。
- DSH：`DshPgMirror` 預設在 `step/end` 和 `turn/end` 提交。
- 結果見 `results/exp_08mb/summary.md`：峰值 DA 80MB、SDK 1.65MB、DSH 1.00MB；寫入總量 DA 201MB、SDK 154MB、DSH 96MB。

### 已決（2026-11-26）：第 5 階段 offload
- 三邊門檻都是 4,000 token：依假 LLM 的估算（字元數 ÷ 4），就是超過 16,000 字元，照 readme。完整結果寫進 MinIO，回給模型的是約 2KB 的 handle（key、bytes、sha256、預覽）。
- 三邊都不做「只保留最近 5 筆原文」（偏離 readme 的 DA-offload 規格，使用者決定）。
- 提供 `read_object(handle, offset, limit)` 工具，讓模型讀回完整結果。
- 實作：共用 offload 核心 `bench/common/offload.py`。DA 用 middleware（照 readme）；SDK 和 DSH 共用同一個 Python MCP proxy。

### 第 5 階段結果：offload 變體（2026-11-26）
- 0.8MB × 100：三邊都 100/100 完成。DB 寫入總量 DA 1.42MB、SDK 1.18MB、DSH 0.59MB；MinIO 各 100 個物件、80MB。詳見 `results/exp_08mb_offload/summary.md`。
- DA-offload 單次峰值 339KB，是 `messages` DeltaChannel 的整包快照，會隨 N 成長（估算 N≈450 時超過 1.5MB，尚未實測）。
- offload 變體用 PG schema `offload`，不會清掉 base（`public`）的資料。`dbmetrics.use_schema()` 負責切換，pg_stat_statements 改用 `public.` 限定。
- 還沒做：DA-append（append-only messages saver）、DA-base 的整份快照組（2026-11-23 決定兩組都跑）、resume 測試、第 6–8 階段。

### 從 DB 還原（2026-11-26）
- 使用者要求：SDK 和 DSH 都要補上從 DB 還原狀態。
- SDK：`bench/sdk/restore.py`（tool-results cache 從 `sdk_tool_result` 寫回）。transcript 用官方 SessionStore resume 載回。
- DSH：`bench/dsh/restore.py`（從 PG 重建 `session.v4.jsonl.zstd`）。header 存在 `dsh_session_header`。
- 共用實驗：`bench/exp_resume.py`；測試：`tests/test_resume.py`。三邊 × base/offload 共 6 組全部成功。結果見 `results/exp_resume/summary.md`。
- 假 LLM 新增 `record_history`：記錄每個請求裡所有 tool_result 的大小和 CRC32（以排序 key 的 canonical JSON 計算）。
- 發現：jsonb 會排序 key，SDK 從 PG 載回的 transcript 請求 bytes 會變（內容不變），可能影響 prompt cache。

### 快照的價值（2026-11-26，使用者問題）
- `bench/exp_restore.py`：DA 有快照（`snapshot_frequency=50`）和沒快照（`NO_SNAPSHOT`）對 SDK、DSH，N=10/100/300，base 和 offload，量載入時間和還原額外成本。
- 結果：append-only 的工作負載下，快照沒有讓還原變快。base N=300 載入時間有快照 2.06s 對沒快照 0.72s（重跑 1.90 對 0.62）。冷讀變慢的原因尚未拆解。
- 快照只在 state 會被改寫或縮小時有價值（compaction、stub 取代）；這次的腳本沒有量到。詳見 `results/exp_restore/summary.md`。

### 中途當掉測試（2026-11-26，使用者要求）
- `bench/exp_crash.py`：假 MCP 卡住第 K+1 次呼叫，SIGKILL 整個程序群組，在新程序裡只靠 DB 還原。假 MCP 新增 `/_admin/hang`，假 LLM 新增 `retry_errors`（只在這個測試開啟）。
- N=100、K=50：重做的工具呼叫 DA-base 2、SDK-base 3、DSH-base 1、DA-offload 1、SDK-offload 2、DSH-offload 1；整回合重跑要 51。全部完成。詳見 `results/exp_crash/summary.md`。
- 執行背景實驗時，不能同時跑會啟動假 server 的測試（port 相同）；曾因此中斷一次，已重跑。

### 已決（2026-11-26）：DSH 關閉 session-log-deepseek
- 使用者決定：DSH 改用 `session-log-deepseek` `enabled: false`（取代先前「保留預設」的決定）。這個外掛會把完整 session log（含工具參數和結果）附在每個 LLM 請求的 `dsh_session_log` 欄位送給 DeepSeek；正式部署應該關閉。
- 所有 DSH 實驗用新設定重跑，取代原本的 DSH 數字。

### 已決（2026-11-26）：DSH-base 改成 spill 到 MinIO，只送 reference
- 使用者要求：DSH 必須遵守同一規則，大結果放 MinIO，不進 context、不送給下一個 LLM，只送 reference；內建 spill 不支援就改寫。門檻 20k token，跟 DA-base 一樣。
- 發現：
  - dsh 內建 spill 的後端只有本機檔（spill-local）。
  - 外掛用絕對路徑插入時，import 不到 dsh 的套件，必須用 `dsh plugin add file:` 裝進 profile（約 1.4 秒）。改成預先裝好一份範本，每個新的 dsh_home 直接複製。
  - 內建 `dsh-spill-policy` 保留的預覽大小跟門檻一樣（20k token，約 94KB），不符「只送 reference」。
- 實作：`bench/dsh/plugins/spill-minio/`
  - `index.js`：MinIO 後端（S3 SigV4，直接寫 MinIO）。
  - `policy.js`：取代 dsh-spill-policy，超過 20k token（字元數 ÷ 4）就存進 MinIO，只留 1,500 字元預覽加 s3:// locator。
  - 新增 `bench/mcp_objects/server.py`（只有 `read_object`，port 18083），讓模型讀回。
- DSH-offload 不變（MCP proxy，spill 關閉）。DSH-base 的實驗全部重跑。

## 換成 MariaDB 的公平比較（2026-11-27，使用者要求，使用者睡覺期間自主執行）
使用者指示：
1. DB 改成 MariaDB，重寫對應元件；單筆寫入上限 64MB。
2. 三個方案用相同機制重跑。
3. 更新報告。中途不要問。

### 我做的決定（不能問使用者，記錄在這裡）
- **MariaDB 11.4.13（LTS）**，docker compose service `mariadb`，port 53306。
  - 設定：`max_allowed_packet=64M`；ROW binlog 開啟（假設有複寫）；InnoDB 不壓縮（預設）；開 performance_schema。
- **driver 三邊都用 PyMySQL 1.1.2**（純 Python），client 端 `max_allowed_packet` 也設 64MB。aiomysql 也有安裝，但沒有使用。
- **「相同機制」的解讀**：
  - 三邊都經過同一個 MCP proxy 做 offload：超過 4,000 token 放 MinIO，模型只拿到約 2KB 的 handle，用 `read_object` 讀回。DA 不用 middleware，DSH 的 spill 關閉。
  - 寫入節奏都是每個 step 一個交易。
  - 各自的持久化形狀維持框架原生：DA 是 LangGraph checkpoint，SDK 是 transcript，DSH 是 event log。這正是要比較的地方。
- **元件**：
  - DA：`bench/mariadb/da_saver.py`。LangGraph 官方沒有 MariaDB saver，依官方 InMemorySaver 的語意自寫；表結構同 PostgresSaver；DeltaChannel 走 base 類別預設的 `aget_delta_channel_history`；每 step 一個交易，只 commit 到觸發的那筆為止，避免 async durability 把兩步併在一起。
  - SDK：`bench/mariadb/sdk_store.py`。通過 SDK 的 conformance 測試；JSON 欄位保留原本的 key 順序。
  - DSH：`bench/mariadb/dsh_mirror.py`。還原沿用 `bench/dsh/restore.py`，改成可以帶入任何 mirror。
  - 量測：`bench/mariadb/metrics.py`。redo log bytes（`Innodb_os_log_written`）、binlog bytes、`information_schema` 表大小、performance_schema 延遲。
- **實驗**：`bench/exp_fair.py`，四個部分：
  - run：0.8MB × 100。
  - restore：N=10/100/300，含 DA 關快照組。
  - crash：第 51 次呼叫時 SIGKILL。
  - limits：DA 用 deepagents 原生 eviction、不 offload，看 64MB 上限對 DeltaChannel 快照的影響。
- PG 的結果保留在 `results/`，作為對照。

### MariaDB 公平比較結果（2026-11-27）
- run（0.8MB × 100）：
  - 寫入總量 DA 1.39MB、SDK 1.18MB、DSH 0.57MB；峰值 338KB、117KB、55KB。
  - redo 加 binlog 約是應用層寫入的 3.7 倍（PG WAL 約 0.8 倍）。
- restore：N=10/100/300 共 24 組全部成功。在 MariaDB 上 DA 的快照有價值：N=300 有快照 0.04s，沒快照 0.92s。原因是自寫 saver 走 LangGraph 預設的逐一查詢讀取增量，PG 官方 saver 有批次讀取。
- crash：跑三次，重做 DA 1/1/1、SDK 1/2/1、DSH 1/1/1。第一次 SDK 的還原時間量到 0.085s，無法重現（兩次重跑都是約 1.2s，確認 CLI 有被一起砍掉），所以不列入。
- limits：DA 不 offload 時，第 100 步的 80MB `files` 快照超過 64MB，commit 失敗（`MySQL server has gone away`）；第 50 步的 40MB 成功。
- 報告：`results/SUMMARY.md`（MariaDB 版）、`results/SUMMARY_pg.md`（舊的 PG 版）、`results/exp_fair/summary.md`、網頁（artifact，第 4 版）。
- 測試：`tests/test_mariadb_stores.py`、`tests/test_fair.py`；全套 67 passed、1 skipped。
- 修正（2026-11-27，最後檢查時發現）：
  - restore 是 12 組，不是 24 組。
  - SDK crash 第一次執行整筆不列入（LLM 請求紀錄在 kill 前後沒有中斷，很可能沒有真的中斷）。
  - DA saver 改成 `executemany` 批次寫入後重跑 DA run，p50 從 24.9 降到 16.1 ms。
  - 單一值改以 64MB 為主要上限（外推約 N≈19,000）。
  - DA-native 寫入失敗後**無法 resume**（新程序接續時，第一個交易又要寫約 79MB 的快照，同樣失敗）。

### 後續討論（2026-11-28）
- openhuman（tinyhumansai/openhuman）評估後不採用：GPL-3.0、early beta、沒有 MariaDB 支援、定位是桌面 app。原始碼和編譯產物已刪除。
- 候選 harness：Google ADK、OpenAI Agents SDK（都能透過 SQLAlchemy 接 MySQL）、Pydantic AI。尚未決定是否加測。
- Temporal 不採用：各 harness 已能 checkpoint 和中途接續，用不到它的編排功能，反而增加寫入量和元件。

### 第 6 階段：加入 Google ADK 和 OpenAI Agents SDK（2026-11-28 開始）
- 使用者決定：兩個都加入 benchmark，先做 Google ADK。
- 模型格式採方案 A：假 LLM 新增 OpenAI chat completions（`/v1/chat/completions`）。兩個新的 harness 都用 OpenAI 格式接。
- 版本：google-adk 2.15.1（PyPI，2026-11-25）、litellm 1.106.2（ADK extras 限制 `<1.106.3`）。ADK 透過 `LiteLlm("openai/…", api_base=假 LLM)` 呼叫模型。
- 公平條件跟另外三個一樣：MCP proxy offload（4,000 token）、MariaDB 11.4、64MB `max_allowed_packet`、0.8MB × 100。
- ADK 的持久化用官方的 `DatabaseSessionService`（`mysql+aiomysql`）。它原本就是每個 event 一個交易，照原樣量，並在報告裡註明。
- 原始碼看到的事：event 在 MySQL 存成 LONGTEXT。OpenAI SDK 的 `message_data` 是 `Text`，在 MySQL 上上限 64KB，做 OpenAI SDK 時要確認。
- 2026-11-28 結果：
  - ADK：`results/exp_fair/adk/`。offload 下寫入 0.42MB（205 次交易），放大 5.4 倍。**event 依牆上時鐘排序，時鐘倒退時還原會默默少掉工具結果**（7 次還原中 5 次遇到時鐘倒退，都重現）。不 offload：0.8MB 第 5 次請求超過 context；>1MiB 的結果被 MCP client 拒收。
  - OAI：獨立 venv `envs/openai_agents`（使用者決定：openai-agents 需要 openai>=3，跟 litellm 衝突）。官方 `create_tables` 在 MySQL 上失敗，自己建表，只補上 VARCHAR 長度；`message_data` 維持 TEXT。offload 下寫入 0.31MB（五個中最小）。不 offload：TEXT 64KB 第 1 筆就失敗；LONGTEXT 第 6 次請求超過 context。tracing 已關閉。
  - WSL2 的牆上時鐘會往回跳 0.1–0.45s。restore/crash 改用 `time.monotonic()`，五個 harness 都重跑（`results/exp_fair/mono/`）。之前 SDK crash 0.085s 的異常很可能也是時鐘倒退造成的（OAI 同樣的 0.085s 有直接證據）。ADK 遺失上下文時還會重複執行工具（N=10 第 9 步執行了兩次）。aiomysql 寫入 30/60MB 驗證成功，客戶端沒有上限。
  - 報告：`results/SUMMARY.md`（五個 harness）、`results/exp_fair/adk_oai.md`。

## 第 7 階段：加入 deepagents + Temporal（DAT，2026-12-12 開始）

### 已決（2026-12-12，使用者決定）
- 推翻 2026-11-28「Temporal 不採用」。原本的理由（寫入量變多、元件變多）改成這一組要量的東西。
- 只做第 1 部分（持久化，假 LLM，不花 API 費用）。第 2 部分之後再決定。
- Temporal server 的資料庫用 **PostgreSQL**（Temporal 不支援 MariaDB）。用獨立的 PG 容器，WAL 只算 Temporal 的寫入，不跟其他 harness 混在一起。
- 只跑 offload（同一個 MCP proxy，4,000 token）。不跑「不 offload」。
  - 2026-12-12 更新（使用者要求）：補跑不 offload 的 run，條件同 exp_fair native（0.8MB×100、8–20MB×10、70MB×2），`python -m bench.exp_dat --parts native`。
- 兩種 activity 粒度都測：
  - **DAT-step**：官方插件 `temporalio-langgraph` 1.0.0。deepagents graph 的每個節點（`model`、`tools`、兩個 middleware）都是 activity，LangGraph 只用 `InMemorySaver`，state 全部存在 Temporal history。
  - **DAT-run**：workflow 只呼叫一個 activity，裡面跑完整的 `agent.ainvoke`（一個 worker 負責一個 run）。activity 裡照樣用 `MariaDBSaver`，thread_id = workflow id，重試時從最後一個 checkpoint 接續。Temporal 負責監督、重試、排程；持久化仍由 LangGraph 負責。

### 探測結果（2026-12-12，未花費）
- `temporalio` 1.38.0 + `temporalio-langgraph` 1.0.0 可以跟現有釘死的 langgraph 1.2.24／langchain-core 1.8.4 一起安裝。
- `create_deep_agent` 回傳的 graph 可以取到 `.builder`（StateGraph），只有 4 個節點：`model`、`tools`（ToolNode）、`PatchToolCallsMiddleware.before_agent`、`_ParentNotifierMiddleware.after_agent`。加上 `execute_in` 就能交給插件，不必自己重建 agent。
- 插件把 node 的 `func`（同步版）當成 activity 執行。MCP 工具是 async，`tools` 節點要換成只有 `afunc` 的包裝，否則會出 `StructuredTool does not support sync invocation`。
- 插件的 activity input 帶整份 node 輸入（含全部 messages），所以 DAT-step 的 history 預期約 O(N²) 成長。
- 官方插件只接受 `InMemorySaver`，自訂 checkpointer 一律拒絕。
- Temporal image：官方範例（temporalio/docker-compose）仍用 `temporalio/auto-setup:1.29.1` + postgres 16；auto-setup 停在 1.29，新版 server 要另外跑 schema 工具。採用 auto-setup 1.29.1，跟官方範例一致。

### 公平性規則
- **重試**：只有 worker 掛掉、逾時、heartbeat 中斷由 Temporal 重試。應用程式錯誤一律 non-retryable，維持「只有 gateway／假 LLM 端重試」。
- **heartbeat**：DAT-run 的 activity 會跑很久，`heartbeat_timeout` 設 10 秒，否則當掉後要等 `start_to_close_timeout` 才重試。復原時間會受這個值影響，報告裡寫明。DAT-step 的 activity 也加 heartbeat，設定相同。
- **message id**：進 graph 前先給 HumanMessage 設 id；ToolMessage 也要有 id，否則 replay 後 id 會變。
- **子代理**：`task` 子代理整個在 `tools` activity 裡執行，中途當掉要整段重跑。這次的腳本沒有用到子代理。
- **量測**：Temporal 的 PG 用 `pg_current_wal_insert_lsn()` 算 WAL，加上 `temporal`、`temporal_visibility` 兩個資料庫的表大小；history 大小用 `DescribeWorkflowExecution` 的 history size／event 數。DAT-run 另外照 DA 的方式量 MariaDB 的寫入。

### 實作項目
1. `pyproject.toml`：`temporalio==1.38.0`、`temporalio-langgraph==1.0.0`。
2. `docker-compose.yml`：`temporal-postgres`（postgres:16.10，port 55433）+ `temporal`（auto-setup 1.29.1，port 57233），dynamic config 明列 blob／history 上限。
3. `bench/dat/`：graph 模組（可 import）、workflow、worker／client。
4. `bench/exp_fair.py`：`run_side`、`part_run`、`part_restore`、`crash_worker`／`crash_resume` 加上 `dat-step`、`dat-run`。
5. 測試：`tests/test_dat.py`（用 `WorkflowEnvironment.start_local()`，不需要 Docker）。

### 環境狀況
- 2026-12-12 這個 WSL 裡沒有 `docker` 指令（Docker Desktop 的 WSL integration 沒開）。功能測試先用 Temporal 的本機 dev server（SQLite），正式量測要等 Docker。

### 實作與 dev server 探測（2026-12-12）
- 程式：`bench/dat/`（`common.py` 設定、`graph.py` 節點改成 activity、`workflows.py`、`worker.py`、`metrics.py`），實驗 `bench/exp_dat.py`（run／restore／crash，沿用 exp_fair 的條件與輔助函式，結果寫進 `results/exp_fair/*dat*`），測試 `tests/test_dat.py`。
- workflow 設計：一個對話一個長駐 workflow（workflow id = thread id），每個使用者回合是一個 Update，`close` signal 結束。還原 = 新的 worker（新的 cache）接手，DAT-step 靠重播 history 重建 state。
- `docker-compose.yml` 新增 `temporal-postgres`（55433）、`temporal`（auto-setup 1.29.1，57233）；`docker/temporal/dynamicconfig.yaml` 明列大小上限（單一 payload 2 MiB、history 50 MiB／51,200 events）。
- 探測（Temporal CLI dev server，in-memory，假 LLM＋假 MCP，`small` 分布、**沒有 offload**）：
  - N=5：5 次工具呼叫＋final，history 89 events、638KB。
  - N=50：history 629 events、**28.7MB**（超過 10MB 警告門檻）；單一 activity input 已到 960KB。確認 O(N²)：model 節點的 activity input 是整份 messages。tools 節點只收到工具呼叫本身（langchain 1.5 的 `Send("tools", [tool_call])`），input 很小。
  - 當掉（N=20、K=10）：新的 worker 程序接手，重做 1 次工具呼叫，第一個動作出現在 kill 後 **10.4 秒**，幾乎都是 heartbeat_timeout（10 秒）。
- 預期（待正式量測）：offload 下每步約 2KB handle，N=300 的 DAT-step history 可能超過 50MB 上限而被終止；要繼續就得用 continue-as-new，這次不做，照實記錄。
- 測試：`tests/test_dat.py` 5 passed、1 skipped（DAT-run 需要 MariaDB）。
- 還沒做：正式量測（需要 Docker：MariaDB、MinIO、Temporal＋PG）、報告。
- 補充探測：把 `limit.historySize.error` 設成 1MB，N=20 跑到第 8 步時 workflow 被終止（TERMINATED）。等待中的 Update 0.47 秒內失敗（`AcceptedUpdateCompletedWorkflow`），不會卡住；history 統計照樣讀得到。`exp_dat` 每個 turn 另外加 1,800 秒逾時作為保險。
- 報告對照規則：
  - DAT-step 的「寫入總量／峰值」用 history bytes／最大 event，對照其他 harness 的應用層寫入。
  - PG WAL 單獨一欄，不跟 MariaDB 的 redo＋binlog 並列（兩者放大倍數不同：約 0.8 倍對 3.7 倍）。
  - DAT-run 寫兩個地方（MariaDB checkpoint＋Temporal PG），分開列出，也列出合計。
  - crash 的 `recovery_s` 旁邊一定要列 `heartbeat_timeout_s`。
- 正式量測前，先對 compose 的 server（1.29.1）跑小規模（`--n 4 --restore-ns 4 --k 2`）。到目前為止的探測和測試都是在 dev server 1.32.3 上跑的。

### 第 7 階段結果（2026-12-12，只跑 offload）
- 詳見 `results/exp_fair/dat.md`。
- run（N=100）：DAT-step history 22.5MB（DA 的 16 倍），最大 event 423KB，PG WAL 7.3MB；DAT-run 的 MariaDB 寫入與 DA 相同（1.39MB），Temporal 只多 2.2KB history、0.24MB WAL。
- restore：DAT-step N=100 重播多 1.8s；**N=300 約第 157 步 history 52.9MB 超過 50MiB 上限而失敗**。DAT-run 三組都成功。
- crash：兩者都只重做 1 次呼叫；恢復 13.6s／9.1s，主要是 heartbeat_timeout（10s）。
- 修正：DAT-run 接續時，`next=()` 不代表回合已完成（Send 路由的工具呼叫還沒執行時也是空的），改看最後一則是否為不帶工具呼叫的 AI 訊息。`tests/test_dat.py` 7 passed（含兩種模式的 crash）。
- 不 offload（`native_*_dat-*.json`）：
  - **DAT-step 三組都在第 1 次工具呼叫失敗**：deepagents 的 eviction 用 `StateBackend` 寫 `files`，需要 `CONFIG_KEY_READ`；官方插件在 activity 內重建 config 時沒帶它（`CONFIG_KEY_SEND` 是空函式，`temporalio/langgraph/_langgraph_config.py`）。還沒碰到 Temporal 的大小上限。推論：DAT-step 內 deepagents 的檔案工具也不能用。照實記錄，沒有繞過。
  - DAT-run 跟 DA 相同：0.8MB×100 第 100 步寫 80MB 快照失敗（第 50 步 40MB 成功）；8–20MB×10 正常（最大 18.5MB）；70MB×2 第一次寫入就失敗。Temporal history 只有幾 KB。
  - 失敗的 update 之後 workflow 仍是 RUNNING（activity 失敗不會結束 workflow），已手動 terminate。
- chatroom（`python -m bench.exp_dat --parts chatroom --turns 50`，使用者要求 2026-12-12）：一個 workflow 連續 50 回合、每回合 1 次 tool call，有 offload；各跑 2 次。
  - DAT-step：history 28.2MB（1,759 event／250 activity，每回合 5 個 activity，其中 4 個的輸入是整份 messages）；PG 磁碟 +8.4–10.2MB（history_node 8.2–8.3MB，PG 會壓縮）；WAL 13.1–14.0MB。推估約 70 回合超過 50MiB 上限。
  - DAT-run：history 81KB；PG 磁碟 +0.25–0.59MB（history_node 98–139KB，其餘是可被 vacuum 回收的更新）；WAL 1.8–1.9MB；MariaDB 寫入 1.21MB（redo＋binlog 5.0MB）。
  - 規模假設（使用者 2026-12-12）：3,000 位用戶 × 每人每天 10 個 chatroom = 30,000 個／天（`--users`、`--chatrooms-per-user`，結果檔的 `daily`）。DAT-step PG 約 250–310 GB／天，DAT-run 約 3–4 GB／天（只算 history 表；最壞 18 GB）；DAT-run 另有 MariaDB 寫入約 36 GB／天。是每天新增量，實際佔用取決於 namespace 保留期限；線性推估，沒測並發。
  - 方法：假 LLM 每回合用 `/_admin/extend` 把目標加 1，所以每回合 1 次 tool call、接著回最終答案。結果檔 `chatroom_50_dat-*.json`。
