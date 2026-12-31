# DeerFlow 2.x (Python LangGraph) vs TypeScript `pi-durable` (`1.12.0`) — 6-Metric Empirical Benchmark & Audit Report

- **Timestamp (UTC)**: `2026-12-31T04:33:51Z`
- **Host OS / Arch**: `Darwin 24.6.0 (arm64)`
- **Python Runtime**: `3.12.13` (`uvicorn` + FastAPI + LangGraph + SQLAlchemy `wal/full`)
- **Node / TS Runtime**: `v24.10.0` (`--experimental-strip-types` + `node:sqlite` `wal/full` + `@earendil-works/pi-durable@1.12.0` + `@earendil-works/pi-ai@1.12.0`)
- **Control Plane Under Test**: Unmodified `deerflow-bot-host` (`Host`, `Pump`, `consumer.py`, `vefaas_cells` Cloud S5 Broker, `ov_memory_proxy` OpenViking Memory Proxy, `sentinel`, `model_proxy`)
- **Sidecar Fairness & Security Audit Verdict**: **`APPROVED_WITH_2_ARCHITECTURAL_NOTES`**

---

## Executive 6-Metric Head-to-Head Summary Table

| Metric | Sub-Measure | DeerFlow 2.x Python (`process` / `vefaas_cells`) | TS `pi-durable` `1.12.0` (`pi_durable` / `pi_durable_vefaas`) | Empirical Delta / Winner |
| :--- | :--- | :--- | :--- | :--- |
| **1. `K0–K3` + `K3-OV` `SIGKILL` Recovery** | Pass rate & ack integrity (`lost`/`dup`) | `5/5` (`100%`), `0` lost / `0` dup | `5/5` (`100%`), `0` lost / `0` dup | **Tie on correctness (`100%`)** |
| **1. `SIGKILL` Recovery Wall-Time** | Median / Max (`K0–K3`, `ms`) | `7040.55 ms` / `7545.95 ms` | `1444.05 ms` / `1485.39 ms` | **TS `pi-durable` `4.88x` faster recovery** |
| **1. `K3-OV` Outbox Replay (`:1933`)** | Converge `outbox_committed == ov_flushed` | `1 == 1` (`0` dup on `:1933`, `22.43 ms`) | `1 == 1` (`0` dup on `:1933`, `235.27 ms`) | **Tie (`duplicate_ignored` in `ov_memory_proxy`)** |
| **2. Unsafe Tool Replay (`K2 SIGKILL`)** | (a) `sentinel` external write HTTP count | `1` target write (`2` unit proposals) | `1` target write (`2` proposals; `1` native) | **Tie (fenced by Host `sentinel.py`)** |
| **2. Unsafe Tool Replay (`K2 SIGKILL`)** | (b) `memory_add` unique persisted facts | `1` fact (`Duplicate fact` on retry) | `1` fact (`NotebookDoc` dedup / `ToolTask`) | **Tie (`1` durable fact)** |
| **2. Unsafe Tool Replay (`K2 SIGKILL`)** | (c) `vefaas_cells` S5 `bash` exec count | **`2`x execs** (`orphan_recovered` whole-turn retry) | `2`x under `Pump` abort; **`1`x native `ToolTask`** | **TS `pi-durable` native `ToolTask` (`1x` vs `2x`)** |
| **3. Memory Footprint (`RSS MiB`)** | Primary PID: Idle / 1-Turn / 8-Turns / Paused | `335.95` / `344.05` / `353.67` / `0.0 MiB` | `134.55` / `139.33` / `176.55` / `0.0 MiB` | **TS `2.0x` lower primary RSS** |
| **3. Full Process-Group `RSS MiB`** | `pgid` Total (incl. `.writer` flock helper) | `335.95` / `353.67` / `0.0 MiB` | `146.66` / `188.66` / `0.0 MiB` | **TS `1.87x` lower total `pgid` RSS** |
| **4. Cold Boot Latency (`N=3`)** | Median / Max (`resume()` + `wal/full` check) | `5746.29 ms` / `6039.25 ms` | `220.51 ms` / `285.42 ms` | **TS `26.06x` faster cold boot** |
| **4. Warm Turn & S3 Drain+Pause** | Median Warm Turn / Median S3 Drain+Pause | `525.4 ms` / `261.25 ms` | `343.23 ms` / `14.83 ms` | **TS `1.53x` turn / `17.62x` drain** |
| **4. Pause-to-Wake + Durable `recall`** | Median / Max (`0 MiB` -> Boot 2 `recall`) | `6001.75 ms` / `6160.17 ms` | `551.56 ms` / `632.28 ms` | **TS `10.88x` faster wake-to-answer** |
| **5. Multi-Tenant & `ext-*` Isolation** | `heron` vs `crane` + `ext-*` + S5/OV delete | `PASS` (`403` OV, `404`/`403` S5, `tomb_*` ok) | `PASS` (`403` OV, `404`/`403` S5, `tomb_*` ok) | **Tie (`100%` defense-in-depth parity)** |
| **6. Wire & Ecosystem Compatibility** | Wire endpoints / Portable caps / Py plugins | `17/19` (`89.5%`*) wire, `12/12` portable, **`5/5` Py in-proc** | `19/19` (`100.0%`) wire, `12/12` portable, **`0/5` Py in-proc** | **TS `19/19` wire; Python wins legacy in-proc plugins** |

> *\*Note on Python 2.x `17/19` wire endpoints*: All `17/17` core Bot Unit endpoints pass (`100%`). The local `.runtime` DeerFlow 2.x snapshot predates optional native `/api/lifecycle/{drain,wait-drained}` (DeerFlow PR `#9463`), returning `404` as explicitly handled by `ProcessRuntime.drain()` (`runtime.py:345`) while still completing full S3 outbox drain via `/api/bot-unit/drain`.

---

## Fairness & Security Audit of `@pi-sidecar-dev` Implementation

- `[x]` **`genuine_pi_durable_imports`**: `PASS`
- `[x]` **`genuine_pi_ai_imports`**: `PASS`
- `[x]` **`genuine_node_sqlite_wal_full`**: `PASS`
- `[x]` **`live_pragma_sqlite_endpoint_no_hardcode`**: `PASS`
- `[x]` **`ext_thread_zero_tool_zero_outbox_isolation`**: `PASS`
- `[x]` **`secret_env_popped_at_startup`**: `PASS`

### Audit Findings Surfaced During Empirical Inspection

1. **`[AUDIT-01]` (LOW (Fairness / Footprint Note)) — Auxiliary python3 flock helper subprocess adds ~12 MiB outside single-PID runtime.rss_mib() (`pi-durable-bot-sidecar/src/server.ts:63-147`)**:
   Because Node 24 lacks built-in fcntl.flock, acquireWriterFlock() spawns a child python3 process holding LOCK_EX on <unit_root>/.writer. ProcessRuntime.rss_mib() inspects only unit.child.pid (node), so Metric 3 explicitly audits BOTH primary-PID RSS and total process-group (pgid) RSS. Replacing child spawn with a 6-line python3 flock + os.set_inheritable + os.execv(node) launcher eliminates the auxiliary ~12 MiB python3 process completely.

1. **`[AUDIT-02]` (INFO (Control-Plane Contract Trade-off)) — Pump orphan_recovered whole-turn retry (abortOrphansOnStartup=true) masks native ToolTask checkpointing unless resumed in-place (`pi-durable-bot-sidecar/src/harness_unit.ts:1374-1387`)**:
   Unmodified deerflow-bot-host Pump marks interrupted attempt=1 runs error/orphan_recovered and submits a fresh attempt=2 turn. Metric 2 proves that under Pump whole-turn retry, stateless S5 bash commands execute twice on BOTH runtimes, whereas resuming pi-durable natively (abortOrphansOnStartup=false) leverages ToolTask (replay:"unsafe") durable checkpoints to execute the S5 bash command strictly once.

---

## Detailed Metric Breakdowns

### Metric 1 — `K0–K3 SIGKILL` Crash Recovery & Two-Tier Outbox Durability

| Boundary | Cut Point | Python 2.x Recovery (`ms`) | TS `pi-durable` Recovery (`ms`) | Python 2.x Attempts / Ack | TS `pi-durable` Attempts / Ack |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`K0`** | Inside `/admit` before HTTP 200 (`control.db run_id=None`) | `7201.0 ms` | `1429.72 ms` | `attempt=2`, `ack=[1, 2]` | `attempt=2`, `ack=[1, 2]` |
| **`K1`** | Before Tool 1 (`memory_add`) | `7545.95 ms` | `1458.37 ms` | `attempt=2`, `ack=[1, 2]` | `attempt=2`, `ack=[1, 2]` |
| **`K2`** | After Tool 1 (`memory_add`), before Tool 2 (`write_file`) | `6880.09 ms` | `1485.39 ms` | `attempt=2`, `ack=[1, 2]` | `attempt=2`, `ack=[1, 2]` |
| **`K3`** | After Run `success`, at `Control.record_import` barrier | `6115.48 ms` | `1178.34 ms` | `attempt=1`, `ack=[1, 2]` | `attempt=1`, `ack=[1, 2]` |
| **`K3-OV`** | Post-`:1933` Proxy commit, pre-local `flushed` mark | `22.43 ms` (`1/1`, `0` dup) | `235.27 ms` (`1/1`, `0` dup) | `duplicate_ignored` | `duplicate_ignored` |

### Metric 2 — Unsafe Tool Replay Prevention under `SIGKILL`

| Side-Effect Class | Python 2.x (`orphan_recovered` whole-turn retry) | TS `pi-durable` (`Pump` `orphan_recovered` mode) | TS `pi-durable` Native `ToolTask` (`replay: "unsafe"`, `abortOrphansOnStartup=false`) |
| :--- | :--- | :--- | :--- |
| **(a) `sentinel.py` External Write** | `2` unit proposals -> **`1` target HTTP write** (fenced by `control.db intents`) | `2` unit proposals -> **`1` target HTTP write** (fenced by `control.db intents`) | **`1` unit proposal -> `1` target HTTP write** |
| **(b) `memory_add` Fact Write** | `2` tool calls -> **`1` stored fact** (`Duplicate fact`) | `2` tool calls -> **`1` `NotebookDoc` fact** (`Duplicate fact`) | **`1` tool call -> `1` `NotebookDoc` fact** |
| **(c) `vefaas_cells` S5 `bash` Exec** | **`2` remote sandbox executions** (no command idempotency key) | **`2` remote sandbox executions** (aborted & re-submitted as `attempt=2`) | **`1` remote sandbox execution** (both mid-tool `SIGKILL` & `K2` post-tool `SIGKILL`!) |

> **Architectural Takeaway (Metric 2)**: In DeerFlow 2.x, `Pump` treats every pre-`K3` crash as `orphan_recovered` and replays the entire user message as `attempt=2`, so replay safety exists **only** where an external idempotency fence exists (`sentinel.py` or `Duplicate fact`), leaving stateless S5 `bash` tools vulnerable to `2x` execution on `K2` crashes. `pi-durable` `ToolTask` (`pi.tool` v5) commits `{ phase: "execute", replay: "unsafe" }` before invoking `execute()` and checkpoints completed `ToolResultEntry` records in `wal/full` SQLite; unlocking its `1x` S5 sandbox guarantee end-to-end only requires letting `Pump` poll/resume an interrupted `pi-durable` `run_id` across a unit restart before escalating to `attempt=2`.

### Metric 3 — Memory Footprint (`RSS MiB`)

| Lifecycle Stage | Python 2.x `runtime.rss_mib()` | Python 2.x `pgid` Total | TS `pi-durable` `runtime.rss_mib()` (`node`) | TS `pi-durable` `pgid` Total (`node` + `python3` flock) |
| :--- | :--- | :--- | :--- | :--- |
| **(a) Fresh Boot Idle** | `335.95 MiB` | `335.95 MiB` | `134.55 MiB` | `146.66 MiB` |
| **(b) After 1 Turn (`remember` + `write_file`)** | `344.05 MiB` | `344.05 MiB` | `139.33 MiB` | `151.44 MiB` |
| **(c) After 8 Mixed Turns** | `353.67 MiB` | `353.67 MiB` | `176.55 MiB` | `188.66 MiB` |
| **(d) Paused (`drain()` + `pause()`)** | `0.0 MiB` | `0.0 MiB` | `0.0 MiB` | `0.0 MiB` |

### Metric 4 — Lifecycle Latencies (`N = 3` Cycles, `9` Warm Turns per Runtime)

| Phase | Python 2.x Samples (`ms`) | Python 2.x Median / p95 / Max | TS `pi-durable` Samples (`ms`) | TS `pi-durable` Median / p95 / Max |
| :--- | :--- | :--- | :--- | :--- |
| **Cold Boot `resume()` -> `wal/full` ready** | `[5746.29, 5584.2, 6039.25]` | `5746.29` / `6039.25` / `6039.25 ms` | `[285.42, 218.72, 220.51]` | `220.51` / `285.42` / `285.42 ms` |
| **Warm Turn Roundtrip (`consumer.py`)** | `[517.27, 544.64, 548.06, 526.17, 525.4, 500.36, 410.8, 545.73, 447.06]` | `525.4` / `548.06` / `548.06 ms` | `[315.04, 361.47, 354.16, 326.83, 336.59, 343.23, 324.09, 375.09, 358.19]` | `343.23` / `375.09` / `375.09 ms` |
| **S3 `drain()` + `pause()` to `0 MiB`** | `[255.03, 261.25, 268.61]` | `261.25` / `268.61` / `268.61 ms` | `[14.79, 27.31, 14.83]` | `14.83` / `27.31` / `27.31 ms` |
| **Pause-to-Wake Boot 2 `resume()`** | `[5240.14, 5080.76, 4765.76]` | `5080.76` / `5240.14` / `5240.14 ms` | `[218.53, 220.82, 225.34]` | `220.82` / `225.34` / `225.34 ms` |
| **Pause-to-Wake + Durable `recall` Turn** | `[6160.17, 6001.75, 5709.1]` | `6001.75` / `6160.17` / `6160.17 ms` | `[534.93, 551.56, 632.28]` | `551.56` / `632.28` / `632.28 ms` |

### Metric 5 — Multi-Tenant (`heron` vs `crane`) & `ext-*` External Isolation

- **Both Python 2.x and TS `pi-durable` passed 100% of isolation invariants**:
  - `ext-*` tool attempts blocked (`remember`, `recall`, `shell`): `3/3` on Python 2.x, `3/3` on TS `pi-durable` (`0` sandbox executions, `0` leaked owner facts, `0` `memory_outbox` rows).
  - `ov_memory_proxy` HTTP rejection on `ext-*` batch, `ext-*` recall, and cross-tenant `crane` recall: `403` / `403` / `403`.
  - `vefaas_cells` S5 cross-unit sandbox lookup (`404`) & unit-key `DELETE /api/units/{crane_scope}` privilege escalation attempt (`403`): `404` / `403`.
  - Deleting `heron` emitted verifiable `tomb_<proof_sha256[:24]>` OpenViking erasure receipts (`residue() == []`) while leaving neighbour `crane` (memory, workspace, S5 sandbox, `:1933` session) completely intact.

### Metric 6 — Existing Extension & Ecosystem Compatibility (`bot_unit_wire_contract.json`)

- **Wire-Level Endpoints (`19` endpoints in `bot_unit_wire_contract.json`)**: Python 2.x **`17/19` (`89.5%` — `17/17` core + `404` fallback on optional PR `#9463` `/api/lifecycle/{drain,wait-drained}`)**, TS `pi-durable` **`19/19` (`100.0%`)**.
- **Wire-Portable Capabilities (`consumer.py`, `Items` 6-state ledger, `/api/bot-unit/sqlite`, `/api/bot-unit/health`, `model_proxy`, `sentinel`, `vefaas_cells`, `ov_memory_proxy`, `ext-*`, S3 drain, `K0–K3` recovery, `deerflow-extension-bots` desk `status`/`files`/`file`/`items`)**: **`12/12` (`100%`)** on both runtimes.
- **Non-Portable In-Process Python Constructs (`5` categories across `21` `deerflow-extension-api` files; `{'extension_decorator_installs': 1, 'agent_middleware_subclasses': 2, 'langchain_tool_decorators': 1, 'langchain_base_chat_model_subclasses': 1, 'langgraph_bubble_up_exceptions': 1}` in `unit/bot.py`)**: **`0/5`** port automatically to TS without re-authoring against `pi-durable` `defineExtension` / `defineTool` / `hook`:
  - `deerflow_extension_api @extension(api='0.2.14') in-process FastAPI router / service registration` -> TS equivalent: `defineExtension({ name, tools, sections, hooks, wraps, tasks }) installed in createRegistry()`
  - `langchain.agents.middleware.AgentMiddleware (before_agent, wrap_model_call, wrap_tool_call) & GraphBubbleUp` -> TS equivalent: `hook(GenerationTask | ToolTask | CompactionTask, { beforeRequest, beforeTool, afterTool, onYield, afterTools, afterRun }) + wrapTool / wrapSection`
  - `langchain_core.tools.@tool & BaseChatModel Python subclasses` -> TS equivalent: `defineTool({ parameters: piSchema, replay: 'safe'|'unsafe', execute }) & @earendil-works/pi-ai Provider / Models`
  - `LangGraph StateGraph node-level checkpoint pickle/msgpack blobs (checkpointer / store)` -> TS equivalent: `pi-durable SqliteStorage tables (pi_conversations, pi_entries, pi_tasks, pi_submissions, pi_documents, pi_document_revisions)`
  - `DeerMem in-process Python background debounced LLM fact extractor` -> TS equivalent: `NotebookDoc (defineDoc) deterministic/tool-driven working memory + two-tier UnitOutboxStore -> Host OpenViking Memory Proxy`

---

## Architectural Recommendation for DeerFlow Bots

1. **Keep the Anti-Lock-In `BotRuntime` Wire Seam (`bot_unit_wire_contract.json`) as the Hard Governance Boundary**: `@earendil-works/pi-durable@1.12.0` is explicitly marked `Experimental` upstream, yet keeping `Host`, `Control`, `Pump`, `vefaas_cells` (Cloud S5), `ov_memory_proxy` (OpenViking `:1933`), `sentinel`, and `model_proxy` in `deerflow-bot-host` allows per-Bot runtime selection with zero control-plane coupling or data lock-in.
2. **Use Dual-Runtime Routing by Workload**: Deploy **TS `pi-durable` Sidecar Units** for high-density Always-On Bots needing fast cold-wake, smaller active memory footprint, and `ToolTask` (`replay: "unsafe"`) step-level crash protection; retain **Python 2.x LangGraph Units** for Bots depending on existing in-process Python `deerflow-extension-api` middlewares or LangChain tools.
3. **Two High-ROI Follow-Ups**: (a) Replace `server.ts` child `python3` `.writer` flock helper with a 6-line `os.execv` FD-inheriting launcher to save ~12 MiB per active TS unit; (b) Add an optional in-place `run_id` resume probe in `Pump` before `orphan_recovered` whole-turn `attempt+1` retry so `pi-durable` `ToolTask` prevents duplicate S5 `bash` replay end-to-end.
