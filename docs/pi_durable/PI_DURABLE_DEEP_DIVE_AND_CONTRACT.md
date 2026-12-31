# `@earendil-works/pi-durable` (`1.12.0`), `pi-ai`, and `chord`: Source-Code Deep Dive & Anti-Lock-In `BotRuntime` Architecture

> **Scope & Provenance**: Every architectural claim in this document is verified directly against the monorepo source of `earendil-works/pi` (`v1.12.0`: `packages/ai`, `packages/durable`, `packages/chord`, `packages/schema`) and `deerflow-bot-host` (`bot_host/units/*`, `bot_host/edge/*`, `unit/*`, `drills/*`). Machine-checkable wire invariants accompany this report in `./bot_unit_wire_contract.json`.

---

## Executive Summary

1. **What `pi-durable` actually is (from source)**: Rather than a general-purpose DAG/graph DSL like LangGraph, `@earendil-works/pi-durable` (`1.12.0`) is a **single-writer transactional actor kernel** (`SessionImpl`) paired with an **append-only forkable transcript** (`EntryRecord`), **checkpointed phase state machines** (`TaskDefinition` — `pi.generation`, `pi.tool`, `pi.compaction`), and **delta-tracked versioned state documents** (`defineDoc` / `defineDocFamily` powered by `@earendil-works/chord/delta`).
2. **Why Henry's 9th element — `Document` — is the keystone of the mental model**: If you study only the first 8 elements (`Section`, `Session`, `Conversation`, `Task`, `Entry`, `Storage`, `Hooks`, `Registry/Extension`) and omit **`Document`**, you cannot explain where mutable state lives without corrupting the LLM transcript. In `pi-durable`, **`Entry` is strictly immutable model/event history**, whereas **`Document` is mutable, schema-versioned, Chord-delta-compressed sidecar state** (`AgentDoc`, `InboxDoc`, `LiveDoc`, `ProviderDoc`, `NestedCallDoc`, `UsageDoc`). Every 100 ms streaming token chunk, inbox steer queue mutation, dynamic tool filter edit, 1 MiB nested tool payload, and Bot working-memory `NotebookDoc` mutates a `Document` — leaving the `Entry` prefix untouched and preserving upstream LLM prompt-cache hits.
3. **Why `deerflow-bot-host` must never lock into `pi-durable` in-process**: Line 3 of `packages/durable/README.md` states verbatim:
   > **`Experimental. The API changes without notice between releases.`**
   `CHANGELOG.md` confirms four breaking API/schema waves in a single month (`1.6.0`, `1.6.1`, `1.8.0`, `1.11.0`). Fortunately, `deerflow-bot-host` already possesses an extraordinary architectural advantage: **`Host`, `Control`, `Pump`, `consumer.py`, `vefaas_cells` (Cloud S5 Broker), `ov_memory_proxy` (OpenViking Memory Proxy), `sentinel`, and `model_proxy` share zero in-process Python objects with the Bot Unit**. Formalizing the **8-primitive `BotRuntime` / Bot Unit Wire Contract** (`bot_unit_wire_contract.json`) lets DeerFlow Bots run Python 2.x (LangGraph) and TypeScript (`pi-durable`) side-by-side under identical S5/OV fencing guarantees with zero control-plane lock-in.

---

## Part I: `@earendil-works/pi-ai` (`1.12.0`, `packages/ai/src/`) — Replacing `langchain-core` & Provider SDKs

In DeerFlow 2.x, a single Bot Unit imports `fastapi`, `sqlalchemy`, `langgraph`, `langchain`, `langchain-core`, and `langchain-openai` (`unit/bot.py:25-32`) at process startup, establishing an 80–130+ MiB Python RSS baseline before serving a single turn. `@earendil-works/pi-ai` replaces `langchain-core` and provider wrappers with four deliberate design mechanisms:

### 1. Side-Effect-Free Core & Lazy Transport Loading
- **Zero eager provider imports (`packages/ai/src/index.ts:1-6`)**: The root barrel exports only pure TypeScript types, `createModels`, `createProvider`, `fauxProvider`, transcript normalizers, and retry/overflow utilities. No provider catalog, OAuth flow, or vendor SDK (`openai`, `@anthropic-ai/sdk`, `@aws-sdk/*`) is loaded at boot.
- **Synchronous stream handle over async dynamic `import()` (`packages/ai/src/api/lazy.ts:62-139`)**: Every concrete adapter has a 4-line `.lazy.ts` wrapper — e.g., `packages/ai/src/api/openai-completions.lazy.ts:1-4`:
  ```ts
  export const openAICompletionsApi = (): ProviderStreams =>
    lazyApi(() => import("./openai-completions.ts"));
  ```
  `lazyStream()` (`api/lazy.ts:62-92`) immediately returns an `AssistantMessageEventStream` while executing credential lookup (`ModelsImpl.applyAuth`, `models.ts:931-978`) and dynamic module loading behind the stream. Any setup or auth failure converts cleanly into an in-band `{ type: "error", error: AssistantMessage }` event (`api/lazy.ts:79-89`), eliminating unhandled promise rejections across streaming callers.

### 2. Transcript-First Context & Cache-Preserving Incremental Tool Diffs
- **Four JSON-pure message roles (`packages/ai/src/types.ts:606-688`)**: Unlike LangChain's deep class hierarchy (`BaseMessage`, `AIMessageChunk`, `ToolMessage` with arbitrary Python `additional_kwargs`), `pi-ai` enforces strict JSON serializability (`IsJsonCompatible<T>`, `types.ts:552-588`) across `SystemMessage`, `UserMessage`, `AssistantMessage`, and `ToolResultMessage`.
- **Positional `SystemMessage` replay (`packages/ai/src/utils/transcript.ts:57-119`)**: Instead of passing a detached `system_prompt` string and top-level `tools` array that mutate every turn, `pi-ai` folds prompt sections (`sections?: Record<string, string | null>`) and tool declarations (`toolsAdded?: Tool[]`, `toolsRemoved?: ToolReference[]`) directly into `SystemMessage` entries in the transcript:
  - `getCurrentSystemMessage()` (`utils/transcript.ts:73-96`) and `getCurrentTools()` (`utils/transcript.ts:58-66`) deterministically replay deltas.
  - `resolveTranscriptTools(messages, support)` (`utils/transcript.ts:249-262`) adapts tool changes to each provider's wire capabilities (`"none"` vs `"additions"` vs `"changes"`). On providers supporting mid-conversation additions, adding a deferred MCP tool mid-session appends it in place without mutating the leading system prompt — avoiding full prefix prompt-cache invalidation (`utils/transcript.ts:238-248`).
- **Deterministic tool declaration equality (`utils/transcript.ts:121-142`)**: `toToolDeclaration()` strips runtime execution closures and TypeBox non-enumerable symbols via canonical JSON serialization before `getToolStateChanges()` (`utils/transcript.ts:149-165`), guaranteeing zero spurious tool-schema diffs.

### 3. Prompt Cache Affinity, Cross-Vendor Reasoning Normalization & Streaming Tool Repair
- **Session-scoped prompt cache routing (`packages/ai/src/api/openai-prompt-cache.ts:1-8`, `api/openai-completions.ts:250-264`)**: `SimpleStreamOptions.sessionId` (populated by `pi-durable` from `ProviderDoc.sessionId`, a stable per-conversation UUIDv7) is clamped to 64 code points via `clampOpenAIPromptCacheKey()` and injected as `prompt_cache_key` / session affinity headers (`models.ts:957-961`) unless `cacheRetention === "none"`.
- **Lossless multi-turn reasoning signatures (`packages/ai/src/api/openai-completions-reasoning.ts:48-100`, `models.ts:1357-1395`)**:
  - `clampThinkingLevel()` maps 7 unified effort tiers (`"off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max"`) onto each model's `thinkingLevelMap` or token budgets (`api/openai-completions.ts:88-93`).
  - OpenAI-compatible backends emit incompatible reasoning fields (`reasoning_content` on DeepSeek/vLLM, `reasoning_details` array with `reasoning.encrypted` on OpenRouter, `reasoning_opaque` on GitHub Copilot). `encodeThinkingSignature()` / `decodeThinkingSignature()` (`api/openai-completions-reasoning.ts:55-79`) round-trips all three formats inside `ThinkingContent.thinkingSignature` using O(1) first-character dispatch (`"["` vs `"{"` vs field literal) so multi-turn tool-use loops never drop required encrypted CoT tokens.
- **Incremental JSON & grammar tool-call parsing (`api/openai-completions.ts:294-370`)**: `ToolCallArgumentsStream` parses partial JSON deltas during streaming while keeping incomplete parser state off `AssistantMessage` partials; malformed final JSON is captured in `ToolCall.argumentsError` (`types.ts:512-516`) so `ToolTask` returns a structured `invalid_arguments` diagnostic to the model instead of crashing the turn.

### 4. Routing Through `deerflow-bot-host`'s `model_proxy.py`
In `deerflow-bot-host`, `ProcessRuntime._brokered()` (`bot_host/units/runtime.py:216-243`) and `ModelProxy` (`bot_host/units/model_proxy.py:124-186`) enforce strict secret isolation:
1. `model_proxy.shared()` reads `BOT_MODEL_API_KEY` in the Host and immediately executes `del os.environ['BOT_MODEL_API_KEY']` (`model_proxy.py:184`) so no child process can ever inherit it.
2. Per boot, `proxy.admit(self.root)` mints an ephemeral 32-byte hex `MODEL_KEY`, passing `MODEL_KEY`, `MODEL_NAME`, and `MODEL_URL=http://127.0.0.1:<port>/v1` to the unit (`runtime.py:241-242`).
3. `model_proxy.Handler.complete()` (`model_proxy.py:61-71`) accepts **only** `POST /v1/chat/completions`, validates `Authorization: Bearer <MODEL_KEY>`, caps concurrency at `CONCURRENT = 8` sockets (`model_proxy.py:13, 52`), and enforces `restrict(body, proxy.model)` (`model_proxy.py:16-23`), returning `403 model not allowed` if `request["model"] != proxy.model`.
4. `@earendil-works/pi-ai` connects to `model_proxy.py` natively with **zero proxy modifications**: creating a provider via `createProvider({ id: "host-proxy", baseUrl: process.env.MODEL_URL, api: openAICompletionsApi(), models: [{ id: process.env.MODEL_NAME, api: "openai-completions", ... }], auth: { apiKey: ... } })` issues standard `POST ${MODEL_URL}/chat/completions` requests with `Bearer ${MODEL_KEY}` and exact `model: process.env.MODEL_NAME`. When `ProcessRuntime.pause()` calls `proxy.revoke(self.root)` (`runtime.py:422`), `Unit.end()` calls `socket.SHUT_RDWR` on any lingering stream (`model_proxy.py:118-121`), cleanly terminating `pi-ai`'s `fetch` stream.

---

## Part II: `@earendil-works/pi-durable` & `@earendil-works/chord` (`1.12.0`) — 9-Element Source Dissection

Below is the complete source dissection of `@earendil-works/pi-durable` and `@earendil-works/chord` in **Henry's exact 9-element sequence**, culminating in **`Document`**.

```mermaid
flowchart TB
    subgraph HarnessLayer["Harness & Extension Layer (packages/durable/src/harness/)"]
        Reg["8. Registry & Extension<br/>createRegistry / defineExtension"]
        Sec["1. Prompt Section<br/>section() -> &lt;key&gt;...&lt;/key&gt;"]
        Hk["7. Hooks & Wrappers<br/>hook / hookTask / wrapTool"]
        Conv["3. Conversation<br/>ConversationImpl / InboxDoc / Forks"]
        Tasks["4. Tasks & Scheduler<br/>GenerationTask / ToolTask / CompactionTask"]
    end

    subgraph KernelLayer["Session Kernel & Chord Delta Engine (session/ + packages/chord/)"]
        Sess["2. Session Mutation Line<br/>Transaction (ReadAfterWrite) + Group-Commit Writer"]
        Ent["5. Immutable Entry Log<br/>User / Assistant / System / ToolResult / Compaction / Reset"]
        Doc["9. Document (THE KEYSTONE)<br/>defineDoc / defineDocFamily + Chord Draft&lt;T&gt; Ops"]
    end

    subgraph StorageLayer["6. Storage Backend (storage/sqlite/ + chord/sqlite/node.ts)"]
        SQLite["SqliteStorage (db/deerflow.db — PRAGMA journal_mode=WAL, synchronous=FULL)"]
    end

    Reg --> Sec
    Reg --> Hk
    Reg --> Tasks
    Conv --> Sess
    Tasks --> Sess
    Sec --> Ent
    Hk --> Tasks
    Sess --> Ent
    Sess --> Doc
    Ent --> SQLite
    Doc --> SQLite
```

---

### Element 1: Prompt Section & XML Rendering (`harness/define.ts`, `harness/prompt.ts`, `harness/context.ts`)

Instead of ad-hoc string concatenation (`PERSONA + "\n" + skill_text + "\n" + memory_blob`) rebuilt on every model call, `pi-durable` treats system prompt construction as a **keyed, XML-framed, differentially-patched state stream**:

1. **Deterministic XML Tag Framing (`packages/durable/src/harness/define.ts:32-38`, `harness/registry.ts:95-115`)**:
   - `section(key, render, options)` declares a `PromptSection`. Unless `options?.tag === false`, `validateExtension()` (`harness/registry.ts:107-111`) enforces `TAG_KEY = /^[a-z][a-z0-9_-]*$/` at install time (forbidding `"instructions"`, which is reserved for `AgentDoc.instructions` at `harness/agent.ts:44, 304`).
   - During `GenerationTask.phases.prepare` (`harness/generation.ts:238-247`), `renderSections()` (`harness/prompt.ts:27-50`) executes each selected section's `render(input, context)` (passing read-only `DocumentReader` `input.read` and `input.shown`) and wraps every non-`undefined` return value in `<${section.key}>\n${text}\n</${section.key}>` (`harness/prompt.ts:47`). If a section throws, the error is reported via `onReport` and the previously `shown` text is retained so a transient glitch never wipes the system prompt (`harness/prompt.ts:39-44`).
2. **Differential `pi.system` Patching (`harness/prompt.ts:57-125`)**:
   - `replaySections(view.messages)` (`harness/prompt.ts:14-23`) folds all prior `SystemEntry` records in the active context range.
   - `planSections(shown, desired)` (`harness/prompt.ts:93-103`) computes the minimal patch: unchanged sections are omitted (`undefined` when nothing changed!), updated sections overwrite their key in place, and sections returning `undefined` emit `null` to delete their key.
   - `planSystemEntry()` (`harness/prompt.ts:67-87`) combines section patches and `getToolStateChanges()` into a single `SystemEntry` (`kind: "pi.system"`), or writes **nothing at all** when neither sections nor tools changed (`harness/prompt.ts:86`).
   - Immediately after a `CompactionEntry` or `ResetEntry` (`head !== undefined`), `planSystemEntry()` writes a fresh full baseline `pi.system` entry carrying `ContextEdit` `{ target: oldSysId, action: "omit" }` for any retained earlier `pi.system` entries (`harness/prompt.ts:71-82`).
3. **Cache-Safe System Hoisting (`harness/context.ts:278-287`)**:
   - Because `conv.submit()` appends `pi.user` *before* `GenerationTask.prepare` appends the first `pi.system` baseline, raw entry ID order starts with `[UserMessage, SystemMessage]`. `leadWithSystem()` (`harness/context.ts:278-287`) hoists that baseline `SystemMessage` to index `0` whenever only user messages precede it (or after compaction), ensuring Anthropic/OpenAI prefix prompt caches anchor cleanly on `[SystemMessage, ...]`!

---

### Element 2: Session (`session/session.ts`, `transaction.ts`, `writer.ts`, `cached-storage.ts`, `keys.ts`)

`SessionImpl` (`packages/durable/src/session/session.ts:238-800`) is the concurrency and durability kernel of `pi-durable`. It achieves high throughput without multi-writer race conditions via five interlocking mechanisms:

1. **Single Mutation Line + Off-Line Group Commit (`session/session.ts:281-290`, `session/writer.ts:81-205`)**:
   - All transactions execute sequentially on one logical promise chain (`#tail`, capped by backpressure at `MAX_OUTSTANDING = 256` jobs; `session.ts:121, 281-292`).
   - Crucially, a transaction callback does **not** block `#tail` waiting for disk I/O! Once `Transaction` settles its callback and prepares its `StorageWrite[]`, it hands a `PartSpec` (`{ index, writes, keys, publish, discard }`) to `Writer.admit()` (`writer.ts:96-120`) and releases `#tail` for the next transaction.
   - `Writer.#pump()` / `#send()` (`writer.ts:138-193`) drains all queued parts admitted while the previous disk write was in flight and submits them in **one** `storage.commit(batches, receive)` call! Upon durability confirmation, `Writer.#publish()` (`writer.ts:203-312`) publishes each batch in strict line order separated by one event-loop macrotask (`hop()` via `setImmediate` / `MessageChannel`; `writer.ts:351-360`) so microtask wait continuations from commit $N$ run before commit $N+1$ mutates memory.
2. **Fine-Grained Key Gating / MVCC Snapshot Consistency (`session/keys.ts:35-275`, `session/session.ts:439-445`)**:
   - Because `Writer` flushes asynchronously off the line, commit $N+1$ on `#tail` could otherwise read stale `Storage` state not yet written by commit $N$.
   - `Writer.#unpublished` (`writer.ts:87, 115`) maps every logical key touched by in-flight commits (`conv:<id>`, `entry:<id>`, `entry-append:<convId>`, `task:<id>`, `sub:<id>`, `req:<convId>:<reqId>`, `doc:<addressId>`, `owned:<node>`, or `ALL_KEYS = "*"` for unkeyed table scans; `keys.ts:36-103`) to the newest unpublished `Admitted` part's `gate` promise.
   - Jobs on the line read exclusively through `GatedStorage` (`keys.ts:133-275`), which calls `session.touch(key)` before every read: non-conflicting transactions overlap I/O freely, while conflicting reads suspend on `gate.promise` until the prior writer publishes!
3. **The `ReadAfterWrite` Guard (`session/transaction.ts:270, 288, 300-395`, `errors.ts`)**:
   - Inside a `Transaction` (`Tx`), table writes (`createConversation`, `appendEntry`, `createTask`, `createSubmission`, `settleSubmission`, `placeSubmission`) set `this.#hasTableWrite = true`.
   - Any subsequent table read (`tx.conversation()`, `tx.entry()`, `tx.task()`, `tx.scan*()`, `tx.submissionByRequest()`, or `conv.admit(tx, ...)`) immediately throws `ReadAfterWrite` (`submissions.ts:87`). Why? Because table writes are staged in memory (`#writes`, `#tasksById`, `#submissions`) and only indexed by `Storage` at commit flush; forbidding table-read-after-table-write prevents unindexed phantom-read bugs while keeping `tx.doc()` drafts freely accessible at any point in the callback (`transaction.ts:624-671`).
4. **Write-Through `CachedStorage` & Deferred Progress Commits (`session/cached-storage.ts:47-350`, `session/session.ts:95-106, 178-200`)**:
   - `CachedStorage` caches frozen `ConversationRecord`s (LRU 4,096), settled `TaskRecord`s (LRU 256), `SubmissionRecord`s (LRU 256), and pins **all** live non-terminal tasks (`#liveTasks`) plus terminal tasks currently awaited by a `waiting` parent (`#awaited` / `#waits`, `cached-storage.ts:274-308`), eliminating disk reads during task state transitions. Concurrent reads track per-ID write counters (`#reads`, `cached-storage.ts:316-341`) so a cold read raced by a publication never caches stale data.
   - `CommitOptions.persistence = { kind: "deferred", withinMs }` (`types.ts:1114-1126`, `PROGRESS_COMMIT` in `harness/live.ts:288`) adopts changes immediately in memory for live UI watches (`ObservedCommit.kind === "memory"`) while folding ops in `HeldDocument.pending` (`PendingOps`) and flushing them at the next durable commit touching that document, on `close()`, or after `persistWithinMs` (default `1,000 ms`) — **strictly restricted** to existing `conversation` documents with `history: "latest"` and `fork: "initial"`.
5. **Fail-Stop `SessionFailed` Poisoning (`session/session.ts:229-236, 456-468`)**:
   - Any error thrown by `Storage.commit()` or `Storage.mintId()` (other than read-only `StorageRequestError` or caller `AbortSignal`) permanently poisons the Session (`SessionFailed`), fires `onReport({ kind: "storage_failed" })` once, aborts active task invocations, and closes storage so the host reopens cleanly from the last atomic SQLite commit.

---

### Element 3: Conversation (`session/conversation-tails.ts`, `forks.ts`, `harness/inbox.ts`, `transcript.ts`, `view.ts`)

1. **Stateless Handles & Ownership Hierarchy (`harness/harness.ts:122-194`, `types.ts:371-388`)**:
   - `ROOT_CONVERSATION_ID = 1` (`types.ts:42`); additional conversations are minted via `harness.createConversation({ ownership })` where `ownership` is `{ kind: "ownerless" }` (top-level threads, e.g., `bot-*` and `ext-*`) or `{ kind: "task", taskId }` (child subagent conversations whose lifecycle, abort cascade, and `waitForIdle()` roll up into the owning `ToolTask`!).
2. **`ConversationTails` & Incremental Off-Line Context Derivation (`session/conversation-tails.ts:23-98`, `harness/context.ts:26-240`)**:
   - `ConversationTails` maintains bounded maps of each conversation's newest `EntryId` (`LATEST_CAPACITY = 4096`) and newest `HeadMarker` (`MARKER_CAPACITY = 256`), updated synchronously on `Writer` publication (`conversation-tails.ts:69-83`).
   - `readContextFrom()` (`harness/context.ts:82-125`) captures `{ head, tail }` atomically on the Session line in O(1) memory, then scans/extends immutable `EntryRecord`s **off the line** (`extendRange()`, `advanceRange()`), splitting messages into `settled` (before the last assistant turn) and `open` (where `orderToolResults()` pairs `ToolCall`s with `ToolResultMessage`s or synthesizes `MISSING_RESULT_TEXT` for crashed/orphaned tools; `context.ts:346-381`).
3. **Copy-Free Transcript Forks + Scoped Document Cloning (`session/forks.ts:26-97`)**:
   - `conv.fork(atEntryId, options, ctx)` creates a child `ConversationRecord` with `parent: { conversationId, at }` (`transaction.ts:426-475`). No `EntryRecord` rows are duplicated: `Storage.scanEntries` walks `conversation.parent` chains bounded by `Math.min(upper, parent.at)` (`storage/sqlite/storage.ts:378-445`).
   - Simultaneously, `prepareForkDocumentCopies()` (`session/forks.ts:26-59`) scans the parent's conversation documents and emits `document.copy` storage writes according to each document's `fork` policy: `"asOf"` materializes the document at `entry.commitSeq` (e.g., `AgentDoc`), `"current"` copies the parent's latest value, and `"initial"` starts fresh via `conversationCreated` (e.g., `LiveDoc`, `InboxDoc`, `ProviderDoc`, `UsageDoc`).
4. **`InboxDoc` & Boundary Steering (`harness/inbox.ts:39-223`, `harness/submissions.ts:242-319`)**:
   - Submitting to a busy conversation (`live.run !== undefined`) either throws `ConversationBusy` (`whenBusy: "reject"` — used by our Sidecar `/api/bot-unit/admit` to return HTTP `409` `"already has an active run"` for `consumer.py`), or queues an `InboxItem` (`mode: "steer" | "followUp" | "write"`) into `InboxDoc` (`submissions.ts:289-304`).
   - `applyBoundary(tx, boundary, at, now)` (`harness/inbox.ts:95-140`) drains queued items at `"postTools"` (placing all `"write"` items and `"steer"` items per `steeringMode: "one-at-a-time" | "all"`) and `"final"` (also placing `"followUp"` items per `followUpMode`). A queued `ResetEntry` (`head: "self"`) promotes `"postTools"` to `"final"` and marks older `head` writes `"stale"` (`inbox.ts:103, 115-119, 169-171`).
5. **Windowed Views & Gap-Healing Client Transcript (`harness/view.ts:48-400`, `harness/transcript.ts:66-295`)**:
   - `ConversationViews` mounts one shared document tracker per watched conversation and maintains per-observer sliding entry windows (`[min=50, max=100]`), emitting Chord splice ops (`["p", ["entries"], ...]`) when trimming past `max` (`view.ts:378-386`). `ConversationTranscript` reassembles arbitrary window updates on clients into explicit `{ kind: "entry" }`, `{ kind: "gap", after, upTo }`, and `{ kind: "earlier" }` rows (`transcript.ts:6-15, 200-290`).

---

### Element 4: Task (`tasks.ts`, `harness/scheduler.ts`, `task-graph.ts`, `generation.ts`, `tool.ts`, `compaction.ts`, `timers.ts`, `signals.ts`)

1. **Durable Phase State Machines (`packages/durable/src/tasks.ts:5-10`, `types.ts:296-318, 499-550`)**:
   - `defineTask({ name, version, initial, phases, abort, migrate?, hooks? })` defines a deterministic actor whose execution is partitioned into discrete `PhaseHandler` invocations.
   - Every phase handler **must** call `runtime.commit()` to advance `checkpoint`, park (`waiting` / `sleeping`), or settle (`terminal`); returning without durable progress automatically faults the task (`types.ts:199-201`).
   - Six persisted statuses (`types.ts:499-550`): `pending` -> `running` -> (`waiting` on child `TaskId[]` with `JoinPolicy: "failFast" | "allSettled" | "any"`, or `sleeping` until timestamp `until` and/or `SignalKey[]`) -> `completing` (outcome decided while owned child tasks drain) -> `terminal` (`completed` | `failed` | `aborted` | `orphaned` | `faulted`).
2. **`TaskScheduler` Ownership Tree & Optimistic Decision Regions (`harness/scheduler.ts:448-650`)**:
   - `#live` mirrors all non-terminal tasks; `#below` and `#edges` maintain a downward ownership index bounded strictly by active subtrees (`scheduler.ts:455-466`).
   - Because group-commit overlaps disk writes with scheduling, `TaskScheduler` evaluates reservations, joins, and abort cascades inside synchronous `#region()` blocks that record every key read (`task:<id>`, `owned:<node>`, `intent`, `roots`) and retry after awaiting `Writer` gates if any key has an unpublished commit (`scheduler.ts:474-482`).
   - **Startup Crash Recovery (`scheduler.ts:654-702`)**: On `Harness.open()`, `TaskScheduler.open()` scans all `LIVE_STATUSES`, increments `restarts = (record.restarts ?? 0) + 1` on every task caught in `status === "running"` when the prior process died (whereas graceful `Harness.close()` via `join()` writes running tasks back to `pending` *without* incrementing `restarts`; `scheduler.ts:764-782`), and schedules `abandonOnRestart` tasks for `abortReason: "restart"` cleanup. At `settings.restartLimit` (default `5`), tasks terminate deterministically instead of crash-looping (`harness/agent.ts:61`, `harness/live.ts:300-315`).
3. **The Built-In Task Triad**:
   - **`GenerationTask` (`pi.generation` v3, `harness/generation.ts:189-350`)**: 9 phases (`prepare`, `request`, `retry`, `poll`, `tools`, `afterTools`, `yield`, `finish`, `drain`). If the process receives `SIGKILL` mid-LLM stream (`phase: "request"` with `task.restarts !== undefined`), reopen does **not** blindly resend an unbounded loop — it converts any saved `LiveDoc` partial into an aborted entry, charges one retry attempt under `ConversationRetryPolicy`, and sleeps in `retry` (`generation.ts:294-309`).
   - **`ToolTask` (`pi.tool` v5, `harness/tool.ts:171-331`) — Replay Safety & Checkpointing**:
     - `phases.call` validates/coerces arguments against `@earendil-works/pi-schema`, runs `beforeTool` hooks (which may rewrite args, `block`, or park at a `GateSleep`), and calls `commitIntent()` (`tool.ts:386-405`) to durably commit `{ phase: "execute", arguments: final, replay: tool.replay ?? "unsafe" }` **before** invoking `tool.execute()`!
     - If `SIGKILL` kills the unit mid-tool, the reopened Harness enters `phases.execute` (`tool.ts:263-295`):
       - Only if **both** stored checkpoint `replay === "safe"` **and** current `tool?.replay === "safe"` does `ToolTask` clear partial slot progress and re-invoke `tool.execute()` (`tool.ts:269-283`).
       - Otherwise (`replay: "unsafe"`, the safe-by-default setting!), `ToolTask` **refuses to re-execute the side effect** and immediately settles an error `ToolResultEntry` (`code: "interrupted"`, `"Tool <name> was interrupted and may have partially run"`), running `tool.cancel()` if woken from a park (`tool.ts:285-294`)!
   - **`CompactionTask` (`pi.compaction` v1, `harness/compaction.ts:115-365`)**: 3 phases (`select`, `summarize`, `retry`). `selectCut()` (`compaction.ts:296-339`) walks backward keeping `keepRecentTokens` (default `20,000`) while guaranteeing the cut never splits an `AssistantMessage` tool-call batch from its `ToolResultMessage`s.
4. **Hibernation Timers & Typed External Signals (`timers.ts:16-79`, `signals.ts:75-319`)**:
   - `nativeTimer` (`timers.ts:16-35`) chunks delays exceeding 32-bit `MAX_TIMER_DELAY` (`2,147,483,647 ms`), `unref()`s background cache-eviction timers on Node.js, and declines them on Cloudflare Workers so isolates can hibernate; `Harness.wake()` (`{ active, at }`, `scheduler.ts:723-741`) drives external wake alarms.
   - `defineSignal({ name, version, schema, migrate? })` (`signals.ts:75-92`) compiles a strict JSON validator via `@earendil-works/pi-schema` (rejecting `bytes`/`bigint`/`undefined` schemas at definition time; `signals.ts:121-141`). `deliverSignal()` (`signals.ts:192-219`) persists payloads inside `TaskRecord.memos["pi.signal.<name>/<key>"]`, supporting early delivery before `sleeping`, idempotent `"duplicate"` responses, deadline expiration (`{ expired: true }`), and built-in `SubmissionSettled` subagent wakeups (`signals.ts:164-176`).

---

### Element 5: Entry (`entries.ts`, `types.ts:390-436`)

`EntryRecord` (`packages/durable/src/types.ts:403-418`, `entries.ts:1-34`) is the **only** append-only table in `pi-durable`:
```ts
export type EntryRecord = {
  readonly id: EntryId;
  readonly conversationId: ConversationId;
  readonly kind: string;
  readonly model?: readonly Message[]; // LLM-visible messages (absent for UI-only entries)
  readonly data?: JsonValue;           // Structured app/UI metadata (never sent to LLM)
  readonly head?: EntryId;             // Context window lower-bound marker ("self" -> entry.id)
  readonly edits?: readonly ContextEdit[]; // Non-destructive omit/replace of earlier entries
  readonly byTaskId?: TaskId;          // Task provenance stamped by Session
};
```
Six built-in tokens (`entries.ts:15-34`) govern the transcript:
1. `UserEntry` (`"pi.user"`): `model: [UserMessage]`, placed from `SubmissionRecord`.
2. `AssistantEntry` (`"pi.assistant"`): `model: [AssistantMessage]`. Note that `contribute()` (`harness/context.ts:290-296`) automatically filters out assistant messages with `EXCLUDED_STOP_REASONS` (`"aborted" | "error" | "deferred"`) when building LLM requests while preserving them in raw audit history!
3. `SystemEntry` (`"pi.system"`): `model: [SystemMessage]` carrying differential XML `sections` and `toolsAdded`/`toolsRemoved`.
4. `ToolResultEntry` (`"pi.tool-result"`): `model: [ToolResultMessage]`, `data: { diagnostics: ToolDiagnostic[] }`.
5. `ResetEntry` (`"pi.reset"`): `head: "self"`, starting a clean LLM context window (optionally carrying a handoff `UserMessage`) without deleting prior rows.
6. `CompactionEntry` (`"pi.compaction"`): `model: [UserMessage]` (`<summary>...</summary>`), `head: firstKept`, `data: { reason: "manual" | "threshold" | "overflow" }`.

Because entries are **never updated or deleted**, any historical slice `[minEntryId, maxEntryId]` (such as `RunSummary.first .. RunSummary.last` read by `afterRun` or an outbox hook) yields the exact same records even if a background compaction or reset occurred concurrently!

---

### Element 6: Storage (`types.ts:1372-1496`, `storage/memory.ts`, `storage/scan.ts`, `storage/indexeddb.ts`, `storage/sqlite/*`, `testing/storage-conformance.ts`)

1. **Minimal Transactional Persistence Contract (`packages/durable/src/types.ts:1372-1496`)**:
   - `Storage` exposes only `mintId()`, `commit(batches, receive, context)`, point lookups (`conversation`, `entry`, `task`, `submission`, `submissionByRequest`, `findDocument`, `document`), and 5 cursor-paginated ordered scans (`scanConversations`, `scanEntries`, `scanTasks`, `scanSubmissions`, `scanDocuments`, plus `findLatestHeadMarker`) using `scanStart()` / `nextCursor()` (`storage/scan.ts:15-40`).
   - **Multi-Batch Prefix Atomicity (`types.ts:1387-1391`, `testing/storage-conformance.ts:96-175`)**: `commit()` validates each batch against the state left by preceding batches in the same call (`checkGlobalIds`, `prepareDocumentActions`, `checkDocumentActions`, `resolveDocumentCopies` in `storage/memory.ts:757-852`). At the first Durable-level invariant refusal, earlier batches remain committed (`{ kind: "refused", stored: k, refused }`) and `receive(index, seq)` fires synchronously for `0 .. k-1` *before* `commit()` resolves; on a storage/IO failure, the entire SQLite transaction rolls back and rejects.
2. **Statement-Batched SQLite Engine (`packages/durable/src/storage/sqlite/{storage,commit,migrations}.ts`)**:
   - Schema v3 (`storage/sqlite/migrations.ts:11-145`) defines 8 `STRICT` tables (optionally namespaced via `options.prefix`, e.g., `pi_`): `durable_metadata`, `record_ids` (enforcing global ID uniqueness across all 5 entity kinds), `conversations`, `entries`, `tasks`, `submissions`, `documents`, and `document_revisions` (`PRIMARY KEY (document_id, seq)`).
   - `CommitState.read()` (`storage/sqlite/commit.ts:144-205`) pre-fetches all touched IDs, document versions, and live addresses using `json_each(?)` batch queries, validates all batches in memory **without SQLite savepoints** (so the exact same SQL runs on Cloudflare Durable Objects and `node:sqlite`), and `PendingWrites.flush()` (`commit.ts:415-484`) writes net multi-row `INSERT ... ON CONFLICT DO UPDATE` statements.
   - All parameterized `LIMIT` scans use `BOUND_LIMIT = "LIMIT +?"` (`packages/chord/src/sqlite/database.ts:49`) — the unary `+` prevents SQLite's query planner from expiring and recompiling cached `StatementSync` objects on different page sizes (saving 5–18 µs per query).
3. **Why `node:sqlite` (`wal/full`) Maps Cleanly onto Unit `<unit_root>/db/deerflow.db` (and the `NORMAL` PRAGMA Trap!)**:
   - `NodeSqliteDatabase` (`packages/chord/src/sqlite/node.ts:155-204`) wraps Node 24's built-in `DatabaseSync` in a `SerialOperationQueue` with an LRU-256 prepared-statement cache and `BEGIN IMMEDIATE ... COMMIT` transactions (plus `PRAGMA wal_checkpoint(TRUNCATE)` on `close()`).
   - **Critical Source Catch (`packages/chord/src/sqlite/node.ts:221-223`)**: `openNodeSqliteDatabase()` executes `PRAGMA journal_mode = WAL` followed by **`PRAGMA synchronous = NORMAL`** (`1`)! `deerflow-bot-host`'s `ProcessRuntime._verify_sqlite()` (`bot_host/units/runtime.py:287-294`) and `unit/items.py:require_durable()` (`unit/items.py:48-51`) fail closed unless every writer reports `wal/full` (`synchronous = 2`).
   - By opening `DatabaseSync("<unit_root>/db/deerflow.db", { timeout: 5000 })`, explicitly setting `PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA secure_delete = ON; PRAGMA foreign_keys = ON;`, wrapping in `new NodeSqliteDatabase(rawDb)`, and opening `SqliteStorage.open(sqliteDb, { prefix: "pi_" })`, `pi-durable`'s 8 `pi_*` tables co-exist cleanly in **one** `wal/full` SQLite file and **one** serialized `BEGIN IMMEDIATE` queue alongside `turns`, `memory_outbox` (`unit/ov_outbox.py`), `bot_unit_items`, and `bot_unit_item_requests` (`unit/items.py`)!

---

### Element 7: Hooks (`harness/define.ts:41-66`, `harness/types.ts:1164-1388`) vs DeerFlow 2.x `AgentMiddleware`

| Capability | DeerFlow 2.x `AgentMiddleware` (`unit/bot.py:322-415`) | `pi-durable` `hook()` + `wrapTool()` / `wrapSection()` |
| :--- | :--- | :--- |
| **Attachment Model** | Python class inheritance (`before_agent`, `wrap_model_call`, `awrap_model_call`, `wrap_tool_call`, `awrap_tool_call`) ordered by `MiddlewarePlacement`. | Typed task-keyed handlers `hook(GenerationTask \| ToolTask \| CompactionTask, handlers)` + pure functional `wrapTool` / `wrapSection` (`harness/define.ts:41-66`). |
| **State Mutation Rule** | Middleware mutates in-flight `request` / `state` dicts or raises `GraphBubbleUp` (`UnknownAudience`, `unit/bot.py:268`) to abort LangGraph execution. | **Read-only off-line `HookApi`** (`DocumentReader` + entries + first-writer-wins task `memo`; `harness/types.ts:1164-1182`). Hooks *cannot* mutate arbitrary session state mid-flight, making crashes during hooks 100% replay-safe! |
| **Tool Gating & Approval** | `Persona._denied()` returns synthetic error `ToolMessage` synchronously in Python (`unit/bot.py:397-409`). | `ToolHooks.beforeTool` (`types.ts:1324-1340`) rewrites `arguments`, returns `{ block: reason }`, or returns `{ sleep: GateSleep }` to **park the tool call to disk at zero RSS** awaiting an external `Signal`! |
| **Post-Tool / Post-Run Durable Work** | `TaskLifecycleContributor.on_task_stop` runs in-process Python callback (`_OUTBOX_RUNTIME.task_stopped`, `unit/bot.py:155-192`); if `SIGKILL` hits mid-callback before `COMMIT`, callback is lost. | `afterTools`, `onYield`, and `afterRun` return **`hookTask(TaskDef, input)`** (`types.ts:1214-1244`): child durable tasks created atomically inside `GenerationTask`, surviving `SIGKILL` and resuming across boots! `onRunEnd` (`types.ts:1249-1253`) provides non-blocking post-commit observation. |
| **Queue Policy on Failure** | External `Pump` (`pump.py:372`) retries `orphan_recovered` turns from `control.db`. | `HarnessSettings.afterFailedRun`: `"keep" \| "continue" \| "withdraw"` (`types.ts:1032-1040`) deterministically governs queued `InboxDoc` submissions. |

---

### Element 8: Registry & Extension (`harness/registry.ts`, `registry-reader.ts`, `harness/agent.ts`)

1. **Immutable Copy-on-Write `RegistrySnapshot` (`packages/durable/src/harness/registry.ts:11-93`)**:
   - `createRegistry()` seeds `BUILTIN_TASKS = [GenerationTask, ToolTask, CompactionTask]` (`registry.ts:8`), which can never be uninstalled or shadowed (`registry.ts:24`).
   - `registry.install(extension)` validates unique tool names and XML tag keys, replaces same-named extensions in place (preserving deterministic extension order!), constructs an immutable `RegistryState` snapshot, and notifies subscribers synchronously (`registry.ts:71-92`). `registryReader()` (`registry-reader.ts:15-33`) bridges reactive Chord plugin registries for live hot-reload.
2. **Name-Based Persistence vs Object-Reference Lock-In (`harness/agent.ts:255-391`)**:
   - Conversations **never** serialize code or extension schemas into SQLite; `AgentDoc` stores only plain string names (`extensions`, `tools`, `modelTools`, `model: { provider, modelId }`; `harness/types.ts:635-672`).
   - At the start of each task phase, `TaskScheduler` pins `runtime.registry` to one `RegistrySnapshot` and lazily resolves `Agent` (`resolveAgent()`, `agent.ts:255-336`), applying `wrapTool` (via `wrapComposite` enforcing that wrappers never forge parks) and `wrapSection`, then partitioning tools into `agent.tools` (offered to LLM), `agent.callable` (callable via `api.executeTool()`), and `agent.deferred` (searchable via `tool_search` and activated dynamically via `ToolControl.addTools`; `agent.ts:100-121, 297-302`).
   - If a crash leaves a persisted `TaskRecord` whose extension is temporarily uninstalled or whose `version` exceeds the installed code, `TaskScheduler.blockedReason()` (`scheduler.ts:705-718`) marks the node `blocked` (`"missing_task" | "task_too_old" | "migration_failed"`) in `TaskGraphView` (`task-graph.ts:183-201`) and automatically resumes it the instant `registry.install()` supplies a compatible definition!

---

### Element 9: `Document` (`documents.ts`, `chord/src/delta/tracker.ts`, `harness/{agent,inbox,live,provider,tool,usage}.ts`) — Why Missing `Document` Breaks the Entire Mental Model!

#### 1. Why Omitting `Document` Collapses the Architecture
In naive agent frameworks, every piece of state must choose between two bad homes:
- **Anti-Pattern A (Stuffing mutable state into the transcript / `Entry` log)**: Writing agent configuration changes, live streaming partials, inbox queue state, or scratchpad facts as transcript messages mutates or bloats the LLM context on every step — **destroying prefix prompt caching**, burning context tokens, and risking loss or distortion when `CompactionTask` summarizes history.
- **Anti-Pattern B (Unintegrated side tables)**: Storing state in ad-hoc external tables outside the Session transaction line loses **atomic commit coupling** with `Entry` and `Task` transitions, loses **conversation fork semantics** (`fork(atEntryId)`), loses **as-of historical time travel** (`snapshotAsOf`), and loses **incremental UI streaming watches** (`watchDoc` / `ConversationView.docs`).

`Document` (`packages/durable/src/documents.ts:39-83`) is `pi-durable`'s third foundational primitive alongside `Entry` and `Task`: **append-only history goes in `Entry`; durable execution steps go in `Task`; all mutable structured state goes in `Document`**.

#### 2. How `defineDoc` / `defineDocFamily` & Chord Delta Tracking Work in Source
1. **Four Orthogonal Axes of Semantics (`types.ts:44-90`, `documents.ts:39-83`)**:
   - **Cardinality**: Singleton `defineDoc<T>()` vs dynamically-keyed `defineDocFamily<T, Seed>({ family: true, initial(seed) })` (keys normalized via `.toWellFormed()` and checked for non-empty non-NUL identity in `documents.ts:127-128`).
   - **Ownership Scope (`DocumentSemantics`)**:
     - `scope: "session"`: One global singleton/family across the entire Bot Unit `Session`.
     - `scope: "conversation"`: Scoped to one `ConversationId`.
     - `scope: "task"`: Scoped to one `TaskId` — **automatically retired by `Transaction` in the exact commit that transitions its owning `Task` to `terminal`** (`session/session.ts:242-246`, `transaction.ts`)!
   - **History Retention & Fork Policy** (for `conversation` documents):
     - `history: "latest"` (`fork: "initial" | "current"`): Retains only the newest base + subsequent deltas; writing a new `"base"` or retiring the incarnation **deletes all prior `document_revisions` rows** (`storage/sqlite/commit.ts:402, 410, 471-475`), bounding SQLite disk size to O(current state)!
     - `history: "rewindable"` (`fork: "asOf" | "current" | "initial"`): Retains historical `document_revisions` keyed by commit `Seq`, enabling `session.snapshotAsOf(token, convId, entryId, ctx)` (`session/session.ts:751-784`) to look up `entry.commitSeq` and replay deltas from the nearest preceding `"base"`!
   - **Schema Evolution & Bounded Delta Replay**:
     - `version` (positive integer) + `migrate?(value, fromVersion)`: Materialized lazily on load (`documents.ts:199-212`); a version bump forces the next write to emit a `"base"` (`storage/sqlite/commit.ts:311-312`).
     - `checkpointWhen(value, ops, { deltasSinceBase })`: Mandatory policy predicate deciding when a mutation writes a full `"base"` JSON snapshot versus a compact `"delta"` `Op[]` array.
2. **Zero-Clone Copy-on-Write Proxy Mutation (`packages/chord/src/delta/tracker.ts:154-790`)**:
   - Each cached `LoadedDocument` holds a Chord `Tracker<JsonObject>` (`track(initial)` in `tracker.ts:340`).
   - Calling `await tx.doc(Token, ...)` invokes `tracker.beginChange()` (`transaction.ts:721`), returning a `Draft<T>` ES `Proxy` backed by lazy `OverlayNode`s (`tracker.ts:407-512`) — including treap piece-trees for array splices (`ArrayOverlay`, `tracker.ts:55-68`) and O(chunk) string concatenation via `appendText()` (`tracker.ts:352-369`).
   - At transaction settlement, `change.prepare()` diffs only dirty overlay nodes to emit compact JSON delta `Op` tuples (`"s"` set, `"d"` delete, `"p"` array splice, `"m"` permutation, `"a"` text append, `"r"` root replace), pre-materializes the immutable next revision, and at publication `tracker.adopt(prepared)` performs an **infallible O(1) pointer swap** (`this.#value = prepared.value`, `tracker.ts:288-291`) while invalidating any competing open drafts in O(1)!

#### 3. Source Proof: All 6 Built-In `pi.*` Documents and Their `checkpointWhen` Invariants

| Built-In Token | `kind` & `version` | Scope / History / Fork | `checkpointWhen` Policy (from source) | Architectural Role & Why It Cannot Be an `Entry` |
| :--- | :--- | :--- | :--- | :--- |
| **`AgentDoc`** (`harness/agent.ts:47-55`) | `"pi.agent"` v1 | `conversation` / `rewindable` / `fork: "asOf"` | `() => true` (every config edit stores a clean base) | Holds mutable `model`, `thinkingLevel`, `extensions`, `tools`, `modelTools`, `instructions`, `cwd`, `maxTurns`, `compaction`. Because it is `rewindable` + `fork: "asOf"`, forking a conversation at entry #42 inherits the exact toolset and instructions active at entry #42! |
| **`InboxDoc`** (`harness/inbox.ts:42-50`) | `"pi.inbox"` v1 | `conversation` / `latest` / `fork: "initial"` | `(v) => v.items.length === 0` | Queues mid-run `steer`, `followUp`, and `write` submissions. Emits deltas while items queue; the moment `applyBoundary()` drains the queue to `[]`, `checkpointWhen` returns `true`, writing a 12-byte `{"items":[]}` base and purging all prior queue deltas from SQLite! |
| **`LiveDoc`** (`harness/live.ts:227-271`) | `"pi.live"` v4 (has `migrate` v1->v4) | `conversation` / `latest` / `fork: "initial"` | `v.generation === undefined && !toolsRunning && !nestedRunning` | Holds `run` lock, throttled streaming `generation.message` partials, `tools` / `nestedTools` live stdout slots, `compactions`, and `runFailure`. Paired with `PROGRESS_COMMIT` (`deferred` 1,000 ms), 100 ms token/stdout deltas stream to UIs with **zero per-chunk SQLite fsyncs**, then collapse to a tiny `{}` base the instant the round finishes! |
| **`ProviderDoc`** (`harness/provider.ts:12-20`) | `"pi.provider"` v1 | `conversation` / `latest` / `fork: "initial"` | `() => true` | Persists a stable UUIDv7 `sessionId` across restarts/compactions for upstream LLM prompt-cache affinity. `fork: "initial"` mints a **new** UUIDv7 on every fork so branched conversations never collide in provider caches! |
| **`NestedCallDoc`** (`harness/tool.ts:147-156`) | `"pi.tool.nested-call"` v1 (`family: true`) | `task` / *(n/a)* / *(n/a)* | `() => false` (retires with parent task) | Task-scoped family keyed by nested call `key`, storing `{ taskId, result }` for `api.executeTool()` / codemode scripts. Keeps up to 1 MiB `bash`/image outputs out of `LiveDoc` and out of the LLM `Entry` log, and **auto-retires & purges its SQLite revisions** when the parent `ToolTask` completes! |
| **`UsageDoc`** (`harness/usage.ts:18-26`) | `"pi.usage"` v1 | `conversation` / `latest` / `fork: "initial"` | `() => true` | Monotonic spend ledger (`models["provider/id"]`, `tools["name"]`) updated atomically with every response/compaction, surviving `ResetEntry` and compaction truncation. |

#### 4. Mapping DeerFlow Bot State Cleanly onto `defineDoc` (+ Co-Located `wal/full` SQLite)
- **Bot Working Memory (`NotebookDoc`)**:
  - Defined via `defineDoc<{ facts: NotebookFact[] }>({ kind: "bot.notebook", version: 1, scope: "session", initial: () => ({ facts: [] }), checkpointWhen: (_v, _ops, info) => info.deltasSinceBase >= 16 })`.
  - **Why this is cleaner than 2.x in-process `DeerMem`**: `memory_add` mutates `tx.doc(NotebookDoc)` atomically inside `ToolTask`'s `api.commit()` (enforcing `"Duplicate fact"` idempotency in-transaction), `memory_search` and `GET /api/memory` read `harness.snapshot(NotebookDoc, ctx)` in O(1) from Session cache, and owner conversations can optionally project top facts via a `<notebook>` XML `section` (which `planSystemEntry` only re-sends when facts actually change!). External `ext-*` conversations simply select `externalExtension` (which omits `memory_add`, `memory_search`, and any `<notebook>` section), giving structural zero-leakage isolation!
- **Thread Registry (`ThreadsDoc`)**:
  - `defineDoc<{ byThreadId: Record<string, { conversationId: ConversationId; audience: "owner" | "external" }> }>` maps DeerFlow string thread IDs (`bot-heron`, `ext-visitor-1`) onto branded numeric `ConversationId`s inside a single atomic creation commit.
- **Co-Located `Items` & Two-Tier `memory_outbox`**:
  - While `Items` and `memory_outbox` *could* be modeled as `defineDocFamily`, keeping `bot_unit_items` / `bot_unit_item_requests` (`unit/items.py`) and `turns` / `memory_outbox` (`unit/ov_outbox.py`) as co-located SQL tables in the **same** `<unit_root>/db/deerflow.db` (`NodeSqliteDatabase`) preserves 100% SQL-level compatibility with Host offline deletion utilities (`ov_outbox.purge_unit_outbox_files(unit_root, unit_scope)`, `unit/ov_outbox.py:527-558`) while committing atomically under the exact same `wal/full` journal!

---

## Part III: DeerFlow 2.x (LangGraph) vs `pi-durable` 1.12.0 Head-to-Head Matrix & Anti-Lock-In `BotRuntime` Boundary

### 1. Head-to-Head Architectural Comparison Matrix

| Dimension | DeerFlow 2.x Python Unit (FastAPI + LangGraph) | TypeScript Sidecar (`@earendil-works/pi-durable@1.12.0`) | Architectural Impact for DeerFlow Bots |
| :--- | :--- | :--- | :--- |
| **Core Execution Model** | Directed cyclic `StateGraph` + `AgentMiddleware` chain on Python `asyncio` + threadpools. | Single-line transactional `Session` + group-commit `Writer` + phase-checkpointed `TaskScheduler` (`pi.generation`, `pi.tool`, `pi.compaction`). | `pi-durable` eliminates multi-engine state drift (1 `Session` mutation line vs 4 separate SQLAlchemy/aiosqlite engines in 2.x). |
| **SQLite Connections per Unit** | **4+ pools/connections** (`application` async engine, `checkpointer` aiosqlite, `store` aiosqlite, `sync-0` agent store, plus `UnitOutboxStore`; `unit/bot.py:446-465`). | **1 `DatabaseSync` connection** (`NodeSqliteDatabase` serialized `BEGIN IMMEDIATE` queue) serving `pi_*`, `turns`, `memory_outbox`, and `bot_unit_items`. | Zero intra-unit `SQLITE_BUSY` contention; single WAL file descriptor; atomic cross-table commits. |
| **Intra-Run Crash Granularity (`K2 SIGKILL`)** | LangGraph checkpoints graph supersteps, **but** `bot-unit` marks interrupted runs `error/orphan_recovered` (`drills/crash.py:43`), causing `Pump` to re-run the entire turn on `attempt=2`. | `ToolTask` commits `{ phase: "execute", arguments, replay }` *before* side effects (`tool.ts:404`). Native `Harness.resume()` re-runs `replay: "safe"` tools and halts `replay: "unsafe"` tools without re-executing! | Under unmodified `Pump` (`attempt=2` new Run), external fences (`sentinel` `Idempotency-Key`, `NotebookDoc` dedup) protect both; natively, `pi-durable` prevents unsafe tool replay *inside* the interrupted run itself. |
| **Mutable State vs LLM Transcript** | LangGraph state & `SystemMessage` blocks reconstructed per model call via `Persona._prepare()` (`unit/bot.py:338-348`). | Strictly separated: immutable `Entry` log vs Chord delta-tracked `Document`s (`AgentDoc`, `LiveDoc`, `InboxDoc`, `NotebookDoc`) + differential `planSystemEntry()`. | `pi-durable` preserves byte-exact prompt prefixes across turns and streaming updates, maximizing provider prompt-cache hit rates. |
| **Streaming Progress Durability Cost** | In-memory SSE stream; partial state lost on crash unless superstep completes. | `LiveDoc` + `PROGRESS_COMMIT` (`deferred`, `persistWithinMs: 1000ms`) batches 100 ms chunks in RAM and folds them into the next phase commit. | Live UI observability with zero per-token `fsync` amplification. |
| **Process Memory (`RSS MiB`) & Boot Time** | Heavy Python import graph (`fastapi`, `uvicorn`, `sqlalchemy`, `langchain*`, `langgraph`, `pydantic`). | Node 24 native strip-types + `node:sqlite` + lazy `pi-ai` adapters (`lazyApi`). *(Measured empirically in `@bench-auditor`'s 6-metric report.)* | Determines multi-tenant Bot packing density per host node and pause-to-wake cold-start latency. |
| **Zero-Process Waiting / Human-in-the-Loop** | Requires Host-level `wait` / `alarm` rules (`host.py:675-685`); unit process cannot park mid-tool and resume in-place after `pause()`. | First-class `ToolPark` (`sleep` on `SignalKey` / `until`, or `wait` on child tasks) + `Harness.wake()` (`{ active: false, at }`) — process exits to `0 MiB` mid-tool and resumes `execute()` with `api.checkpoint`! | Future unlock for long-running multi-step Bot workflows (CI gates, human approvals) without holding idle container RAM. |
| **External Conversation (`ext-*`) Isolation** | `AudienceGuard` (`GraphBubbleUp`) + `Persona` middleware stripping `SystemMessage`/tools + `define_external` DB write before every turn (`unit/bot.py:322-350, 516-540`). | Separate `ConversationId` configured with `AgentDoc` `{ extensions: [externalExtension], tools: [] }` — structurally incapable of resolving owner tools or `NotebookDoc`. | Defense-in-depth: both runtimes enforce unit-level isolation, backed by Host `ov_memory_proxy` returning HTTP `403` on any `ext-*` request. |
| **Upstream API & Schema Stability** | Owned in-house (`deerflow` monorepo `deerflow-extension-api@0.2.14`). | **Explicitly Experimental** (`packages/durable/README.md:3`); 4 breaking releases in Dec 2026 alone (`1.6.0`, `1.6.1`, `1.8.0`, `1.11.0`). | **High lock-in hazard if coupled directly to control plane** — necessitating the `BotRuntime` wire seam below! |

---

### 2. Why `@earendil-works/pi-durable` Is Marked Experimental (Evidence of Upstream Churn)

Inspecting `packages/durable/README.md:3` and `packages/durable/CHANGELOG.md:1-150` reveals rapid, unapologetic breaking evolution across minor/patch versions:
1. **`v1.6.0` (2026-11-20) — Forward/Backward SQLite Task Version Break**: Upgraded `pi.tool` to v4 and `pi.generation` to v3, changing `ToolRegistration.execute()` return signature to `Promise<ToolExecutionResult | ToolPark>` and removing `CodemodeNamespace` with no fallback (`CHANGELOG.md:123-138`).
2. **`v1.6.1` (2026-11-25) — Seven Simultaneous Tagged-Union & Method Breaks**: Renamed transactional `submit(tx, draft)` -> `admit(tx, draft)` and changed the wire shapes of `ToolPark`, `Wrap`, `onYield`, `beforeCompact`, `SignalState`, and `Storage.commit()`'s `CommitResult` (`CHANGELOG.md:99-115`).
3. **`v1.8.0` (2026-12-03) — SQLite Schema v3 Migration & `FileSystem.flushDir` Break**: Rewrote indexed SQLite columns from JSON string literals to plain text (requiring schema v3 table migration and rejecting lone surrogates) and added a mandatory `flushDir` method on custom `FileSystem` implementations (`CHANGELOG.md:68-78`).
4. **`v1.11.0` (2026-12-21) — `Conversation.abort()` Return Type Break**: Changed `abort()` from `Promise<void>` to `Promise<ConversationAbortResult>` (`{ withdrawn }`) (`CHANGELOG.md:27-32`).

**Architectural Consequence**: If DeerFlow Bots embedded `pi-durable` directly inside the Host control plane or exposed `pi-durable`'s internal `pi_*` SQLite tables / `TaskRecord` JSON shapes to the desk UI, IM ingress, Cloud S5 sandbox broker, or OpenViking memory service, every upstream `1.x` upgrade would risk breaking live customer Bots, invalidating snapshots, or stalling incident recovery.

---

### 3. The Anti-Lock-In `BotRuntime` Wire Boundary: 100% Control-Plane Isolation

`deerflow-bot-host` avoids SDK lock-in completely because **the Bot Unit is treated as an untrusted, disposable, single-tenant OS process (or container) behind three narrow, language-agnostic seams**:

```mermaid
flowchart LR
    subgraph ControlPlane["Unmodified deerflow-bot-host Control Plane (Python)"]
        Ledger["Control Ledger (control.db)<br/>Mail Queue, Epochs, Grants, Cron"]
        Pump["Pump & consumer.py<br/>Turn Delivery, Orphan Retry, Idle Timer"]
        S5["vefaas_cells.py (Cloud S5 Broker)<br/>6-Step Delete, 409 writer_fenced, Mirror"]
        OV["ov_memory_proxy.py (OV Broker)<br/>:1933 Batch/Recall, ext-* 403, Tombstones"]
        Sent["sentinel.py & model_proxy.py<br/>Idempotency-Key Fence & LLM Key Isolation"]
    end

    subgraph Seam["Anti-Lock-In BotRuntime Wire Contract (bot_unit_wire_contract.json)"]
        FS["1. Filesystem & POSIX Lock Seam<br/>.writer flock | .permit | .generation | db/deerflow.db (wal/full)"]
        HTTP["2. Unit HTTP Seam (x-boot / control)<br/>/health* | /api/v1/auth/* | /api/bot-unit/* | /api/lifecycle/* | /api/threads/*/runs*"]
        CAP["3. Per-Boot Revocable Capability Keys<br/>MODEL_KEY | WRITE_KEY | CELL_KEY | MEMORY_KEY (SHUT_RDWR)"]
    end

    subgraph Runtimes["Swappable Per-Bot Unit Runtimes (Zero Raw Secrets)"]
        PyUnit["ProcessRuntime / VeFaaSCellRuntime<br/>DeerFlow 2.x Python (FastAPI + LangGraph)"]
        TsUnit["PiDurableRuntime / PiDurableVeFaaSRuntime<br/>Node 24 TS (@earendil-works/pi-durable 1.12.0)"]
    end

    Ledger <--> Pump
    Pump --> FS
    Pump <--> HTTP
    PyUnit <--> FS
    TsUnit <--> FS
    HTTP <--> PyUnit
    HTTP <--> TsUnit
    PyUnit --> CAP
    TsUnit --> CAP
    CAP --> S5
    CAP --> OV
    CAP --> Sent
```

#### Why This Boundary Guarantees Zero Regressions Across Runtime Churn
1. **100% of Governance & Secrets Stay in the Host**: Neither Python 2.x nor TS `pi-durable` ever touches `control.db`, `ov_memory.db`, `vefaas_quarantine.json`, cloud IAM AK/SKs, `BOT_OV_API_KEY`, `BOT_MODEL_API_KEY`, or external grant tokens. An arbitrary bug or breaking change inside `pi-durable` cannot leak credentials, forge cross-tenant OpenViking sessions (`ov_memory_proxy` derives `(unit_scope, owner_user_id, session_id)` server-side from `MEMORY_KEY`), or escape its unit-scoped veFaaS sandbox (`vefaas_cells` prefixes `scoped_sandbox_id(unit_scope, req_id)` server-side from `CELL_KEY`).
2. **S3 4-Key Drain & Fail-Closed S5 × OV Deletion Are Runtime-Independent**: The timestamped fencing sequence verified in `tests/test_joint_s5_ov_fencing.py` (`begin_drain 503 -> revoke WRITE_KEY -> finish runs/mirror -> revoke CELL_KEY & KillSandbox & DescribeSandbox_absent -> flush memory_outbox to :1933 -> unit SIGTERM exit -> revoke MEMORY_KEY & MODEL_KEY with SHUT_RDWR -> release .lock`) is orchestrated **entirely by `ProcessRuntime` / `VeFaaSCellRuntime` and `Pump`**. Any unit runtime implementing `/api/lifecycle/{drain,wait-drained}` and `/api/bot-unit/drain` inherits the full Cloud S5 + OpenViking safety proof automatically.
3. **Canonical State Outlives Any SDK Schema Break**:
   - **Chat history & delivery receipts** live in Host `control.db`.
   - **Long-term cross-session memory** is flushed out of the unit via `memory_outbox` into OpenViking (`:1933`) under deterministic `df_<48-hex>` session IDs.
   - **User workspace files** live on POSIX disk under `<unit_root>/home/users/owner/threads/<thread>/user-data/workspace` (mirrored from veFaaS on drain).
   - **Structured `Items`** live in plain SQL table `bot_unit_items` inside `db/deerflow.db`.
   Therefore, even if an experimental `pi-durable` upgrade changed its internal `pi_*` tables incompatibly, **zero user files, zero chat receipts, zero `Items`, and zero OpenViking long-term memories are lost** — only in-flight internal `pi_*` scratch checkpoints would need migration or reset!
4. **Explicit Accounting of Non-Portable In-Process Constructs (Metric 6 Guidance)**:
   - Everything on the `bot_unit_wire_contract.json` wire (`consumer.py`, `Items`, `/api/bot-unit/sqlite`, `/api/bot-unit/health`, `model_proxy`, `sentinel`, `vefaas_cells`, `ov_memory_proxy`, `ext-*` isolation, S3 drain, `K0–K3` recovery, desk operations) ports **100% transparently**.
   - What does **not** port automatically across runtimes are **in-process Python extensions** written against `deerflow-extension-api` (`AgentMiddleware` subclasses, LangChain Python `@tool` functions, in-process SQLAlchemy hooks). Because `Host` selects the `BotRuntime` class per backend/Bot (`process` / `vefaas_cells` vs `pi_durable` / `pi_durable_vefaas`), DeerFlow can retain Python 2.x units for Bots requiring legacy in-process Python plugins while deploying lightweight TS `pi-durable` units for high-density, low-RSS, tool-checkpointed Bot workloads.
