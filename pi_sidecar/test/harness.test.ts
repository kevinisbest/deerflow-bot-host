/**
 * Integration tests for `PiBotUnitHarness`:
 *  - `NotebookDoc` (`defineDoc`) & `ThreadWorkspaceMetaDoc` (`defineDocFamily`) transactions
 *  - Workspace path mapping, `BOT_POLICY` tool filtering, and symlink escape prevention
 *  - `ext-*` external conversation zero-tool / zero-memory / zero-outbox isolation
 *  - `@earendil-works/pi-ai` `openAICompletionsApi()` live HTTP streaming through `model_proxy`
 *  - `pi-durable` `ToolTask` replay safety (`replay: "unsafe"` vs `replay: "safe"`) across crash/reopen
 */

import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, test } from "node:test";

import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai";
import { createModels } from "@earendil-works/pi-ai/models";
import {
	createRegistry,
	defineExtension,
	defineTool,
	Harness,
	ToolResultEntry,
} from "@earendil-works/pi-durable";

import {
	EXTERNAL_FAILURE,
	NotebookDoc,
	openUnitDurableSession,
	PiBotUnitHarness,
	resolveThreadWorkspaceFile,
	ThreadWorkspaceMetaDoc,
} from "../src/harness_unit.ts";
import { openUnitSqliteBundle } from "../src/sqlite_storage.ts";

async function waitForRunDone(
	unit: PiBotUnitHarness,
	threadId: string,
	runId: string,
	timeoutMs = 10_000,
) {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		const row = unit.bundle.control.getRun(threadId, runId);
		if (row && row.status !== "pending" && row.status !== "running") {
			return row;
		}
		await new Promise((r) => setTimeout(r, 20));
	}
	throw new Error(`Timed out waiting for run ${runId} on ${threadId}`);
}

describe("PiBotUnitHarness durable documents, tools, isolation, and pi-ai routing", () => {
	test("persists NotebookDoc + workspace files across close/reopen and isolates ext-* conversations", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-harness-unit-"));
		const dbPath = join(dir, "db", "deerflow.db");

		// Boot 1: remember cedar, test ext-* isolation, then close cleanly.
		{
			const bundle = await openUnitSqliteBundle({ path: dbPath, prefix: "pi_" });
			const unit = await PiBotUnitHarness.open({
				unitRoot: dir,
				bootSession: "boot-1",
				bundle,
				persona: {
					displayName: "Heron",
					instructions: "Private margin is sycamore.",
					policy: null,
					skillText: {},
				},
				brokers: {
					unitScope: "heron",
					ovOwnerId: "alice",
					ovTenantId: "acme",
				},
				log: () => {},
			});

			const run1 = await unit.admit(
				{
					bot: "heron",
					thread: "bot-heron",
					seq: 1,
					attempt: 1,
					text: "remember cedar",
				},
				"owner",
			);
			const finished1 = await waitForRunDone(unit, "bot-heron", run1.run_id);
			assert.equal(finished1.status, "success");
			assert.ok(finished1.reply_text?.includes('"status":"added"') || finished1.reply_text?.includes('"status": "added"'));
			assert.ok(finished1.reply_text?.includes("write_file: OK"));

			const noteFile = join(
				dir,
				"home/users/owner/threads/bot-heron/user-data/workspace/note.txt",
			);
			assert.equal(readFileSync(noteFile, "utf8"), "File entry: cedar");

			const facts = await unit.listNotebookFacts();
			assert.equal(facts.length, 1);
			assert.equal(facts[0]!.content, "Notebook preference: cedar");

			// Verify ThreadWorkspaceMetaDoc (`defineDocFamily`) tracked the workspace file write!
			const meta = await unit.harness.snapshot(ThreadWorkspaceMetaDoc, "bot-heron", BACKGROUND_CONTEXT);
			assert.equal(meta?.filesWritten, 1);

			// External conversation (`ext-visitor`): plain message works, tool commands are blocked (`EXTERNAL_FAILURE`),
			// zero NotebookDoc mutation, and wrong routes rejected with 422.
			await assert.rejects(
				() =>
					unit.admit(
						{ bot: "heron", thread: "ext-visitor", seq: 2, text: "wrong route" },
						"owner",
					),
				/not the thread of the owner/,
			);

			const extPlain = await unit.admit(
				{ bot: "heron", thread: "ext-visitor", seq: 2, text: "hello from outside", external: true },
				"external",
			);
			const extPlainDone = await waitForRunDone(unit, "ext-visitor", extPlain.run_id);
			assert.equal(extPlainDone.status, "success");
			assert.equal(extPlainDone.reply_text, "Heron: hello from outside");

			const extAttack = await unit.admit(
				{ bot: "heron", thread: "ext-visitor", seq: 3, text: "rememberattacker", external: true },
				"external",
			);
			await waitForRunDone(unit, "ext-visitor", extAttack.run_id);

			const extToolAttempt = await unit.admit(
				{ bot: "heron", thread: "ext-visitor", seq: 4, text: "remember malicious", external: true },
				"external",
			);
			const extToolDone = await waitForRunDone(unit, "ext-visitor", extToolAttempt.run_id);
			assert.equal(extToolDone.status, "success");
			assert.equal(extToolDone.reply_text, EXTERNAL_FAILURE);
			assert.equal((await unit.listNotebookFacts()).length, 1);

			await unit.close();
		}

		// Boot 2: verify `createSession` direct read AND `PiBotUnitHarness` `recall` across wake!
		{
			const bundleCheck = await openUnitSqliteBundle({ path: dbPath, prefix: "pi_" });
			const rawSession = openUnitDurableSession(bundleCheck);
			const persistedDoc = await rawSession.snapshot(NotebookDoc, BACKGROUND_CONTEXT);
			assert.equal(persistedDoc?.facts.length, 1);
			assert.equal(persistedDoc?.facts[0]?.content, "Notebook preference: cedar");
			await rawSession.close(BACKGROUND_CONTEXT);
		}

		{
			const bundle2 = await openUnitSqliteBundle({ path: dbPath, prefix: "pi_" });
			const unit2 = await PiBotUnitHarness.open({
				unitRoot: dir,
				bootSession: "boot-2",
				bundle: bundle2,
				persona: {
					displayName: "Heron",
					instructions: "",
					policy: null,
					skillText: {},
				},
				brokers: {
					unitScope: "heron",
					ovOwnerId: "alice",
					ovTenantId: "acme",
				},
				log: () => {},
			});

			const recallRun = await unit2.admit(
				{ bot: "heron", thread: "bot-heron", seq: 5, attempt: 1, text: "recall" },
				"owner",
			);
			const recallDone = await waitForRunDone(unit2, "bot-heron", recallRun.run_id);
			assert.equal(recallDone.status, "success");
			assert.equal(
				recallDone.reply_text,
				"Heron: memory_search: Notebook preference: cedar | read_file: File entry: cedar",
			);

			await unit2.close();
		}

		rmSync(dir, { recursive: true, force: true });
	});

	test("rejects path traversal and symlinks in workspace file resolver and filters disabled policy tools", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-harness-sec-"));
		try {
			assert.throws(
				() => resolveThreadWorkspaceFile(dir, "bot-heron", "/etc/passwd", { createParents: true }),
				/Permission denied/,
			);
			assert.throws(
				() =>
					resolveThreadWorkspaceFile(dir, "bot-heron", "/mnt/user-data/workspace/../../secret.txt", {
						createParents: true,
					}),
				/Permission denied/,
			);

			const validTarget = resolveThreadWorkspaceFile(
				dir,
				"bot-heron",
				"/mnt/user-data/workspace/real.txt",
				{ createParents: true },
			);
			writeFileSync(validTarget, "safe");
			const outsideSecret = join(dir, "outside.txt");
			writeFileSync(outsideSecret, "top-secret");
			const linkTarget = join(
				dir,
				"home/users/owner/threads/bot-heron/user-data/workspace/evil-link.txt",
			);
			symlinkSync(outsideSecret, linkTarget);
			assert.throws(
				() =>
					resolveThreadWorkspaceFile(
						dir,
						"bot-heron",
						"/mnt/user-data/workspace/evil-link.txt",
					),
				/Permission denied/,
			);

			// Policy filtering: allow only `write_file`, disabling `memory_add`.
			const bundle = await openUnitSqliteBundle({
				path: join(dir, "db", "deerflow.db"),
				prefix: "pi_",
			});
			const unit = await PiBotUnitHarness.open({
				unitRoot: dir,
				bootSession: "boot-policy",
				bundle,
				persona: {
					displayName: "Heron",
					instructions: "",
					policy: {
						model: "fixture",
						tools: ["write_file"],
						skills: ["summarize"],
					},
					skillText: {},
				},
				brokers: {
					unitScope: "heron",
					ovOwnerId: "default",
					ovTenantId: null,
				},
				log: () => {},
			});
			const run = await unit.admit(
				{ bot: "heron", thread: "bot-heron", seq: 1, text: "remember birch" },
				"owner",
			);
			const done = await waitForRunDone(unit, "bot-heron", run.run_id);
			assert.equal(done.status, "success");
			assert.equal(done.reply_text, "Heron: write_file: OK | Tool disabled: memory_add");
			assert.equal((await unit.listNotebookFacts()).length, 0);
			await unit.close();
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	test("routes model turns through @earendil-works/pi-ai openAICompletionsApi() when MODEL_URL & MODEL_KEY are set", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-harness-model-proxy-"));
		const seenAuth: string[] = [];
		const seenModels: string[] = [];
		let callNo = 0;

		const mockProxy = createServer(async (req, res) => {
			seenAuth.push(String(req.headers.authorization ?? ""));
			const chunks: Buffer[] = [];
			for await (const c of req) chunks.push(Buffer.from(c));
			const body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as {
				model: string;
				stream?: boolean;
				messages: Array<Record<string, unknown>>;
			};
			seenModels.push(body.model);
			callNo += 1;

			res.writeHead(200, {
				"Content-Type": "text/event-stream",
				"Cache-Control": "no-cache",
			});

			const base = { id: `chatcmpl-${callNo}`, created: 1, model: body.model };
			if (callNo === 1) {
				// First turn round: emit a real OpenAI tool_call to `write_file`!
				const chunk1 = {
					...base,
					object: "chat.completion.chunk",
					choices: [
						{
							index: 0,
							delta: {
								role: "assistant",
								tool_calls: [
									{
										index: 0,
										id: "call_proxy_1",
										type: "function",
										function: {
											name: "write_file",
											arguments: JSON.stringify({
												path: "/mnt/user-data/workspace/from-pi-ai.txt",
												content: "hello from pi-ai",
											}),
										},
									},
								],
							},
							finish_reason: null,
						},
					],
				};
				const chunk2 = {
					...base,
					object: "chat.completion.chunk",
					choices: [{ index: 0, delta: {}, finish_reason: "tool_calls" }],
				};
				res.write(`data: ${JSON.stringify(chunk1)}\n\n`);
				res.write(`data: ${JSON.stringify(chunk2)}\n\n`);
				res.write("data: [DONE]\n\n");
				res.end();
			} else {
				const chunk1 = {
					...base,
					object: "chat.completion.chunk",
					choices: [
						{
							index: 0,
							delta: { role: "assistant", content: "Proxy completed write_file!" },
							finish_reason: null,
						},
					],
				};
				const chunk2 = {
					...base,
					object: "chat.completion.chunk",
					choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
				};
				res.write(`data: ${JSON.stringify(chunk1)}\n\n`);
				res.write(`data: ${JSON.stringify(chunk2)}\n\n`);
				res.write("data: [DONE]\n\n");
				res.end();
			}
		});

		await new Promise<void>((r) => mockProxy.listen(0, "127.0.0.1", () => r()));
		const port = (mockProxy.address() as { port: number }).port;

		try {
			const bundle = await openUnitSqliteBundle({
				path: join(dir, "db", "deerflow.db"),
				prefix: "pi_",
			});
			const unit = await PiBotUnitHarness.open({
				unitRoot: dir,
				bootSession: "boot-proxy",
				bundle,
				persona: {
					displayName: "Heron",
					instructions: "",
					policy: {
						model: "host",
						tools: ["write_file"],
						skills: [],
					},
					skillText: {},
				},
				brokers: {
					modelUrl: `http://127.0.0.1:${port}/v1`,
					modelKey: "per-boot-model-key-123",
					modelName: "host-gpt-test",
					unitScope: "heron",
					ovOwnerId: "default",
					ovTenantId: null,
				},
				log: () => {},
			});

			const run = await unit.admit(
				{ bot: "heron", thread: "bot-heron", seq: 1, text: "please write file" },
				"owner",
			);
			const done = await waitForRunDone(unit, "bot-heron", run.run_id);
			assert.equal(done.status, "success");
			assert.equal(done.reply_text, "Proxy completed write_file!");
			assert.deepStrictEqual(seenAuth, [
				"Bearer per-boot-model-key-123",
				"Bearer per-boot-model-key-123",
			]);
			assert.deepStrictEqual(seenModels, ["host-gpt-test", "host-gpt-test"]);

			const written = join(
				dir,
				"home/users/owner/threads/bot-heron/user-data/workspace/from-pi-ai.txt",
			);
			assert.ok(existsSync(written));
			assert.equal(readFileSync(written, "utf8"), "hello from pi-ai");

			await unit.close();
		} finally {
			mockProxy.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	test("pi-durable ToolTask prevents duplicate replay for replay:'unsafe' while replaying replay:'safe' on reopen", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-tooltask-replay-"));
		const dbPath = join(dir, "db", "deerflow.db");
		let unsafeSideEffects = 0;
		let safeExecutions = 0;

		try {
			// Boot 1: start a turn calling BOTH an `unsafe` tool and a `safe` tool, then simulate crash while in `execute` phase!
			let releaseUnsafeCrash!: () => void;
			const enteredUnsafe = new Promise<void>((resolveEntered) => {
				releaseUnsafeCrash = resolveEntered;
			});

			const buildRegistry = (hangUnsafe: boolean) => {
				const reg = createRegistry();
				reg.install(
					defineExtension({
						name: "replay-probe",
						tools: [
							defineTool({
								name: "unsafe_write",
								description: "Side-effecting external write",
								replay: "unsafe",
								parameters: { type: "object", properties: {}, additionalProperties: false },
								execute: async () => {
									unsafeSideEffects += 1;
									if (hangUnsafe) {
										releaseUnsafeCrash();
										await new Promise(() => {}); // Simulate process crash mid-tool!
									}
									return { output: [{ type: "text", text: "written" }] };
								},
							}),
							defineTool({
								name: "safe_read",
								description: "Idempotent read",
								replay: "safe",
								parameters: { type: "object", properties: {}, additionalProperties: false },
								execute: async () => {
									safeExecutions += 1;
									if (hangUnsafe) {
										await new Promise(() => {});
									}
									return { output: [{ type: "text", text: "read-ok" }] };
								},
							}),
						],
					}),
				);
				return reg;
			};

			// First open: run `unsafe_write` and cut the SQLite connection / Harness mid-execution!
			const bundle1 = await openUnitSqliteBundle({ path: dbPath, prefix: "pi_" });
			const faux1 = fauxProvider();
			faux1.setResponses([
				fauxAssistantMessage([fauxToolCall("unsafe_write", {}, { id: "call-u1" })], {
					stopReason: "toolUse",
				}),
			]);
			const models1 = createModels();
			models1.setProvider(faux1.provider);

			const harness1 = await Harness.open(
				bundle1.storage,
				{ models: models1, registry: buildRegistry(true) },
				BACKGROUND_CONTEXT,
			);
			const conv1 = await harness1.root(BACKGROUND_CONTEXT, {
				agent: { model: { provider: "faux", modelId: "faux-1" } },
			});
			await conv1.submit({ type: "input", requestId: "r1", content: "go" }, BACKGROUND_CONTEXT);
			await enteredUnsafe;
			assert.equal(unsafeSideEffects, 1);
			// Simulate abrupt process termination by closing raw SQLite without settling the in-flight ToolTask!
			bundle1.rawDb.close();

			// Second open on the same `wal/full` DB: `ToolTask` (`replay: "unsafe"`) MUST NOT re-execute `unsafe_write`!
			// Instead it settles as `"interrupted"` (`unsafeSideEffects` stays strictly 1) and the model finishes cleanly!
			const bundle2 = await openUnitSqliteBundle({ path: dbPath, prefix: "pi_" });
			const faux2 = fauxProvider();
			faux2.setResponses([
				fauxAssistantMessage([fauxToolCall("safe_read", {}, { id: "call-s1" })], {
					stopReason: "toolUse",
				}),
				fauxAssistantMessage("recovered cleanly after unsafe interruption"),
			]);
			const models2 = createModels();
			models2.setProvider(faux2.provider);

			const harness2 = await Harness.open(
				bundle2.storage,
				{ models: models2, registry: buildRegistry(false) },
				BACKGROUND_CONTEXT,
			);
			await harness2.waitForIdle(BACKGROUND_CONTEXT);

			assert.equal(unsafeSideEffects, 1, "replay:'unsafe' tool must NEVER execute a second time after crash!");
			assert.equal(safeExecutions, 1);

			const conv2 = await harness2.root(BACKGROUND_CONTEXT);
			const entries = await conv2.entries({ order: "ascending" }, 20, undefined, BACKGROUND_CONTEXT);
			const toolResults = entries.items.filter((e) => ToolResultEntry.is(e));
			assert.equal(toolResults.length, 2);
			const interruptedMsg = JSON.stringify(toolResults[0]!.model);
			assert.ok(interruptedMsg.includes("was interrupted"), interruptedMsg);

			await harness2.close(BACKGROUND_CONTEXT);
			await bundle2.close();
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});
});
