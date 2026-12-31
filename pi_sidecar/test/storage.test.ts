/**
 * Official `@earendil-works/pi-durable/testing` storage conformance suite +
 * co-located `wal/full` durability, `memory_outbox`, and `bot_unit_items` tests.
 */

import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { describe, test } from "node:test";
import { fileURLToPath } from "node:url";

import {
	createStorageConformance,
	type StorageConformanceAssertions,
} from "@earendil-works/pi-durable/testing";

import {
	canonicalPeerId,
	ItemRefusedError,
	openUnitSqliteBundle,
	sequenceDigest,
	sessionId,
} from "../src/sqlite_storage.ts";

function partialDeepMatch(actual: unknown, expected: unknown): boolean {
	if (Object.is(actual, expected)) return true;
	if (expected === null || typeof expected !== "object") return false;
	if (actual === null || typeof actual !== "object") return false;
	if (Array.isArray(expected)) {
		if (!Array.isArray(actual) || actual.length < expected.length) return false;
		return expected.every((item, index) => partialDeepMatch(actual[index], item));
	}
	const actObj = actual as Record<string, unknown>;
	const expObj = expected as Record<string, unknown>;
	for (const key of Object.keys(expObj)) {
		if (!(key in actObj)) return false;
		if (!partialDeepMatch(actObj[key], expObj[key])) return false;
	}
	return true;
}

const nodeAssertions: StorageConformanceAssertions = {
	ok(value, message) {
		assert.ok(value, message);
	},
	strictEqual(actual, expected) {
		assert.strictEqual(actual, expected);
	},
	deepEqual(actual, expected) {
		assert.deepStrictEqual(actual, expected);
	},
	partialDeepEqual(actual, expected) {
		assert.ok(
			partialDeepMatch(actual, expected),
			`Expected ${JSON.stringify(actual)} to partially match ${JSON.stringify(expected)}`,
		);
	},
	greaterThan(actual, expected) {
		assert.ok(actual > expected, `Expected ${actual} > ${expected}`);
	},
	async rejects(operation, messageIncludes) {
		await assert.rejects(async () => operation, (err: unknown) => {
			const text = err instanceof Error ? err.message : String(err);
			assert.ok(
				text.includes(messageIncludes),
				`Expected error ${JSON.stringify(text)} to include ${JSON.stringify(messageIncludes)}`,
			);
			return true;
		});
	},
};

describe("pi-durable Storage Conformance on wal/full node:sqlite (co-located deerflow.db)", () => {
	const cases = createStorageConformance({
		assertions: nodeAssertions,
		async withStorage(runCase) {
			const dir = mkdtempSync(join(tmpdir(), "pi-durable-sqlite-conf-"));
			const dbPath = join(dir, "db", "deerflow.db");
			const bundle = await openUnitSqliteBundle({
				path: dbPath,
				prefix: "pi_",
				synchronous: "FULL",
				initSidecarTables: true,
			});
			try {
				assert.deepStrictEqual(bundle.inspectSqliteLevels(), {
					application: "wal/full",
					checkpointer: "wal/full",
					store: "wal/full",
					"sync-0": "wal/full",
				});
				await runCase(bundle.storage);
			} finally {
				await bundle.close();
				rmSync(dir, { recursive: true, force: true });
			}
		},
	});

	for (const conformanceCase of cases) {
		test(conformanceCase.name, async () => {
			await conformanceCase.run();
		});
	}
});

describe("Live PRAGMA durability & co-located memory_outbox + bot_unit_items", () => {
	test("queries live PRAGMA journal_mode and synchronous (negative control reports wal/normal honestly)", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-durable-pragma-"));
		try {
			const fullBundle = await openUnitSqliteBundle({
				path: join(dir, "full", "deerflow.db"),
				synchronous: "FULL",
			});
			assert.equal(fullBundle.durabilityMode(), "wal/full");
			await fullBundle.close();

			const normalBundle = await openUnitSqliteBundle({
				path: join(dir, "normal", "deerflow.db"),
				synchronous: "NORMAL",
			});
			assert.equal(normalBundle.durabilityMode(), "wal/normal");
			assert.deepStrictEqual(normalBundle.inspectSqliteLevels(), {
				application: "wal/normal",
				checkpointer: "wal/normal",
				store: "wal/normal",
				"sync-0": "wal/normal",
			});

			// Items store must refuse writes with HTTP 503 when synchronous != FULL!
			await assert.rejects(
				() =>
					normalBundle.items.apply({
						key: "k1",
						action: "create",
						title: "Should fail on wal/normal",
					}),
				(err: unknown) => err instanceof ItemRefusedError && err.status === 503,
			);
			await normalBundle.close();
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	test("matches Python shared_vectors.json byte-for-byte", () => {
		const vectorsPath = resolve(
			dirname(fileURLToPath(import.meta.url)),
			"../../tests/shared_vectors.json",
		);
		const vectors = JSON.parse(readFileSync(vectorsPath, "utf8")) as {
			canonical_peer_id: Array<{ agent_name: string | null; default_peer_id: string; expected: string }>;
			session_id: Array<{
				owner_user_id: string;
				peer_id: string;
				thread_id: string;
				tenant_id: string | null;
				expected: string;
			}>;
			sequence_digest: Array<{ signatures: string[]; expected: string }>;
		};

		for (const c of vectors.canonical_peer_id) {
			assert.equal(canonicalPeerId(c.agent_name, c.default_peer_id), c.expected);
		}
		for (const c of vectors.session_id) {
			assert.equal(sessionId(c.owner_user_id, c.peer_id, c.thread_id, c.tenant_id), c.expected);
		}
		for (const c of vectors.sequence_digest) {
			assert.equal(sequenceDigest(c.signatures), c.expected);
		}
	});

	test("commits owner turn + memory_outbox atomically, rolls back on crash before COMMIT, and rejects ext-*", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-durable-outbox-"));
		const bundle = await openUnitSqliteBundle({
			path: join(dir, "db", "deerflow.db"),
			synchronous: "FULL",
		});
		try {
			await assert.rejects(
				() =>
					bundle.outbox.commitTurnAndOutbox({
						unitScope: "heron",
						sessionId: "df_ext",
						peerId: "deerflow",
						threadId: "ext-room",
						turnId: "run-ext",
						requestId: "req-ext",
						replyText: "Heron: hi",
						messages: [{ id: "1", role: "user", content: "hi" }],
					}),
				/External conversation threads cannot write to memory_outbox/,
			);

			await assert.rejects(
				() =>
					bundle.outbox.commitTurnAndOutbox({
						unitScope: "heron",
						sessionId: sessionId("alice", "deerflow", "bot-heron"),
						peerId: "deerflow",
						threadId: "bot-heron",
						turnId: "run-rollback",
						requestId: "req-rollback",
						replyText: "Heron: aborted",
						messages: [{ id: "1", role: "user", content: "IM: hi" }],
						failBeforeCommit: true,
					}),
				/Simulated crash before SQLite COMMIT/,
			);
			assert.equal(bundle.outbox.metrics().outbox_committed, 0);

			const sid = sessionId("alice", "deerflow", "bot-heron");
			const committed = await bundle.outbox.commitTurnAndOutbox({
				unitScope: "heron",
				sessionId: sid,
				peerId: "deerflow",
				threadId: "bot-heron",
				turnId: "run-1",
				requestId: "req-1",
				replyText: "Heron: hello",
				messages: [
					{ id: "run-1:user", role: "user", content: "IM: hello" },
					{ id: "run-1:assistant", role: "assistant", content: "Heron: hello" },
				],
			});
			assert.equal(committed.inserted, true);
			assert.equal(bundle.outbox.metrics().outbox_committed, 1);
			assert.equal(bundle.outbox.metrics().pending, 1);

			const pending = bundle.outbox.pendingRows();
			assert.equal(pending.length, 1);
			await bundle.outbox.markFlushed(pending[0]!.outbox_id, "rcpt_test123");
			assert.deepStrictEqual(bundle.outbox.metrics(), {
				outbox_committed: 1,
				ov_flushed: 1,
				pending: 0,
				inflight: 0,
				failed: 0,
			});
		} finally {
			await bundle.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	test("enforces exact unit/items.py state transitions, idempotency keys, and prompt caps", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-durable-items-"));
		const bundle = await openUnitSqliteBundle({
			path: join(dir, "db", "deerflow.db"),
			synchronous: "FULL",
		});
		try {
			// Listing on empty DB returns [] without creating bot_unit_items table.
			assert.deepStrictEqual(bundle.items.listing(), []);
			const hasTableBefore = bundle.rawDb
				.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='bot_unit_items'")
				.get();
			assert.equal(hasTableBefore, undefined);

			const item1 = await bundle.items.apply({
				key: "create-1",
				action: "create",
				title: "Ship pi-durable sidecar",
			});
			assert.equal(item1.state, "planned");
			assert.equal(item1.revision, 1);

			// Exact replay with same key & payload returns first result without creating a second Item.
			const replay = await bundle.items.apply({
				key: "create-1",
				action: "create",
				title: "Ship pi-durable sidecar",
			});
			assert.deepStrictEqual(replay, item1);
			assert.equal(bundle.items.listing().length, 1);

			// Reusing key with different payload -> 409
			await assert.rejects(
				() => bundle.items.apply({ key: "create-1", action: "create", title: "Different" }),
				(e: unknown) => e instanceof ItemRefusedError && e.status === 409,
			);

			// planned -> done is illegal -> 409
			await assert.rejects(
				() =>
					bundle.items.apply({
						key: "illegal-done",
						action: "move",
						id: item1.id,
						revision: 1,
						state: "done",
					}),
				(e: unknown) => e instanceof ItemRefusedError && e.status === 409,
			);

			// planned -> in_progress -> needs_you (requires prompt) -> in_progress -> done
			const inProg = await bundle.items.apply({
				key: "move-1",
				action: "move",
				id: item1.id,
				revision: 1,
				state: "in_progress",
			});
			assert.equal(inProg.state, "in_progress");
			assert.equal(inProg.revision, 2);

			const needsYou = await bundle.items.apply({
				key: "move-2",
				action: "move",
				id: item1.id,
				revision: 2,
				state: "needs_you",
				prompt: "Approve rollout?",
			});
			assert.equal(needsYou.state, "needs_you");
			assert.equal(needsYou.prompt, "Approve rollout?");
			assert.equal(needsYou.revision, 3);

			const resumed = await bundle.items.apply({
				key: "move-3",
				action: "move",
				id: item1.id,
				revision: 3,
				state: "in_progress",
			});
			const done = await bundle.items.apply({
				key: "move-4",
				action: "move",
				id: item1.id,
				revision: resumed.revision,
				state: "done",
			});
			assert.equal(done.state, "done");
			assert.equal(done.prompt, null);
		} finally {
			await bundle.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});
});
