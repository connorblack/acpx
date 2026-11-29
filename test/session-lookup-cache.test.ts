import assert from "node:assert/strict";
import fs from "node:fs/promises";
import path from "node:path";
import test, { type TestContext } from "node:test";
import { sessionBaseDir } from "../src/session/event-log.js";
import { findSession, pruneSessions, writeSessionRecord } from "../src/session/persistence.js";
import { lookupFilePath } from "../src/session/persistence/discovery.js";
import type { SessionRecord } from "../src/types.js";
import { makeSessionRecord, sessionFilePath, withTempHome } from "./runtime-test-helpers.js";

const AGENT = "agent-a";

async function withNamedRecords(
  run: (home: string, records: SessionRecord[]) => Promise<void>,
): Promise<void> {
  await withTempHome("acpx-lookup-cache-", async (home) => {
    const cwd = path.join(home, "repo");
    const records = ["first", "second", "third"].map((id) =>
      makeSessionRecord({
        acpxRecordId: id,
        acpSessionId: `native-${id}`,
        agentCommand: AGENT,
        cwd,
        messages: [{ User: { id: `message-${id}`, content: [{ Text: id.repeat(1000) }] } }],
      }),
    );
    for (const record of records) {
      await writeSessionRecord(record);
    }
    await run(home, records);
  });
}

function countRecordOpens(t: TestContext): () => number {
  const sessions = sessionBaseDir() + path.sep;
  let opens = 0;
  const open = fs.open.bind(fs);
  t.mock.method(fs, "open", (file: Parameters<typeof fs.open>[0], ...rest: unknown[]) => {
    const name = String(file);
    if (name.startsWith(sessions) && !name.slice(sessions.length).includes(path.sep)) {
      opens += 1;
    }
    return (open as (...args: unknown[]) => ReturnType<typeof fs.open>)(file, ...rest);
  });
  return () => opens;
}

test("a name lookup after a scan parses only the record it returns", async (t) => {
  await withNamedRecords(async (_home, [first, second]) => {
    assert.equal((await findSession({ ...first, name: first.name }))?.acpxRecordId, "first");
    const opens = countRecordOpens(t);
    assert.equal((await findSession({ ...second, name: second.name }))?.acpxRecordId, "second");
    assert.equal(opens(), 1);
  });
});

test("a lookup misses no record an older writer rewrote in place", async () => {
  await withNamedRecords(async (home, [first]) => {
    await findSession({ ...first, name: first.name });
    const file = sessionFilePath(home, first.acpxRecordId);
    const persisted = JSON.parse(await fs.readFile(file, "utf8")) as Record<string, unknown>;
    await fs.writeFile(file, JSON.stringify({ ...persisted, name: "renamed" }));
    assert.equal(await findSession({ ...first, name: "first" }), undefined);
    assert.equal((await findSession({ ...first, name: "renamed" }))?.acpxRecordId, "first");
  });
});

test("prune removes a record's lookup entry with the record", async () => {
  await withNamedRecords(async (_home, [first]) => {
    first.closed = true;
    await writeSessionRecord(first);
    await findSession({ ...first, name: first.name, includeClosed: true });
    const entry = lookupFilePath(sessionBaseDir(), "first.json");
    assert.ok(await fs.stat(entry));
    assert.deepEqual(
      (await pruneSessions()).pruned.map((record) => record.acpxRecordId),
      ["first"],
    );
    await assert.rejects(fs.stat(entry), { code: "ENOENT" });
  });
});

test("a read-only lookup writes no lookup entries", async () => {
  await withNamedRecords(async (_home, [first]) => {
    const found = await findSession({ ...first, name: first.name, readOnly: true });
    assert.equal(found?.acpxRecordId, "first");
    await assert.rejects(fs.stat(path.dirname(lookupFilePath(sessionBaseDir(), "first.json"))), {
      code: "ENOENT",
    });
  });
});

test("a lookup retries when the selected record changes before loading", async (t) => {
  await withNamedRecords(async (home, [first]) => {
    assert.equal((await findSession(first))?.name, "first");
    const recordPath = sessionFilePath(home, first.acpxRecordId);
    const open = fs.open.bind(fs);
    let rewritten = false;
    t.mock.method(fs, "open", async (file: Parameters<typeof fs.open>[0], ...rest: unknown[]) => {
      if (String(file) === recordPath && !rewritten) {
        rewritten = true;
        await writeSessionRecord({ ...first, name: "renamed" });
      }
      return await (open as (...args: unknown[]) => ReturnType<typeof fs.open>)(file, ...rest);
    });
    assert.equal(await findSession(first), undefined);
    assert.equal((await findSession({ ...first, name: "renamed" }))?.acpxRecordId, "first");
  });
});

test("a prune dry run writes no lookup entries", async () => {
  await withNamedRecords(async (_home, [first]) => {
    first.closed = true;
    await writeSessionRecord(first);
    const lookupDir = path.dirname(lookupFilePath(sessionBaseDir(), "first.json"));
    await assert.rejects(fs.stat(lookupDir), { code: "ENOENT" });
    assert.deepEqual(
      (await pruneSessions({ dryRun: true })).pruned.map((record) => record.acpxRecordId),
      ["first"],
    );
    await assert.rejects(fs.stat(lookupDir), { code: "ENOENT" });
  });
});
