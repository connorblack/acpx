import type { BigIntStats } from "node:fs";
import fs from "node:fs/promises";
import path from "node:path";
import { assertPersistedKeyPolicy } from "../../persisted-key-policy.js";
import { writePrivateJsonFile } from "../../state-files.js";
import type { SessionRecord } from "../../types.js";
import { safeSessionId } from "../event-log.js";
import { parseSessionRecord } from "./parse.js";

const DISCOVERY_BATCH_SIZE = 4;
const LOOKUP_DIRECTORY = "lookup";
const LOOKUP_SCHEMA = "acpx.session-lookup.v1";

/** The record fields session selection filters and orders on. */
export type SessionLookup = Pick<
  SessionRecord,
  | "acpxRecordId"
  | "acpSessionId"
  | "agentCommand"
  | "cwd"
  | "name"
  | "closed"
  | "closedAt"
  | "lastUsedAt"
>;

export type SessionCandidate = SessionLookup & {
  /** Returns the record whose bytes produced these fields, or undefined once that file has changed. */
  load(): Promise<SessionRecord | undefined>;
};

export type ScanOptions = {
  /** Trust a lookup entry derived from the record file's current bytes instead of parsing the record. */
  cache: boolean;
  /** Write a lookup entry for each record this scan had to parse. */
  refresh: boolean;
};

type CanonicalRead = { record: SessionRecord | undefined; fingerprint: string };

type PersistedLookup = {
  acpx_record_id: string;
  acp_session_id: string;
  agent_command: string;
  cwd: string;
  name?: string;
  closed: boolean;
  closed_at?: string;
  last_used_at: string;
};

export function lookupFilePath(sessionDir: string, recordFile: string): string {
  return path.join(sessionDir, LOOKUP_DIRECTORY, recordFile);
}

/**
 * Yields one candidate per canonical record. A lookup entry stands in for a record only while it
 * names the device, inode, size and modification time of the record file it was parsed from, so a
 * rewrite by any writer, including one that predates lookup entries, forces a full parse.
 */
export async function* scanSessionCandidates(
  sessionDir: string,
  options: ScanOptions,
): AsyncGenerator<SessionCandidate> {
  const files = await listRecordFiles(sessionDir);
  for (let offset = 0; offset < files.length; offset += DISCOVERY_BATCH_SIZE) {
    const candidates = await Promise.all(
      files
        .slice(offset, offset + DISCOVERY_BATCH_SIZE)
        .map((file) => candidateFor(sessionDir, file, options)),
    );
    for (const candidate of candidates) {
      if (candidate) {
        yield candidate;
      }
    }
  }
}

/** Parses every canonical record. */
export async function* scanSessionRecords(sessionDir: string): AsyncGenerator<SessionRecord> {
  for await (const candidate of scanSessionCandidates(sessionDir, {
    cache: false,
    refresh: false,
  })) {
    const record = await candidate.load();
    if (record) {
      yield record;
    }
  }
}

async function listRecordFiles(sessionDir: string): Promise<string[]> {
  const entries = await fs.readdir(sessionDir, { withFileTypes: true }).catch((error: unknown) => {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") {
      return [];
    }
    throw error;
  });
  return entries
    .filter(
      (entry) => entry.isFile() && entry.name.endsWith(".json") && entry.name !== "index.json",
    )
    .map((entry) => entry.name)
    .toSorted();
}

async function candidateFor(
  sessionDir: string,
  file: string,
  options: ScanOptions,
): Promise<SessionCandidate | undefined> {
  const recordPath = path.join(sessionDir, file);
  if (options.cache) {
    const cached = await cachedCandidate(recordPath, lookupFilePath(sessionDir, file));
    if (cached !== undefined) {
      return cached ?? undefined;
    }
  }
  const read = await readCanonical(recordPath);
  if (!read) {
    return undefined;
  }
  if (options.refresh) {
    // A lookup entry only saves work; failing to write one must not fail the lookup.
    await writeLookup(lookupFilePath(sessionDir, file), read).catch(() => undefined);
  }
  const { record } = read;
  return record ? { ...lookupOf(record), load: () => Promise.resolve(record) } : undefined;
}

/** null: the record is gone or its current bytes are not a record; undefined: no valid entry. */
async function cachedCandidate(
  recordPath: string,
  lookupPath: string,
): Promise<SessionCandidate | null | undefined> {
  let fingerprint: string;
  try {
    fingerprint = fingerprintOf(await fs.stat(recordPath, { bigint: true }));
  } catch {
    return null;
  }
  const lookup = await readLookup(lookupPath, fingerprint);
  if (!lookup) {
    return lookup;
  }
  return { ...lookup, load: () => loadUnchanged(recordPath, fingerprint) };
}

async function loadUnchanged(
  recordPath: string,
  fingerprint: string,
): Promise<SessionRecord | undefined> {
  const read = await readCanonical(recordPath);
  return read?.fingerprint === fingerprint ? read.record : undefined;
}

async function readCanonical(recordPath: string): Promise<CanonicalRead | undefined> {
  let handle: fs.FileHandle;
  try {
    handle = await fs.open(recordPath, "r");
  } catch {
    // A concurrently removed record must not hide other matches.
    return undefined;
  }
  try {
    const fingerprint = fingerprintOf(await handle.stat({ bigint: true }));
    return { record: parseOwnedRecord(recordPath, await handle.readFile("utf8")), fingerprint };
  } catch {
    return undefined;
  } finally {
    await handle.close();
  }
}

function parseOwnedRecord(recordPath: string, payload: string): SessionRecord | undefined {
  try {
    const raw: unknown = JSON.parse(payload);
    const record = parseSessionRecord(raw);
    return record && path.basename(recordPath) === `${safeSessionId(record.acpxRecordId)}.json`
      ? record
      : undefined;
  } catch {
    // A corrupt record must not hide other matches.
    return undefined;
  }
}

function fingerprintOf(stat: BigIntStats): string {
  return `${stat.dev}:${stat.ino}:${stat.size}:${stat.mtimeNs}`;
}

function lookupOf(record: SessionRecord): SessionLookup {
  return {
    acpxRecordId: record.acpxRecordId,
    acpSessionId: record.acpSessionId,
    agentCommand: record.agentCommand,
    cwd: record.cwd,
    name: record.name,
    closed: record.closed,
    closedAt: record.closedAt,
    lastUsedAt: record.lastUsedAt,
  };
}

async function writeLookup(lookupPath: string, read: CanonicalRead): Promise<void> {
  const value = {
    schema: LOOKUP_SCHEMA,
    file_fingerprint: read.fingerprint,
    record: read.record ? persistedLookupOf(read.record) : null,
  };
  assertPersistedKeyPolicy(value);
  await writePrivateJsonFile(lookupPath, value);
}

function persistedLookupOf(record: SessionRecord): PersistedLookup {
  return {
    acpx_record_id: record.acpxRecordId,
    acp_session_id: record.acpSessionId,
    agent_command: record.agentCommand,
    cwd: record.cwd,
    name: record.name,
    closed: record.closed === true,
    closed_at: record.closedAt,
    last_used_at: record.lastUsedAt,
  };
}

/** null: the entry records that these bytes are not a record; undefined: no valid entry. */
async function readLookup(
  lookupPath: string,
  fingerprint: string,
): Promise<SessionLookup | null | undefined> {
  let entry: Record<string, unknown> | undefined;
  try {
    entry = asObject(JSON.parse(await fs.readFile(lookupPath, "utf8")) as unknown);
  } catch {
    return undefined;
  }
  if (entry?.schema !== LOOKUP_SCHEMA || entry.file_fingerprint !== fingerprint) {
    return undefined;
  }
  return entry.record === null ? null : lookupFromDisk(asObject(entry.record));
}

function lookupFromDisk(value: Record<string, unknown> | undefined): SessionLookup | undefined {
  if (!value || !isPersistedLookup(value)) {
    return undefined;
  }
  return {
    acpxRecordId: value.acpx_record_id,
    acpSessionId: value.acp_session_id,
    agentCommand: value.agent_command,
    cwd: value.cwd,
    name: value.name,
    closed: value.closed,
    closedAt: value.closed_at,
    lastUsedAt: value.last_used_at,
  };
}

function isPersistedLookup(value: Record<string, unknown>): value is PersistedLookup {
  const required = ["acpx_record_id", "acp_session_id", "agent_command", "cwd", "last_used_at"];
  return (
    required.every((key) => typeof value[key] === "string") &&
    typeof value.closed === "boolean" &&
    ["name", "closed_at"].every((key) => value[key] === undefined || typeof value[key] === "string")
  );
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}
