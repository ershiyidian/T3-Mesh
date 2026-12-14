// @effect-diagnostics nodeBuiltinImport:off globalDate:off globalTimers:off
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { StringCodec } from "nats";
import { getActiveNatsRuntime, getNatsMeshStatus, onNatsMeshReady } from "./NatsMeshPlane.ts";

const sc = StringCodec();
const LEASE_LOOKUP_FAILED = Symbol("LEASE_LOOKUP_FAILED");

export const ThreadOwnershipLeasePayload = Schema.Struct({
  threadId: Schema.optional(Schema.String),
  ownerEnvironmentId: Schema.String,
  ownerEpoch: Schema.Number,
});
export type ThreadOwnershipLeasePayload = typeof ThreadOwnershipLeasePayload.Type;

export const ThreadOwnershipLeaseJson = Schema.fromJsonString(ThreadOwnershipLeasePayload);
export const decodeThreadOwnershipLease = Schema.decodeOption(ThreadOwnershipLeaseJson);
export const encodeThreadOwnershipLease = Schema.encodeSync(ThreadOwnershipLeaseJson);

export function threadOwnershipLeaseKey(threadId: string): string {
  return `thread-${String(threadId).replace(/[^a-zA-Z0-9._-]/g, "_")}`;
}

export interface ThreadOwnershipRecord {
  readonly threadId: string;
  readonly ownerEnvironmentId: string;
  readonly ownerEpoch: number;
}

let localFenceEnvironmentId: string | null = null;
const ownershipByThreadId = new Map<string, ThreadOwnershipRecord>();
const threadIdByLeaseKey = new Map<string, string>();
const verifiedUnfencedThreadIds = new Set<string>();
let initialLeaseSyncCompleted = false;

type NatsLeaseLookupTestOverride = (
  threadId: string,
) => Promise<ThreadOwnershipRecord | null | typeof LEASE_LOOKUP_FAILED>;
let natsLeaseLookupOverrideForTests: NatsLeaseLookupTestOverride | null = null;

export function setNatsLeaseLookupOverrideForTests(
  override: NatsLeaseLookupTestOverride | null,
): void {
  natsLeaseLookupOverrideForTests = override;
}

export { LEASE_LOOKUP_FAILED };

export function setLocalThreadFenceEnvironment(environmentId: EnvironmentId | null): void {
  localFenceEnvironmentId = environmentId;
}

export function clearThreadOwnershipFenceCacheForTests(): void {
  localFenceEnvironmentId = null;
  ownershipByThreadId.clear();
  threadIdByLeaseKey.clear();
  verifiedUnfencedThreadIds.clear();
  initialLeaseSyncCompleted = false;
  natsLeaseLookupOverrideForTests = null;
}

export function recordThreadOwnershipInMemory(record: ThreadOwnershipRecord): boolean {
  const current = ownershipByThreadId.get(record.threadId);
  if (
    current !== undefined &&
    (current.ownerEpoch > record.ownerEpoch ||
      (current.ownerEpoch === record.ownerEpoch &&
        current.ownerEnvironmentId !== record.ownerEnvironmentId))
  ) {
    return false;
  }
  ownershipByThreadId.set(record.threadId, record);
  threadIdByLeaseKey.set(threadOwnershipLeaseKey(record.threadId), record.threadId);
  verifiedUnfencedThreadIds.delete(record.threadId);
  return true;
}

export function clearThreadOwnershipInMemory(threadId: ThreadId | string): void {
  const normalized = String(threadId);
  ownershipByThreadId.delete(normalized);
  threadIdByLeaseKey.delete(threadOwnershipLeaseKey(normalized));
  verifiedUnfencedThreadIds.add(normalized);
}

export function getCachedThreadOwnership(
  threadId: ThreadId | string,
): ThreadOwnershipRecord | null {
  return ownershipByThreadId.get(String(threadId)) ?? null;
}

export function getFencedOutThreadOwner(
  threadId: ThreadId | string,
  explicitSelfEnvironmentId?: EnvironmentId | string | null,
): ThreadOwnershipRecord | null {
  const selfId = explicitSelfEnvironmentId ?? localFenceEnvironmentId;
  if (!selfId) return null;
  const current = ownershipByThreadId.get(String(threadId));
  if (!current) return null;
  return current.ownerEnvironmentId !== String(selfId) ? current : null;
}

const FENCE_EXEMPT_COMMAND_TYPES = new Set<string>([
  "thread.stop",
  "provider-session.detach",
  "thread.interrupt.unresponsive",
  "thread.background-work.settle",
]);

export function isCommandAllowedWhenThreadFenced(commandType: string): boolean {
  return FENCE_EXEMPT_COMMAND_TYPES.has(commandType);
}

function waitForKvThreadLeases(timeoutMs: number) {
  const immediate = getActiveNatsRuntime()?.kvThreadLeases ?? null;
  if (immediate) return Promise.resolve(immediate);
  return new Promise<
    ReturnType<typeof getActiveNatsRuntime> extends infer R
      ? R extends { readonly kvThreadLeases: infer K }
        ? K
        : null
      : null
  >((resolve) => {
    let settled = false;
    let off = () => {};
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      off();
      resolve(getActiveNatsRuntime()?.kvThreadLeases ?? null);
    }, timeoutMs);
    if (timer.unref) timer.unref();
    off = onNatsMeshReady(() => {
      const kv = getActiveNatsRuntime()?.kvThreadLeases ?? null;
      if (!kv || settled) return;
      settled = true;
      clearTimeout(timer);
      off();
      resolve(kv);
    });
  });
}

export async function checkFencedOutThreadOwner(
  threadId: ThreadId | string,
  explicitSelfEnvironmentId?: EnvironmentId | string | null,
): Promise<ThreadOwnershipRecord | null> {
  const selfId = explicitSelfEnvironmentId ?? localFenceEnvironmentId;
  if (!selfId) return null;
  const normalizedThreadId = String(threadId);
  const cached = ownershipByThreadId.get(normalizedThreadId);
  if (cached !== undefined) {
    return cached.ownerEnvironmentId !== String(selfId) ? cached : null;
  }
  const resolveLookup = (result: ThreadOwnershipRecord | null | typeof LEASE_LOOKUP_FAILED) => {
    if (result !== LEASE_LOOKUP_FAILED && result !== null) {
      if (result.threadId !== normalizedThreadId) return failClosed();
      recordThreadOwnershipInMemory(result);
    }
    const current = ownershipByThreadId.get(normalizedThreadId);
    if (current) return current.ownerEnvironmentId === selfId ? null : current;
    if (result === LEASE_LOOKUP_FAILED) return failClosed();
    verifiedUnfencedThreadIds.add(normalizedThreadId);
    return null;
  };

  function failClosed(): ThreadOwnershipRecord {
    return {
      threadId: normalizedThreadId,
      ownerEnvironmentId: "fenced-nats-lease-unverified",
      ownerEpoch: -1,
    };
  }

  if (initialLeaseSyncCompleted && verifiedUnfencedThreadIds.has(normalizedThreadId)) return null;
  if (natsLeaseLookupOverrideForTests !== null) {
    return resolveLookup(await natsLeaseLookupOverrideForTests(normalizedThreadId));
  }
  if (!getNatsMeshStatus().enabled) {
    return null;
  }
  const kvThreadLeases = await waitForKvThreadLeases(4_000);
  if (!kvThreadLeases) {
    return resolveLookup(LEASE_LOOKUP_FAILED);
  }
  try {
    const lookupResult = await Promise.race([
      kvThreadLeases.get(threadOwnershipLeaseKey(normalizedThreadId)),
      new Promise<typeof LEASE_LOOKUP_FAILED>((resolve) =>
        setTimeout(() => resolve(LEASE_LOOKUP_FAILED), 2_500),
      ),
    ]);
    if (lookupResult === LEASE_LOOKUP_FAILED) {
      return resolveLookup(LEASE_LOOKUP_FAILED);
    }
    if (!lookupResult || lookupResult.operation !== "PUT" || !lookupResult.value) {
      return resolveLookup(null);
    }
    const decoded = decodeThreadOwnershipLease(sc.decode(lookupResult.value));
    if (Option.isNone(decoded)) {
      return resolveLookup(LEASE_LOOKUP_FAILED);
    }
    const record: ThreadOwnershipRecord = {
      threadId: decoded.value.threadId ?? normalizedThreadId,
      ownerEnvironmentId: decoded.value.ownerEnvironmentId,
      ownerEpoch: decoded.value.ownerEpoch,
    };
    return resolveLookup(record);
  } catch {
    return resolveLookup(LEASE_LOOKUP_FAILED);
  }
}

export function startNatsThreadOwnershipWatcher(input: {
  readonly localEnvironmentId: EnvironmentId;
  readonly onLeaseObserved?: (record: ThreadOwnershipRecord) => Promise<void> | void;
  readonly onLeaseCleared?: (threadId: string) => Promise<void> | void;
  readonly onLocalThreadFencedOut?: (record: ThreadOwnershipRecord) => Promise<void> | void;
}): () => void {
  setLocalThreadFenceEnvironment(input.localEnvironmentId);
  let activeAbort: AbortController | null = null;

  const offReady = onNatsMeshReady(() => {
    activeAbort?.abort();
    verifiedUnfencedThreadIds.clear();
    initialLeaseSyncCompleted = false;
    const kvThreadLeases = getActiveNatsRuntime()?.kvThreadLeases ?? null;
    if (!kvThreadLeases) return;
    const abort = new AbortController();
    activeAbort = abort;
    void (async () => {
      const ingestEntry = async (key: string, rawValue: Uint8Array | undefined) => {
        if (!rawValue) return;
        const decoded = decodeThreadOwnershipLease(sc.decode(rawValue));
        if (Option.isNone(decoded)) return;
        const resolvedThreadId =
          decoded.value.threadId ?? (key.startsWith("thread-") ? key.slice("thread-".length) : key);
        const record: ThreadOwnershipRecord = {
          threadId: resolvedThreadId,
          ownerEnvironmentId: decoded.value.ownerEnvironmentId,
          ownerEpoch: decoded.value.ownerEpoch,
        };
        const updated = recordThreadOwnershipInMemory(record);
        if (!updated) return;
        await input.onLeaseObserved?.(record);
        if (record.ownerEnvironmentId !== input.localEnvironmentId) {
          await input.onLocalThreadFencedOut?.(record);
        }
      };
      const clearEntry = async (key: string) => {
        const knownThreadId =
          threadIdByLeaseKey.get(key) ??
          (key.startsWith("thread-") ? key.slice("thread-".length) : key);
        clearThreadOwnershipInMemory(knownThreadId);
        await input.onLeaseCleared?.(knownThreadId);
      };
      try {
        try {
          const existingKeys = await kvThreadLeases.keys();
          for await (const key of existingKeys) {
            if (abort.signal.aborted) break;
            const existingEntry = await kvThreadLeases.get(key).catch(() => null);
            if (existingEntry && existingEntry.operation === "PUT") {
              await ingestEntry(existingEntry.key, existingEntry.value);
            } else if (
              existingEntry &&
              (existingEntry.operation === "DEL" || existingEntry.operation === "PURGE")
            ) {
              await clearEntry(existingEntry.key);
            }
          }
          if (!abort.signal.aborted) {
            initialLeaseSyncCompleted = true;
          }
        } catch {}
        const iter = await kvThreadLeases.watch();
        abort.signal.addEventListener(
          "abort",
          () => {
            try {
              iter.stop();
            } catch {}
          },
          { once: true },
        );
        for await (const entry of iter) {
          if (abort.signal.aborted) break;
          if (entry.operation === "DEL" || entry.operation === "PURGE") {
            await clearEntry(entry.key);
            continue;
          }
          if (entry.operation !== "PUT" || !entry.value) continue;
          await ingestEntry(entry.key, entry.value);
        }
      } catch {}
    })();
  });

  return () => {
    offReady();
    activeAbort?.abort();
    activeAbort = null;
  };
}
