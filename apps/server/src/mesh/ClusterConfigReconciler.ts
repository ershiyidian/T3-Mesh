import type { EnvironmentId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Semaphore from "effect/Semaphore";
import type { CodexDesiredVersionState, CodexInstallation } from "../provider/CodexInstallation.ts";
import type { MeshCodexApiReconcileResult } from "../provider/MeshCodexApi.ts";
import { compareLamportClock } from "./ClusterRoster.ts";
import {
  buildLocalClusterFieldSyncState,
  diffClusterFieldSyncState,
  hydrateHubClusterFieldSyncState,
  maxClusterFieldSyncRev,
  mergeClusterFieldSyncState,
  readPersistedClusterConfigState,
  sanitizeClusterFieldSyncState,
  writePersistedClusterConfigState,
  type ClusterFieldSyncState,
  type PersistedClusterConfigFailure,
  type PersistedClusterConfigState,
  type SyncedConfigFieldKey,
  type VersionedFieldEntry,
} from "./ClusterConfigSync.ts";

export interface ClusterConfigReconcilerSnapshot extends PersistedClusterConfigState {
  readonly pendingFields: ReadonlyArray<SyncedConfigFieldKey>;
  readonly codexVersionState: CodexDesiredVersionState | null;
}

export interface ClusterConfigReconcileOutcome {
  readonly snapshot: ClusterConfigReconcilerSnapshot;
  readonly appliedFields: ReadonlyArray<SyncedConfigFieldKey>;
  readonly failedFields: ReadonlyArray<PersistedClusterConfigFailure>;
  readonly rejectedFields: ReadonlyArray<SyncedConfigFieldKey>;
}

export interface ClusterConfigReconcilerOptions {
  readonly baseDir: string;
  readonly environmentId: EnvironmentId;
  readonly codexInstallation?: CodexInstallation["Service"];
  readonly applyCodexEnvelopes?: (
    envelopes: Readonly<Record<string, string>> | null,
  ) => Effect.Effect<MeshCodexApiReconcileResult>;
  readonly applySettingsFields?: (
    fields: Partial<Record<SyncedConfigFieldKey, VersionedFieldEntry>>,
  ) => Effect.Effect<void, { readonly message: string } | string>;
}

export interface ClusterConfigReconcilerService {
  readonly load: () => Effect.Effect<ClusterConfigReconcilerSnapshot>;
  readonly snapshot: () => Effect.Effect<ClusterConfigReconcilerSnapshot>;
  readonly reconcileIncoming: (
    incoming: ClusterFieldSyncState,
    publish?: boolean,
  ) => Effect.Effect<ClusterConfigReconcileOutcome>;
  readonly reconcilePending: () => Effect.Effect<ClusterConfigReconcileOutcome>;
  readonly stageLocalEdit: (input: {
    readonly clusterId: string;
    readonly globalSystemPrompt?: string;
    readonly providerSystemPrompts?: Readonly<Record<string, string>>;
    readonly defaultReplicaCount?: number;
    readonly preferredReplicaNodes?: ReadonlyArray<EnvironmentId>;
    readonly modelPreferencesJson?: string | null;
    readonly peerDisplayNames?: Readonly<Record<string, string>>;
    readonly sealedCodexEnvelopes?: Readonly<Record<string, string>> | null;
    readonly desiredCodexVersion?: string | null;
    readonly egressPreferencesJson?: string | null;
    readonly globalSkillsMcpManifestJson?: string | null;
  }) => Effect.Effect<ClusterConfigReconcileOutcome>;
  readonly flushPendingPublish: <E>(
    publish: (state: ClusterFieldSyncState) => Effect.Effect<void, E>,
  ) => Effect.Effect<{
    readonly published: boolean;
    readonly snapshot: ClusterConfigReconcilerSnapshot;
  }>;
}

const pruneSupersededPending = (
  pending: ClusterFieldSyncState | null,
  desired: ClusterFieldSyncState | null,
): ClusterFieldSyncState | null => {
  if (!pending) return null;
  if (!desired || desired.clusterId !== pending.clusterId) return pending;
  const remaining: Partial<Record<SyncedConfigFieldKey, VersionedFieldEntry>> = {};
  for (const [rawKey, pendingEntry] of Object.entries(pending.fields)) {
    if (!pendingEntry) continue;
    const key = rawKey as SyncedConfigFieldKey;
    const desiredEntry = desired.fields[key];
    if (!desiredEntry || compareLamportClock(desiredEntry.clock, pendingEntry.clock) <= 0) {
      remaining[key] = pendingEntry;
    }
  }
  return Object.keys(remaining).length > 0
    ? { version: 2, clusterId: pending.clusterId, fields: remaining }
    : null;
};

const mergeAppliedField = (
  applied: ClusterFieldSyncState | null,
  clusterId: string,
  key: SyncedConfigFieldKey,
  entry: VersionedFieldEntry,
): ClusterFieldSyncState =>
  mergeClusterFieldSyncState(applied, {
    version: 2,
    clusterId,
    fields: { [key]: entry },
  }).next;

const formatErrorReason = (error: unknown): string => {
  if (typeof error === "string") return error;
  if (
    error &&
    typeof error === "object" &&
    "message" in error &&
    typeof error.message === "string"
  ) {
    return error.message;
  }
  return "Failed to apply cluster configuration update.";
};

export const makeClusterConfigReconciler = Effect.fn("makeClusterConfigReconciler")(function* (
  options: ClusterConfigReconcilerOptions,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const gate = yield* Semaphore.make(1);

  const withFs = <A, E>(
    effect: Effect.Effect<A, E, FileSystem.FileSystem | Path.Path>,
  ): Effect.Effect<A, E> =>
    effect.pipe(
      Effect.provideService(FileSystem.FileSystem, fs),
      Effect.provideService(Path.Path, path),
    );

  const toSnapshot = Effect.fn("ClusterConfigReconciler.toSnapshot")(function* (
    persisted: PersistedClusterConfigState,
  ) {
    const codexVersionState = options.codexInstallation
      ? yield* options.codexInstallation.desiredState
      : null;
    return {
      ...persisted,
      pendingFields: diffClusterFieldSyncState(persisted.desired, persisted.applied),
      codexVersionState,
    } satisfies ClusterConfigReconcilerSnapshot;
  });

  const reconcileState = Effect.fn("ClusterConfigReconciler.reconcileState")(function* (
    current: PersistedClusterConfigState,
    rejectedFields: ReadonlyArray<SyncedConfigFieldKey>,
  ) {
    const desired = current.desired;
    if (!desired) {
      return {
        snapshot: yield* toSnapshot(current),
        appliedFields: [],
        failedFields: [],
        rejectedFields,
      } satisfies ClusterConfigReconcileOutcome;
    }
    let applied = current.applied;
    let lastApplyFailure = current.lastApplyFailure;
    const pendingKeys = diffClusterFieldSyncState(desired, applied);
    const appliedFields: Array<SyncedConfigFieldKey> = [];
    const failedFields: Array<PersistedClusterConfigFailure> = [];
    const settingsBatch: Partial<Record<SyncedConfigFieldKey, VersionedFieldEntry>> = {};
    const settingsKeys: Array<SyncedConfigFieldKey> = [];

    for (const key of pendingKeys) {
      const entry = desired.fields[key];
      if (!entry) continue;
      if (key === "desiredCodexVersion") {
        if (!options.codexInstallation) continue;
        const targetVersion = typeof entry.value === "string" ? entry.value : null;
        const result = yield* options.codexInstallation
          .reconcileDesiredVersion(targetVersion)
          .pipe(Effect.result);
        if (result._tag === "Success" && result.success.status !== "failed") {
          applied = mergeAppliedField(applied, desired.clusterId, key, entry);
          appliedFields.push(key);
          if (lastApplyFailure?.field === key) lastApplyFailure = null;
        } else {
          const failedAt = yield* Clock.currentTimeMillis;
          const reason =
            result._tag === "Success"
              ? (result.success.lastFailure?.message ??
                "Failed to align Codex installation to desired version.")
              : result.failure.detail;
          const failure: PersistedClusterConfigFailure = {
            field: key,
            clock: entry.clock,
            reason,
            failedAt,
          };
          failedFields.push(failure);
          lastApplyFailure = failure;
        }
        continue;
      }
      if (key === "sealedCodexEnvelopes") {
        if (!options.applyCodexEnvelopes) continue;
        const envelopes =
          entry.value === null ? null : (entry.value as Readonly<Record<string, string>>);
        const result = yield* options.applyCodexEnvelopes(envelopes);
        if (result.status !== "failed") {
          applied = mergeAppliedField(applied, desired.clusterId, key, entry);
          appliedFields.push(key);
          if (lastApplyFailure?.field === key) lastApplyFailure = null;
        } else {
          const failedAt = yield* Clock.currentTimeMillis;
          const failure: PersistedClusterConfigFailure = {
            field: key,
            clock: entry.clock,
            reason: result.reason,
            failedAt,
          };
          failedFields.push(failure);
          lastApplyFailure = failure;
        }
        continue;
      }
      if (key !== "globalSystemPrompt" && key !== "providerSystemPrompts") continue;
      settingsBatch[key] = entry;
      settingsKeys.push(key);
    }

    if (settingsKeys.length > 0 && options.applySettingsFields) {
      const appliedSettings = yield* options.applySettingsFields(settingsBatch).pipe(Effect.result);
      if (appliedSettings._tag === "Success") {
        for (const key of settingsKeys) {
          const entry = settingsBatch[key];
          if (!entry) continue;
          applied = mergeAppliedField(applied, desired.clusterId, key, entry);
          appliedFields.push(key);
          if (lastApplyFailure?.field === key) lastApplyFailure = null;
        }
      } else {
        const failedAt = yield* Clock.currentTimeMillis;
        const reason = formatErrorReason(appliedSettings.failure);
        for (const key of settingsKeys) {
          const entry = settingsBatch[key];
          if (!entry) continue;
          const failure: PersistedClusterConfigFailure = {
            field: key,
            clock: entry.clock,
            reason,
            failedAt,
          };
          failedFields.push(failure);
          lastApplyFailure = failure;
        }
      }
    }

    const persisted = yield* withFs(
      writePersistedClusterConfigState(options.baseDir, {
        version: 1,
        desired,
        applied,
        pendingPublish: current.pendingPublish,
        lastApplyFailure,
      }),
    ).pipe(Effect.orDie);
    hydrateHubClusterFieldSyncState(persisted.desired);
    return {
      snapshot: yield* toSnapshot(persisted),
      appliedFields,
      failedFields,
      rejectedFields,
    } satisfies ClusterConfigReconcileOutcome;
  });

  const load = () =>
    gate.withPermit(
      Effect.gen(function* () {
        const persisted = yield* withFs(readPersistedClusterConfigState(options.baseDir));
        hydrateHubClusterFieldSyncState(persisted.desired);
        return yield* toSnapshot(persisted);
      }),
    );

  const snapshot = () =>
    gate.withPermit(
      Effect.gen(function* () {
        const persisted = yield* withFs(readPersistedClusterConfigState(options.baseDir));
        return yield* toSnapshot(persisted);
      }),
    );

  const reconcileIncoming = (incoming: ClusterFieldSyncState, publish = false) =>
    gate.withPermit(
      Effect.gen(function* () {
        const current = yield* withFs(readPersistedClusterConfigState(options.baseDir));
        const { state: sanitized, rejectedFields } = sanitizeClusterFieldSyncState(incoming);
        const { next: nextDesired, changedFields } = mergeClusterFieldSyncState(
          current.desired,
          sanitized,
        );
        const pending =
          publish && changedFields.length
            ? mergeClusterFieldSyncState(current.pendingPublish, sanitized).next
            : current.pendingPublish;
        const nextPending = pruneSupersededPending(pending, nextDesired);
        const staged = yield* withFs(
          writePersistedClusterConfigState(options.baseDir, {
            version: 1,
            desired: nextDesired,
            applied: current.applied,
            pendingPublish: nextPending,
            lastApplyFailure: current.lastApplyFailure,
          }),
        ).pipe(Effect.orDie);
        hydrateHubClusterFieldSyncState(staged.desired);
        return yield* reconcileState(staged, rejectedFields);
      }),
    );

  const reconcilePending = () =>
    gate.withPermit(
      Effect.gen(function* () {
        const current = yield* withFs(readPersistedClusterConfigState(options.baseDir));
        hydrateHubClusterFieldSyncState(current.desired);
        return yield* reconcileState(current, []);
      }),
    );

  const stageLocalEdit: ClusterConfigReconcilerService["stageLocalEdit"] = (input) =>
    gate.withPermit(
      Effect.gen(function* () {
        const current = yield* withFs(readPersistedClusterConfigState(options.baseDir));
        const minRev = Math.max(
          maxClusterFieldSyncRev(current.desired),
          maxClusterFieldSyncRev(current.applied),
          maxClusterFieldSyncRev(current.pendingPublish),
        );
        const edit = buildLocalClusterFieldSyncState({
          ...input,
          environmentId: options.environmentId,
          minRev,
        });
        const { next: nextDesired } = mergeClusterFieldSyncState(current.desired, edit);
        const { next: nextPending } = mergeClusterFieldSyncState(current.pendingPublish, edit);
        const staged = yield* withFs(
          writePersistedClusterConfigState(options.baseDir, {
            version: 1,
            desired: nextDesired,
            applied: current.applied,
            pendingPublish: nextPending,
            lastApplyFailure: current.lastApplyFailure,
          }),
        ).pipe(Effect.orDie);
        hydrateHubClusterFieldSyncState(staged.desired);
        return yield* reconcileState(staged, []);
      }),
    );

  const publishGate = yield* Semaphore.make(1);
  const flushPendingPublish: ClusterConfigReconcilerService["flushPendingPublish"] = (publish) =>
    publishGate.withPermit(
      Effect.gen(function* () {
        const current = yield* gate.withPermit(
          withFs(readPersistedClusterConfigState(options.baseDir)),
        );
        const pending = current.pendingPublish;
        if (!pending || Object.keys(pending.fields).length === 0) {
          return { published: false, snapshot: yield* toSnapshot(current) };
        }
        const result = yield* publish(current.desired ?? pending).pipe(Effect.result);
        if (result._tag === "Failure") return { published: false, snapshot: yield* snapshot() };
        return yield* gate.withPermit(
          Effect.gen(function* () {
            const latest = yield* withFs(readPersistedClusterConfigState(options.baseDir));
            const remaining = { ...latest.pendingPublish?.fields };
            for (const key of Object.keys(pending.fields) as SyncedConfigFieldKey[]) {
              const sent = pending.fields[key];
              const queued = remaining[key];
              if (sent && queued && compareLamportClock(sent.clock, queued.clock) === 0)
                delete remaining[key];
            }
            const persisted = yield* withFs(
              writePersistedClusterConfigState(options.baseDir, {
                ...latest,
                pendingPublish:
                  latest.pendingPublish && Object.keys(remaining).length
                    ? { ...latest.pendingPublish, fields: remaining }
                    : null,
              }),
            ).pipe(Effect.orDie);
            return { published: true, snapshot: yield* toSnapshot(persisted) };
          }),
        );
      }),
    );

  return {
    load,
    snapshot,
    reconcileIncoming,
    reconcilePending,
    stageLocalEdit,
    flushPendingPublish,
  } satisfies ClusterConfigReconcilerService;
});
