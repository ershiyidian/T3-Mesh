// @effect-diagnostics nodeBuiltinImport:off -- Native file blobs and streaming authenticated encryption.
import {
  EnvironmentId,
  MESH_CODEX,
  MeshCheckpointBackup,
  MeshContinuationError,
  ThreadId,
  type MeshCheckpointBackupRestoreInput,
  type MeshCheckpointBackupTarget,
} from "@t3tools/contracts";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeStreamPromises from "node:stream/promises";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { LINK_EXPIRES_AT_HEADER, MODE_LIMIT_HEADER } from "../mcp/McpInvocationContext.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as Continuation from "./MeshContinuationService.ts";

export const backupUploadPath = "/api/mesh/checkpoints/backup-upload";

const fail = (message: string) => new MeshContinuationError({ message });
const fromError = (error: { readonly message: string }) => fail(error.message);
const nonceBytes = 12;
const tagBytes = 16;
const cipher = "aes-256-gcm";

// Each file stores its nonce, ciphertext and authentication tag. The key is local to the receiver.
const encryptFile = (source: string, destination: string, key: Uint8Array) =>
  Effect.tryPromise({
    try: async (signal) => {
      const nonce = NodeCrypto.randomBytes(nonceBytes);
      const encrypt = NodeCrypto.createCipheriv(cipher, key, nonce);
      await NodeFSP.writeFile(destination, nonce, { flag: "wx", mode: 0o600 });
      await NodeStreamPromises.pipeline(
        NodeFS.createReadStream(source),
        encrypt,
        NodeFS.createWriteStream(destination, { flags: "a" }),
        {
          signal,
        },
      );
      await NodeFSP.appendFile(destination, encrypt.getAuthTag());
    },
    catch: () => fail("Could not encrypt the saved checkpoint."),
  });

const decryptFile = (source: string, destination: string, key: Uint8Array) =>
  Effect.tryPromise({
    try: async (signal) => {
      const input = await NodeFSP.open(source, "r");
      try {
        const { size } = await input.stat();
        const nonce = Buffer.alloc(nonceBytes);
        const tag = Buffer.alloc(tagBytes);
        await input.read(nonce, 0, nonce.length, 0);
        await input.read(tag, 0, tag.length, size - tag.length);
        const decrypt = NodeCrypto.createDecipheriv(cipher, key, nonce).setAuthTag(tag);
        await NodeStreamPromises.pipeline(
          input.createReadStream({
            start: nonce.length,
            end: size - tag.length - 1,
            autoClose: false,
          }),
          decrypt,
          NodeFS.createWriteStream(destination, { flags: "wx", mode: 0o600 }),
          { signal },
        );
      } finally {
        await input.close();
      }
    },
    catch: () => fail("Could not decrypt the saved checkpoint."),
  });

interface BackupRow {
  readonly id: string;
  readonly source_environment_id: EnvironmentId;
  readonly source_thread_id: ThreadId;
  readonly run_id: MeshCheckpointBackup["runId"];
  readonly run_ordinal: number;
  readonly title: string;
  readonly received_at: number;
}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig.ServerConfig;
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const identity = yield* ServerEnvironment.ServerEnvironmentIdentity;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const continuation = yield* Continuation.MeshContinuationService;
  const links = yield* PeerLinks.PeerLinks;
  const http = HttpClient.withScope(yield* HttpClient.HttpClient);
  const root = path.join(config.stateDir, "mesh-checkpoints");
  const key = secrets.getOrCreateRandom("mesh-checkpoint-encryption", 32);
  const savedFiles = yield* Semaphore.make(1);
  const makeScratch = (prefix: string) =>
    fs
      .makeDirectory(root, { recursive: true, mode: 0o700 })
      .pipe(Effect.andThen(fs.makeTempDirectoryScoped({ directory: root, prefix })));

  const getTarget = Effect.fn("MeshCheckpointBackups.getTarget")(function* (threadId: ThreadId) {
    const [[target], enabled, now] = yield* Effect.all([
      sql<{
        readonly environment_id: EnvironmentId;
        readonly sent_run_id: MeshCheckpointBackup["runId"] | null;
      }>`
        SELECT environment_id, sent_run_id FROM mesh_checkpoint_targets WHERE thread_id = ${threadId}
      `,
      links.enabled,
      DateTime.now,
    ]);
    const stored = enabled ? yield* links.listStored : [];
    return {
      environmentId: target?.environment_id ?? null,
      sentRunId: target?.sent_run_id ?? null,
      nodes: stored
        .filter(
          (peer) => peer.access === "full-access" && DateTime.isGreaterThan(peer.expiresAt, now),
        )
        .map(({ environmentId, label }) => ({ environmentId, label })),
    };
  }, Effect.mapError(fromError));

  const setTarget = Effect.fn("MeshCheckpointBackups.setTarget")(function* (
    input: MeshCheckpointBackupTarget,
  ) {
    if (input.environmentId === null) {
      yield* sql`DELETE FROM mesh_checkpoint_targets WHERE thread_id = ${input.threadId}`;
      return input;
    }
    const thread = yield* threads.getThreadShell(input.threadId);
    if (thread === null || thread.deletedAt !== null)
      return yield* fail("The thread was not found.");
    if (input.environmentId === (yield* identity.getEnvironmentId))
      return yield* fail("Choose another node for the backup.");
    const peer = yield* links.get(input.environmentId);
    if (Option.isNone(peer) || peer.value.access !== "full-access")
      return yield* fail("Choose a linked node with full access for checkpoint backups.");
    yield* sql`
      INSERT INTO mesh_checkpoint_targets (thread_id, environment_id)
      VALUES (${input.threadId}, ${input.environmentId})
      ON CONFLICT (thread_id) DO UPDATE SET environment_id = excluded.environment_id, sent_run_id = NULL
      WHERE environment_id <> excluded.environment_id
    `;
    return input;
  }, Effect.mapError(fromError));

  const list = sql<BackupRow>`SELECT * FROM mesh_checkpoint_backups ORDER BY received_at DESC`.pipe(
    Effect.map((rows): ReadonlyArray<MeshCheckpointBackup> =>
      rows.map((row) => ({
        id: row.id,
        sourceEnvironmentId: row.source_environment_id,
        sourceThreadId: row.source_thread_id,
        runId: row.run_id,
        title: row.title,
        receivedAt: row.received_at,
      })),
    ),
    Effect.mapError(fromError),
  );

  const receive = Effect.fn("MeshCheckpointBackups.receive")(
    function* (
      peerSessionId: string,
      files: { readonly manifest: string; readonly session: string; readonly workspace?: string },
    ) {
      const manifest = yield* fs
        .readFileString(files.manifest)
        .pipe(Effect.flatMap(Continuation.decodeManifest));
      const { runOrdinal } = manifest;
      if (
        runOrdinal === undefined ||
        manifest.sourceEnvironmentId === (yield* identity.getEnvironmentId) ||
        manifest.modelSelection.instanceId !== MESH_CODEX.instanceId ||
        (manifest.git === null) !== (files.workspace === undefined)
      )
        return yield* fail("The checkpoint backup manifest does not match its files.");

      const stage = yield* makeScratch(".receive-");
      const secret = yield* key;
      const entries = [
        [files.manifest, Continuation.manifestFile],
        [files.session, Continuation.transcriptFile],
        ...(files.workspace === undefined
          ? []
          : [[files.workspace, Continuation.workspaceFile] as const]),
      ] as const;
      for (const [source, name] of entries) {
        yield* encryptFile(source, path.join(stage, name), secret);
      }

      yield* Effect.gen(function* () {
        const [previous] = yield* sql<BackupRow>`
        SELECT * FROM mesh_checkpoint_backups
        WHERE peer_session_id = ${peerSessionId}
          AND source_environment_id = ${manifest.sourceEnvironmentId}
          AND source_thread_id = ${manifest.sourceThreadId}
      `;
        if (previous !== undefined && previous.run_ordinal >= runOrdinal) return;
        const id = NodeCrypto.randomUUID();
        const receivedAt = yield* Clock.currentTimeMillis;
        const directory = path.join(root, id);
        yield* fs.rename(stage, directory);
        yield* sql`
        INSERT INTO mesh_checkpoint_backups (
          id, peer_session_id, source_environment_id, source_thread_id, run_id, run_ordinal, title, received_at
        ) VALUES (
          ${id}, ${peerSessionId}, ${manifest.sourceEnvironmentId}, ${manifest.sourceThreadId},
          ${manifest.runId}, ${runOrdinal}, ${manifest.title}, ${receivedAt}
        )
        ON CONFLICT (peer_session_id, source_environment_id, source_thread_id)
        DO UPDATE SET id = excluded.id, run_id = excluded.run_id, run_ordinal = excluded.run_ordinal,
          title = excluded.title, received_at = excluded.received_at
      `.pipe(
          Effect.tapError(() =>
            fs.remove(directory, { recursive: true }).pipe(Effect.ignore({ log: true })),
          ),
        );
        if (previous !== undefined) {
          yield* fs
            .remove(path.join(root, previous.id), { recursive: true })
            .pipe(Effect.ignore({ log: true }));
        }
      }).pipe(Effect.uninterruptible, savedFiles.withPermit);
    },
    Effect.scoped,
    Effect.mapError(fromError),
  );

  const discard = Effect.fn("MeshCheckpointBackups.discard")(
    function* (id: string) {
      const deleted = yield* sql<{ readonly id: string }>`
      DELETE FROM mesh_checkpoint_backups WHERE id = ${id} RETURNING id
    `;
      if (deleted.length !== 0)
        yield* fs.remove(path.join(root, id), { recursive: true, force: true });
    },
    Effect.uninterruptible,
    savedFiles.withPermit,
    Effect.mapError(fromError),
  );

  const restore = Effect.fn("MeshCheckpointBackups.restore")(
    function* (input: MeshCheckpointBackupRestoreInput) {
      const directory = yield* makeScratch(".restore-");
      yield* Effect.gen(function* () {
        const [backup] =
          yield* sql<BackupRow>`SELECT * FROM mesh_checkpoint_backups WHERE id = ${input.id}`;
        if (backup === undefined) return yield* fail("The checkpoint backup was not found.");
        const secret = yield* key;
        const source = path.join(root, backup.id);
        const load = (name: string) =>
          decryptFile(path.join(source, name), path.join(directory, name), secret);
        yield* load(Continuation.manifestFile);
        const manifest = yield* fs
          .readFileString(path.join(directory, Continuation.manifestFile))
          .pipe(Effect.flatMap(Continuation.decodeManifest));
        yield* load(Continuation.transcriptFile);
        if (manifest.git !== null) yield* load(Continuation.workspaceFile);
      }).pipe(savedFiles.withPermit);
      return yield* continuation.restoreCheckpoint({ projectId: input.projectId, directory });
    },
    Effect.scoped,
    Effect.mapError(fromError),
  );

  const send = Effect.fn("MeshCheckpointBackups.send")(function* (target: {
    readonly thread_id: ThreadId;
    readonly environment_id: EnvironmentId;
    readonly sent_run_id: MeshCheckpointBackup["runId"] | null;
  }) {
    const shell = yield* threads.getThreadShell(target.thread_id);
    if (shell === null || shell.deletedAt !== null) {
      yield* setTarget({ threadId: target.thread_id, environmentId: null });
      return;
    }
    const { runs } = yield* threads.getThreadRecords(target.thread_id, ["runs"], {
      latestRunLimit: 1,
    });
    const run = runs[0];
    if (
      run?.status !== "completed" ||
      run.providerInstanceId !== MESH_CODEX.instanceId ||
      run.checkpointId === null ||
      run.id === target.sent_run_id
    )
      return;
    const destination = yield* links.resolve(target.environment_id);
    const stage = yield* makeScratch(".send-");
    const directory = path.join(stage, "checkpoint");
    const manifest = yield* continuation.exportCheckpoint(
      { threadId: target.thread_id, directory, includeWorkspace: false },
      run.id,
    );
    const form = new FormData();
    const addFile = (name: string, file: string) =>
      Effect.tryPromise({
        try: async () => form.set(name, await NodeFS.openAsBlob(path.join(directory, file)), file),
        catch: () => fail("Could not open an exported checkpoint file."),
      });
    yield* addFile("manifest", Continuation.manifestFile);
    yield* addFile("session", Continuation.transcriptFile);
    if (manifest.git !== null) yield* addFile("workspace", Continuation.workspaceFile);
    const [current] = yield* sql<{ readonly environment_id: EnvironmentId }>`
      SELECT environment_id FROM mesh_checkpoint_targets WHERE thread_id = ${target.thread_id}
    `;
    if (current?.environment_id !== target.environment_id) return;
    const response = yield* http.execute(
      HttpClientRequest.put(new URL(backupUploadPath, destination.url)).pipe(
        HttpClientRequest.setHeaders({
          authorization: `Bearer ${destination.token}`,
          [MODE_LIMIT_HEADER]: "full-access/default",
        }),
        HttpClientRequest.bodyFormData(form),
      ),
    );
    if (response.status !== 204)
      return yield* fail(`The backup node refused the transfer (HTTP ${response.status}).`);
    const expires = DateTime.make(response.headers[LINK_EXPIRES_AT_HEADER] ?? "");
    if (Option.isSome(expires)) yield* links.recordExpiry(target.environment_id, expires.value);
    yield* sql`
      UPDATE mesh_checkpoint_targets SET sent_run_id = ${run.id}
      WHERE thread_id = ${target.thread_id} AND environment_id = ${target.environment_id}
    `;
  }, Effect.scoped);

  const start = sql<Parameters<typeof send>[0]>`SELECT * FROM mesh_checkpoint_targets`.pipe(
    Effect.flatMap((targets) =>
      Effect.forEach(
        targets,
        (target) =>
          send(target).pipe(
            Effect.timeout("2 minutes"),
            Effect.catch((cause) =>
              Effect.logDebug("Checkpoint backup deferred", { target, cause }),
            ),
          ),
        { concurrency: 4, discard: true },
      ),
    ),
    Effect.catch((cause) =>
      Effect.logWarning("Could not read checkpoint backup targets", { cause }),
    ),
    Effect.repeat(Schedule.spaced("5 seconds")),
    Effect.forkScoped,
  );
  return { getTarget, setTarget, list, receive, discard, restore, start };
});

export class MeshCheckpointBackups extends Context.Service<
  MeshCheckpointBackups,
  Effect.Success<typeof make>
>()("t3/mesh/MeshCheckpointBackups") {}

export const layer = Layer.effect(MeshCheckpointBackups, make);
