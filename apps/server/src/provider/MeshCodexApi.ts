// @effect-diagnostics nodeBuiltinImport:off - Node supplies the recipient's public key from its private key.
import * as NodeCrypto from "node:crypto";
import {
  EnvironmentId,
  MESH_CODEX,
  ProviderInstanceEnvironmentVariableName,
  ProviderSetupError,
  resolveMeshSourceInstance,
  type MeshCodexApiEnvelope,
  type MeshCodexApiRecipient,
  type MeshCodexApiUpdate,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import { CompactEncrypt, compactDecrypt } from "jose";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  listKnownMeshCodexRecipients,
  publishMeshCodexRecipient,
  onNatsMeshReady,
  publishSealedCodexEnvelopes,
  setMeshCodexEnvelopeInstallHandler,
} from "../mesh/NatsMeshPlane.ts";

const KEY_FILE = "mesh-codex-api-recipient";
const PREFIX = "t3mesh-jwe:";
const ALGORITHM = "ECDH-ES";
const ENCRYPTION = "A256GCM";
const DEFAULT_API_BASE_URL = "https://api.openai.com/v1";
const BASE_URL_NAME = ProviderInstanceEnvironmentVariableName.make("OPENAI_BASE_URL");
const API_KEY_NAME = ProviderInstanceEnvironmentVariableName.make("OPENAI_API_KEY");
const encoder = new TextEncoder();
const decoder = new TextDecoder();

const Credential = Schema.Struct({
  version: Schema.Literal(1),
  recipient: EnvironmentId,
  baseUrl: Schema.String,
  apiKey: Schema.NonEmptyString,
});
const CredentialJson = Schema.fromJsonString(Credential);
const encodeCredential = Schema.encodeSync(CredentialJson);
const decodeCredential = Schema.decodeUnknownEffect(CredentialJson);

const failure = (detail: string) =>
  new ProviderSetupError({
    instanceId: MESH_CODEX.instanceId,
    operation: "mesh-api-account",
    detail,
  });

const invalidCredential = () => failure("The encrypted API settings do not belong to this device.");

const BASE64URL_SEGMENT = /^[A-Za-z0-9_-]+$/u;

export function stripSealedCodexEnvelopePrefix(value: string): string {
  return value.startsWith(PREFIX) ? value.slice(PREFIX.length) : value;
}

export function isSealedCodexEnvelope(value: unknown): value is string {
  if (typeof value !== "string") return false;
  const compact = stripSealedCodexEnvelopePrefix(value.trim());
  if (!compact) return false;
  const parts = compact.split(".");
  if (parts.length !== 5) return false;
  const [headerPart, encryptedKeyPart, ivPart, ciphertextPart, tagPart] = parts;
  if (!headerPart || !ivPart || !ciphertextPart || !tagPart) return false;
  if (!BASE64URL_SEGMENT.test(headerPart)) return false;
  if (encryptedKeyPart && !BASE64URL_SEGMENT.test(encryptedKeyPart)) return false;
  if (
    !BASE64URL_SEGMENT.test(ivPart) ||
    !BASE64URL_SEGMENT.test(ciphertextPart) ||
    !BASE64URL_SEGMENT.test(tagPart)
  ) {
    return false;
  }
  try {
    const header = JSON.parse(Buffer.from(headerPart, "base64url").toString("utf8")) as Record<
      string,
      unknown
    >;
    return header.alg === ALGORITHM && header.enc === ENCRYPTION;
  } catch {
    return false;
  }
}

export function normalizeCodexApiBaseUrl(configured: string | undefined) {
  const url = URL.parse(configured?.trim() || DEFAULT_API_BASE_URL);
  if (
    !url ||
    (url.protocol !== "https:" && url.protocol !== "http:") ||
    url.username ||
    url.password ||
    url.search ||
    url.hash
  ) {
    return undefined;
  }
  return url.href.replace(/\/+$/, "");
}

const readKey = (secrets: ServerSecretStore.ServerSecretStore["Service"]) =>
  secrets
    .get(KEY_FILE)
    .pipe(Effect.mapError(() => failure("Could not read this device's API settings key.")));

const createKey = Effect.fn("MeshCodexApi.createKey")(function* (
  secrets: ServerSecretStore.ServerSecretStore["Service"],
) {
  const privateKey = NodeCrypto.generateKeyPairSync("ec", { namedCurve: "prime256v1" }).privateKey;
  const bytes = privateKey.export({ format: "der", type: "pkcs8" });
  const saved = yield* secrets.create(KEY_FILE, bytes).pipe(Effect.result);
  if (saved._tag === "Success") return bytes;
  if (ServerSecretStore.isSecretAlreadyExistsError(saved.failure)) {
    const stored = yield* readKey(secrets);
    if (Option.isSome(stored)) return stored.value;
  }
  return yield* failure("Could not save this device's API settings key.");
});

const decodePrivateKey = (key: Uint8Array) =>
  NodeCrypto.createPrivateKey({ key: Buffer.from(key), format: "der", type: "pkcs8" });

export const recipient = Effect.fn("MeshCodexApi.recipient")(function* (
  environmentId: EnvironmentId,
) {
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const saved = yield* readKey(secrets);
  const bytes = Option.isSome(saved) ? saved.value : yield* createKey(secrets);
  const publicKey = yield* Effect.try({
    try: () =>
      NodeCrypto.createPublicKey(decodePrivateKey(bytes))
        .export({ format: "pem", type: "spki" })
        .toString(),
    catch: () => failure("Could not read this device's API settings key."),
  });
  return { environmentId, publicKey };
});

const open = Effect.fn("MeshCodexApi.open")(function* (
  environmentId: EnvironmentId,
  sealed: string,
) {
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const saved = yield* readKey(secrets);
  if (Option.isNone(saved)) return yield* invalidCredential();
  const { plaintext } = yield* Effect.tryPromise({
    try: () =>
      compactDecrypt(sealed, decodePrivateKey(saved.value), {
        keyManagementAlgorithms: [ALGORITHM],
        contentEncryptionAlgorithms: [ENCRYPTION],
      }),
    catch: invalidCredential,
  });
  const credential = yield* decodeCredential(decoder.decode(plaintext)).pipe(
    Effect.mapError(invalidCredential),
  );
  if (credential.recipient !== environmentId) return yield* invalidCredential();
  return credential;
});

export const resolveApiKey = (environmentId: EnvironmentId, value: string) =>
  value.startsWith(PREFIX)
    ? open(environmentId, value.slice(PREFIX.length)).pipe(Effect.map(({ apiKey }) => apiKey))
    : Effect.succeed(value);

const encrypt = (target: MeshCodexApiRecipient, baseUrl: string, apiKey: string) =>
  Effect.tryPromise({
    try: () =>
      new CompactEncrypt(
        encoder.encode(
          encodeCredential({ version: 1, recipient: target.environmentId, baseUrl, apiKey }),
        ),
      )
        .setProtectedHeader({ alg: ALGORITHM, enc: ENCRYPTION })
        .encrypt(NodeCrypto.createPublicKey(target.publicKey)),
    catch: () => failure("Could not encrypt the API settings for that device."),
  });

export const seal = Effect.fn("MeshCodexApi.seal")(function* (
  environmentId: EnvironmentId,
  target: MeshCodexApiRecipient,
) {
  const settings = yield* ServerSettings.ServerSettingsService;
  const current = yield* settings.getSettings.pipe(
    Effect.mapError(() => failure("Could not read Codex API settings.")),
  );
  const source = resolveMeshSourceInstance(MESH_CODEX, current.providerInstances);
  const read = (name: string) =>
    source.environment?.findLast((variable) => variable.name.toUpperCase() === name)?.value;
  const key = read(API_KEY_NAME);
  if (typeof key !== "string" || !key.trim()) {
    return yield* failure("Save an API key on this device before sharing it.");
  }
  const address = read(BASE_URL_NAME);
  const baseUrl = normalizeCodexApiBaseUrl(typeof address === "string" ? address : undefined);
  if (!baseUrl) return yield* failure("Set a valid Codex API base URL before sharing it.");
  const apiKey = yield* resolveApiKey(environmentId, key.trim());
  return { sealed: yield* encrypt(target, baseUrl, apiKey) };
});

export const sealForRecipients = Effect.fn("MeshCodexApi.sealForRecipients")(function* (
  environmentId: EnvironmentId,
  recipients: ReadonlyArray<MeshCodexApiRecipient>,
) {
  const settings = yield* ServerSettings.ServerSettingsService;
  const current = yield* settings.getSettings.pipe(
    Effect.mapError(() => failure("Could not read Codex API settings.")),
  );
  const source = resolveMeshSourceInstance(MESH_CODEX, current.providerInstances);
  const read = (name: string) =>
    source.environment?.findLast((variable) => variable.name.toUpperCase() === name)?.value;
  const key = read(API_KEY_NAME);
  if (typeof key !== "string" || !key.trim()) {
    return yield* failure("Save an API key on this device before sharing it.");
  }
  const address = read(BASE_URL_NAME);
  const baseUrl = normalizeCodexApiBaseUrl(typeof address === "string" ? address : undefined);
  if (!baseUrl) return yield* failure("Set a valid Codex API base URL before sharing it.");
  const apiKey = yield* resolveApiKey(environmentId, key.trim());
  const envelopes: Record<string, string> = {};
  for (const target of recipients) {
    envelopes[target.environmentId] = PREFIX + (yield* encrypt(target, baseUrl, apiKey));
  }
  return envelopes as Readonly<Record<string, string>>;
});

const save = Effect.fn("MeshCodexApi.save")(function* (next?: { baseUrl: string; sealed: string }) {
  const settings = yield* ServerSettings.ServerSettingsService;
  yield* settings
    .updateProviderInstance((current) => {
      const codex = resolveMeshSourceInstance(MESH_CODEX, current.providerInstances);
      const variables = (codex.environment ?? []).filter(({ name }) => {
        const key = name.toUpperCase();
        return key !== API_KEY_NAME && key !== BASE_URL_NAME;
      });
      const environment = next
        ? [
            ...variables,
            { name: BASE_URL_NAME, value: next.baseUrl, sensitive: false },
            { name: API_KEY_NAME, value: PREFIX + next.sealed, sensitive: true },
          ]
        : variables;
      return {
        operation: "upsert",
        instanceId: MESH_CODEX.instanceId,
        instance: { ...codex, environment },
      };
    })
    .pipe(Effect.mapError(() => failure("Could not save Codex API settings on this device.")));
});

export const remove = Effect.fn("MeshCodexApi.remove")(function* () {
  yield* save();
});

export const publishRecipientToCluster = Effect.fn("MeshCodexApi.publishRecipientToCluster")(
  function* (environmentId: EnvironmentId) {
    const rec = yield* recipient(environmentId);
    publishMeshCodexRecipient(rec.environmentId, rec.publicKey);
    return rec;
  },
);

const syncUpdatedCredentialsToCluster = Effect.fn("MeshCodexApi.syncUpdatedCredentialsToCluster")(
  function* (environmentId: EnvironmentId, baseUrl: string, apiKey: string) {
    const peers = listKnownMeshCodexRecipients().filter((p) => p.environmentId !== environmentId);
    if (peers.length === 0) return;
    const envelopes: Record<string, string> = {};
    for (const peer of peers) {
      const sealed = yield* encrypt(
        { environmentId: EnvironmentId.make(peer.environmentId), publicKey: peer.publicKey },
        baseUrl,
        apiKey,
      ).pipe(Effect.option);
      if (Option.isSome(sealed)) {
        envelopes[peer.environmentId] = sealed.value;
      }
    }
    if (Object.keys(envelopes).length > 0) {
      publishSealedCodexEnvelopes(environmentId, envelopes);
    }
  },
);

export const update = Effect.fn("MeshCodexApi.update")(function* (
  environmentId: EnvironmentId,
  input: MeshCodexApiUpdate,
) {
  if (input.operation === "remove") {
    yield* save();
    publishSealedCodexEnvelopes(environmentId, null);
    return;
  }
  const baseUrl = normalizeCodexApiBaseUrl(input.baseUrl);
  if (!baseUrl) return yield* failure("Enter a valid Codex API base URL.");
  const target = yield* recipient(environmentId);
  const apiKey = Redacted.value(input.apiKey);
  const sealed = yield* encrypt(target, baseUrl, apiKey);
  yield* save({ baseUrl, sealed });
  publishMeshCodexRecipient(target.environmentId, target.publicKey);
  yield* syncUpdatedCredentialsToCluster(environmentId, baseUrl, apiKey).pipe(Effect.ignore);
});

export const install = Effect.fn("MeshCodexApi.install")(function* (
  environmentId: EnvironmentId,
  { sealed }: MeshCodexApiEnvelope,
) {
  const { baseUrl: address } = yield* open(environmentId, sealed);
  const baseUrl = normalizeCodexApiBaseUrl(address);
  if (!baseUrl) return yield* invalidCredential();
  yield* save({ baseUrl, sealed });
});

export type MeshCodexApiReconcileResult =
  | { readonly status: "applied"; readonly baseUrl: string }
  | { readonly status: "removed" }
  | { readonly status: "preserved"; readonly reason: string }
  | { readonly status: "failed"; readonly reason: string };

export const reconcileClusterCodexEnvelopes = Effect.fn(
  "MeshCodexApi.reconcileClusterCodexEnvelopes",
)(function* (environmentId: EnvironmentId, envelopes: Readonly<Record<string, string>> | null) {
  if (envelopes === null) {
    const removed = yield* remove().pipe(Effect.result);
    return removed._tag === "Success"
      ? ({ status: "removed" } satisfies MeshCodexApiReconcileResult)
      : ({
          status: "failed",
          reason: removed.failure.detail,
        } satisfies MeshCodexApiReconcileResult);
  }
  const raw = envelopes[environmentId];
  if (raw === undefined) {
    return {
      status: "preserved",
      reason: "No sealed credential envelope was published for this node.",
    } satisfies MeshCodexApiReconcileResult;
  }
  if (!isSealedCodexEnvelope(raw)) {
    return {
      status: "failed",
      reason: "Rejected unsealed or invalid Codex credential envelope.",
    } satisfies MeshCodexApiReconcileResult;
  }
  const compact = stripSealedCodexEnvelopePrefix(raw.trim());
  return yield* Effect.gen(function* () {
    const { baseUrl: address } = yield* open(environmentId, compact);
    const baseUrl = normalizeCodexApiBaseUrl(address);
    if (!baseUrl) return yield* invalidCredential();
    yield* save({ baseUrl, sealed: compact });
    return { status: "applied", baseUrl } satisfies MeshCodexApiReconcileResult;
  }).pipe(
    Effect.catch((error) =>
      Effect.succeed({
        status: "failed",
        reason: error.detail,
      } satisfies MeshCodexApiReconcileResult),
    ),
  );
});

export const layerClusterAutoSync = Layer.effectDiscard(
  Effect.gen(function* () {
    const serverEnvironment = yield* ServerEnvironment.ServerEnvironment;
    const services = yield* Effect.context<
      | ServerEnvironment.ServerEnvironment
      | ServerSecretStore.ServerSecretStore
      | ServerSettings.ServerSettingsService
    >();
    const runFork = Effect.runForkWith(services);
    const publishOwn = () => {
      runFork(
        serverEnvironment.getDescriptor.pipe(
          Effect.flatMap(({ environmentId }) => publishRecipientToCluster(environmentId)),
          Effect.ignore,
        ),
      );
    };
    const offReady = onNatsMeshReady(() => {
      publishOwn();
    });
    setMeshCodexEnvelopeInstallHandler((sealed) => {
      runFork(
        serverEnvironment.getDescriptor.pipe(
          Effect.flatMap(({ environmentId }) =>
            sealed === null ? remove() : install(environmentId, { sealed }),
          ),
          Effect.ignore,
        ),
      );
    });
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        offReady();
        setMeshCodexEnvelopeInstallHandler(null);
      }),
    );
  }),
);
