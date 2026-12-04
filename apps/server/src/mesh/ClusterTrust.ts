// @effect-diagnostics globalDate:off globalTimers:off
// @effect-diagnostics nodeBuiltinImport:off -- Ed25519 cluster CA, node certs, CRL epochs, delegated assertions, and relay ticket signing.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { StringCodec, type KV } from "nats";
import {
  AuthAccessWriteScope,
  AuthAdministrativeClientScopes,
  AuthStandardClientScopes,
  EnvironmentId,
  type AuthEnvironmentScope,
  type AuthMcpClientAccess,
  type ClusterNodeCertificate,
  type ClusterNodeCertificatePayload,
  type ClusterRevocationList,
  type ClusterRevocationPayload,
  type ExecutionEnvironmentDescriptor,
  type MeshDelegatedPrincipalAssertion,
  type MeshDelegatedPrincipalPayload,
  type RelayTicket,
  type RelayTicketPayload,
} from "@t3tools/contracts";
import { getActiveNatsRuntime, onNatsMeshReady } from "./NatsMeshPlane.ts";

export const MESH_DELEGATED_ASSERTION_HEADER = "x-t3-mesh-delegated-assertion" as const;
export const MESH_GATEWAY_ORIGIN_HEADER = "x-t3-mesh-gateway-origin" as const;
export const DEFAULT_CLUSTER_ID = "t3-mesh-default-cluster" as const;
export const DEFAULT_DELEGATED_ASSERTION_TTL_MS = 5 * 60_000;
const CLOCK_SKEW_TOLERANCE_MS = 30_000;

export interface ClusterRootCa {
  readonly clusterId: string;
  readonly publicKeyPem: string;
  readonly privateKeyPem: string;
}

export interface NodeKeyPair {
  readonly publicKeyPem: string;
  readonly privateKeyPem: string;
  readonly fingerprint: string;
}

function canonicalJson(value: unknown): Buffer {
  if (value === null || typeof value !== "object") {
    return Buffer.from(JSON.stringify(value), "utf8");
  }
  if (Array.isArray(value)) {
    const parts = value.map((item) => canonicalJson(item).toString("utf8"));
    return Buffer.from(`[${parts.join(",")}]`, "utf8");
  }
  const entries = Object.entries(value as Record<string, unknown>)
    .filter(([, v]) => v !== undefined)
    .sort(([a], [b]) => a.localeCompare(b));
  const body = entries
    .map(([k, v]) => `${JSON.stringify(k)}:${canonicalJson(v).toString("utf8")}`)
    .join(",");
  return Buffer.from(`{${body}}`, "utf8");
}

export function keyFingerprint(publicKeyPem: string): string {
  return NodeCrypto.createHash("sha256").update(publicKeyPem.trim(), "utf8").digest("hex").slice(0, 32);
}

export function generateClusterRootCa(clusterId: string): ClusterRootCa {
  const { publicKey, privateKey } = NodeCrypto.generateKeyPairSync("ed25519");
  return {
    clusterId,
    publicKeyPem: publicKey.export({ type: "spki", format: "pem" }).toString(),
    privateKeyPem: privateKey.export({ type: "pkcs8", format: "pem" }).toString(),
  };
}

export function generateNodeKeyPair(): NodeKeyPair {
  const { publicKey, privateKey } = NodeCrypto.generateKeyPairSync("ed25519");
  const publicKeyPem = publicKey.export({ type: "spki", format: "pem" }).toString();
  return {
    publicKeyPem,
    privateKeyPem: privateKey.export({ type: "pkcs8", format: "pem" }).toString(),
    fingerprint: keyFingerprint(publicKeyPem),
  };
}

function signEd25519(privateKeyPem: string, payload: unknown): string {
  const sig = NodeCrypto.sign(null, canonicalJson(payload), NodeCrypto.createPrivateKey(privateKeyPem));
  return sig.toString("base64url");
}

function verifyEd25519(publicKeyPem: string, payload: unknown, signature: string): boolean {
  try {
    return NodeCrypto.verify(
      null,
      canonicalJson(payload),
      NodeCrypto.createPublicKey(publicKeyPem),
      Buffer.from(signature, "base64url"),
    );
  } catch {
    return false;
  }
}

export function issueNodeCertificate(input: {
  readonly ca: ClusterRootCa;
  readonly environmentId: EnvironmentId;
  readonly nodePublicKeyPem: string;
  readonly maxAccess: AuthMcpClientAccess;
  readonly ttlMs?: number;
  readonly nowMs?: number;
}): ClusterNodeCertificate {
  const now = input.nowMs ?? Date.now();
  const payload: ClusterNodeCertificatePayload = {
    version: 1,
    clusterId: input.ca.clusterId,
    environmentId: input.environmentId,
    publicKeyPem: input.nodePublicKeyPem,
    maxAccess: input.maxAccess,
    issuedAt: now,
    expiresAt: now + (input.ttlMs ?? 30 * 24 * 60 * 60_000),
  };
  return {
    payload,
    signature: signEd25519(input.ca.privateKeyPem, payload),
  };
}

export function issueRevocationList(input: {
  readonly ca: ClusterRootCa;
  readonly clusterEpoch: number;
  readonly revokedEnvironmentIds: ReadonlyArray<EnvironmentId>;
  readonly nowMs?: number;
}): ClusterRevocationList {
  const payload: ClusterRevocationPayload = {
    version: 1,
    clusterId: input.ca.clusterId,
    clusterEpoch: input.clusterEpoch,
    revokedEnvironmentIds: [...new Set(input.revokedEnvironmentIds)],
    issuedAt: input.nowMs ?? Date.now(),
  };
  return {
    payload,
    signature: signEd25519(input.ca.privateKeyPem, payload),
  };
}

export function verifyRevocationList(
  caPublicKeyPem: string,
  expectedClusterId: string,
  crl: ClusterRevocationList,
): boolean {
  if (crl.payload.clusterId !== expectedClusterId) return false;
  if (crl.payload.clusterEpoch < 1) return false;
  return verifyEd25519(caPublicKeyPem, crl.payload, crl.signature);
}

export interface CertVerificationResult {
  readonly ok: boolean;
  readonly reason?: "cluster_mismatch" | "invalid_signature" | "expired" | "revoked";
}

export function verifyNodeCertificate(input: {
  readonly caPublicKeyPem: string;
  readonly clusterId: string;
  readonly cert: ClusterNodeCertificate;
  readonly crl?: ClusterRevocationList | null;
  readonly nowMs?: number;
}): CertVerificationResult {
  const now = input.nowMs ?? Date.now();
  if (input.cert.payload.clusterId !== input.clusterId) {
    return { ok: false, reason: "cluster_mismatch" };
  }
  if (!verifyEd25519(input.caPublicKeyPem, input.cert.payload, input.cert.signature)) {
    return { ok: false, reason: "invalid_signature" };
  }
  if (input.cert.payload.expiresAt <= now) {
    return { ok: false, reason: "expired" };
  }
  if (input.crl && input.crl.payload.revokedEnvironmentIds.includes(input.cert.payload.environmentId)) {
    return { ok: false, reason: "revoked" };
  }
  return { ok: true };
}

export function maxAllowedScopesForPeerAccess(
  access: AuthMcpClientAccess,
): ReadonlySet<AuthEnvironmentScope> {
  if (access === "full-access") {
    return new Set<AuthEnvironmentScope>(AuthAdministrativeClientScopes);
  }
  if (access === "read-only") {
    return new Set<AuthEnvironmentScope>(
      AuthStandardClientScopes.filter((scope) => scope.endsWith(":read")),
    );
  }
  return new Set<AuthEnvironmentScope>(
    AuthStandardClientScopes.filter((scope) => scope !== AuthAccessWriteScope),
  );
}

export function intersectDelegatedScopes(
  delegatedScopes: ReadonlyArray<AuthEnvironmentScope>,
  maxAccess: AuthMcpClientAccess,
): ReadonlyArray<AuthEnvironmentScope> {
  const allowed = maxAllowedScopesForPeerAccess(maxAccess);
  const seen = new Set<AuthEnvironmentScope>();
  const out: Array<AuthEnvironmentScope> = [];
  for (const scope of delegatedScopes) {
    if (allowed.has(scope) && !seen.has(scope)) {
      seen.add(scope);
      out.push(scope);
    }
  }
  return out;
}

function hmacDelegationSecret(peerBearerToken: string): Buffer {
  return NodeCrypto.createHash("sha256")
    .update(`t3-mesh-delegation-v1:${peerBearerToken.trim()}`, "utf8")
    .digest();
}

function signHmacSha256(peerBearerToken: string, payload: unknown): string {
  return NodeCrypto.createHmac("sha256", hmacDelegationSecret(peerBearerToken))
    .update(canonicalJson(payload))
    .digest("base64url");
}

function verifyHmacSha256(peerBearerToken: string, payload: unknown, signature: string): boolean {
  try {
    const expected = NodeCrypto.createHmac("sha256", hmacDelegationSecret(peerBearerToken))
      .update(canonicalJson(payload))
      .digest();
    const provided = Buffer.from(signature, "base64url");
    return (
      expected.byteLength === provided.byteLength &&
      NodeCrypto.timingSafeEqual(expected, provided)
    );
  } catch {
    return false;
  }
}

export function signDelegatedPrincipalAssertion(input: {
  readonly originPrivateKeyPem: string;
  readonly originCertificate: ClusterNodeCertificate;
  readonly targetEnvironmentId: EnvironmentId;
  readonly principalSessionId: string;
  readonly principalSubject: string;
  readonly delegatedScopes: ReadonlyArray<AuthEnvironmentScope>;
  readonly ttlMs?: number;
  readonly nowMs?: number;
}): MeshDelegatedPrincipalAssertion {
  const now = input.nowMs ?? Date.now();
  const payload: MeshDelegatedPrincipalPayload = {
    version: 1,
    clusterId: input.originCertificate.payload.clusterId,
    originEnvironmentId: input.originCertificate.payload.environmentId,
    targetEnvironmentId: input.targetEnvironmentId,
    principalSessionId: input.principalSessionId,
    principalSubject: input.principalSubject,
    delegatedScopes: [...new Set(input.delegatedScopes)],
    issuedAt: now,
    expiresAt: now + (input.ttlMs ?? DEFAULT_DELEGATED_ASSERTION_TTL_MS),
    nonce: NodeCrypto.randomUUID(),
  };
  return {
    scheme: "ed25519-cert",
    payload,
    originCertificate: input.originCertificate,
    signature: signEd25519(input.originPrivateKeyPem, payload),
  };
}

export function signPeerHmacDelegatedAssertion(input: {
  readonly clusterId?: string;
  readonly originEnvironmentId: EnvironmentId;
  readonly targetEnvironmentId: EnvironmentId;
  readonly peerBearerToken: string;
  readonly principalSessionId: string;
  readonly principalSubject: string;
  readonly delegatedScopes: ReadonlyArray<AuthEnvironmentScope>;
  readonly ttlMs?: number;
  readonly nowMs?: number;
}): MeshDelegatedPrincipalAssertion {
  const now = input.nowMs ?? Date.now();
  const payload: MeshDelegatedPrincipalPayload = {
    version: 1,
    clusterId: input.clusterId ?? DEFAULT_CLUSTER_ID,
    originEnvironmentId: input.originEnvironmentId,
    targetEnvironmentId: input.targetEnvironmentId,
    principalSessionId: input.principalSessionId,
    principalSubject: input.principalSubject,
    delegatedScopes: [...new Set(input.delegatedScopes)],
    issuedAt: now,
    expiresAt: now + (input.ttlMs ?? DEFAULT_DELEGATED_ASSERTION_TTL_MS),
    nonce: NodeCrypto.randomUUID(),
  };
  return {
    scheme: "peer-hmac-sha256",
    payload,
    signature: signHmacSha256(input.peerBearerToken, payload),
  };
}

export function encodeDelegatedAssertionHeader(assertion: MeshDelegatedPrincipalAssertion): string {
  return Buffer.from(JSON.stringify(assertion), "utf8").toString("base64url");
}

export function decodeDelegatedAssertionHeader(
  rawHeader: string,
): MeshDelegatedPrincipalAssertion | null {
  try {
    const parsed = JSON.parse(
      Buffer.from(rawHeader.trim(), "base64url").toString("utf8"),
    ) as Partial<MeshDelegatedPrincipalAssertion>;
    if (
      !parsed ||
      (parsed.scheme !== "ed25519-cert" && parsed.scheme !== "peer-hmac-sha256") ||
      typeof parsed.signature !== "string" ||
      !parsed.payload ||
      parsed.payload.version !== 1 ||
      typeof parsed.payload.originEnvironmentId !== "string" ||
      typeof parsed.payload.targetEnvironmentId !== "string" ||
      typeof parsed.payload.principalSessionId !== "string" ||
      typeof parsed.payload.principalSubject !== "string" ||
      !Array.isArray(parsed.payload.delegatedScopes) ||
      typeof parsed.payload.issuedAt !== "number" ||
      typeof parsed.payload.expiresAt !== "number"
    ) {
      return null;
    }
    return parsed as MeshDelegatedPrincipalAssertion;
  } catch {
    return null;
  }
}

export interface DelegatedAssertionVerificationResult {
  readonly ok: boolean;
  readonly reason?: string;
  readonly effectiveScopes?: ReadonlyArray<AuthEnvironmentScope>;
}

export function verifyDelegatedPrincipalAssertion(input: {
  readonly assertion: MeshDelegatedPrincipalAssertion;
  readonly selfEnvironmentId: EnvironmentId;
  readonly caPublicKeyPem?: string | null;
  readonly clusterId?: string | null;
  readonly crl?: ClusterRevocationList | null;
  readonly peerBearerToken?: string | null;
  readonly peerMaxAccess?: AuthMcpClientAccess;
  readonly nowMs?: number;
}): DelegatedAssertionVerificationResult {
  const now = input.nowMs ?? Date.now();
  const { assertion } = input;
  const { payload } = assertion;

  if (payload.version !== 1) {
    return { ok: false, reason: "unsupported_version" };
  }
  if (payload.targetEnvironmentId !== input.selfEnvironmentId) {
    return { ok: false, reason: "target_mismatch" };
  }
  if (payload.issuedAt > now + CLOCK_SKEW_TOLERANCE_MS) {
    return { ok: false, reason: "issued_in_future" };
  }
  if (payload.expiresAt <= now) {
    return { ok: false, reason: "assertion_expired" };
  }
  if (
    input.crl &&
    input.crl.payload.revokedEnvironmentIds.includes(payload.originEnvironmentId)
  ) {
    return { ok: false, reason: "origin_revoked" };
  }

  if (assertion.scheme === "ed25519-cert") {
    if (!assertion.originCertificate || !input.caPublicKeyPem || !input.clusterId) {
      return { ok: false, reason: "missing_cluster_ca" };
    }
    const certResult = verifyNodeCertificate({
      caPublicKeyPem: input.caPublicKeyPem,
      clusterId: input.clusterId,
      cert: assertion.originCertificate,
      ...(input.crl === undefined ? {} : { crl: input.crl }),
      nowMs: now,
    });
    if (!certResult.ok) {
      return { ok: false, reason: `origin_cert_${certResult.reason}` };
    }
    if (payload.originEnvironmentId !== assertion.originCertificate.payload.environmentId) {
      return { ok: false, reason: "origin_identity_mismatch" };
    }
    if (
      !verifyEd25519(
        assertion.originCertificate.payload.publicKeyPem,
        payload,
        assertion.signature,
      )
    ) {
      return { ok: false, reason: "invalid_assertion_signature" };
    }
    return {
      ok: true,
      effectiveScopes: intersectDelegatedScopes(
        payload.delegatedScopes,
        assertion.originCertificate.payload.maxAccess,
      ),
    };
  }

  if (!input.peerBearerToken || !input.peerMaxAccess) {
    return { ok: false, reason: "missing_peer_bearer" };
  }
  if (!verifyHmacSha256(input.peerBearerToken, payload, assertion.signature)) {
    return { ok: false, reason: "invalid_hmac_signature" };
  }
  return {
    ok: true,
    effectiveScopes: intersectDelegatedScopes(payload.delegatedScopes, input.peerMaxAccess),
  };
}

export interface ClusterNodeEndpointAnnouncement {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly endpoints: ReadonlyArray<string>;
  readonly updatedAt: number;
  readonly descriptor?: ExecutionEnvironmentDescriptor;
}

export interface PersistedClusterTrustState {
  readonly clusterId: string;
  readonly selfEnvironmentId: EnvironmentId | null;
  readonly nodeKeyPair: NodeKeyPair;
  readonly caPublicKeyPem: string | null;
  readonly caPrivateKeyPem: string | null;
  readonly certificate: ClusterNodeCertificate | null;
  readonly crl: ClusterRevocationList | null;
}

const sc = StringCodec();
const trustRuntimesByStateDir = new Map<string, ClusterTrustRuntimeState>();
let latestActiveStateDir: string | null = null;

interface ClusterTrustRuntimeState {
  readonly stateDir: string;
  readonly filePath: string;
  state: PersistedClusterTrustState;
  label: string;
  endpoints: Array<string>;
  descriptor: ExecutionEnvironmentDescriptor | undefined;
  kvTrust: KV | null;
  unsubscribeNats: (() => void) | null;
  readonly knownNodes: Map<EnvironmentId, ClusterNodeEndpointAnnouncement>;
}

function sanitizeKey(raw: string): string {
  return raw.replace(/[^a-zA-Z0-9._-]/g, "_");
}

function readEnvironmentIdFallback(stateDir: string): EnvironmentId | null {
  try {
    const p = NodePath.join(stateDir, "environment-id");
    if (NodeFS.existsSync(p)) {
      const raw = NodeFS.readFileSync(p, "utf8").trim();
      if (raw) return EnvironmentId.make(raw);
    }
  } catch {}
  return null;
}

function savePersistedTrustState(filePath: string, state: PersistedClusterTrustState): void {
  try {
    NodeFS.mkdirSync(NodePath.dirname(filePath), { recursive: true });
    const tmp = `${filePath}.tmp-${process.pid}`;
    NodeFS.writeFileSync(tmp, JSON.stringify(state, null, 2), { mode: 0o600 });
    NodeFS.renameSync(tmp, filePath);
  } catch {}
}

function loadOrInitTrustState(
  stateDir: string,
  explicitEnvId?: EnvironmentId,
): PersistedClusterTrustState {
  const filePath = NodePath.join(stateDir, "cluster-trust.json");
  const selfEnvId = explicitEnvId ?? readEnvironmentIdFallback(stateDir);
  try {
    if (NodeFS.existsSync(filePath)) {
      const parsed = JSON.parse(
        NodeFS.readFileSync(filePath, "utf8"),
      ) as Partial<PersistedClusterTrustState>;
      if (
        parsed &&
        typeof parsed.clusterId === "string" &&
        parsed.nodeKeyPair &&
        typeof parsed.nodeKeyPair.publicKeyPem === "string" &&
        typeof parsed.nodeKeyPair.privateKeyPem === "string"
      ) {
        const next: PersistedClusterTrustState = {
          clusterId: parsed.clusterId,
          selfEnvironmentId:
            selfEnvId ?? (parsed.selfEnvironmentId as EnvironmentId | null) ?? null,
          nodeKeyPair: parsed.nodeKeyPair,
          caPublicKeyPem: parsed.caPublicKeyPem ?? null,
          caPrivateKeyPem: parsed.caPrivateKeyPem ?? null,
          certificate: parsed.certificate ?? null,
          crl: parsed.crl ?? null,
        };
        if (next.selfEnvironmentId !== parsed.selfEnvironmentId) {
          savePersistedTrustState(filePath, next);
        }
        return next;
      }
    }
  } catch {}
  const created: PersistedClusterTrustState = {
    clusterId: DEFAULT_CLUSTER_ID,
    selfEnvironmentId: selfEnvId,
    nodeKeyPair: generateNodeKeyPair(),
    caPublicKeyPem: null,
    caPrivateKeyPem: null,
    certificate: null,
    crl: null,
  };
  savePersistedTrustState(filePath, created);
  return created;
}

async function syncClusterTrustWithNats(
  runtime: ClusterTrustRuntimeState,
  bucket: KV,
): Promise<void> {
  runtime.kvTrust = bucket;
  let rootCa: ClusterRootCa | null = null;
  const existingEntry = await bucket.get("root_ca_issuer").catch(() => null);
  if (existingEntry && existingEntry.value.byteLength > 0) {
    try {
      rootCa = JSON.parse(sc.decode(existingEntry.value)) as ClusterRootCa;
    } catch {}
  }
  if (!rootCa) {
    const candidate =
      runtime.state.caPublicKeyPem && runtime.state.caPrivateKeyPem
        ? {
            clusterId: runtime.state.clusterId,
            publicKeyPem: runtime.state.caPublicKeyPem,
            privateKeyPem: runtime.state.caPrivateKeyPem,
          }
        : generateClusterRootCa(runtime.state.clusterId);
    try {
      await bucket.create("root_ca_issuer", sc.encode(JSON.stringify(candidate)));
      rootCa = candidate;
    } catch {
      const raced = await bucket.get("root_ca_issuer").catch(() => null);
      if (raced && raced.value.byteLength > 0) {
        rootCa = JSON.parse(sc.decode(raced.value)) as ClusterRootCa;
      }
    }
  }

  if (rootCa) {
    let cert = runtime.state.certificate;
    const selfEnvId = runtime.state.selfEnvironmentId;
    const needsFreshCert =
      selfEnvId !== null &&
      (!cert ||
        cert.payload.environmentId !== selfEnvId ||
        cert.payload.publicKeyPem !== runtime.state.nodeKeyPair.publicKeyPem ||
        !verifyNodeCertificate({
          caPublicKeyPem: rootCa.publicKeyPem,
          clusterId: rootCa.clusterId,
          cert,
          nowMs: Date.now() + 24 * 60 * 60_000,
        }).ok);
    if (needsFreshCert && selfEnvId) {
      cert = issueNodeCertificate({
        ca: rootCa,
        environmentId: selfEnvId,
        nodePublicKeyPem: runtime.state.nodeKeyPair.publicKeyPem,
        maxAccess: "full-access",
      });
      await bucket
        .put(`cert.${sanitizeKey(selfEnvId)}`, sc.encode(JSON.stringify(cert)))
        .catch(() => {});
    }
    const crlEntry = await bucket.get("crl").catch(() => null);
    let crl = runtime.state.crl;
    if (crlEntry && crlEntry.value.byteLength > 0) {
      try {
        const parsedCrl = JSON.parse(sc.decode(crlEntry.value)) as ClusterRevocationList;
        if (verifyRevocationList(rootCa.publicKeyPem, rootCa.clusterId, parsedCrl)) {
          crl = parsedCrl;
        }
      } catch {}
    }
    runtime.state = {
      ...runtime.state,
      clusterId: rootCa.clusterId,
      caPublicKeyPem: rootCa.publicKeyPem,
      caPrivateKeyPem: rootCa.privateKeyPem,
      certificate: cert,
      crl,
    };
    savePersistedTrustState(runtime.filePath, runtime.state);
  }

  if (runtime.state.selfEnvironmentId) {
    const announcement: ClusterNodeEndpointAnnouncement = {
      environmentId: runtime.state.selfEnvironmentId,
      label: runtime.label,
      endpoints: runtime.endpoints,
      updatedAt: Date.now(),
      ...(runtime.descriptor === undefined ? {} : { descriptor: runtime.descriptor }),
    };
    runtime.knownNodes.set(announcement.environmentId, announcement);
    await bucket
      .put(
        `node_meta.${sanitizeKey(runtime.state.selfEnvironmentId)}`,
        sc.encode(JSON.stringify(announcement)),
      )
      .catch(() => {});
  }

  try {
    const existingKeys: Array<string> = [];
    for await (const k of await bucket.keys()) {
      existingKeys.push(k);
    }
    for (const k of existingKeys) {
      if (!k.startsWith("node_meta.")) continue;
      const entry = await bucket.get(k).catch(() => null);
      if (!entry || entry.value.byteLength === 0) continue;
      try {
        const meta = JSON.parse(sc.decode(entry.value)) as ClusterNodeEndpointAnnouncement;
        if (meta && typeof meta.environmentId === "string" && Array.isArray(meta.endpoints)) {
          runtime.knownNodes.set(meta.environmentId, meta);
        }
      } catch {}
    }
  } catch {}

  void (async () => {
    try {
      const iter = await bucket.watch();
      for await (const entry of iter) {
        if (entry.operation === "DEL" || entry.operation === "PURGE") {
          if (entry.key.startsWith("node_meta.")) {
            for (const [envId] of runtime.knownNodes) {
              if (`node_meta.${sanitizeKey(envId)}` === entry.key) {
                runtime.knownNodes.delete(envId);
              }
            }
          }
          continue;
        }
        if (entry.key === "crl" && runtime.state.caPublicKeyPem) {
          try {
            const nextCrl = JSON.parse(sc.decode(entry.value)) as ClusterRevocationList;
            if (
              verifyRevocationList(
                runtime.state.caPublicKeyPem,
                runtime.state.clusterId,
                nextCrl,
              ) &&
              (!runtime.state.crl ||
                nextCrl.payload.clusterEpoch >= runtime.state.crl.payload.clusterEpoch)
            ) {
              runtime.state = { ...runtime.state, crl: nextCrl };
              savePersistedTrustState(runtime.filePath, runtime.state);
            }
          } catch {}
        } else if (entry.key.startsWith("node_meta.")) {
          try {
            const meta = JSON.parse(sc.decode(entry.value)) as ClusterNodeEndpointAnnouncement;
            if (meta && typeof meta.environmentId === "string" && Array.isArray(meta.endpoints)) {
              runtime.knownNodes.set(meta.environmentId, meta);
            }
          } catch {}
        }
      }
    } catch {}
  })();
}

export function configureClusterTrustRuntime(
  stateDir: string,
  options?: {
    readonly environmentId?: EnvironmentId;
    readonly label?: string;
    readonly endpoints?: ReadonlyArray<string>;
    readonly descriptor?: ExecutionEnvironmentDescriptor;
  },
): PersistedClusterTrustState {
  const resolvedDir = NodePath.resolve(stateDir);
  latestActiveStateDir = resolvedDir;
  let runtime = trustRuntimesByStateDir.get(resolvedDir);
  if (!runtime) {
    const filePath = NodePath.join(resolvedDir, "cluster-trust.json");
    runtime = {
      stateDir: resolvedDir,
      filePath,
      state: loadOrInitTrustState(resolvedDir, options?.environmentId),
      label: options?.label ?? NodeOS.hostname(),
      endpoints: [...(options?.endpoints ?? [])],
      descriptor: options?.descriptor,
      kvTrust: null,
      unsubscribeNats: null,
      knownNodes: new Map(),
    };
    trustRuntimesByStateDir.set(resolvedDir, runtime);
    const captured = runtime;
    captured.unsubscribeNats = onNatsMeshReady(() => {
      const active = getActiveNatsRuntime();
      if (active?.kvTrust) {
        void syncClusterTrustWithNats(captured, active.kvTrust);
      }
    });
  } else {
    let dirty = false;
    if (options?.environmentId && runtime.state.selfEnvironmentId !== options.environmentId) {
      runtime.state = { ...runtime.state, selfEnvironmentId: options.environmentId };
      runtime.descriptor = options.descriptor;
      dirty = true;
    }
    if (options?.label) {
      runtime.label = options.label;
    }
    if (options?.descriptor) {
      runtime.descriptor = options.descriptor;
    }
    if (options?.endpoints && options.endpoints.length > 0) {
      runtime.endpoints = [...new Set([...runtime.endpoints, ...options.endpoints])];
    }
    if (dirty) {
      savePersistedTrustState(runtime.filePath, runtime.state);
    }
    if (runtime.kvTrust && runtime.state.selfEnvironmentId) {
      void syncClusterTrustWithNats(runtime, runtime.kvTrust);
    }
  }
  if (runtime.state.selfEnvironmentId) {
    runtime.knownNodes.set(runtime.state.selfEnvironmentId, {
      environmentId: runtime.state.selfEnvironmentId,
      label: runtime.label,
      endpoints: runtime.endpoints,
      updatedAt: Date.now(),
      ...(runtime.descriptor === undefined ? {} : { descriptor: runtime.descriptor }),
    });
  }
  return runtime.state;
}

export function getClusterTrustState(stateDir?: string): PersistedClusterTrustState | null {
  const key = stateDir ? NodePath.resolve(stateDir) : latestActiveStateDir;
  if (!key) return null;
  return trustRuntimesByStateDir.get(key)?.state ?? null;
}

export function listKnownClusterNodeAnnouncements(
  stateDir?: string,
): ReadonlyArray<ClusterNodeEndpointAnnouncement> {
  const key = stateDir ? NodePath.resolve(stateDir) : latestActiveStateDir;
  if (!key) return [];
  const runtime = trustRuntimesByStateDir.get(key);
  return runtime ? [...runtime.knownNodes.values()] : [];
}

export function issueGatewayDelegatedAssertion(input: {
  readonly stateDir?: string;
  readonly originEnvironmentId: EnvironmentId;
  readonly targetEnvironmentId: EnvironmentId;
  readonly principalSessionId: string;
  readonly principalSubject: string;
  readonly delegatedScopes: ReadonlyArray<AuthEnvironmentScope>;
  readonly peerBearerToken?: string | null;
  readonly ttlMs?: number;
}): MeshDelegatedPrincipalAssertion | null {
  const trust = getClusterTrustState(input.stateDir);
  if (
    trust?.certificate &&
    trust.caPublicKeyPem &&
    trust.certificate.payload.environmentId === input.originEnvironmentId &&
    verifyNodeCertificate({
      caPublicKeyPem: trust.caPublicKeyPem,
      clusterId: trust.clusterId,
      cert: trust.certificate,
      crl: trust.crl,
    }).ok
  ) {
    return signDelegatedPrincipalAssertion({
      originPrivateKeyPem: trust.nodeKeyPair.privateKeyPem,
      originCertificate: trust.certificate,
      targetEnvironmentId: input.targetEnvironmentId,
      principalSessionId: input.principalSessionId,
      principalSubject: input.principalSubject,
      delegatedScopes: input.delegatedScopes,
      ...(input.ttlMs === undefined ? {} : { ttlMs: input.ttlMs }),
    });
  }
  if (input.peerBearerToken && input.peerBearerToken.trim().length > 0) {
    return signPeerHmacDelegatedAssertion({
      clusterId: trust?.clusterId ?? DEFAULT_CLUSTER_ID,
      originEnvironmentId: input.originEnvironmentId,
      targetEnvironmentId: input.targetEnvironmentId,
      peerBearerToken: input.peerBearerToken,
      principalSessionId: input.principalSessionId,
      principalSubject: input.principalSubject,
      delegatedScopes: input.delegatedScopes,
      ...(input.ttlMs === undefined ? {} : { ttlMs: input.ttlMs }),
    });
  }
  return null;
}

export async function revokeEnvironmentInCluster(
  revokedEnvironmentId: EnvironmentId,
  stateDir?: string,
): Promise<ClusterRevocationList | null> {
  const key = stateDir ? NodePath.resolve(stateDir) : latestActiveStateDir;
  if (!key) return null;
  const runtime = trustRuntimesByStateDir.get(key);
  if (!runtime || !runtime.state.caPrivateKeyPem || !runtime.state.caPublicKeyPem) {
    return null;
  }
  const prevEpoch = runtime.state.crl?.payload.clusterEpoch ?? 0;
  const prevRevoked = runtime.state.crl?.payload.revokedEnvironmentIds ?? [];
  const nextCrl = issueRevocationList({
    ca: {
      clusterId: runtime.state.clusterId,
      publicKeyPem: runtime.state.caPublicKeyPem,
      privateKeyPem: runtime.state.caPrivateKeyPem,
    },
    clusterEpoch: prevEpoch + 1,
    revokedEnvironmentIds: [...prevRevoked, revokedEnvironmentId],
  });
  runtime.state = { ...runtime.state, crl: nextCrl };
  savePersistedTrustState(runtime.filePath, runtime.state);
  if (runtime.kvTrust) {
    await runtime.kvTrust.put("crl", sc.encode(JSON.stringify(nextCrl))).catch(() => {});
  }
  return nextCrl;
}

export function signRelayTicket(input: {
  readonly originPrivateKeyPem: string;
  readonly originCertificate: ClusterNodeCertificate;
  readonly relayEnvironmentId: EnvironmentId;
  readonly targetEnvironmentId: EnvironmentId;
  readonly targetHost: string;
  readonly targetPort: number;
  readonly deadlineMs: number;
}): RelayTicket {
  const payload: RelayTicketPayload = {
    version: 1,
    clusterId: input.originCertificate.payload.clusterId,
    originEnvironmentId: input.originCertificate.payload.environmentId,
    relayEnvironmentId: input.relayEnvironmentId,
    targetEnvironmentId: input.targetEnvironmentId,
    targetHost: input.targetHost,
    targetPort: input.targetPort,
    maxRelayHops: 1,
    deadlineMs: input.deadlineMs,
    nonce: NodeCrypto.randomUUID(),
  };
  return {
    payload,
    originCertificate: input.originCertificate,
    signature: signEd25519(input.originPrivateKeyPem, payload),
  };
}

export function verifyRelayTicket(input: {
  readonly caPublicKeyPem: string;
  readonly clusterId: string;
  readonly selfRelayEnvironmentId: EnvironmentId;
  readonly ticket: RelayTicket;
  readonly crl?: ClusterRevocationList | null;
  readonly nowMs?: number;
}): { readonly ok: boolean; readonly reason?: string } {
  const now = input.nowMs ?? Date.now();
  const certCheck = verifyNodeCertificate({
    caPublicKeyPem: input.caPublicKeyPem,
    clusterId: input.clusterId,
    cert: input.ticket.originCertificate,
    ...(input.crl === undefined ? {} : { crl: input.crl }),
    nowMs: now,
  });
  if (!certCheck.ok) {
    return { ok: false, reason: `origin_cert_${certCheck.reason}` };
  }
  if (input.ticket.payload.clusterId !== input.clusterId) {
    return { ok: false, reason: "cluster_mismatch" };
  }
  if (input.ticket.payload.relayEnvironmentId !== input.selfRelayEnvironmentId) {
    return { ok: false, reason: "wrong_relay_node" };
  }
  if (input.ticket.payload.originEnvironmentId !== input.ticket.originCertificate.payload.environmentId) {
    return { ok: false, reason: "origin_identity_mismatch" };
  }
  if (input.ticket.payload.deadlineMs <= now) {
    return { ok: false, reason: "deadline_expired" };
  }
  if (
    !verifyEd25519(
      input.ticket.originCertificate.payload.publicKeyPem,
      input.ticket.payload,
      input.ticket.signature,
    )
  ) {
    return { ok: false, reason: "invalid_ticket_signature" };
  }
  return { ok: true };
}
