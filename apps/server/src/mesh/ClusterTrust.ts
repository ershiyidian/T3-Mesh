// @effect-diagnostics globalDate:off
// @effect-diagnostics nodeBuiltinImport:off -- Ed25519 cluster CA, node certs, CRL epochs, and relay ticket signing.
import * as NodeCrypto from "node:crypto";
import type {
  AuthMcpClientAccess,
  ClusterNodeCertificate,
  ClusterNodeCertificatePayload,
  ClusterRevocationList,
  ClusterRevocationPayload,
  EnvironmentId,
  RelayTicket,
  RelayTicketPayload,
} from "@t3tools/contracts";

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
