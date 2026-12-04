import * as Schema from "effect/Schema";
import { AuthEnvironmentScope, AuthMcpClientAccess } from "./auth.ts";
import { EnvironmentId, TrimmedNonEmptyString } from "./baseSchemas.ts";

export const LamportClock = Schema.Struct({
  rev: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  nodeId: EnvironmentId,
});
export type LamportClock = typeof LamportClock.Type;

export const ClusterNodeCertificatePayload = Schema.Struct({
  version: Schema.Literal(1),
  clusterId: TrimmedNonEmptyString,
  environmentId: EnvironmentId,
  publicKeyPem: TrimmedNonEmptyString,
  maxAccess: AuthMcpClientAccess,
  issuedAt: Schema.Int,
  expiresAt: Schema.Int,
});
export type ClusterNodeCertificatePayload = typeof ClusterNodeCertificatePayload.Type;

export const ClusterNodeCertificate = Schema.Struct({
  payload: ClusterNodeCertificatePayload,
  signature: TrimmedNonEmptyString,
});
export type ClusterNodeCertificate = typeof ClusterNodeCertificate.Type;

export const ClusterRevocationPayload = Schema.Struct({
  version: Schema.Literal(1),
  clusterId: TrimmedNonEmptyString,
  clusterEpoch: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  revokedEnvironmentIds: Schema.Array(EnvironmentId),
  issuedAt: Schema.Int,
});
export type ClusterRevocationPayload = typeof ClusterRevocationPayload.Type;

export const ClusterRevocationList = Schema.Struct({
  payload: ClusterRevocationPayload,
  signature: TrimmedNonEmptyString,
});
export type ClusterRevocationList = typeof ClusterRevocationList.Type;

export const GossipNodeBeacon = Schema.Struct({
  version: Schema.Literal(1),
  clusterId: TrimmedNonEmptyString,
  environmentId: EnvironmentId,
  clusterEpoch: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  certFingerprint: TrimmedNonEmptyString,
  displayName: TrimmedNonEmptyString,
  nameClock: LamportClock,
  bundleVersion: Schema.NullOr(Schema.String),
  endpoints: Schema.Array(TrimmedNonEmptyString),
  capabilities: Schema.Struct({
    hasNativeCodex: Schema.Boolean,
    canRelay: Schema.Boolean,
    easytierMode: Schema.Literals(["tun", "no_tun", "external"]),
  }),
  catalogDigest: TrimmedNonEmptyString,
  seenAt: Schema.Int,
});
export type GossipNodeBeacon = typeof GossipNodeBeacon.Type;

export const RelayTicketPayload = Schema.Struct({
  version: Schema.Literal(1),
  clusterId: TrimmedNonEmptyString,
  originEnvironmentId: EnvironmentId,
  relayEnvironmentId: EnvironmentId,
  targetEnvironmentId: EnvironmentId,
  targetHost: TrimmedNonEmptyString,
  targetPort: Schema.Int.check(Schema.isGreaterThan(0)),
  maxRelayHops: Schema.Literal(1),
  deadlineMs: Schema.Int,
  nonce: TrimmedNonEmptyString,
});
export type RelayTicketPayload = typeof RelayTicketPayload.Type;

export const RelayTicket = Schema.Struct({
  payload: RelayTicketPayload,
  originCertificate: ClusterNodeCertificate,
  signature: TrimmedNonEmptyString,
});
export type RelayTicket = typeof RelayTicket.Type;

export const MeshDelegatedPrincipalPayload = Schema.Struct({
  version: Schema.Literal(1),
  clusterId: TrimmedNonEmptyString,
  originEnvironmentId: EnvironmentId,
  targetEnvironmentId: EnvironmentId,
  principalSessionId: TrimmedNonEmptyString,
  principalSubject: TrimmedNonEmptyString,
  delegatedScopes: Schema.Array(AuthEnvironmentScope),
  issuedAt: Schema.Int,
  expiresAt: Schema.Int,
  nonce: TrimmedNonEmptyString,
});
export type MeshDelegatedPrincipalPayload = typeof MeshDelegatedPrincipalPayload.Type;

export const MeshDelegatedPrincipalAssertion = Schema.Struct({
  scheme: Schema.Literals(["ed25519-cert", "peer-hmac-sha256"]),
  payload: MeshDelegatedPrincipalPayload,
  originCertificate: Schema.optionalKey(ClusterNodeCertificate),
  signature: TrimmedNonEmptyString,
});
export type MeshDelegatedPrincipalAssertion = typeof MeshDelegatedPrincipalAssertion.Type;
