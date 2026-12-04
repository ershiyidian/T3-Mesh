import {
  AuthAdministrativeClientScopes,
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthAccessWriteScope,
  AuthStandardClientScopes,
  EnvironmentId,
} from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";

import {
  generateClusterRootCa,
  generateNodeKeyPair,
  intersectDelegatedScopes,
  issueNodeCertificate,
  issueRevocationList,
  signDelegatedPrincipalAssertion,
  signPeerHmacDelegatedAssertion,
  verifyDelegatedPrincipalAssertion,
  verifyNodeCertificate,
} from "./ClusterTrust.ts";

const origin = EnvironmentId.make("mesh-origin");
const target = EnvironmentId.make("mesh-target");

describe("ClusterTrust", () => {
  it("verifies certificates, rejects tampering, and applies revocations immediately", () => {
    const ca = generateClusterRootCa("test-cluster");
    const node = generateNodeKeyPair();
    const certificate = issueNodeCertificate({
      ca,
      environmentId: origin,
      nodePublicKeyPem: node.publicKeyPem,
      maxAccess: "full-access",
      nowMs: 10_000,
    });
    const crl = issueRevocationList({
      ca,
      clusterEpoch: 1,
      revokedEnvironmentIds: [origin],
      nowMs: 10_001,
    });

    expect(verifyNodeCertificate({
      caPublicKeyPem: ca.publicKeyPem,
      clusterId: ca.clusterId,
      cert: certificate,
      nowMs: 11_000,
    }).ok).toBe(true);
    expect(verifyNodeCertificate({
      caPublicKeyPem: ca.publicKeyPem,
      clusterId: ca.clusterId,
      cert: { ...certificate, payload: { ...certificate.payload, environmentId: target } },
      nowMs: 11_000,
    }).reason).toBe("invalid_signature");
    expect(verifyNodeCertificate({
      caPublicKeyPem: ca.publicKeyPem,
      clusterId: ca.clusterId,
      cert: certificate,
      crl,
      nowMs: 11_000,
    }).reason).toBe("revoked");
    expect(verifyNodeCertificate({
      caPublicKeyPem: ca.publicKeyPem,
      clusterId: ca.clusterId,
      cert: certificate,
      nowMs: certificate.payload.expiresAt,
    }).reason).toBe("expired");
  });

  it("verifies certificate assertions and limits scopes to the issuer certificate", () => {
    const ca = generateClusterRootCa("test-cluster");
    const node = generateNodeKeyPair();
    const certificate = issueNodeCertificate({
      ca,
      environmentId: origin,
      nodePublicKeyPem: node.publicKeyPem,
      maxAccess: "read-only",
      nowMs: 10_000,
    });
    const assertion = signDelegatedPrincipalAssertion({
      originPrivateKeyPem: node.privateKeyPem,
      originCertificate: certificate,
      targetEnvironmentId: target,
      principalSessionId: "session-1",
      principalSubject: "user@example.test",
      delegatedScopes: AuthAdministrativeClientScopes,
      nowMs: 11_000,
    });

    expect(verifyDelegatedPrincipalAssertion({
      assertion,
      selfEnvironmentId: target,
      caPublicKeyPem: ca.publicKeyPem,
      clusterId: ca.clusterId,
      nowMs: 12_000,
    })).toMatchObject({ ok: true, effectiveScopes: AuthAdministrativeClientScopes.filter((scope) => scope.endsWith(":read")) });
    expect(verifyDelegatedPrincipalAssertion({
      assertion: { ...assertion, payload: { ...assertion.payload, principalSubject: "forged" } },
      selfEnvironmentId: target,
      caPublicKeyPem: ca.publicKeyPem,
      clusterId: ca.clusterId,
      nowMs: 12_000,
    }).reason).toBe("invalid_assertion_signature");
    expect(verifyDelegatedPrincipalAssertion({
      assertion,
      selfEnvironmentId: target,
      caPublicKeyPem: ca.publicKeyPem,
      clusterId: ca.clusterId,
      nowMs: assertion.payload.expiresAt,
    }).reason).toBe("assertion_expired");
  });

  it("verifies PeerLink HMAC assertions and intersects approval-level scopes", () => {
    const assertion = signPeerHmacDelegatedAssertion({
      originEnvironmentId: origin,
      targetEnvironmentId: target,
      peerBearerToken: "peer-token",
      principalSessionId: "session-2",
      principalSubject: "user@example.test",
      delegatedScopes: AuthAdministrativeClientScopes,
      nowMs: 10_000,
    });

    expect(verifyDelegatedPrincipalAssertion({
      assertion,
      selfEnvironmentId: target,
      peerBearerToken: "peer-token",
      peerMaxAccess: "approval-required",
      nowMs: 11_000,
    })).toMatchObject({
      ok: true,
      effectiveScopes: AuthStandardClientScopes.filter((scope) => scope !== AuthAccessWriteScope),
    });
    expect(verifyDelegatedPrincipalAssertion({
      assertion,
      selfEnvironmentId: target,
      peerBearerToken: "peer-token",
      peerMaxAccess: "full-access",
      nowMs: 11_000,
    }).effectiveScopes).toEqual(AuthAdministrativeClientScopes);
    expect(verifyDelegatedPrincipalAssertion({
      assertion,
      selfEnvironmentId: target,
      peerBearerToken: "wrong-token",
      peerMaxAccess: "full-access",
      nowMs: 11_000,
    }).reason).toBe("invalid_hmac_signature");
    expect(intersectDelegatedScopes(
      [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
      "read-only",
    )).toEqual([AuthOrchestrationReadScope]);
  });
});
