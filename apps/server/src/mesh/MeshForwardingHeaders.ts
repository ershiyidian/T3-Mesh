// @effect-diagnostics globalDate:off
// @effect-diagnostics nodeBuiltinImport:off -- End-to-end idempotency key hashing and deadline propagation.
import * as NodeCrypto from "node:crypto";
import type { EnvironmentId } from "@t3tools/contracts";

export const ORIGIN_ENVIRONMENT_HEADER = "t3-origin-environment";
export const ORIGIN_NAMESPACE_HEADER = "t3-origin-request-namespace";
export const DEADLINE_MS_HEADER = "t3-deadline-ms";

export function computeEndToEndRequestId(input: {
  readonly originEnvironmentId: EnvironmentId;
  readonly originRequestNamespace: string;
  readonly clientRequestId: string;
}): string {
  const digest = NodeCrypto.createHash("sha256")
    .update(`${input.originEnvironmentId}\n${input.originRequestNamespace}\n${input.clientRequestId}`, "utf8")
    .digest("hex");
  return `e2e:${digest}`;
}

export function computeRemainingDeadlineMs(input: {
  readonly incomingDeadlineMs?: number;
  readonly defaultBudgetMs: number;
  readonly hopOverheadMs?: number;
  readonly nowMs?: number;
}): { readonly remainingMs: number; readonly nextDeadlineMs: number; readonly expired: boolean } {
  const now = input.nowMs ?? Date.now();
  const overhead = input.hopOverheadMs ?? 1_500;
  const effectiveDeadline =
    input.incomingDeadlineMs !== undefined
      ? Math.min(input.incomingDeadlineMs, now + input.defaultBudgetMs)
      : now + input.defaultBudgetMs;
  const remainingMs = effectiveDeadline - now - overhead;
  if (remainingMs <= 0) {
    return { remainingMs: 0, nextDeadlineMs: now, expired: true };
  }
  return { remainingMs, nextDeadlineMs: now + remainingMs, expired: false };
}
