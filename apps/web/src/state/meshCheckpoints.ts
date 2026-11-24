import { createMeshCheckpointEnvironmentAtoms } from "@t3tools/client-runtime/state/mesh-checkpoints";
import {
  AuthAccessWriteScope,
  AuthFilesystemWriteScope,
  AuthOrchestrationOperateScope,
  type EnvironmentId,
} from "@t3tools/contracts";
import { connectionAtomRuntime } from "../connection/runtime";
import { useEnvironmentScope, useEnvironmentsWithScope } from "./session";

export const meshCheckpointEnvironment =
  createMeshCheckpointEnvironmentAtoms(connectionAtomRuntime);

export function useCheckpointAccess(environmentId: EnvironmentId | null) {
  const access = useEnvironmentScope(environmentId, AuthAccessWriteScope);
  const workspace = useEnvironmentScope(environmentId, AuthFilesystemWriteScope);
  const orchestration = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  return access && workspace && orchestration;
}

export function useCheckpointEnvironments<T extends { readonly environmentId: EnvironmentId }>(
  environments: ReadonlyArray<T>,
): ReadonlyArray<T> {
  const access = useEnvironmentsWithScope(environments, AuthAccessWriteScope);
  const workspace = useEnvironmentsWithScope(environments, AuthFilesystemWriteScope);
  const orchestration = useEnvironmentsWithScope(environments, AuthOrchestrationOperateScope);
  return environments.filter(
    ({ environmentId }) =>
      access.has(environmentId) && workspace.has(environmentId) && orchestration.has(environmentId),
  );
}
