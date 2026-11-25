import {
  AuthAccessReadScope,
  AuthOrchestrationReadScope,
  type EnvironmentId,
  type ScopedProjectRef,
} from "@t3tools/contracts";
import { useGT } from "gt-react";
import { useProject } from "../../state/entities";
import { useEnvironment } from "../../state/environments";
import { peerLinkEnvironment, useLinkedEnvironments } from "../../state/peerLinks";
import { useEnvironmentQuery } from "../../state/query";
import { useEnvironmentScope } from "../../state/session";

export function usePrimaryWorkspace(
  environmentId: EnvironmentId,
  primary: ScopedProjectRef | null,
) {
  const gt = useGT();
  const directProject = useProject(primary);
  const environment = useEnvironment(primary?.environmentId ?? null);
  const directConnected = environment?.connection.phase === "connected";
  const canReadLinks = useEnvironmentScope(environmentId, AuthAccessReadScope);
  const canReadProjects = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const linkedNames = useLinkedEnvironments(primary === null ? null : environmentId);
  const peerProject = useEnvironmentQuery(
    primary !== null &&
      primary.environmentId !== environmentId &&
      (directProject === null || !directConnected) &&
      canReadLinks &&
      canReadProjects
      ? peerLinkEnvironment.readProject({ environmentId, input: primary })
      : null,
  );
  const project = directConnected
    ? (directProject ?? peerProject.data?.project)
    : (peerProject.data?.project ?? directProject);
  const remoteTarget = peerProject.data?.remoteOpenTargets[0];
  return {
    project,
    remoteTarget: directConnected ? undefined : remoteTarget,
    connected: directConnected || remoteTarget !== undefined,
    label:
      primary === null
        ? null
        : (environment?.label ?? linkedNames.get(primary.environmentId) ?? primary.environmentId),
    error: project
      ? null
      : (peerProject.error ??
        (primary !== null &&
        primary.environmentId !== environmentId &&
        environment?.connection.phase !== "connected" &&
        (!canReadLinks || !canReadProjects)
          ? gt("The environment request failed.")
          : null)),
  };
}
