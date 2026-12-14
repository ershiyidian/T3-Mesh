import { resolveWriterTarget, useMeshThreadAliasResolution } from "../state/mesh";
import type { ScopedThreadRef } from "@t3tools/contracts";
import { useParams } from "@tanstack/react-router";

import {
  resolveThreadRouteRef,
  resolveThreadRouteTarget,
  type ThreadRouteTarget,
} from "../threadRoutes";

function useThreadRouteIds() {
  const environmentId = useParams({ strict: false, select: (params) => params.environmentId });
  const threadId = useParams({ strict: false, select: (params) => params.threadId });
  return { environmentId, threadId };
}

export function useThreadRouteTarget(raw = false): ThreadRouteTarget | null {
  const { environmentId, threadId } = useThreadRouteIds();
  const draftId = useParams({ strict: false, select: (params) => params.draftId });
  const target = resolveThreadRouteTarget({ environmentId, threadId, draftId });
  const resolution = useMeshThreadAliasResolution();
  return raw ? target : resolveWriterTarget(target, resolution);
}

export function useThreadRouteRef(): ScopedThreadRef | null {
  const ref = resolveThreadRouteRef(useThreadRouteIds());
  const aliases = useMeshThreadAliasResolution();
  return ref && aliases.resolveWriterRef(ref);
}
