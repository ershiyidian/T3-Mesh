import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { Navigate, createFileRoute } from "@tanstack/react-router";

import { useMeshThreadAliasResolution } from "../state/mesh";
import { buildThreadRouteParams } from "../threadRoutes";

// A copied thread link. On the hosted app its chooser shows first; this opens the thread after it.
export const Route = createFileRoute("/threads/$environmentId/$threadId")({
  component: function ThreadLinkRedirect() {
    const params = Route.useParams();
    const aliasResolution = useMeshThreadAliasResolution();
    const canonicalRef = aliasResolution.resolveCanonicalRef({
      environmentId: EnvironmentId.make(params.environmentId),
      threadId: ThreadId.make(params.threadId),
    });
    return (
      <Navigate
        to="/$environmentId/$threadId"
        params={buildThreadRouteParams(canonicalRef)}
        search
        replace
      />
    );
  },
});
