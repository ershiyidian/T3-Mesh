import { createFileRoute } from "@tanstack/react-router";
import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { ConnectionsSettings } from "../components/settings/ConnectionsSettings";

function SettingsConnectionsRoute() {
  const { backupFrom, backupThread } = Route.useSearch();
  return (
    <ConnectionsSettings
      view="environments"
      backupSource={
        backupFrom && backupThread
          ? { environmentId: EnvironmentId.make(backupFrom), threadId: ThreadId.make(backupThread) }
          : undefined
      }
    />
  );
}

export const Route = createFileRoute("/_chat/settings/connections")({
  validateSearch: (search: Record<string, unknown>) => ({
    ...(typeof search.backupFrom === "string" ? { backupFrom: search.backupFrom } : {}),
    ...(typeof search.backupThread === "string" ? { backupThread: search.backupThread } : {}),
  }),
  component: SettingsConnectionsRoute,
});
