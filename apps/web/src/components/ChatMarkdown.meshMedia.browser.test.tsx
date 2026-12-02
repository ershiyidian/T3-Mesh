import type { PreparedConnection } from "@t3tools/client-runtime/connection";
import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";

import { render } from "../../test/render";
import "../index.css";

const PNG_DATA_URI =
  "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+X2ZkAAAAASUVORK5CYII=";

const requestedAssets = vi.hoisted(() => [] as Array<{ environmentId: string; resource: unknown }>);

vi.mock(import("~/state/assets"), async (original) => {
  const { AsyncResult, Atom } = await import("effect/reactivity");
  const createUrl = Atom.family((key: string) =>
    Atom.make(() => {
      const parsed = JSON.parse(key) as { environmentId: string; resource: unknown };
      requestedAssets.push(parsed);
      return AsyncResult.success({
        relativeUrl: PNG_DATA_URI,
        expiresAt: Number.MAX_SAFE_INTEGER,
      });
    }).pipe(Atom.keepAlive),
  );
  const actual = await original();
  return {
    ...actual,
    assetEnvironment: {
      ...actual.assetEnvironment,
      createUrl: (target: { readonly environmentId: string; readonly input: { readonly resource: unknown } }) =>
        createUrl(
          JSON.stringify({
            environmentId: target.environmentId,
            resource: target.input.resource,
          }),
        ),
    },
  };
});

vi.mock(import("~/state/session"), async (original) => {
  const { Option } = await import("effect");
  const { PrimaryConnectionTarget } = await import("@t3tools/client-runtime/connection");
  const { AuthStandardClientScopes, EnvironmentId } = await import("@t3tools/contracts");
  const target = new PrimaryConnectionTarget({
    environmentId: EnvironmentId.make("env-entry"),
    label: "EntryNode",
    httpBaseUrl: "http://localhost:1",
    wsBaseUrl: "ws://localhost:1",
  });
  const prepared: PreparedConnection = {
    environmentId: target.environmentId,
    label: target.label,
    httpBaseUrl: target.httpBaseUrl,
    socketUrl: target.wsBaseUrl,
    httpAuthorization: null,
    target,
  };
  const granted = new Set<string>(AuthStandardClientScopes);
  const hasScope = (environmentId: unknown, scope: string) =>
    environmentId !== null && granted.has(scope);
  return {
    ...(await original()),
    usePreparedConnection: () => Option.some(prepared),
    useEnvironmentScope: hasScope as never,
    readEnvironmentScope: hasScope as never,
  };
});

vi.mock(import("~/state/filesystem"), async (original) => ({
  ...(await original()),
  useFilesystemReadAccess: () => ({ canReadFiles: true, isPending: false, error: null }),
}));

vi.mock(import("~/state/server"), async (original) => {
  const actual = await original();
  const { Atom } = await import("effect/reactivity");
  const noConfig = Atom.make(null);
  return {
    ...actual,
    serverEnvironment: {
      ...actual.serverEnvironment,
      configValueAtom: (() => noConfig) as never,
    },
  };
});

import ChatMarkdown from "./ChatMarkdown";

describe("ChatMarkdown mesh-media rendering", () => {
  it("resolves mesh-media AssetResource and renders actual loaded <img> elements for both /api/mesh/media/ and t3-mesh-media://", async () => {
    requestedAssets.length = 0;
    const mediaId =
      "sha256-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const relativeRef = `/api/mesh/media/${mediaId}?owner=env-s1`;
    const schemeRef = `t3-mesh-media://${mediaId}?owner=env-s1`;

    await using screen = await render(
      <ChatMarkdown
        text={`![RelFig](${relativeRef})\n\n![SchemeFig](${schemeRef})`}
        cwd="/repo"
        environmentId={EnvironmentId.make("env-entry")}
        threadRef={{
          environmentId: EnvironmentId.make("env-entry"),
          threadId: ThreadId.make("thread-mesh-media"),
        }}
      />,
    );

    await vi.waitFor(() => {
      const imgs = [...screen.container.querySelectorAll("img")];
      expect(imgs.length).toBe(2);
      const byAlt = new Map(imgs.map((img) => [img.getAttribute("alt"), img]));
      const relImg = byAlt.get("RelFig");
      const schemeImg = byAlt.get("SchemeFig");
      expect(relImg).toBeDefined();
      expect(schemeImg).toBeDefined();
      expect(relImg!.getAttribute("src")).toBe(PNG_DATA_URI);
      expect(schemeImg!.getAttribute("src")).toBe(PNG_DATA_URI);
      expect(relImg!.complete && relImg!.naturalWidth > 0).toBe(true);
      expect(schemeImg!.complete && schemeImg!.naturalWidth > 0).toBe(true);
    });

    expect(requestedAssets).toContainEqual({
      environmentId: "env-entry",
      resource: {
        _tag: "mesh-media",
        mediaId,
        ownerEnvironmentId: "env-s1",
      },
    });
  });
});
