import { describe, expect, it } from "@effect/vitest";

import {
  buildEasyTierCliArgs,
  countRemotePeers,
  parseConnectorUrls,
  parseEasyTierPeerUris,
  parseEasyTierRpcPortal,
  planEasyTierRepair,
  resolveBundledEasyTierDir,
  resolveDesktopEasyTierRuntime,
  resolveEasyTierStartCommand,
  shouldAttemptEasyTierStart,
  shouldRepairEasyTierConnectors,
} from "./DesktopEasyTierSupervisor.ts";

describe("DesktopEasyTierSupervisor", () => {
  it("parses unique [[peer]] URIs from easytier.toml and ignores comments/other sections", () => {
    const toml = `
instance_name = "t3-mesh-desktop"
[flags]
default_protocol = "tcp"
uri = "udp://should-ignore:11010"

[[peer]]
# primary tcp
uri = "tcp://139.196.215.153:11010"

[[peer]]
uri = "udp://139.196.215.153:11010" # fallback udp

[[peer]]
uri = "tcp://139.196.215.153:11010"
`;
    expect(parseEasyTierPeerUris(toml)).toEqual([
      "tcp://139.196.215.153:11010",
      "udp://139.196.215.153:11010",
    ]);
  });

  it("parses connector list JSON from easytier-cli", () => {
    const json = JSON.stringify([
      { url: { url: "udp://139.196.215.153:11010" } },
      { url: { url: "tcp://139.196.215.153:11010" } },
    ]);
    expect(parseConnectorUrls(json)).toEqual([
      "udp://139.196.215.153:11010",
      "tcp://139.196.215.153:11010",
    ]);
    expect(parseConnectorUrls("not-json")).toEqual([]);
  });

  it("counts remote peers excluding Local", () => {
    const json = JSON.stringify([
      { ipv4: "10.144.144.100", cost: "Local" },
      { ipv4: "10.144.144.254", cost: "p2p" },
      { ipv4: "10.144.144.3", cost: "relay(2)" },
    ]);
    expect(countRemotePeers(json)).toBe(2);
    expect(countRemotePeers(JSON.stringify([{ ipv4: "10.144.144.100", cost: "Local" }]))).toBe(0);
    expect(
      countRemotePeers(
        JSON.stringify([
          { ipv4: "10.144.144.3", cost: "relay(2)", loss_rate: "100.0%" },
          { ipv4: "10.144.144.2", cost: "p2p", loss_rate: "0.0%" },
        ]),
      ),
    ).toBe(1);
    expect(countRemotePeers("{invalid")).toBeNull();
  });

  it("adds missing connectors before attempting recycle", () => {
    const plan = planEasyTierRepair({
      desiredUris: ["tcp://139.196.215.153:11010", "udp://139.196.215.153:11010"],
      currentConnectors: ["udp://139.196.215.153:11010"],
      remotePeerCount: 0,
      consecutiveZeroPeerChecks: 3,
      nowMs: 100_000,
      lastRecycleAtMs: 0,
    });
    expect(plan).toEqual({
      action: "add-missing",
      missingUris: ["tcp://139.196.215.153:11010"],
    });
  });

  it("requires consecutive zero-peer checks before recycling and enforces cooldown", () => {
    const desiredUris = ["tcp://139.196.215.153:11010", "udp://139.196.215.153:11010"];
    expect(
      planEasyTierRepair({
        desiredUris,
        currentConnectors: desiredUris,
        remotePeerCount: 0,
        consecutiveZeroPeerChecks: 1,
        nowMs: 100_000,
        lastRecycleAtMs: 0,
      }),
    ).toEqual({ action: "noop" });

    expect(
      planEasyTierRepair({
        desiredUris,
        currentConnectors: desiredUris,
        remotePeerCount: 0,
        consecutiveZeroPeerChecks: 2,
        nowMs: 130_000,
        lastRecycleAtMs: 0,
      }),
    ).toEqual({ action: "recycle-connectors", uris: desiredUris });

    expect(
      planEasyTierRepair({
        desiredUris,
        currentConnectors: desiredUris,
        remotePeerCount: 0,
        consecutiveZeroPeerChecks: 3,
        nowMs: 150_000,
        lastRecycleAtMs: 130_000,
      }),
    ).toEqual({ action: "noop" });

    expect(
      planEasyTierRepair({
        desiredUris,
        currentConnectors: desiredUris,
        remotePeerCount: 0,
        consecutiveZeroPeerChecks: 1,
        nowMs: 200_000,
        lastRecycleAtMs: 130_000,
      }),
    ).toEqual({ action: "noop" });

    expect(
      planEasyTierRepair({
        desiredUris,
        currentConnectors: desiredUris,
        remotePeerCount: 0,
        consecutiveZeroPeerChecks: 2,
        nowMs: 200_000,
        lastRecycleAtMs: 130_000,
      }),
    ).toEqual({ action: "recycle-connectors", uris: desiredUris });
  });

  it("triggers daemon start on startup or power-resume and respects cooldown", () => {
    expect(
      shouldAttemptEasyTierStart({
        reason: "power-resume",
        consecutiveProbeFailures: 1,
        nowMs: 10_000,
        lastStartAttemptAtMs: 0,
      }),
    ).toBe(true);
    expect(
      shouldAttemptEasyTierStart({
        reason: "periodic",
        consecutiveProbeFailures: 2,
        nowMs: 30_000,
        lastStartAttemptAtMs: 10_000,
      }),
    ).toBe(false);
    expect(resolveEasyTierStartCommand("win32")?.args).toEqual(["/Run", "/TN", "T3-Mesh-EasyTier"]);
  });

  it("prefers bundled EasyTier over user home binaries without PATH and stays idle without easytier.toml", () => {
    const existing = new Set([
      "/app/resources/easytier/easytier-core",
      "/app/resources/easytier/easytier-cli",
      "/home/alice/.t3-mesh/easytier/easytier-core",
      "/home/alice/.t3-mesh/easytier/easytier-cli",
    ]);
    const existsSync = (candidate: string) => existing.has(candidate.replaceAll("\\", "/"));

    const bundledDir = resolveBundledEasyTierDir({
      platform: "linux",
      processArch: "x64",
      isPackaged: true,
      isDevelopment: false,
      resourcesPath: "/app/resources",
      rootDir: "/repo",
      resolveResourcePathCandidates: (fileName) => [`/app/resources/${fileName}`],
      existsSync,
    });
    expect(bundledDir?.replaceAll("\\", "/")).toBe("/app/resources/easytier");

    expect(
      resolveDesktopEasyTierRuntime({
        platform: "linux",
        homeDir: "/home/alice",
        baseDir: "/home/alice/.t3-mesh",
        bundledDir,
        existsSync,
      }),
    ).toBeNull();

    existing.add("/home/alice/.t3-mesh/easytier/easytier.toml");
    const runtime = resolveDesktopEasyTierRuntime({
      platform: "linux",
      homeDir: "/home/alice",
      baseDir: "/home/alice/.t3-mesh",
      bundledDir,
      existsSync,
    });
    expect(runtime?.corePath?.replaceAll("\\", "/")).toBe("/app/resources/easytier/easytier-core");
    expect(runtime?.cliPath.replaceAll("\\", "/")).toBe("/app/resources/easytier/easytier-cli");
    expect(runtime?.tomlPath.replaceAll("\\", "/")).toBe(
      "/home/alice/.t3-mesh/easytier/easytier.toml",
    );

    expect(
      resolveDesktopEasyTierRuntime({
        platform: "linux",
        homeDir: "/home/alice",
        baseDir: "/home/alice/.t3-mesh",
        bundledDir,
        disabled: true,
        existsSync,
      }),
    ).toBeNull();
  });

  it("resolves dev .t3/bundle/<platform>-<arch>/easytier and launches bundled core directly", () => {
    const existing = new Set([
      "/repo/.t3/bundle/win32-x64/easytier/easytier-core.exe",
      "/repo/.t3/bundle/win32-x64/easytier/easytier-cli.exe",
    ]);
    const bundledDir = resolveBundledEasyTierDir({
      platform: "win32",
      processArch: "x64",
      isPackaged: false,
      isDevelopment: true,
      resourcesPath: "/app/resources",
      rootDir: "/repo",
      resolveResourcePathCandidates: (fileName) => [`/app/resources/${fileName}`],
      existsSync: (candidate) => existing.has(candidate.replaceAll("\\", "/")),
    });
    expect(bundledDir?.replaceAll("\\", "/")).toBe("/repo/.t3/bundle/win32-x64/easytier");

    const startCmd = resolveEasyTierStartCommand("win32", {
      corePath: "/repo/.t3/bundle/win32-x64/easytier/easytier-core.exe",
      tomlPath: "/home/alice/.t3-mesh/easytier/easytier.toml",
    });
    expect(startCmd).toEqual({
      file: "/repo/.t3/bundle/win32-x64/easytier/easytier-core.exe",
      args: [
        "--config-file",
        "/home/alice/.t3-mesh/easytier/easytier.toml",
        "--disable-env-parsing",
      ],
      cwd: "/repo/.t3/bundle/win32-x64/easytier",
      mode: "bundled-core",
    });
  });

  it("parses non-default local rpc_portal and avoids repairing external processes in bundled mode", () => {
    expect(parseEasyTierRpcPortal('rpc_portal = "127.0.0.1:15889"\n[flags]\n')).toBe(
      "127.0.0.1:15889",
    );
    expect(parseEasyTierRpcPortal('rpc_portal = "15890" # custom port\n')).toBe("127.0.0.1:15890");
    expect(parseEasyTierRpcPortal('rpc_portal = "[::1]:15891"\n')).toBe("[::1]:15891");
    expect(parseEasyTierRpcPortal('rpc_portal = "0.0.0.0:15888"\n')).toBeNull();
    expect(parseEasyTierRpcPortal('instance_name = "x"\n')).toBeNull();

    expect(buildEasyTierCliArgs(["-o", "json", "peer", "list"], "127.0.0.1:15889")).toEqual([
      "-p",
      "127.0.0.1:15889",
      "-o",
      "json",
      "peer",
      "list",
    ]);
    expect(buildEasyTierCliArgs(["-o", "json", "peer", "list"], null)).toEqual([
      "-o",
      "json",
      "peer",
      "list",
    ]);

    expect(shouldRepairEasyTierConnectors({ isBundledCoreMode: true, ownsProcess: false })).toBe(
      false,
    );
    expect(shouldRepairEasyTierConnectors({ isBundledCoreMode: true, ownsProcess: true })).toBe(
      true,
    );
    expect(shouldRepairEasyTierConnectors({ isBundledCoreMode: false, ownsProcess: false })).toBe(
      true,
    );
  });
});
