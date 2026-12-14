import * as HostProcess from "@t3tools/shared/HostProcess";
import { describe, expect, it } from "@effect/vitest";
import {
  countRemotePeers,
  parseConnectorUrls,
  parseEasyTierPeerUris,
  planEasyTierRepair,
  resolveEasyTierPaths,
  resolveEasyTierStartCommand,
  shouldAttemptEasyTierStart,
} from "./EasyTierSupervisor.ts";

describe("Server EasyTierSupervisor", () => {
  it("pairs the packaged CLI and core with only the selected node configuration", () => {
    const paths = (missing: string) =>
      resolveEasyTierPaths("node", {
        platform: "win32",
        bundledDir: "bundle",
        existsSync: (file) =>
          !file.endsWith(missing) && (file.startsWith("bundle") || file.endsWith(".toml")),
      });
    expect(paths("absent")).toMatchObject({
      cliPath: expect.stringMatching(/bundle[\\/]easytier-cli.exe$/),
      corePath: expect.stringMatching(/bundle[\\/]easytier-core.exe$/),
      tomlPath: expect.stringMatching(/node[\\/]easytier[\\/]easytier.toml$/),
    });
    expect(paths(".toml")).toBeNull();
    expect(paths("core.exe")).toBeNull();
    expect(paths("cli.exe")).toBeNull();
  });

  it("parses [[peer]] uri entries while ignoring comments and unrelated sections", () => {
    const toml = `
instance_name = "laptop"
# [[peer]]
# uri = "tcp://ignored:11010"

[network_identity]
network_name = "t3-mesh"

[[peer]]
uri = "tcp://139.196.215.153:11010" # hub

[[peer]]
uri = 'udp://139.196.215.153:11010'
`;
    expect(parseEasyTierPeerUris(toml)).toEqual([
      "tcp://139.196.215.153:11010",
      "udp://139.196.215.153:11010",
    ]);
  });

  it("parses flat and nested connector list JSON outputs", () => {
    const json = JSON.stringify([
      { url: "tcp://139.196.215.153:11010" },
      { url: { url: "udp://139.196.215.153:11010" } },
    ]);
    expect(parseConnectorUrls(json)).toEqual([
      "tcp://139.196.215.153:11010",
      "udp://139.196.215.153:11010",
    ]);
  });

  it("counts healthy non-local peers and ignores 100% loss zombie peers", () => {
    const json = JSON.stringify([
      { ipv4: "10.144.144.100", cost: "Local", loss_rate: "0.0%" },
      { ipv4: "10.144.144.3", cost: "p2p", loss_rate: "0.0%" },
      { ipv4: "10.144.144.2", cost: "relay", loss_rate: "100.0%" },
    ]);
    expect(countRemotePeers(json)).toBe(1);
  });

  it("plans add-missing and recycle-connectors with cooldown protection", () => {
    expect(
      planEasyTierRepair({
        desiredUris: ["tcp://hub:11010", "udp://hub:11010"],
        currentConnectors: ["tcp://hub:11010"],
        remotePeerCount: 1,
        consecutiveZeroPeerChecks: 0,
        nowMs: 100_000,
        lastRecycleAtMs: 0,
      }),
    ).toEqual({
      action: "add-missing",
      missingUris: ["udp://hub:11010"],
    });

    expect(
      planEasyTierRepair({
        desiredUris: ["tcp://hub:11010"],
        currentConnectors: ["tcp://hub:11010"],
        remotePeerCount: 0,
        consecutiveZeroPeerChecks: 2,
        nowMs: 100_000,
        lastRecycleAtMs: 20_000,
        cooldownMs: 60_000,
      }),
    ).toEqual({
      action: "recycle-connectors",
      uris: ["tcp://hub:11010"],
    });
  });

  it("isolates custom --base-dir instances from host ~/.t3-mesh/easytier config", () => {
    const isWin = HostProcess.Platform.defaultValue() === "win32";
    const fakeHome = isWin ? "C:\\Users\\alice" : "/home/alice";
    const hostEasyTierDir = isWin
      ? "C:\\Users\\alice\\.t3-mesh\\easytier"
      : "/home/alice/.t3-mesh/easytier";
    const existsSync = (p: string) => p.startsWith(hostEasyTierDir);

    const isolatedDir = isWin ? "C:\\Temp\\t3-isolated-ui" : "/tmp/t3-isolated-ui";
    expect(resolveEasyTierPaths(isolatedDir, { homeDir: fakeHome, existsSync })).toBeNull();

    const defaultBaseDir = isWin ? "C:\\Users\\alice\\.t3-mesh" : "/home/alice/.t3-mesh";
    expect(resolveEasyTierPaths(defaultBaseDir, { homeDir: fakeHome, existsSync })).not.toBeNull();
    expect(
      resolveEasyTierPaths(defaultBaseDir, { homeDir: fakeHome, disabled: true, existsSync }),
    ).toBeNull();
  });

  it("decides when to start the EasyTier daemon on RPC probe failure with cooldown", () => {
    expect(
      shouldAttemptEasyTierStart({
        reason: "startup",
        consecutiveProbeFailures: 1,
        nowMs: 10_000,
        lastStartAttemptAtMs: 0,
      }),
    ).toBe(true);
    expect(
      shouldAttemptEasyTierStart({
        reason: "periodic",
        consecutiveProbeFailures: 1,
        nowMs: 10_000,
        lastStartAttemptAtMs: 0,
      }),
    ).toBe(false);
    expect(
      shouldAttemptEasyTierStart({
        reason: "periodic",
        consecutiveProbeFailures: 2,
        nowMs: 40_000,
        lastStartAttemptAtMs: 10_000,
      }),
    ).toBe(false);
    expect(
      shouldAttemptEasyTierStart({
        reason: "periodic",
        consecutiveProbeFailures: 2,
        nowMs: 75_000,
        lastStartAttemptAtMs: 10_000,
      }),
    ).toBe(true);
    expect(resolveEasyTierStartCommand("win32")?.file).toBe("schtasks.exe");
    expect(resolveEasyTierStartCommand("linux")?.file).toBe("systemctl");
  });
});
