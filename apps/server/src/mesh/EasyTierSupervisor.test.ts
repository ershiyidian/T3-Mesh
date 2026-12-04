import { describe, expect, it } from "@effect/vitest";
import {
  countRemotePeers,
  parseConnectorUrls,
  parseEasyTierPeerUris,
  planEasyTierRepair,
  resolveEasyTierPaths,
} from "./EasyTierSupervisor.ts";

describe("Server EasyTierSupervisor", () => {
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
    const fakeHome = process.platform === "win32" ? "C:\\Users\\alice" : "/home/alice";
    const hostEasyTierDir =
      process.platform === "win32"
        ? "C:\\Users\\alice\\.t3-mesh\\easytier"
        : "/home/alice/.t3-mesh/easytier";
    const existsSync = (p: string) => p.startsWith(hostEasyTierDir);

    const isolatedDir =
      process.platform === "win32" ? "C:\\Temp\\t3-isolated-ui" : "/tmp/t3-isolated-ui";
    expect(resolveEasyTierPaths(isolatedDir, { homeDir: fakeHome, existsSync })).toBeNull();

    const defaultBaseDir =
      process.platform === "win32" ? "C:\\Users\\alice\\.t3-mesh" : "/home/alice/.t3-mesh";
    expect(resolveEasyTierPaths(defaultBaseDir, { homeDir: fakeHome, existsSync })).not.toBeNull();
    expect(
      resolveEasyTierPaths(defaultBaseDir, { homeDir: fakeHome, disabled: true, existsSync }),
    ).toBeNull();
  });
});
