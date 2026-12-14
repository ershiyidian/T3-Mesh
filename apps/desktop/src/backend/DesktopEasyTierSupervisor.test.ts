import { describe, expect, it } from "@effect/vitest";

import {
  countRemotePeers,
  parseConnectorUrls,
  parseEasyTierPeerUris,
  planEasyTierRepair,
  resolveEasyTierStartCommand,
  shouldAttemptEasyTierStart,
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
});
