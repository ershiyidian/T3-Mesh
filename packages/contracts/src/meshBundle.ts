import * as Schema from "effect/Schema";
import { EnvironmentId, TrimmedNonEmptyString } from "./baseSchemas.ts";

export const MeshBundleComponentName = Schema.Literals([
  "node",
  "t3-server",
  "codex",
  "easytier-core",
  "easytier-cli",
]);
export type MeshBundleComponentName = typeof MeshBundleComponentName.Type;

export const Sha256Hex = Schema.String.check(Schema.isPattern(/^[a-f0-9]{64}$/u));
export type Sha256Hex = typeof Sha256Hex.Type;

export const MeshBundleComponent = Schema.Struct({
  name: MeshBundleComponentName,
  version: TrimmedNonEmptyString,
  relativePath: TrimmedNonEmptyString,
  sha256: Sha256Hex,
  bytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
});
export type MeshBundleComponent = typeof MeshBundleComponent.Type;

export const MeshEasyTierMode = Schema.Literals(["auto", "tun", "no_tun"]);
export type MeshEasyTierMode = typeof MeshEasyTierMode.Type;

export const MeshBundleManifest = Schema.Struct({
  layoutVersion: Schema.Literal(1),
  bundleVersion: TrimmedNonEmptyString,
  platform: Schema.Literals(["linux", "darwin", "win32"]),
  arch: Schema.Literals(["x64", "arm64"]),
  createdAt: Schema.String,
  components: Schema.Record(MeshBundleComponentName, MeshBundleComponent),
  defaults: Schema.Struct({
    easytierMode: MeshEasyTierMode,
    dualProtocolPeers: Schema.Boolean,
    lockCodexVersion: Schema.Boolean,
  }),
});
export type MeshBundleManifest = typeof MeshBundleManifest.Type;

export const MeshPortForward = Schema.Struct({
  proto: Schema.Literals(["tcp", "udp"]),
  bindAddr: TrimmedNonEmptyString,
  dstAddr: TrimmedNonEmptyString,
});
export type MeshPortForward = typeof MeshPortForward.Type;

export const MeshSupervisorConfig = Schema.Struct({
  clusterId: TrimmedNonEmptyString,
  networkName: TrimmedNonEmptyString,
  networkSecretEnv: TrimmedNonEmptyString,
  ipv4: TrimmedNonEmptyString,
  hostname: TrimmedNonEmptyString,
  peers: Schema.Array(TrimmedNonEmptyString),
  mode: MeshEasyTierMode,
  socksPort: Schema.Int.check(Schema.isGreaterThan(0)),
  rpcPort: Schema.Int.check(Schema.isGreaterThan(0)),
  serverHost: TrimmedNonEmptyString,
  serverPort: Schema.Int.check(Schema.isGreaterThan(0)),
  portForwards: Schema.Array(MeshPortForward),
});
export type MeshSupervisorConfig = typeof MeshSupervisorConfig.Type;

export const MeshRollingUpgradeStage = Schema.Struct({
  order: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  environmentId: EnvironmentId,
  label: TrimmedNonEmptyString,
  role: Schema.Literals(["edge", "gateway", "hub"]),
  currentBundleVersion: Schema.NullOr(Schema.String),
});
export type MeshRollingUpgradeStage = typeof MeshRollingUpgradeStage.Type;

export const MeshRollingUpgradePlan = Schema.Struct({
  targetBundleVersion: TrimmedNonEmptyString,
  manifestUrl: TrimmedNonEmptyString,
  maxUnavailable: Schema.Literal(1),
  stages: Schema.Array(MeshRollingUpgradeStage),
  skippedOffline: Schema.Array(EnvironmentId),
});
export type MeshRollingUpgradePlan = typeof MeshRollingUpgradePlan.Type;
