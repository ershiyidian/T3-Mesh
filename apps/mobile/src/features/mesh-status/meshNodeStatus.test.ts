import { describe, expect, it } from "vite-plus/test";

import {
  buildMeshNodeList,
  formatGigabytes,
  resourcePercent,
  resourceTone,
} from "./meshNodeStatus";

const firstId = "environment-a" as never;
const secondId = "environment-b" as never;

describe("mesh node status", () => {
  it("combines connected environments and peer links, preferring direct status", () => {
    const nodes = buildMeshNodeList(
      [{ environmentId: firstId, label: "Laptop", connected: true }],
      [
        {
          pending: false,
          links: [
            {
              environmentId: firstId,
              label: "Outdated laptop label",
              status: "offline",
            },
            { environmentId: secondId, label: "Gateway", status: "reachable" },
          ],
        },
      ],
    );

    expect(nodes.map(({ label, status }) => [label, status])).toEqual([
      ["Gateway", "reachable"],
      ["Laptop", "reachable"],
    ]);
  });

  it("marks nodes checking while every eligible peer query is still pending", () => {
    const [node] = buildMeshNodeList(
      [{ environmentId: firstId, label: "Laptop", connected: false }],
      [{ pending: true, links: [] }],
    );

    expect(node?.status).toBe("checking");
  });

  it("formats resource values and chooses threshold colors", () => {
    expect(formatGigabytes(1_610_612_736)).toBe("1.5");
    expect(formatGigabytes(120 * 1_073_741_824)).toBe("120");
    expect(resourcePercent(105)).toBe(100);
    expect(resourcePercent(-2)).toBe(0);
    expect(resourceTone(74.9)).toBe("success");
    expect(resourceTone(75)).toBe("warning");
    expect(resourceTone(90)).toBe("danger");
  });
});
