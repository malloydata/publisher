// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
  AREAS,
  areaOf,
  nextArea,
  readRecord,
  reviewFiles,
} from "./standing-review.mjs";

describe("standing reviews", () => {
  it("maps paths to the six areas, in rotation order", () => {
    expect(AREAS.map(([n]) => n)).toEqual([
      "governance",
      "materialization",
      "surface",
      "storage",
      "console-sdk",
      "ci-release",
    ]);
    for (const [file, area] of [
      ["packages/server/src/service/governance/gate.ts", "governance"],
      ["docs/row-level-access.md", "governance"],
      ["packages/server/src/service/extracts/build.ts", "materialization"],
      ["packages/server/src/materialization_metrics.ts", "materialization"],
      ["packages/server/src/mcp/tools.ts", "surface"],
      ["api-doc.yaml", "surface"],
      ["packages/server/src/storage/migrations/0040_x.ts", "storage"],
      ["packages/app/src/App.tsx", "console-sdk"],
      ["packages/sdk/src/index.ts", "console-sdk"],
      [".github/workflows/build.yml", "ci-release"],
      ["scripts/release/ledger.mjs", "ci-release"],
      ["README.md", null],
    ] as const) {
      expect([file, areaOf(file)]).toEqual([file, area]);
    }
  });

  it("lists the area's files since its last review, and the security paths every week", () => {
    const changed: Record<string, string[]> = {
      a1: [
        "packages/app/src/App.tsx",
        "packages/server/src/mcp/tools.ts",
        "packages/server/src/routes/role_guard.ts",
      ],
      s1: ["packages/server/src/routes/role_guard.ts", "SECURITY.md", "x.md"],
    };
    const r = reviewFiles({
      area: "console-sdk",
      record: { "console-sdk": { sha: "a1" }, security: { sha: "s1" } },
      changedSince: (base: string | null) => changed[base ?? ""] ?? [],
    });
    expect(r.files).toEqual(["packages/app/src/App.tsx"]);
    // A security path outside the week's area is still read, from its own record.
    expect(r.security).toEqual({
      base: "s1",
      files: ["packages/server/src/routes/role_guard.ts", "SECURITY.md"],
    });
    expect(() =>
      reviewFiles({ area: "nope", record: {}, changedSince: () => [] }),
    ).toThrow("unknown area");
  });

  it("rotates to the area after the one reviewed last", () => {
    expect(nextArea({})).toBe("governance");
    expect(
      nextArea({
        governance: { date: "2026-12-06" },
        materialization: { date: "2026-12-13" },
      }),
    ).toBe("surface");
    expect(nextArea({ "ci-release": { date: "2026-12-20" } })).toBe(
      "governance",
    );
  });

  it("has a record entry for every area and the security paths", () => {
    expect(Object.keys(readRecord()).sort()).toEqual(
      [...AREAS.map(([n]) => n), "security"].sort(),
    );
  });
});
