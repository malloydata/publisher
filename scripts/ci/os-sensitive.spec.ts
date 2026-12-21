// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { classify, reasons } from "./os-sensitive.mjs";

/** A fake git over a diff's files and their text at head (null: deleted). */
const git = (files: Record<string, string | null>) => (args: string[]) => {
  if (args[0] === "diff") return Object.keys(files).join("\n") + "\n";
  const text = files[args[1].split(":").slice(1).join(":")];
  if (text === null || text === undefined) throw new Error("gone");
  return text;
};

describe("os-sensitive", () => {
  it("flags scripts/, OS-using code, and specs that split on newlines", () => {
    expect(reasons("scripts/release/x.mjs", "const a = 1;")).toEqual([
      "under scripts/",
    ]);
    expect(
      reasons("packages/server/src/a.ts", 'import fs from "node:fs";'),
    ).toHaveLength(1);
    expect(
      reasons(
        "packages/server/src/a.ts",
        "if (process.platform === 'win32') x();",
      ),
    ).toHaveLength(1);
    expect(
      reasons("packages/server/src/a.ts", "const p = path.join(a, b);"),
    ).toHaveLength(1);
    expect(
      reasons("packages/sdk/src/a.spec.ts", 'const l = out.split("\\n");'),
    ).toEqual(["a spec that splits on newlines"]);
    expect(reasons("packages/server/src/a.ts", "export const x = 1;")).toEqual(
      [],
    );
    expect(reasons("docs/a.md", "path.join")).toEqual([]);
  });
  it("classifies a merge's diff", () => {
    expect(
      classify({
        base: "b",
        head: "h",
        git: git({ "docs/a.md": "x", "packages/server/src/q.ts": "export {}" }),
      }),
    ).toEqual({ sensitive: false, why: [] });
    const r = classify({
      base: "b",
      head: "h",
      git: git({
        "packages/server/src/load.ts":
          'import { spawn } from "node:child_process";',
        "packages/x/gone.ts": null,
      }),
    });
    expect(r.sensitive).toBe(true);
    expect(r.why[0]).toContain("packages/server/src/load.ts");
  });
  it("counts a new branch or an unreadable base as sensitive", () => {
    expect(
      classify({
        base: "0000000000000000000000000000000000000000",
        head: "h",
        git: git({}),
      }).sensitive,
    ).toBe(true);
    const broken = () => {
      throw new Error("bad object");
    };
    expect(classify({ base: "b", head: "h", git: broken }).sensitive).toBe(
      true,
    );
  });
});
