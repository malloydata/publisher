// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { describe, expect, it } from "bun:test";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";

// A workflow's `on.<event>.paths` (and `paths-ignore`) list names the files
// whose change runs it. A file renamed or deleted leaves its entry behind, and
// the workflow silently stops running for whatever replaced it. This fails an
// entry that names no file or directory in the tree: a literal path that does
// not exist, or a glob whose fixed leading directories do not.

const REPO_ROOT = path.resolve(import.meta.dir, "..");
const WORKFLOWS = path.join(REPO_ROOT, ".github", "workflows");

const GLOB = /[*?[]/;

/** A pattern's leading segments up to its first glob segment. */
export function fixedPrefix(pattern: string): string {
  const segments = pattern.replace(/^!/, "").split("/");
  const first = segments.findIndex((segment) => GLOB.test(segment));
  return (first < 0 ? segments : segments.slice(0, first)).join("/");
}

/** Each trigger path entry of one workflow, with its event and list. */
export function triggerPaths(
  yaml: string,
): { event: string; list: string; entry: string }[] {
  const doc = Bun.YAML.parse(yaml) as Record<string, unknown>;
  const on = doc.on ?? doc["true"];
  if (on === null || typeof on !== "object") return [];
  const found: { event: string; list: string; entry: string }[] = [];
  for (const [event, config] of Object.entries(on)) {
    if (config === null || typeof config !== "object") continue;
    for (const list of ["paths", "paths-ignore"]) {
      const entries = (config as Record<string, unknown>)[list];
      if (!Array.isArray(entries)) continue;
      for (const entry of entries) found.push({ event, list, entry: String(entry) });
    }
  }
  return found;
}

describe("fixedPrefix", () => {
  it("keeps a literal path whole and cuts a glob at its first glob segment", () => {
    expect(fixedPrefix("packages/server/src/a.ts")).toBe("packages/server/src/a.ts");
    expect(fixedPrefix("packages/server/tests/x/**")).toBe("packages/server/tests/x");
    expect(fixedPrefix("!docs/*.md")).toBe("docs");
    expect(fixedPrefix("**/*.ts")).toBe("");
  });
});

describe("triggerPaths", () => {
  it("reads each event's paths and paths-ignore", () => {
    const yaml = [
      "on:",
      "  push:",
      "    branches: [main]",
      "    paths:",
      '      - "a.ts"',
      "  pull_request:",
      "    paths-ignore:",
      '      - "docs/**"',
      "  workflow_dispatch:",
    ].join("\n");
    expect(triggerPaths(yaml)).toEqual([
      { event: "push", list: "paths", entry: "a.ts" },
      { event: "pull_request", list: "paths-ignore", entry: "docs/**" },
    ]);
  });
});

describe("every workflow trigger path", () => {
  const workflows = readdirSync(WORKFLOWS)
    .filter((name) => /\.ya?ml$/.test(name))
    .sort();

  it.each(workflows)("in %s names something in the tree", (name) => {
    const yaml = readFileSync(path.join(WORKFLOWS, name), "utf8");
    const missing = triggerPaths(yaml)
      .filter(({ entry }) => {
        const prefix = fixedPrefix(entry);
        return prefix !== "" && !existsSync(path.join(REPO_ROOT, prefix));
      })
      .map(({ event, list, entry }) => `${event}.${list}: ${entry}`);
    expect(missing).toEqual([]);
  });

  it("reads at least one workflow with trigger paths", () => {
    const withPaths = workflows.filter(
      (name) =>
        triggerPaths(readFileSync(path.join(WORKFLOWS, name), "utf8")).length > 0,
    );
    expect(withPaths).toContain("connection-integration-tests.yml");
  });
});
