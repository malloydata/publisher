// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { describe, expect, it } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { labelsToSync, readLabels } from "./sync-labels";

const REPO_ROOT = join(import.meta.dir, "..");
const labels = readLabels();
const names = new Set(labels.map((l) => l.name));
// GitHub label names are case-insensitive.
const lowerNames = new Set(labels.map((l) => l.name.toLowerCase()));

describe(".github/labels.yml", () => {
  it("names each label once, with a hex color and a description", () => {
    expect(lowerNames.size).toBe(labels.length);
    for (const l of labels) {
      expect(l.color).toMatch(/^[0-9a-fA-F]{6}$/);
      expect(l.description.length).toBeGreaterThan(0);
      // GitHub's limit.
      expect(l.description.length).toBeLessThanOrEqual(100);
    }
  });

  it("holds the scheme docs/release-process.md names", () => {
    for (const name of [
      "page",
      "rollout",
      "telemetry",
      "support",
      "customer",
      "internal",
      "community",
      "triage",
      "needs-info",
      "regression",
      "agent-ok",
    ]) {
      expect(names).toContain(name);
    }
  });

  it("holds every label an issue form applies", () => {
    const dir = join(REPO_ROOT, ".github", "ISSUE_TEMPLATE");
    for (const file of readdirSync(dir).filter((f) => f !== "config.yml")) {
      const form = Bun.YAML.parse(readFileSync(join(dir, file), "utf8")) as {
        labels?: string[];
      };
      for (const label of form.labels ?? []) {
        expect(names, `${file}: ${label}`).toContain(label);
      }
    }
  });

  it("holds every label a workflow matches by name", () => {
    const dir = join(REPO_ROOT, ".github", "workflows");
    for (const file of readdirSync(dir).filter((f) => f.endsWith(".yml"))) {
      const text = readFileSync(join(dir, file), "utf8");
      for (const m of text.matchAll(
        /label\.name == '([^']+)'|labels\.\*\.name, '([^']+)'|labels\[\]=([\w-]+)/g,
      )) {
        expect(names, `${file}`).toContain(m[1] ?? m[2] ?? m[3]);
      }
    }
  });
});

describe("labelsToSync", () => {
  const wanted = [{ name: "bug", color: "d73a4a", description: "Broken" }];

  it("creates a missing label and leaves a matching one", () => {
    expect(labelsToSync(wanted, [])).toEqual(wanted);
    expect(
      labelsToSync(wanted, [
        { name: "bug", color: "D73A4A", description: "Broken" },
      ]),
    ).toEqual([]);
  });

  it("updates a label whose color, description or case differs", () => {
    expect(
      labelsToSync(wanted, [
        { name: "bug", color: "000000", description: "Broken" },
      ]),
    ).toEqual(wanted);
    expect(
      labelsToSync(wanted, [{ name: "bug", color: "d73a4a", description: "" }]),
    ).toEqual(wanted);
    expect(
      labelsToSync(wanted, [
        { name: "Bug", color: "d73a4a", description: "Broken" },
      ]),
    ).toEqual(wanted);
  });
});
