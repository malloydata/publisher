// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Syncs the repository's labels with .github/labels.yml.
//
//   bun scripts/sync-labels.ts            # dry run: lists what would change
//   bun scripts/sync-labels.ts --apply    # creates or updates those labels
//
// It only creates labels and updates a listed label's color and description,
// so running it twice changes nothing the second time. It never renames or
// deletes a label: workflows and issue forms match labels by name. Needs `gh`
// authenticated with permission to manage labels; GH_REPO picks another repo.

import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { join } from "node:path";

export interface Label {
  name: string;
  color: string;
  description: string;
}

const LABELS_FILE = join(import.meta.dir, "..", ".github", "labels.yml");

/** Every label in the file, in file order, whatever its category. */
export function readLabels(path = LABELS_FILE): Label[] {
  const doc = Bun.YAML.parse(readFileSync(path, "utf8")) as Record<
    string,
    Label[]
  >;
  return Object.values(doc)
    .flatMap((category) => category ?? [])
    .filter(Boolean);
}

/** The labels in `wanted` that are missing from `existing` or differ from it. */
export function labelsToSync(wanted: Label[], existing: Label[]): Label[] {
  const byName = new Map(existing.map((l) => [l.name.toLowerCase(), l]));
  return wanted.filter((w) => {
    const e = byName.get(w.name.toLowerCase());
    return (
      !e ||
      e.name !== w.name ||
      e.color.toLowerCase() !== w.color.toLowerCase() ||
      (e.description ?? "") !== w.description
    );
  });
}

function gh(args: string[]): string {
  return execFileSync("gh", args, { encoding: "utf8" });
}

if (import.meta.main) {
  const apply = process.argv.includes("--apply");
  const existing = JSON.parse(
    gh([
      "label",
      "list",
      "--limit",
      "1000",
      "--json",
      "name,color,description",
    ]),
  ) as Label[];
  const changes = labelsToSync(readLabels(), existing);
  if (changes.length === 0) {
    console.log("Labels are in sync.");
  }
  for (const l of changes) {
    const known = existing.some(
      (e) => e.name.toLowerCase() === l.name.toLowerCase(),
    );
    console.log(
      `${apply ? "" : "would "}${known ? "update" : "create"}: ${l.name}`,
    );
    if (apply) {
      gh([
        "label",
        "create",
        l.name,
        "--color",
        l.color,
        "--description",
        l.description,
        "--force",
      ]);
    }
  }
}
