// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The publisher-migrate skill (skills/publisher-migrate) against what it describes:
 * its settings tables against the registry, its release map against the
 * breaking sections of RELEASE_NOTES.md, and every check it names against a
 * file under migrations/. Each check is one file there.
 */
import { describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { REGISTRY } from "./registry";
import { RETIRED_SETTINGS } from "./registry/retired";
import {
   environmentOnlySettingsTable,
   MIGRATION_TABLES,
   renamedSettingsTable,
   retiredSettingsTable,
   withGeneratedBlock,
} from "./reference";
import { namesOf } from "./settings";

const REPO = path.resolve(import.meta.dir, "../../../..");
const SKILL_DIR = path.join(REPO, "skills/publisher-migrate");
const MIGRATIONS_DIR = path.join(SKILL_DIR, "migrations");

/** A file as the generator writes it: a Windows checkout has CRLF line endings. */
const read = (file: string) =>
   fs.readFileSync(file, "utf8").replaceAll("\r\n", "\n");

/** The release the skill's map starts at; older breaking releases predate it. */
const FIRST_MAPPED = "0.15.0";

function compare(a: string, b: string): number {
   const pa = a.split(".").map(Number);
   const pb = b.split(".").map(Number);
   for (let i = 0; i < 3; i++) {
      if (pa[i] !== pb[i]) return pa[i]! - pb[i]!;
   }
   return 0;
}

/**
 * A breaking section's heading, in every spelling RELEASE_NOTES.md has used:
 * `— (BREAKING) …`, `— (BREAKING for generated clients) …`, `— … (BREAKING)`
 * at the end, `— breaking:`, `— BREAKING:`, `— Breaking:`. The capture is the
 * version or `Unreleased`; the rest of the heading is its title.
 */
const BREAKING_HEADING =
   /^## \[([^\]]+)\] — (?:\(breaking[^)]*\).*|breaking:.*|.*\(breaking\))$/gim;

/** The versions (or `Unreleased`) of RELEASE_NOTES.md's breaking sections, one per section. */
function breakingHeadings(notes: string): string[] {
   return [...notes.matchAll(BREAKING_HEADING)].map((match) => match[1]!);
}

/**
 * How many breaking sections each version has, leaving out the "upgrading
 * from …: the checklist" sections, which summarize the others.
 */
function breakingSectionCounts(notes: string): Map<string, number> {
   const counts = new Map<string, number>();
   for (const match of notes.matchAll(BREAKING_HEADING)) {
      if (/: the checklist$/.test(match[0])) continue;
      counts.set(match[1]!, (counts.get(match[1]!) ?? 0) + 1);
   }
   return counts;
}

/** How many change rows each section of releases.md has. */
function mappedRowCounts(map: string): Map<string, number> {
   const counts = new Map<string, number>();
   for (const section of map.split(/^(?=## )/m)) {
      const heading = /^## (\d+\.\d+\.\d+|Unreleased)$/m.exec(section);
      if (!heading) continue;
      const rows = section
         .split("\n")
         .filter((line) => line.startsWith("| "))
         .filter(
            (line) =>
               !line.startsWith("| Change |") && !line.startsWith("| --- |"),
         );
      counts.set(heading[1]!, rows.length);
   }
   return counts;
}

/** The released versions RELEASE_NOTES.md marks breaking, from FIRST_MAPPED on. */
function breakingReleases(): string[] {
   const notes = read(path.join(REPO, "RELEASE_NOTES.md"));
   const versions = new Set(
      breakingHeadings(notes).filter((v) => /^\d+\.\d+\.\d+$/.test(v)),
   );
   return [...versions]
      .filter((v) => compare(v, FIRST_MAPPED) >= 0)
      .sort(compare);
}

/** The versions releases.md has a section for, and whether it has `## Unreleased`. */
function mappedReleases(): { versions: string[]; unreleased: boolean } {
   const map = read(path.join(SKILL_DIR, "releases.md"));
   return {
      versions: [...map.matchAll(/^## (\d+\.\d+\.\d+)$/gm)]
         .map((match) => match[1]!)
         .sort(compare),
      unreleased: /^## Unreleased$/m.test(map),
   };
}

/** A generated table's row for one key. */
function rowOf(table: string, key: string): string {
   const row = table
      .split("\n")
      .find((line) => line.startsWith(`| \`${key}\` |`));
   expect(row).toBeDefined();
   return row!;
}

/** The ids of the checks under migrations/. */
function checkFiles(): string[] {
   return fs
      .readdirSync(MIGRATIONS_DIR)
      .filter((file) => file.endsWith(".md"))
      .map((file) => file.slice(0, -".md".length))
      .sort();
}

describe("the publisher-migrate skill", () => {
   for (const migration of MIGRATION_TABLES) {
      it(`${migration.file} carries the registry's table (run \`bun run generate-settings-reference\` after a registry change)`, () => {
         const text = read(path.join(REPO, migration.file));
         expect(text).toContain(migration.start);
         expect(text).toContain(migration.end);
         expect(
            withGeneratedBlock(
               text,
               migration.start,
               migration.end,
               migration.table(),
            ),
         ).toBe(text);
      });
   }

   it("reads every spelling of a breaking heading", () => {
      const sample = [
         "## [0.15.0] — (BREAKING) upgrading from 0.14: the checklist",
         "## [0.17.0] — (BREAKING for generated clients) a version parameter",
         "## [0.17.3] — breaking: an extension table is built over its parent",
         "## [0.14.0] — BREAKING: a materialized source serves its table",
         "## [0.9.16] — Breaking: the alias is no longer read",
         "## [Unreleased] — breaking: something",
         "## [0.17.0] — a gate inherited through `->` filters the base (BREAKING)",
         "## [0.18.10] — a fix that is not breaking",
         "## [0.18.10] — a note on (BREAKING) changes elsewhere",
      ].join("\n");
      expect(breakingHeadings(sample)).toEqual([
         "0.15.0",
         "0.17.0",
         "0.17.3",
         "0.14.0",
         "0.9.16",
         "Unreleased",
         "0.17.0",
      ]);
   });

   it("maps every breaking release in RELEASE_NOTES.md, and no other", () => {
      const released = breakingReleases();
      const { versions, unreleased } = mappedReleases();
      expect(released.length).toBeGreaterThan(0);
      expect(versions.filter((v) => !released.includes(v))).toEqual([]);
      const newest = versions.at(-1)!;
      const unmapped = released.filter((v) => !versions.includes(v));
      // A release older than the newest section is a gap in the map.
      expect(unmapped.filter((v) => compare(v, newest) < 0)).toEqual([]);
      // A newer one is the release that stamped `## Unreleased`, until that
      // section is renamed to its version; one release's grace, no more.
      expect(
         unmapped.filter((v) => compare(v, newest) > 0).length,
      ).toBeLessThanOrEqual(unreleased ? 1 : 0);
   });

   it("gives each breaking section of RELEASE_NOTES.md at least one row in releases.md", () => {
      const notes = read(path.join(REPO, "RELEASE_NOTES.md"));
      const rows = mappedRowCounts(read(path.join(SKILL_DIR, "releases.md")));
      // A positive control, so the count cannot pass by reading nothing.
      expect(
         mappedRowCounts(
            "## 0.1.0\n\n| Change | Check | Shows in |\n| --- | --- | --- |\n| a | none | b |\n| c | none | d |\n",
         ).get("0.1.0"),
      ).toBe(2);
      const short = [...breakingSectionCounts(notes)]
         .filter(([version]) => rows.has(version))
         .filter(([version, sections]) => rows.get(version)! < sections)
         .map(
            ([version, sections]) =>
               `${version}: ${sections} breaking sections, ${rows.get(version)} rows`,
         );
      expect(short).toEqual([]);
   });

   it("has `## Unreleased` in releases.md while RELEASE_NOTES.md has an unreleased breaking section", () => {
      const notes = read(path.join(REPO, "RELEASE_NOTES.md"));
      if (breakingHeadings(notes).includes("Unreleased")) {
         expect(mappedReleases().unreleased).toBe(true);
      }
   });

   it("names only checks that exist, in releases.md and SKILL.md", () => {
      const checks = new Set(checkFiles());
      const map = read(path.join(SKILL_DIR, "releases.md"));
      // The Check column, the second cell of a row: one id or a list of them.
      const fromMap = [
         ...map.matchAll(/^\| [^|]+ \| ((?:`[a-z0-9-]+`(?:, )?)+) \|/gm),
      ].flatMap((match) =>
         [...match[1]!.matchAll(/`([a-z0-9-]+)`/g)].map((id) => id[1]!),
      );
      const skill = read(path.join(SKILL_DIR, "SKILL.md"));
      const fromSkill = [
         ...skill.matchAll(
            /\[`([a-z0-9-]+)`\]\(migrations\/([a-z0-9-]+)\.md\)/g,
         ),
      ].flatMap((match) => [match[1]!, match[2]!]);
      expect(fromMap.length).toBeGreaterThan(0);
      expect(fromSkill.length).toBeGreaterThan(0);
      const missing = [...new Set([...fromMap, ...fromSkill])].filter(
         (id) => !checks.has(id),
      );
      expect(missing).toEqual([]);
   });

   it("lists every check in SKILL.md, and opens each with its id and since", () => {
      const skill = read(path.join(SKILL_DIR, "SKILL.md"));
      for (const id of checkFiles()) {
         expect(skill).toContain(`[\`${id}\`](migrations/${id}.md)`);
         const text = read(path.join(MIGRATIONS_DIR, `${id}.md`));
         expect(text).toContain(`| id | \`${id}\` |`);
         expect(text).toMatch(/^\| since \| \d+\.\d+\.\d+/m);
         for (const section of ["## Detect", "## Fix", "## Verify"]) {
            expect(text).toContain(section);
         }
      }
   });
});

describe("the generated migration tables", () => {
   it("has a renamed row for every setting with a deprecated name", () => {
      const withOld = REGISTRY.filter((entry) => {
         const names = namesOf(entry);
         return [...names.env, ...names.flags, ...names.file].some(
            (name) => name.old,
         );
      });
      const rows = renamedSettingsTable()
         .split("\n")
         .filter((line) => line.startsWith("| `"));
      expect(rows.length).toBe(withOld.length);
   });

   it("inverts a negated name, and renames its flag only where one was deprecated", () => {
      const table = renamedSettingsTable();
      const mcp = rowOf(table, "mcp.configFileEnabled");
      expect(mcp).toContain(
         "where the old variable was set to a true value, write `false`",
      );
      expect(mcp).toContain(
         "the old flag becomes `--no-mcp-config-file-enabled`",
      );
      const logging = rowOf(table, "logging.responseBodiesEnabled");
      expect(logging).toContain(
         "where the old variable was `true` or `1`, write `false`",
      );
      expect(logging).not.toContain("old flag");
   });

   it("says how an old name that read a boolean differently carries its value", () => {
      const table = renamedSettingsTable();
      expect(rowOf(table, "initializeStorage")).toContain(
         "on only for exactly `true`: write `true` there and `false` for any other value, since it read `1` and `yes` as off",
      );
      expect(rowOf(table, "query.metadataEnabled")).toContain(
         "`on` is `true` and `off` is `false`",
      );
      expect(rowOf(table, "logging.level")).toContain("fails startup");
      expect(rowOf(table, "root")).toContain("Copy the value as it is.");
   });

   it("lists every retired setting under every name it shipped with", () => {
      const table = retiredSettingsTable();
      for (const retired of RETIRED_SETTINGS) {
         const row = rowOf(table, retired.key);
         for (const name of [...retired.env, ...retired.flags, retired.file]) {
            expect(row).toContain(`\`${name}\``);
         }
      }
   });

   it("keeps launch, file-forbidden and secret settings in the environment, and no other", () => {
      const table = environmentOnlySettingsTable();
      const kept = REGISTRY.filter(
         (entry) =>
            entry.kind !== "structured" &&
            (entry.kind === "launch" || entry.fileForbidden || entry.secret),
      );
      for (const entry of kept) rowOf(table, entry.key);
      const rows = table.split("\n").filter((line) => line.startsWith("| `"));
      expect(rows.length).toBe(kept.length);
      expect(table).not.toContain("| `mcp.port` |");
   });
});
