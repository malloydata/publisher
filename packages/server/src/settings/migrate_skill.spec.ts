// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The publisher-migrate skill (skills/publisher-migrate) against what it describes:
 * its settings tables against the registry, its release map against the
 * breaking sections of RELEASE_NOTES.md, and every check it or the release
 * notes name against a file under migrations/. Each check is one file there.
 */
import { describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { MIGRATION_TABLES, withGeneratedBlock } from "./reference";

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

/** The released versions RELEASE_NOTES.md marks breaking, from FIRST_MAPPED on. */
function breakingReleases(): string[] {
   const notes = read(path.join(REPO, "RELEASE_NOTES.md"));
   const versions = new Set(
      [...notes.matchAll(/^## \[(\d+\.\d+\.\d+)\] — \(BREAKING\)/gm)].map(
         (match) => match[1]!,
      ),
   );
   return [...versions]
      .filter((v) => compare(v, FIRST_MAPPED) >= 0)
      .sort(compare);
}

/** The versions releases.md has a section for. */
function mappedReleases(): string[] {
   const map = read(path.join(SKILL_DIR, "releases.md"));
   return [...map.matchAll(/^## (\d+\.\d+\.\d+)$/gm)]
      .map((match) => match[1]!)
      .sort(compare);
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

   it("maps every breaking release in RELEASE_NOTES.md, and no other", () => {
      expect(breakingReleases().length).toBeGreaterThan(0);
      expect(mappedReleases()).toEqual(breakingReleases());
   });

   it("names only checks that exist, in releases.md, SKILL.md and RELEASE_NOTES.md", () => {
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
      const notes = read(path.join(REPO, "RELEASE_NOTES.md"));
      const fromNotes = [
         ...notes.matchAll(/`\/publisher-migrate ([a-z][a-z0-9-]*)`/g),
      ].map((match) => match[1]!);

      expect(fromMap.length).toBeGreaterThan(0);
      expect(fromNotes.length).toBeGreaterThan(0);
      const missing = [
         ...new Set([...fromMap, ...fromSkill, ...fromNotes]),
      ].filter((id) => !checks.has(id));
      expect(missing).toEqual([]);
   });

   it("has every unreleased breaking section say whether a check covers it", () => {
      const notes = read(path.join(REPO, "RELEASE_NOTES.md"));
      const sections = notes.split(/^(?=## )/m);
      const says = (section: string) =>
         /To migrate: run `\/publisher-migrate [a-z][a-z0-9-]*`\./.test(
            section,
         ) || section.includes("Not covered by `/publisher-migrate`.");
      // A positive control, so the check cannot pass by matching nothing.
      expect(
         says(
            "## [Unreleased] — (BREAKING) x\n\nTo migrate: run `/publisher-migrate a-b`.\n",
         ),
      ).toBe(true);
      expect(says("## [Unreleased] — (BREAKING) x\n\nNothing.\n")).toBe(false);
      const silent = sections
         .filter((section) => /^## \[Unreleased\] — \(BREAKING\)/.test(section))
         .filter((section) => !says(section))
         .map((section) => section.split("\n")[0]);
      expect(silent).toEqual([]);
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
