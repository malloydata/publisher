// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The malloy-migrate skill (skills/malloy-migrate) against what it describes:
 * its generated blocks against the registry and its checks (migrate_skill.ts
 * builds them; the Checks table also fails on a check that does not follow the
 * shape), and each check's `since` against the archive's breaking sections, or
 * its `covers` against a breaking changeset.
 */
import { describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import {
   checkIds,
   coversTitle,
   MIGRATION_TABLES,
   readCheck,
   sinceVersions,
} from "./migrate_skill";
import { REGISTRY } from "./registry";
import { RETIRED_SETTINGS } from "./registry/retired";
import {
   environmentOnlySettingsTable,
   renamedSettingsTable,
   retiredSettingsTable,
   withGeneratedBlock,
} from "./reference";
import { namesOf } from "./settings";

const REPO = path.resolve(import.meta.dir, "../../../..");

/** A file as the generator writes it: a Windows checkout has CRLF line endings. */
const read = (file: string) =>
   fs.readFileSync(file, "utf8").replaceAll("\r\n", "\n");

/**
 * A breaking section's heading, in every spelling the archive
 * (changelog/RELEASE_NOTES.md) uses:
 * `— (BREAKING) …`, `— (BREAKING for generated clients) …`, `— … (BREAKING)`
 * at the end, `— breaking:`, `— BREAKING:`, `— Breaking:`. The capture is the
 * version.
 */
const BREAKING_HEADING =
   /^## \[([^\]]+)\] — (?:\(breaking[^)]*\).*|breaking:.*|.*\(breaking\))$/gim;

/**
 * The titles of the breaking changesets: a `.changeset/*.md` whose frontmatter
 * gives a package `minor`, which the `Release` check allows only for a `!`
 * change. The title is the first line after the frontmatter.
 */
function breakingChangesetTitles(dir: string): Set<string> {
   const titles = new Set<string>();
   if (!fs.existsSync(dir)) return titles;
   for (const file of fs.readdirSync(dir)) {
      if (!file.endsWith(".md") || file === "README.md") continue;
      const text = read(path.join(dir, file));
      const match = /^---\n([\s\S]*?)\n---\n+([^\n]+)/.exec(text);
      if (match && /:\s*minor\s*$/m.test(match[1]!)) {
         titles.add(match[2]!.trim());
      }
   }
   return titles;
}

/** A generated table's row for one key. */
function rowOf(table: string, key: string): string {
   const row = table
      .split("\n")
      .find((line) => line.startsWith(`| \`${key}\` |`));
   expect(row).toBeDefined();
   return row!;
}

describe("the malloy-migrate skill", () => {
   for (const migration of MIGRATION_TABLES) {
      it(`${migration.file} carries its generated block ${migration.end} (run \`bun run generate-settings-reference\` in packages/server)`, () => {
         const text = read(path.join(REPO, migration.file));
         expect(text).toContain(migration.start);
         expect(text).toContain(migration.end);
         expect(
            withGeneratedBlock(
               text,
               migration.start,
               migration.end,
               migration.table(REPO),
            ),
         ).toBe(text);
      });
   }

   it("ties every check to a breaking release in the archive, or to a breaking changeset", () => {
      const archived = new Set(
         [
            ...read(path.join(REPO, "changelog", "RELEASE_NOTES.md")).matchAll(
               BREAKING_HEADING,
            ),
         ].map((match) => match[1]!),
      );
      // The archive's breaking releases, so the reading cannot pass by matching nothing.
      expect(archived.has("0.18.8")).toBe(true);
      const changesets = breakingChangesetTitles(path.join(REPO, ".changeset"));
      const wrong: string[] = [];
      for (const id of checkIds(REPO)) {
         const text = readCheck(REPO, id);
         for (const version of sinceVersions(text)) {
            if (!archived.has(version)) wrong.push(`${id}: since ${version}`);
         }
         const covers = coversTitle(text);
         if (covers !== undefined && !changesets.has(covers)) {
            wrong.push(
               `${id}: covers "${covers}", and no minor changeset in .changeset/ has that title (keep the changeset a check covers)`,
            );
         }
      }
      expect(wrong).toEqual([]);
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
