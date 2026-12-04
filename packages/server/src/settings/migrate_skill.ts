// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The generated blocks of the `malloy-migrate` skill (skills/malloy-migrate):
 * the settings tables its checks carry, the names of the settings it never
 * reads a value of, and the Checks table of its SKILL.md, built from each
 * check's opening table. `bun run generate-settings-reference` rewrites them,
 * and migrate_skill.spec.ts fails while one is stale.
 *
 * Only that script and the spec import this module; the server does not.
 */
import fs from "fs";
import path from "path";
import { REGISTRY } from "./registry";
import {
   environmentOnlySettingsTable,
   renamedSettingsTable,
   retiredSettingsTable,
} from "./reference";
import { namesOf } from "./settings";

export const SKILL_DIR = "skills/malloy-migrate";
const MIGRATIONS = `${SKILL_DIR}/migrations`;

export interface MigrationTable {
   /** The skill file, relative to the repo root. */
   file: string;
   start: string;
   end: string;
   /** The block's text, from the repo at `repo`. */
   table: (repo: string) => string;
}

const generatedMarker = (name: string, from: string): string =>
   `<!-- settings-migration:${name}:start (generated from ${from}; run \`bun run generate-settings-reference\` in packages/server) -->`;
const FROM_REGISTRY = "packages/server/src/settings/registry";

export const MIGRATION_TABLES: readonly MigrationTable[] = [
   {
      file: `${MIGRATIONS}/setting-names.md`,
      start: generatedMarker("renamed", FROM_REGISTRY),
      end: "<!-- settings-migration:renamed:end -->",
      table: renamedSettingsTable,
   },
   {
      file: `${MIGRATIONS}/retired-settings.md`,
      start: generatedMarker("retired", FROM_REGISTRY),
      end: "<!-- settings-migration:retired:end -->",
      table: retiredSettingsTable,
   },
   {
      file: `${MIGRATIONS}/settings-to-config-file.md`,
      start: generatedMarker("environment-only", FROM_REGISTRY),
      end: "<!-- settings-migration:environment-only:end -->",
      table: environmentOnlySettingsTable,
   },
   {
      file: `${SKILL_DIR}/SKILL.md`,
      start: generatedMarker("secret", FROM_REGISTRY),
      end: "<!-- settings-migration:secret:end -->",
      table: secretSettingsTable,
   },
   {
      file: `${SKILL_DIR}/SKILL.md`,
      start: generatedMarker(
         "checks",
         "the opening table of each file under migrations/",
      ),
      end: "<!-- settings-migration:checks:end -->",
      table: checksTable,
   },
];

/**
 * Every name of a setting whose value the skill never reads: the registry's
 * secrets, and the settings it keeps out of the log.
 */
export function secretSettingsTable(): string {
   const rows = REGISTRY.filter((entry) => entry.secret || entry.masked).map(
      (entry) => {
         const names = namesOf(entry);
         const all = [
            ...names.env.map(({ name }) => code(name)),
            ...names.flags.map(({ name }) => code(name)),
            ...names.file.map(({ path }) => `${code(path)} (file)`),
         ];
         return `| ${code(entry.key)} | ${all.join(", ")} |`;
      },
   );
   return ["| Setting | Names |", "| --- | --- |", ...rows].join("\n");
}

/** The versions a check's `since` row names. */
export function sinceVersions(check: string): string[] {
   const row = /^\| since \| (.*) \|$/m.exec(check)?.[1] ?? "";
   return [...row.matchAll(/\d+\.\d+\.\d+/g)].map((m) => m[0]);
}

/** The changeset title a check's `covers` row names, if it has one. */
export function coversTitle(check: string): string | undefined {
   return /^\| covers \| (.*) \|$/m.exec(check)?.[1]?.trim();
}

/** The ids of the checks: one file each under migrations/. */
export function checkIds(repo: string): string[] {
   return fs
      .readdirSync(path.join(repo, MIGRATIONS))
      .filter((file) => file.endsWith(".md"))
      .map((file) => file.slice(0, -".md".length))
      .sort();
}

/** A check file as the generator reads it: a Windows checkout has CRLF. */
export function readCheck(repo: string, id: string): string {
   return fs
      .readFileSync(path.join(repo, MIGRATIONS, `${id}.md`), "utf8")
      .replaceAll("\r\n", "\n");
}

interface CheckRow {
   id: string;
   since: string[];
   covers: string | undefined;
   summary: string;
   kind: string;
}

/**
 * One check's row, from its title (`# <id>: <what it migrates>`) and its
 * opening table. Throws naming what is missing, so a check that does not
 * follow the shape fails the generator and the spec.
 */
function checkRow(id: string, text: string): CheckRow {
   const problems: string[] = [];
   const summary = new RegExp(`^# ${id}: (.+)$`, "m").exec(text)?.[1];
   if (summary === undefined) problems.push(`no title "# ${id}: …"`);
   if (!text.includes(`| id | \`${id}\` |`)) problems.push("no id row");
   const since = sinceVersions(text);
   const covers = coversTitle(text);
   if (since.length === 0 && covers === undefined) {
      problems.push("neither a since row with a version nor a covers row");
   }
   const kind = /^\| kind \| ([a-z]+)\b/m.exec(text)?.[1];
   if (kind === undefined) problems.push("no kind row");
   for (const section of ["## Detect", "## Fix", "## Verify"]) {
      if (!text.includes(section)) problems.push(`no ${section} section`);
   }
   if (problems.length > 0) {
      throw new Error(`${MIGRATIONS}/${id}.md: ${problems.join("; ")}`);
   }
   return { id, since, covers, summary: summary!, kind: kind! };
}

function compareVersions(a: string, b: string): number {
   const pa = a.split(".").map(Number);
   const pb = b.split(".").map(Number);
   for (let i = 0; i < 3; i++) {
      if (pa[i] !== pb[i]) return pa[i]! - pb[i]!;
   }
   return 0;
}

/**
 * SKILL.md's Checks table: breaking checks by the first release they cover,
 * archived releases before ones a changeset names, then the optional ones.
 */
export function checksTable(repo: string): string {
   const rows = checkIds(repo).map((id) => checkRow(id, readCheck(repo, id)));
   const order = (row: CheckRow) =>
      row.kind !== "breaking" ? 2 : row.since.length > 0 ? 0 : 1;
   rows.sort(
      (a, b) =>
         order(a) - order(b) ||
         (a.since[0] && b.since[0]
            ? compareVersions(a.since[0], b.since[0])
            : 0) ||
         a.id.localeCompare(b.id),
   );
   return [
      "| Check | Since | About | Kind |",
      "| --- | --- | --- | --- |",
      ...rows.map((row) => {
         const since =
            row.since.length > 0
               ? row.since.join(", ")
               : `the release with “${row.covers}”`;
         return `| [${code(row.id)}](migrations/${row.id}.md) | ${cell(since)} | ${cell(row.summary)} | ${row.kind} |`;
      }),
   ].join("\n");
}

function code(text: string): string {
   // malloy-text: markdown code formatting in a generated doc, not Malloy
   return `\`${text}\``;
}

function cell(text: string): string {
   return text.replace(/\n+/g, " ").replace(/(?<!\\)\|/g, "\\|");
}
