// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Rewrites the generated settings table in docs/configuration.md and
 * publisher.config.json.example at the repo root from the registry
 * (src/settings/registry), and the malloy-migrate skill's generated blocks
 * (src/settings/migrate_skill.ts): its settings tables, from the registry, and
 * SKILL.md's Checks table, from its checks. src/settings/reference.spec.ts (the
 * doc and the example) and src/settings/migrate_skill.spec.ts (the skill) fail
 * until this has been run after a change to either. A skill file it rewrites is
 * embedded in the MCP skills bundle, so it rebuilds that too.
 */
import { spawnSync } from "child_process";
import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";
import { MIGRATION_TABLES } from "../src/settings/migrate_skill";
import {
   exampleConfigText,
   REFERENCE_END,
   REFERENCE_START,
   withGeneratedBlock,
   withReferenceTable,
} from "../src/settings/reference";

const repo = path.resolve(
   path.dirname(fileURLToPath(import.meta.url)),
   "../../..",
);
// The reference, or another file a test names.
const doc = process.argv[2] ?? path.join(repo, "docs/configuration.md");
// The example config, or another file a test names. A run that names only a
// doc, as a test does, writes no example.
const example =
   process.argv[3] ??
   (process.argv[2] === undefined
      ? path.join(repo, "publisher.config.json.example")
      : undefined);

const before = fs.readFileSync(doc, "utf8");
const after = withReferenceTable(before);
if (!before.includes(REFERENCE_START) || !before.includes(REFERENCE_END)) {
   throw new Error(`${doc} has no generated settings table to rewrite`);
}
if (after !== before) fs.writeFileSync(doc, after);
console.log(after === before ? `${doc} is up to date` : `Updated ${doc}`);

if (example !== undefined) {
   const was = fs.existsSync(example)
      ? fs.readFileSync(example, "utf8")
      : undefined;
   const now = exampleConfigText();
   if (was !== now) fs.writeFileSync(example, now);
   console.log(was === now ? `${example} is up to date` : `Updated ${example}`);
}

// The migration files, on a run that names no file (a test names its own).
if (process.argv[2] === undefined) {
   let skillsChanged = false;
   for (const migration of MIGRATION_TABLES) {
      const file = path.join(repo, migration.file);
      const was = fs.readFileSync(file, "utf8");
      if (!was.includes(migration.start) || !was.includes(migration.end)) {
         throw new Error(`${file} has no generated block to rewrite`);
      }
      const now = withGeneratedBlock(
         was,
         migration.start,
         migration.end,
         migration.table(repo),
      );
      if (was !== now) {
         fs.writeFileSync(file, now);
         skillsChanged = true;
      }
      console.log(was === now ? `${file} is up to date` : `Updated ${file}`);
   }
   // skills_bundle.spec.ts fails while the bundle embeds the old text.
   if (skillsChanged) {
      const built = spawnSync(
         process.execPath,
         ["run", "src/service/skills/build_skills_bundle.ts", "../../skills"],
         { cwd: path.join(repo, "packages/server"), stdio: "inherit" },
      );
      if (built.status !== 0) {
         throw new Error("Rebuilding the MCP skills bundle failed (see above)");
      }
   }
}
