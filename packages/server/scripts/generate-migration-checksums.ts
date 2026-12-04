// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Adds the checksum of each new migration file to
 * src/storage/migrations/checksums.ts. It never changes a checksum that is
 * already there: a migration whose file changed after its checksum was
 * recorded is reported, and the run exits 1, because every store that applied
 * it would refuse to start (docs/migrations.md). For a migration that has not
 * shipped in a release yet, name it to take its new checksum:
 *
 *   bun run generate-migration-checksums                       # add new ones
 *   bun run generate-migration-checksums --rewrite 0020_name   # also replace these
 *
 * src/storage/migrations/migrations.spec.ts fails while checksums.ts and the
 * files disagree.
 */
import fs from "fs";
import path from "path";
import { MIGRATION_CHECKSUMS } from "../src/storage/migrations/checksums";
import {
   checksumsModule,
   fileChecksums,
   mergeChecksums,
   MIGRATIONS_DIR,
} from "../src/storage/migrations/file_checksums";

const args = process.argv.slice(2);
const rewrite = new Set<string>();
for (let i = 0; i < args.length; i++) {
   if (args[i] === "--rewrite" && args[i + 1]) {
      for (const label of args[++i].split(",")) rewrite.add(label.trim());
   } else {
      console.error(
         "Usage: bun run generate-migration-checksums [--rewrite <label>[,<label>…]]",
      );
      process.exit(2);
   }
}

const current = fileChecksums();
const unknown = [...rewrite].filter((label) => !(label in current));
if (unknown.length > 0) {
   console.error(`--rewrite names no migration file: ${unknown.join(", ")}`);
   process.exit(2);
}

const { merged, added, rewritten, changed, removed } = mergeChecksums(
   MIGRATION_CHECKSUMS,
   current,
   rewrite,
);

const out = path.join(MIGRATIONS_DIR, "checksums.ts");
fs.writeFileSync(out, checksumsModule(merged));
if (added.length) console.log(`added: ${added.join(", ")}`);
if (rewritten.length) console.log(`rewritten: ${rewritten.join(", ")}`);
if (changed.length || removed.length) {
   for (const label of changed) {
      console.error(
         `left unchanged: ${label}. Its file (or a module it imports, such as guards.ts) changed after its checksum was recorded, ` +
            "so every store that applied it would refuse to start. Revert the change; a fix belongs in a new migration. " +
            `If ${label} has not shipped in a release, pass --rewrite ${label}.`,
      );
   }
   for (const label of removed) {
      console.error(
         `kept: ${label}. It has a checksum and no file; a migration is never removed.`,
      );
   }
   process.exit(1);
}
console.log(
   `checksums.ts is current (${Object.keys(merged).length} migrations)`,
);
