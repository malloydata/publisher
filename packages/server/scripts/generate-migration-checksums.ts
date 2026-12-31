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
 *   bun run generate-migration-checksums --accept-previous 0007_name
 *
 * `--accept-previous` is for a shipped migration rewritten on purpose (made
 * portable, say): it takes its file's new checksum, and the one it recorded
 * stays accepted as an earlier checksum, so a store that applied the earlier
 * copy still opens and nothing about the change is breaking.
 *
 * src/storage/migrations/migrations.spec.ts fails while checksums.ts and the
 * files disagree.
 */
import fs from "fs";
import path from "path";
import {
   MIGRATION_CHECKSUMS,
   MIGRATION_PREVIOUS_CHECKSUMS,
} from "../src/storage/migrations/checksums";
import {
   checksumsModule,
   fileChecksums,
   mergeChecksums,
   MIGRATIONS_DIR,
} from "../src/storage/migrations/file_checksums";

const args = process.argv.slice(2);
const rewrite = new Set<string>();
const acceptPrevious = new Set<string>();
for (let i = 0; i < args.length; i++) {
   if (args[i] === "--rewrite" && args[i + 1]) {
      for (const label of args[++i].split(",")) rewrite.add(label.trim());
   } else if (args[i] === "--accept-previous" && args[i + 1]) {
      for (const label of args[++i].split(","))
         acceptPrevious.add(label.trim());
   } else {
      console.error(
         "Usage: bun run generate-migration-checksums [--rewrite <label>[,<label>…]] [--accept-previous <label>[,<label>…]]",
      );
      process.exit(2);
   }
}

const current = fileChecksums();
const unknown = [...rewrite, ...acceptPrevious].filter(
   (label) => !(label in current),
);
if (unknown.length > 0) {
   console.error(`no migration file is named ${unknown.join(", ")}`);
   process.exit(2);
}

const both = [...rewrite].filter((label) => acceptPrevious.has(label));
if (both.length > 0) {
   console.error(
      `${both.join(", ")}: named in both --rewrite and --accept-previous. --rewrite drops the recorded checksum (a migration that has not shipped); --accept-previous keeps it accepted (one that has). Name each migration in one.`,
   );
   process.exit(2);
}

const { merged, added, rewritten, changed, removed, previous, accepted } =
   mergeChecksums(MIGRATION_CHECKSUMS, current, rewrite, {
      acceptPrevious,
      previous: MIGRATION_PREVIOUS_CHECKSUMS,
   });

const out = path.join(MIGRATIONS_DIR, "checksums.ts");
fs.writeFileSync(out, checksumsModule(merged, previous));
if (added.length) console.log(`added: ${added.join(", ")}`);
if (rewritten.length) console.log(`rewritten: ${rewritten.join(", ")}`);
if (accepted.length)
   console.log(
      `rewritten, earlier checksum still accepted: ${accepted.join(", ")}`,
   );
const notAccepted = [...acceptPrevious].filter((l) => !accepted.includes(l));
for (const label of notAccepted) {
   console.error(
      `--accept-previous ${label}: its file has not changed since its checksum was recorded, or it is new, so there is no earlier checksum to accept.`,
   );
}
if (changed.length || removed.length || notAccepted.length) {
   for (const label of changed) {
      console.error(
         `left unchanged: ${label}. Its file (or a module it imports, such as introspect.ts) changed after its checksum was recorded, ` +
            "so every store that applied it would refuse to start. Revert the change; a fix belongs in a new migration. " +
            `If ${label} has not shipped in a release, pass --rewrite ${label}; if it has and the change is deliberate and equivalent, pass --accept-previous ${label}.`,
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
