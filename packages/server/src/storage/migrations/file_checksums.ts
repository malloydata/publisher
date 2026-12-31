// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// How a migration's checksum is computed from its file. Read only by the
// generator (scripts/generate-migration-checksums.ts) and the spec that keeps
// checksums.ts current; the server reads the committed checksums.ts, never the
// files, so the bundled release and the source tree carry the same values.

import { createHash } from "crypto";
import * as fs from "fs";
import * as path from "path";

export const MIGRATIONS_DIR = import.meta.dir;

/** `0001_drop_projects_schema.ts` and the like: one file per migration. */
export const MIGRATION_FILE = /^(\d{4}_[a-z0-9_]+)\.ts$/;

function text(file: string): string {
   // Normalized so a Windows checkout (CRLF) hashes the same as any other.
   return fs
      .readFileSync(path.join(MIGRATIONS_DIR, file), "utf8")
      .replace(/\r\n/g, "\n");
}

/**
 * SHA-256 over the migration file's text and, after it, the text of every
 * sibling module it imports except `./migration` (the type): today that is
 * `./guards`, whose helpers decide what a `run` step does. So an edit to the
 * file, to its `run` step, or to a guard it calls changes its checksum.
 */
export function fileChecksum(file: string): string {
   // Its own hash call and framing, kept: publisher.db stores every checksum
   // forever, so this module depends on nothing a refactor could move.
   const own = text(file);
   const hash = createHash("sha256").update(own);
   const siblings = [...own.matchAll(/from "\.\/([a-z0-9_]+)"/g)]
      .map((m) => m[1])
      .filter((name) => name !== "migration")
      .sort();
   for (const sibling of new Set(siblings)) {
      hash.update(`\0${sibling}.ts\0`);
      hash.update(text(`${sibling}.ts`));
   }
   return hash.digest("hex");
}

/** Every migration file's checksum, keyed by its label (`0001_drop_projects_schema`). */
export function fileChecksums(): Record<string, string> {
   const out: Record<string, string> = {};
   for (const file of fs.readdirSync(MIGRATIONS_DIR).sort()) {
      const match = MIGRATION_FILE.exec(file);
      if (match) out[match[1]] = fileChecksum(file);
   }
   return out;
}

export interface ChecksumMerge {
   /** What checksums.ts holds after the merge. */
   merged: Record<string, string>;
   added: string[];
   rewritten: string[];
   /** Recorded and changed since, not named in `rewrite`: kept as recorded. */
   changed: string[];
   /** Recorded with no file: kept. */
   removed: string[];
   /** Each migration's accepted earlier checksums after the merge. */
   previous: Record<string, string[]>;
   /** Named in `acceptPrevious`: the recorded checksum moved to `previous`. */
   accepted: string[];
}

export interface PreviousChecksums {
   /**
    * Shipped migrations whose file changed on purpose: each takes its file's
    * checksum, and the one it recorded becomes an accepted earlier checksum,
    * so a store that applied the earlier copy still opens.
    */
   acceptPrevious?: ReadonlySet<string>;
   /** The earlier checksums already recorded (checksums.ts). */
   previous?: Readonly<Record<string, readonly string[]>>;
}

/**
 * Merge the files' current checksums into the recorded ones without moving a
 * recorded checksum, except for the labels in `rewrite` (migrations that have
 * not shipped) and in `acceptPrevious` (shipped migrations rewritten on
 * purpose, whose recorded checksum stays accepted as an earlier one). The
 * generator writes `merged` and `previous`, and fails on `changed` or
 * `removed`.
 */
export function mergeChecksums(
   recorded: Readonly<Record<string, string>>,
   current: Readonly<Record<string, string>>,
   rewrite: ReadonlySet<string> = new Set(),
   { acceptPrevious = new Set(), previous = {} }: PreviousChecksums = {},
): ChecksumMerge {
   const both = [...rewrite].filter((label) => acceptPrevious.has(label));
   if (both.length > 0) {
      throw new Error(
         `${both.join(", ")}: named in both --rewrite and --accept-previous. --rewrite drops the recorded checksum (a migration that has not shipped); --accept-previous keeps it accepted (one that has). Name each migration in one.`,
      );
   }
   const out: ChecksumMerge = {
      merged: {},
      added: [],
      rewritten: [],
      changed: [],
      removed: [],
      previous: Object.fromEntries(
         Object.entries(previous).map(([label, list]) => [label, [...list]]),
      ),
      accepted: [],
   };
   for (const [label, checksum] of Object.entries(current)) {
      const before = recorded[label];
      if (before === undefined) {
         out.merged[label] = checksum;
         out.added.push(label);
      } else if (before === checksum) {
         out.merged[label] = before;
      } else if (rewrite.has(label)) {
         out.merged[label] = checksum;
         out.rewritten.push(label);
      } else if (acceptPrevious.has(label)) {
         out.merged[label] = checksum;
         const earlier = out.previous[label] ?? [];
         if (!earlier.includes(before)) earlier.push(before);
         out.previous[label] = earlier;
         out.accepted.push(label);
      } else {
         out.merged[label] = before;
         out.changed.push(label);
      }
   }
   for (const label of Object.keys(recorded)) {
      if (!(label in current)) {
         out.merged[label] = recorded[label];
         out.removed.push(label);
      }
   }
   return out;
}

/** The text of checksums.ts for `checksums` and their accepted earlier ones. */
export function checksumsModule(
   checksums: Record<string, string>,
   previous: Readonly<Record<string, readonly string[]>> = {},
): string {
   const lines = Object.entries(checksums).map(
      ([label, hash]) => `   "${label}":\n      "${hash}",`,
   );
   const earlier = Object.entries(previous)
      .filter(([, list]) => list.length > 0)
      .map(
         ([label, list]) =>
            `   "${label}": [\n${list.map((hash) => `      "${hash}",`).join("\n")}\n   ],`,
      );
   return `// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Generated by \`bun run generate-migration-checksums\`; do not edit. The
// SHA-256 of each migration file (see file_checksums.ts). The ledger records
// these, and every boot refuses a store whose recorded checksum for a
// migration differs from this release's (PUBLISHER_STORE_MIGRATION_CHANGED).

export const MIGRATION_CHECKSUMS: Readonly<Record<string, string>> = {
${lines.join("\n")}
};

// Checksums of earlier copies of a shipped migration that was rewritten on
// purpose (\`--accept-previous\`). A store that recorded one of these still
// opens, and keeps the checksum it recorded, so the release before still
// recognizes it.
export const MIGRATION_PREVIOUS_CHECKSUMS: Readonly<
   Record<string, readonly string[]>
> = {${earlier.length ? `\n${earlier.join("\n")}\n` : ""}};
`;
}
