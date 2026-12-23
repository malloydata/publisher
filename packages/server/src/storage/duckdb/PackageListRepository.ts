// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type {
   LastCompile,
   PackageListRecord,
   ReadOutcome,
} from "../records/last_compile";
import { retiredManifestPath } from "./PackageRepository";
import { newId, type Row } from "./rows";

/**
 * Most failed first publishes kept per environment, the oldest dropped: their
 * names are the caller's.
 */
export const MAX_FAILED_FIRST_PUBLISHES = 50;

/** A compile that did not succeed. */
type CompileFailure = (LastCompile | ReadOutcome) & {
   result: "failed" | "unread";
};

/**
 * What the package lists read, and the writes behind it: the last compile of
 * a version and of a package with no version, and the first publishes that
 * failed (migration package_list_columns).
 *
 * A compile's result is an observation, not a change a client made, so
 * writing one moves neither the row's `revision` nor its `updated_at`.
 */
export class PackageListRepository {
   constructor(private db: CatalogDriver) {}

   /** Every package of the environment, by name, in one statement. */
   async list(environmentId: string): Promise<PackageListRecord[]> {
      const rows = await this.db.all<Row>(
         `SELECT p.name AS name,
                 p.latest_version AS latest_version,
                 EXISTS (SELECT 1 FROM versions x WHERE x.environment_id = p.environment_id AND x.package_name = p.name) AS versioned,
                 false AS never_published,
                 p.description AS p_description, p.location AS p_location,
                 p.last_compile_result AS p_result, p.last_compile_at AS p_at, p.last_compile_error AS p_error, p.last_read_failure_at AS p_unread,
                 v.description AS v_description, v.source_location AS v_location,
                 v.last_compile_result AS v_result, v.last_compile_at AS v_at, v.last_compile_error AS v_error, v.last_read_failure_at AS v_unread
            FROM packages p
            LEFT JOIN versions v
              ON v.environment_id = p.environment_id AND v.package_name = p.name AND v.version_id = p.latest_version
           WHERE p.environment_id = ?
          UNION ALL
          SELECT f.package_name, CAST(NULL AS VARCHAR), false, true,
                 CAST(NULL AS VARCHAR), f.location, 'failed', f.finished_at, f.error, f.last_read_failure_at,
                 CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR),
                 CAST(NULL AS VARCHAR), CAST(NULL AS TIMESTAMP), CAST(NULL AS VARCHAR), CAST(NULL AS TIMESTAMP)
            FROM failed_first_publishes f
           WHERE f.environment_id = ?
             AND NOT EXISTS (SELECT 1 FROM packages p WHERE p.environment_id = f.environment_id AND lower(p.name) = lower(f.package_name))`,
         [environmentId, environmentId],
      );
      return (
         rows
            .map(mapRow)
            // Here, not in SQL: the two stores collate differently.
            .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))
      );
   }

   /**
    * Record a version's compile. A failed read is written beside the last
    * result; any other outcome clears an earlier one, and one that compiled
    * every file, though not from the contract, a failure. Changes nothing for a
    * version with no row, or one published again since with other content, or
    * when a later compile is recorded already.
    */
   async recordVersionCompile(
      environmentId: string,
      packageName: string,
      version: { versionId: string; contentHash: string },
      compile: LastCompile | ReadOutcome,
   ): Promise<void> {
      const { set, values, at } = outcomeUpdate(compile);
      await this.db.run(
         `UPDATE versions SET ${set}
           WHERE environment_id = ? AND package_name = ? AND version_id = ? AND content_hash = ?
             AND (last_compile_at IS NULL OR last_compile_at <= CAST(? AS TIMESTAMP))`,
         [
            ...values,
            environmentId,
            packageName,
            version.versionId,
            version.contentHash,
            at,
         ],
      );
   }

   /**
    * Record the compile of a package with no version, its caller holding the
    * package's lock. A success writes its row, creating one if it has none,
    * and forgets a failed first publish of the name; one older than the
    * result recorded writes only what changed of the package's own facts. A
    * failure, or a failed read beside the last result, is written to its
    * row, or, for a package that has none, as a failed first publish.
    */
   async recordPackageCompile(
      environmentId: string,
      packageName: string,
      compile: LastCompile | (ReadOutcome & { result: "unread" }),
      facts: { location?: string; description?: string } = {},
   ): Promise<void> {
      const at = compile.finishedAt.toISOString();
      const location = facts.location ?? null;
      await this.db.transaction(async (tx) => {
         if (compile.result !== "succeeded") {
            await updatePackageRow(tx, environmentId, packageName, compile);
            // Nothing for a package that has a row.
            await writeFailedFirstPublish(
               tx,
               environmentId,
               packageName,
               compile,
               location,
            );
            return;
         }
         // A package that has versions reads `packages.description` as one a
         // request set, over its versions' own (a watched package may have
         // versions an unwatched boot published): never written then.
         const versioned = await tx.get<{ one: number }>(
            "SELECT 1 AS one FROM versions WHERE environment_id = ? AND package_name = ? LIMIT 1",
            [environmentId, packageName],
         );
         const description = facts.description || null;
         const retired = await retiredManifestPath(tx);
         const inserted = await tx.all<{ id: string }>(
            `INSERT INTO packages (id, environment_id, name, description${retired.column}, created_at, updated_at, location, last_compile_result, last_compile_at)
             SELECT ?, ?, ?, CAST(? AS VARCHAR)${retired.value}, CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP), CAST(? AS VARCHAR), ?, CAST(? AS TIMESTAMP)
              WHERE NOT EXISTS (SELECT 1 FROM packages WHERE environment_id = ? AND name = ?)
             RETURNING id`,
            [
               newId(),
               environmentId,
               packageName,
               description,
               at,
               at,
               location,
               compile.result,
               at,
               environmentId,
               packageName,
            ],
         );
         if (inserted.length === 0) {
            await updatePackageRow(tx, environmentId, packageName, compile);
            // A real change of the package, so its revision moves.
            await tx.run(
               `UPDATE packages SET location = coalesce(CAST(? AS VARCHAR), location)${versioned ? "" : ", description = CAST(? AS VARCHAR)"},
                       revision = coalesce(revision, 1) + 1, updated_at = CAST(? AS TIMESTAMP)
                 WHERE environment_id = ? AND name = ?
                   AND (location IS DISTINCT FROM coalesce(CAST(? AS VARCHAR), location)${versioned ? "" : " OR description IS DISTINCT FROM CAST(? AS VARCHAR)"})`,
               [
                  location,
                  ...(versioned ? [] : [description]),
                  new Date().toISOString(),
                  environmentId,
                  packageName,
                  location,
                  ...(versioned ? [] : [description]),
               ],
            );
         }
         await forgetFailedFirstPublish(tx, environmentId, packageName);
      });
   }

   /**
    * Record that a package's first publish failed: on its row when it has one
    * (a load without versions, or an older release, left it), else as a
    * failed first publish. Nothing for a package that has versions.
    */
   async recordFailedFirstPublish(
      environmentId: string,
      packageName: string,
      compile: CompileFailure,
      location: string | null,
   ): Promise<void> {
      await this.db.transaction(async (tx) => {
         await updatePackageRow(
            tx,
            environmentId,
            packageName,
            compile,
            "AND NOT EXISTS (SELECT 1 FROM versions v WHERE v.environment_id = packages.environment_id AND v.package_name = packages.name)",
         );
         await writeFailedFirstPublish(
            tx,
            environmentId,
            packageName,
            compile,
            location,
         );
      });
   }

   /**
    * Forget a failed first publish of the name: the package was deleted.
    * `within` runs on the same transaction, after the delete.
    */
   async deleteFailedFirstPublish(
      environmentId: string,
      packageName: string,
      within?: (tx: CatalogQueries) => Promise<void>,
   ): Promise<void> {
      await this.db.transaction(async (tx) => {
         await forgetFailedFirstPublish(tx, environmentId, packageName);
         await within?.(tx);
      });
   }
}

/** `last_compile_result`, `last_compile_at` and `last_compile_error`. */
export function compileColumns(
   compile: LastCompile,
): [result: string, at: string, error: string | null] {
   return [
      compile.result,
      compile.finishedAt.toISOString(),
      compile.result === "failed" ? compile.error : null,
   ];
}

/**
 * What `compile` changes on a package's or a version's row. A failed read
 * leaves the last result as it is, never replaces a later one, and is cleared
 * by any later outcome. A `read` that compiled every file leaves out an
 * earlier failure, keeping its own time so that nothing older comes back, and
 * keeps an earlier success.
 */
function outcomeUpdate(compile: LastCompile | ReadOutcome): {
   set: string;
   values: (string | null)[];
   at: string;
} {
   const at = compile.finishedAt.toISOString();
   if (compile.result === "unread") {
      return {
         set: "last_read_failure_at = CASE WHEN last_read_failure_at > CAST(? AS TIMESTAMP) THEN last_read_failure_at ELSE CAST(? AS TIMESTAMP) END",
         values: [at, at],
         at,
      };
   }
   const cleared =
      "last_read_failure_at = CASE WHEN last_read_failure_at > CAST(? AS TIMESTAMP) THEN last_read_failure_at END";
   if (compile.result === "read") {
      if (!compile.compiled) return { set: cleared, values: [at], at };
      const kept = (column: string, otherwise: string) =>
         `${column} = CASE WHEN last_compile_result = 'succeeded' THEN ${column} ELSE ${otherwise} END`;
      return {
         set: [
            kept("last_compile_result", "NULL"),
            kept("last_compile_at", "CAST(? AS TIMESTAMP)"),
            kept("last_compile_error", "NULL"),
            cleared,
         ].join(", "),
         values: [at, at],
         at,
      };
   }
   return {
      set: `last_compile_result = ?, last_compile_at = CAST(? AS TIMESTAMP), last_compile_error = CAST(? AS VARCHAR), ${cleared}`,
      values: [...compileColumns(compile), at],
      at,
   };
}

/** Write `compile` to the package's own row, unless a later one is there. */
async function updatePackageRow(
   tx: CatalogQueries,
   environmentId: string,
   packageName: string,
   compile: LastCompile | ReadOutcome,
   onlyIf = "",
): Promise<void> {
   const { set, values, at } = outcomeUpdate(compile);
   await tx.run(
      `UPDATE packages SET ${set}
        WHERE environment_id = ? AND name = ?
          AND (last_compile_at IS NULL OR last_compile_at <= CAST(? AS TIMESTAMP)) ${onlyIf}`,
      [...values, environmentId, packageName, at],
   );
}

/** Remove the failed first publish kept for the name, in whatever case. */
export async function forgetFailedFirstPublish(
   tx: CatalogQueries,
   environmentId: string,
   packageName: string,
): Promise<void> {
   await tx.run(
      "DELETE FROM failed_first_publishes WHERE environment_id = ? AND lower(package_name) = lower(?)",
      [environmentId, packageName],
   );
}

async function writeFailedFirstPublish(
   tx: CatalogQueries,
   environmentId: string,
   packageName: string,
   compile: CompileFailure,
   location: string | null,
): Promise<void> {
   const at = compile.finishedAt.toISOString();
   const failed = compile.result === "failed";
   // Not for an environment deleted meanwhile: nothing would remove the row.
   await tx.run(
      `INSERT INTO failed_first_publishes (environment_id, package_name, location, error, finished_at, last_read_failure_at)
       SELECT ?, ?, CAST(? AS VARCHAR), CAST(? AS VARCHAR), CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP)
        WHERE EXISTS (SELECT 1 FROM environments WHERE id = ?)
          AND NOT EXISTS (SELECT 1 FROM packages WHERE environment_id = ? AND lower(name) = lower(?))
       ON CONFLICT (environment_id, package_name) DO UPDATE SET
          location = excluded.location, ${
             failed
                ? "last_read_failure_at = excluded.last_read_failure_at, error = excluded.error, finished_at = excluded.finished_at"
                : "last_read_failure_at = CASE WHEN failed_first_publishes.last_read_failure_at > excluded.last_read_failure_at THEN failed_first_publishes.last_read_failure_at ELSE excluded.last_read_failure_at END"
          }`,
      [
         environmentId,
         packageName,
         location,
         compile.result === "failed" ? compile.error : null,
         failed ? at : null,
         failed ? null : at,
         environmentId,
         environmentId,
         packageName,
      ],
   );
   await tx.run(
      `DELETE FROM failed_first_publishes WHERE environment_id = ? AND package_name NOT IN (
          SELECT package_name FROM failed_first_publishes WHERE environment_id = ?
           ORDER BY coalesce(last_read_failure_at, finished_at) DESC, package_name LIMIT ${MAX_FAILED_FIRST_PUBLISHES})`,
      [environmentId, environmentId],
   );
}

function mapRow(row: Row): PackageListRecord {
   const text = (value: unknown): string | null =>
      value === null || value === undefined ? null : String(value);
   const facts = (side: "p" | "v") => ({
      description: text(row[`${side}_description`]),
      location: text(row[`${side}_location`]),
      lastCompile: lastCompileOf(
         row[`${side}_result`],
         row[`${side}_at`],
         row[`${side}_error`],
      ),
      lastReadFailureAt: row[`${side}_unread`]
         ? new Date(row[`${side}_unread`] as string)
         : null,
   });
   return {
      name: row.name as string,
      versioned: row.versioned === true,
      latestVersion: text(row.latest_version),
      package: facts("p"),
      latest: facts("v"),
      neverPublished: row.never_published === true,
   };
}

/** The columns as a {@link LastCompile}; null when there is no result yet. */
function lastCompileOf(
   result: unknown,
   at: unknown,
   error: unknown,
): LastCompile | null {
   if (at === null || at === undefined) return null;
   const finishedAt = new Date(at as string);
   if (result === "succeeded") return { result, finishedAt };
   // A result a later release adds is not read as either.
   if (result !== "failed") return null;
   return { result, finishedAt, error: String(error ?? "") };
}
