// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type { LastCompile, PackageListRecord } from "../records/last_compile";
import { retiredManifestPath } from "./PackageRepository";
import { newId, type Row } from "./rows";

/**
 * Most failed first publishes kept per environment, the oldest dropped: their
 * names are the caller's.
 */
export const MAX_FAILED_FIRST_PUBLISHES = 50;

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
                 p.last_compile_result AS p_result, p.last_compile_at AS p_at, p.last_compile_error AS p_error,
                 v.description AS v_description, v.source_location AS v_location,
                 v.last_compile_result AS v_result, v.last_compile_at AS v_at, v.last_compile_error AS v_error
            FROM packages p
            LEFT JOIN versions v
              ON v.environment_id = p.environment_id AND v.package_name = p.name AND v.version_id = p.latest_version
           WHERE p.environment_id = ?
          UNION ALL
          SELECT f.package_name, CAST(NULL AS VARCHAR), false, true,
                 CAST(NULL AS VARCHAR), f.location, 'failed', f.finished_at, f.error,
                 CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR),
                 CAST(NULL AS VARCHAR), CAST(NULL AS TIMESTAMP), CAST(NULL AS VARCHAR)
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
    * Record a version's compile. Changes nothing for a version with no row, or
    * one published again since with other content, or when a later compile is
    * recorded already.
    */
   async recordVersionCompile(
      environmentId: string,
      packageName: string,
      version: { versionId: string; contentHash: string },
      compile: LastCompile,
   ): Promise<void> {
      const [result, at, error] = compileColumns(compile);
      await this.db.run(
         `UPDATE versions SET last_compile_result = ?, last_compile_at = CAST(? AS TIMESTAMP), last_compile_error = ?
           WHERE environment_id = ? AND package_name = ? AND version_id = ? AND content_hash = ?
             AND (last_compile_at IS NULL OR last_compile_at <= CAST(? AS TIMESTAMP))`,
         [
            result,
            at,
            error,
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
    * failure is written to its row, or, for a package that has none, as a
    * failed first publish.
    */
   async recordPackageCompile(
      environmentId: string,
      packageName: string,
      compile: LastCompile,
      facts: { location?: string; description?: string } = {},
   ): Promise<void> {
      const [result, at, error] = compileColumns(compile);
      const location = facts.location ?? null;
      await this.db.transaction(async (tx) => {
         if (compile.result === "failed") {
            const updated = await tx.all<{ id: string }>(
               `UPDATE packages SET last_compile_result = ?, last_compile_at = CAST(? AS TIMESTAMP), last_compile_error = ?
                 WHERE environment_id = ? AND name = ? RETURNING id`,
               [result, at, error, environmentId, packageName],
            );
            if (updated.length === 0) {
               await writeFailedFirstPublish(
                  tx,
                  environmentId,
                  packageName,
                  compile,
                  location,
               );
            }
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
               result,
               at,
               environmentId,
               packageName,
            ],
         );
         if (inserted.length === 0) {
            await tx.run(
               `UPDATE packages SET last_compile_result = ?, last_compile_at = CAST(? AS TIMESTAMP), last_compile_error = NULL
                 WHERE environment_id = ? AND name = ?
                   AND (last_compile_at IS NULL OR last_compile_at <= CAST(? AS TIMESTAMP))`,
               [result, at, environmentId, packageName, at],
            );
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

   /** Record that a package's first publish failed; nothing when it has a row. */
   async recordFailedFirstPublish(
      environmentId: string,
      packageName: string,
      compile: LastCompile & { result: "failed" },
      location: string | null,
   ): Promise<void> {
      await this.db.transaction((tx) =>
         writeFailedFirstPublish(
            tx,
            environmentId,
            packageName,
            compile,
            location,
         ),
      );
   }

   /** Forget a failed first publish of the name: the package was deleted. */
   async deleteFailedFirstPublish(
      environmentId: string,
      packageName: string,
   ): Promise<void> {
      await forgetFailedFirstPublish(this.db, environmentId, packageName);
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

/** Remove the failed first publish kept for the name, in whatever case. */
export async function forgetFailedFirstPublish(
   q: CatalogQueries,
   environmentId: string,
   packageName: string,
): Promise<void> {
   await q.run(
      "DELETE FROM failed_first_publishes WHERE environment_id = ? AND lower(package_name) = lower(?)",
      [environmentId, packageName],
   );
}

async function writeFailedFirstPublish(
   tx: CatalogQueries,
   environmentId: string,
   packageName: string,
   compile: LastCompile & { result: "failed" },
   location: string | null,
): Promise<void> {
   const at = compile.finishedAt.toISOString();
   // Not for an environment deleted meanwhile: nothing would remove the row.
   await tx.run(
      `INSERT INTO failed_first_publishes (environment_id, package_name, location, error, finished_at)
       SELECT ?, ?, CAST(? AS VARCHAR), ?, CAST(? AS TIMESTAMP)
        WHERE EXISTS (SELECT 1 FROM environments WHERE id = ?)
          AND NOT EXISTS (SELECT 1 FROM packages WHERE environment_id = ? AND lower(name) = lower(?))
       ON CONFLICT (environment_id, package_name) DO UPDATE SET
          location = excluded.location, error = excluded.error, finished_at = excluded.finished_at`,
      [
         environmentId,
         packageName,
         location,
         compile.error,
         at,
         environmentId,
         environmentId,
         packageName,
      ],
   );
   await tx.run(
      `DELETE FROM failed_first_publishes WHERE environment_id = ? AND package_name NOT IN (
          SELECT package_name FROM failed_first_publishes WHERE environment_id = ?
           ORDER BY finished_at DESC, package_name LIMIT ${MAX_FAILED_FIRST_PUBLISHES})`,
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
