// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogQueries } from "../storage/catalog_driver";

/**
 * What v0.32.0 answers for run `id`, read from the store as v0.32.0 reads it:
 * `mapRow` of its `storage/duckdb/MaterializationRepository.ts`, then
 * `toApiRun` of its `storage/mappers/run.ts`, less what the answer drops. It
 * is a copy, kept as it was, since this release may change its own. It leaves
 * out one repair of `mapRow`, of a manifest a release before 0.25.0 wrote.
 */
export async function runAnswerOf0320(
   db: Pick<CatalogQueries, "get">,
   id: string,
) {
   const row = (await db.get<Record<string, unknown>>(
      "SELECT * FROM materializations WHERE id = ?",
      [id],
   ))!;
   const parsed = (value: unknown) =>
      value == null ? null : JSON.parse(value as string);
   return {
      id: row.id,
      environmentId: row.environment_id,
      packageName: row.package_name,
      status: row.status,
      manifest: parsed(row.manifest),
      metadata: parsed(row.metadata),
      startedAt: row.started_at ? new Date(row.started_at as string) : null,
      completedAt: row.completed_at
         ? new Date(row.completed_at as string)
         : null,
      error: row.error != null ? row.error : null,
      createdAt: new Date(row.created_at as string),
      updatedAt: new Date(row.updated_at as string),
   };
}
