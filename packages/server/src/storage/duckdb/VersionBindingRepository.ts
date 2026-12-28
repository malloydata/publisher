// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogDriver } from "../catalog_driver";
import type {
   StoredVersionBinding,
   VersionBindingStore,
} from "../DatabaseInterface";
import type { Row } from "./rows";

/**
 * The `version_bindings` table (migration 0041): what a version is bound to.
 * It has one writer for each version, which writes the whole row each time
 * (service/extracts/extract_places.ts).
 */
export class VersionBindingRepository implements VersionBindingStore {
   constructor(private readonly db: CatalogDriver) {}

   /**
    * Whatever content and manifest the row was written under. Where an extract
    * build is holds under any manifest; the tables that a manifest named count
    * only while the version still names that manifest.
    */
   async getVersionBinding(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<StoredVersionBinding | null> {
      const row = await this.db.get<Row>(
         "SELECT content_hash, manifest_path, manifest_digest, binding FROM version_bindings WHERE environment_id = ? AND package_name = ? AND version_id = ?",
         [environmentId, packageName, versionId],
      );
      return row
         ? {
              contentHash: row.content_hash as string,
              manifestPath: row.manifest_path as string | null,
              manifestDigest: row.manifest_digest as string | null,
              binding: row.binding as string,
           }
         : null;
   }

   async listVersionBindings(): Promise<
      Pick<StoredVersionBinding, "binding">[]
   > {
      const rows = await this.db.all<Row>(
         "SELECT binding FROM version_bindings",
      );
      return rows.map(({ binding }) => ({ binding: binding as string }));
   }

   /** One statement, so that a write a delete overtook leaves no row. */
   async putVersionBinding(
      environmentId: string,
      packageName: string,
      versionId: string,
      {
         contentHash,
         manifestPath,
         manifestDigest,
         binding,
      }: StoredVersionBinding,
   ): Promise<boolean> {
      const written = await this.db.all<Row>(
         `INSERT INTO version_bindings (environment_id, package_name, version_id, content_hash, manifest_path, manifest_digest, binding)
          SELECT v.environment_id, v.package_name, v.version_id, v.content_hash, CAST(? AS VARCHAR), CAST(? AS VARCHAR), CAST(? AS VARCHAR)
            FROM versions v
           WHERE v.environment_id = ? AND v.package_name = ? AND v.version_id = ? AND v.content_hash = ?
          ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
             content_hash = excluded.content_hash,
             manifest_path = excluded.manifest_path,
             manifest_digest = excluded.manifest_digest,
             binding = excluded.binding
          RETURNING version_id`,
         [
            manifestPath,
            manifestDigest,
            binding,
            environmentId,
            packageName,
            versionId,
            contentHash,
         ],
      );
      return written.length > 0;
   }
}
