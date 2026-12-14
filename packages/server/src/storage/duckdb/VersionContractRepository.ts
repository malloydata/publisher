// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { DuckDBConnection } from "./DuckDBConnection";
import type { StoredVersionContract } from "../DatabaseInterface";

const KEY = "environment_id = ? AND package_name = ? AND version_id = ?";

/**
 * Written only while the version's row exists, for the content it holds: a
 * load a delete overtook never writes a deleted version's contract back
 * (docs/inputs.md, decided 2026-12-12). In the statement that writes, so a
 * delete's transaction and a late write serialize in the store.
 */
const VERSION_EXISTS = `EXISTS (
   SELECT 1 FROM versions v
   WHERE v.environment_id = ? AND v.package_name = ? AND v.version_id = ?
      AND (CAST(? AS VARCHAR) IS NULL OR v.content_hash = ?)
)`;

interface Row {
   content_hash: string | null;
   contract: string | null;
   contracts_malloy: string | null;
   captured_at: string | Date | null;
   contract_location: string | null;
}

/**
 * The `version_contracts` table (migration 0022): a published version's input
 * contract, or where its host keeps one (docs/inputs.md, section 2).
 */
export class VersionContractRepository {
   constructor(private readonly db: DuckDBConnection) {}

   async get(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<StoredVersionContract | null> {
      const row = await this.db.get<Row>(
         `SELECT content_hash, contract, contracts_malloy, captured_at, contract_location FROM version_contracts WHERE ${KEY}`,
         [environmentId, packageName, versionId],
      );
      if (!row) return null;
      return {
         contentHash: row.content_hash,
         contract: row.contract,
         contractsMalloy: row.contracts_malloy,
         capturedAt:
            row.captured_at === null
               ? null
               : new Date(row.captured_at).toISOString(),
         contractLocation: row.contract_location,
      };
   }

   /** Record the contract a load captured for the version's content. */
   async putCaptured(
      environmentId: string,
      packageName: string,
      versionId: string,
      captured: {
         contentHash: string | null;
         contract: string;
         contractsMalloy: string;
         capturedAt: string;
      },
   ): Promise<void> {
      const now = new Date().toISOString();
      await this.db.run(
         `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, contract, contracts_malloy, captured_at, updated_at)
          SELECT ?, ?, ?, ?, ?, ?, CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP) WHERE ${VERSION_EXISTS}
          ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
             content_hash = excluded.content_hash,
             -- A location is tied to the content it was recorded for: a
             -- capture for other content forgets it.
             contract_location = CASE
                WHEN version_contracts.content_hash IS NOT DISTINCT FROM excluded.content_hash
                THEN version_contracts.contract_location
             END,
             contract = excluded.contract,
             contracts_malloy = excluded.contracts_malloy,
             captured_at = excluded.captured_at,
             updated_at = excluded.updated_at`,
         [
            environmentId,
            packageName,
            versionId,
            captured.contentHash,
            captured.contract,
            captured.contractsMalloy,
            captured.capturedAt,
            now,
            environmentId,
            packageName,
            versionId,
            captured.contentHash,
            captured.contentHash,
         ],
      );
   }

   /** Record where the version's host keeps its contract; null forgets it. */
   async setLocation(
      environmentId: string,
      packageName: string,
      versionId: string,
      location: string | null,
      contentHash: string | null,
   ): Promise<void> {
      const now = new Date().toISOString();
      await this.db.run(
         `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, contract_location, updated_at)
          SELECT ?, ?, ?, ?, ?, CAST(? AS TIMESTAMP) WHERE ${VERSION_EXISTS}
          ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
             -- A capture is tied to the content it was captured from: a
             -- location recorded for other content forgets it, never
             -- relabels it as that content's.
             contract = CASE
                WHEN excluded.content_hash IS NULL
                   OR version_contracts.content_hash IS NOT DISTINCT FROM excluded.content_hash
                THEN version_contracts.contract
             END,
             contracts_malloy = CASE
                WHEN excluded.content_hash IS NULL
                   OR version_contracts.content_hash IS NOT DISTINCT FROM excluded.content_hash
                THEN version_contracts.contracts_malloy
             END,
             captured_at = CASE
                WHEN excluded.content_hash IS NULL
                   OR version_contracts.content_hash IS NOT DISTINCT FROM excluded.content_hash
                THEN version_contracts.captured_at
             END,
             content_hash = coalesce(excluded.content_hash, version_contracts.content_hash),
             contract_location = excluded.contract_location,
             updated_at = excluded.updated_at`,
         [
            environmentId,
            packageName,
            versionId,
            contentHash,
            location,
            now,
            environmentId,
            packageName,
            versionId,
            contentHash,
            contentHash,
         ],
      );
   }

   async delete(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<void> {
      await this.db.run(`DELETE FROM version_contracts WHERE ${KEY}`, [
         environmentId,
         packageName,
         versionId,
      ]);
   }
}
