// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { contractFileOf } from "../service/address/contract_file";
import { contractRowGuard } from "../service/address/contract_row_guard";
import type { CatalogDriver, CatalogQueries } from "../storage/catalog_driver";

/**
 * How v0.32.0 reads and writes `version_contracts`: a copy of the statements of
 * its `storage/duckdb/VersionContractRepository.ts`, kept as they were, since
 * this release has its own.
 */

type Key = readonly [environmentId: string, packageName: string, id: string];

interface Row {
   content_hash: string | null;
   contract: string | null;
   contract_location: string | null;
   contract_file: string | null;
   contract_hash: string | null;
   contract_named: boolean | null;
   inputs_hash: string | null;
   capture_requests: string | null;
   captured_at: unknown;
   written_for: string | null;
}

const KEY = "environment_id = ? AND package_name = ? AND version_id = ?";

const guardOf = (row: Row) =>
   contractRowGuard({
      contentHash: row.content_hash,
      contract: row.contract,
      contractLocation: row.contract_location,
   });

async function guardedRow(db: CatalogQueries, key: Key): Promise<Row | null> {
   const row = await db.get<Row>(
      `SELECT c.* FROM version_contracts c JOIN versions v
          ON v.environment_id = c.environment_id AND v.package_name = c.package_name AND v.version_id = c.version_id
       WHERE c.environment_id = ? AND c.package_name = ? AND c.version_id = ?
          AND v.content_hash = c.content_hash`,
      [...key],
   );
   return row && row.written_for === guardOf(row) ? row : null;
}

/**
 * `whole`: its `getWholeVersionContract`; `old`: its `getVersionContract`;
 * `requests`: its `getCaptureRequests`. With no `whole`, no `old.contract` and
 * no location, a start of it captures the version.
 */
export async function read0320(db: CatalogQueries, key: Key) {
   const row = await guardedRow(db, key);
   const old = await db.get<Row>(
      `SELECT content_hash, contract, contract_location FROM version_contracts WHERE ${KEY}`,
      [...key],
   );
   return {
      whole:
         row &&
         row.contract_file !== null &&
         row.contract_hash &&
         row.inputs_hash
            ? {
                 file: row.contract_file,
                 hash: row.contract_hash,
                 named: row.contract_named === true,
                 inputsHash: row.inputs_hash,
                 capturedAt:
                    row.captured_at === null
                       ? null
                       : new Date(row.captured_at as string),
              }
            : null,
      old: old && {
         contentHash: old.content_hash,
         contract: old.contract,
         contractLocation: old.contract_location,
      },
      requests: row?.capture_requests ?? null,
   };
}

/** Its `keepWholeContract`, for a version that has none and has `contentHash`. */
export async function keepWhole0320(
   db: CatalogDriver,
   key: Key,
   contentHash: string,
   text: string,
   inputsHash: string,
): Promise<void> {
   await db.transaction(async (tx) => {
      const row = await tx.get<Row>(
         `SELECT contract, contract_location FROM version_contracts WHERE ${KEY} AND content_hash = ?`,
         [...key, contentHash],
      );
      const contractLocation = row?.contract_location ?? null;
      const contract =
         row?.contract ?? (contractLocation === null ? text : null);
      const { file, hash } = contractFileOf(text);
      await tx.run(
         `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, contract, contract_location, contract_file, contract_hash, contract_named, inputs_hash, capture_requests, captured_at, written_for, updated_at)
          VALUES (?, ?, ?, ?, CAST(? AS VARCHAR), CAST(? AS VARCHAR), CAST(? AS VARCHAR), ?, false, ?, NULL, NULL, ?, CAST(? AS TIMESTAMP))
          ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
             content_hash = excluded.content_hash,
             contract = excluded.contract,
             contract_location = excluded.contract_location,
             contract_file = excluded.contract_file,
             contract_hash = excluded.contract_hash,
             contract_named = excluded.contract_named,
             inputs_hash = excluded.inputs_hash,
             capture_requests = excluded.capture_requests,
             captured_at = excluded.captured_at,
             written_for = excluded.written_for,
             updated_at = excluded.updated_at`,
         [
            ...key,
            contentHash,
            contract,
            contractLocation,
            file,
            hash,
            inputsHash,
            contractRowGuard({ contentHash, contract, contractLocation }),
            new Date().toISOString(),
         ],
      );
   });
}

/** Its `putCaptureRequests`, for a version that has `contentHash` and no whole contract. */
export async function putRequests0320(
   db: CatalogDriver,
   key: Key,
   contentHash: string,
   requests: string,
): Promise<void> {
   await db.transaction(async (tx) => {
      const isNamed = (await guardedRow(tx, key))?.contract_named === true;
      await tx.run(
         `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, capture_requests, updated_at)
          VALUES (?, ?, ?, ?, ?, CAST(? AS TIMESTAMP))
          ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
             contract = CASE WHEN version_contracts.content_hash IS NOT DISTINCT FROM excluded.content_hash THEN version_contracts.contract END,
             contract_location = CASE WHEN version_contracts.content_hash IS NOT DISTINCT FROM excluded.content_hash THEN version_contracts.contract_location END,
             content_hash = excluded.content_hash,
             contract_file = CASE WHEN ? THEN version_contracts.contract_file END,
             contract_hash = CASE WHEN ? THEN version_contracts.contract_hash END,
             contract_named = CASE WHEN ? THEN true END,
             inputs_hash = NULL,
             captured_at = NULL,
             capture_requests = excluded.capture_requests,
             updated_at = excluded.updated_at`,
         [
            ...key,
            contentHash,
            requests,
            new Date().toISOString(),
            isNamed,
            isNamed,
            isNamed,
         ],
      );
      const row = (await tx.get<Row>(
         `SELECT content_hash, contract, contract_location FROM version_contracts WHERE ${KEY}`,
         [...key],
      ))!;
      await tx.run(
         `UPDATE version_contracts SET written_for = ? WHERE ${KEY}`,
         [guardOf(row), ...key],
      );
   });
}

/**
 * Its `putVersionContract`, of a capture that is not whole, for a version that
 * has `contentHash` and no whole contract.
 */
export async function putCaptured0320(
   db: CatalogDriver,
   key: Key,
   contentHash: string,
   contract: string,
): Promise<void> {
   await db.transaction(async (tx) => {
      const guarded = await guardedRow(tx, key);
      await tx.run(
         `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, contract, updated_at)
          VALUES (?, ?, ?, ?, ?, CAST(? AS TIMESTAMP))
          ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
             content_hash = excluded.content_hash,
             contract_location = CASE
                WHEN version_contracts.content_hash IS NOT DISTINCT FROM excluded.content_hash
                THEN version_contracts.contract_location
             END,
             contract = excluded.contract,
             updated_at = excluded.updated_at`,
         [...key, contentHash, contract, new Date().toISOString()],
      );
      if (!guarded) return;
      const row = (await tx.get<Row>(
         `SELECT content_hash, contract, contract_location FROM version_contracts WHERE ${KEY}`,
         [...key],
      ))!;
      await tx.run(
         `UPDATE version_contracts SET written_for = ? WHERE ${KEY}`,
         [guardOf(row), ...key],
      );
   });
}
