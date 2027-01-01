// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { contractFileOf } from "../../service/address/contract_file";
import { contractRowGuard } from "../../service/address/contract_row_guard";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type {
   InputsHashChange,
   KeptVersionContract,
   NamedVersionContract,
   StoredVersionContract,
   StoredVersionInputChecks,
   WholeVersionContract,
} from "../DatabaseInterface";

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
   contract_location: string | null;
}

/** A row with the columns that count only while `written_for` matches it. */
interface WholeRow extends Row {
   contract_file: string | null;
   contract_hash: string | null;
   contract_named: boolean | null;
   inputs_hash: string | null;
   capture_requests: string | null;
   captured_at: unknown;
   written_for: string | null;
}

const guardOf = (row: Row): string =>
   contractRowGuard({
      contentHash: row.content_hash,
      contract: row.contract,
      contractLocation: row.contract_location,
   });

type VersionKey = readonly [
   environmentId: string,
   packageName: string,
   versionId: string,
];

/**
 * The version's row, for the content its row in `versions` has, when a server
 * with migration 41 wrote it last. Null: what that migration added does not count.
 */
export async function guardedRow(
   db: CatalogQueries,
   key: VersionKey,
): Promise<WholeRow | null> {
   const row = await db.get<WholeRow>(
      `SELECT c.* FROM version_contracts c JOIN versions v
          ON v.environment_id = c.environment_id AND v.package_name = c.package_name AND v.version_id = c.version_id
       WHERE c.environment_id = ? AND c.package_name = ? AND c.version_id = ?
          AND v.content_hash = c.content_hash`,
      [...key],
   );
   return row && row.written_for === guardOf(row) ? row : null;
}

const wholeContract = async (
   db: CatalogQueries,
   key: VersionKey,
): Promise<KeptVersionContract | null> => wholeOf(await guardedRow(db, key));

function wholeOf(row: WholeRow | null): KeptVersionContract | null {
   if (!row) return null;
   const file = row.contract_file;
   if (file === null || !row.contract_hash || !row.inputs_hash) return null;
   return {
      file,
      hash: row.contract_hash,
      named: row.contract_named === true,
      inputsHash: row.inputs_hash,
      capturedAt:
         row.captured_at === null ? null : new Date(row.captured_at as string),
   };
}

/** See `getContractMark`. */
async function markOf(db: CatalogQueries, key: VersionKey): Promise<string> {
   const row = await db.get<WholeRow>(
      `SELECT * FROM version_contracts WHERE ${KEY}`,
      [...key],
   );
   if (!row) return "none";
   const counts = row.written_for === guardOf(row);
   return JSON.stringify([
      guardOf(row),
      counts && [row.contract_hash, row.contract_named, row.inputs_hash],
   ]);
}

/** Records that this release wrote the row as it is now: what it added goes on counting. */
export async function guardRow(
   tx: CatalogQueries,
   key: VersionKey,
): Promise<void> {
   const row = await tx.get<Row>(
      `SELECT content_hash, contract, contract_location FROM version_contracts WHERE ${KEY}`,
      [...key],
   );
   if (!row) return;
   await tx.run(`UPDATE version_contracts SET written_for = ? WHERE ${KEY}`, [
      guardOf(row),
      ...key,
   ]);
}

/**
 * Keep `contract` as the version's, unless it has one, and answer the one it
 * has then. `contract_file` holds the exact file, and `contract_hash` its hash.
 * The text also goes into the column 0.30.x reads, so a server that goes back
 * finds it. Where that column holds a text, of a 0.30.x server or of the
 * version's host, or the version has a location, it stays as it is. Call in a
 * transaction.
 */
export async function keepWholeContract(
   tx: CatalogQueries,
   key: VersionKey,
   contentHash: string,
   { text, inputsHash, capturedAt, requests }: WholeVersionContract,
   over?: string,
): Promise<KeptVersionContract | null> {
   if (over !== undefined && over !== (await markOf(tx, key))) return null;
   const kept = await wholeContract(tx, key);
   if (kept) return kept;
   const version = await tx.get(
      `SELECT version_id FROM versions WHERE ${KEY} AND content_hash = ?`,
      [...key, contentHash],
   );
   if (!version) return null;
   // A location is tied to the content it was recorded for.
   const row = await tx.get<Row>(
      `SELECT contract, contract_location FROM version_contracts WHERE ${KEY} AND content_hash = ?`,
      [...key, contentHash],
   );
   const contractLocation = row?.contract_location ?? null;
   const before = row?.contract ?? null;
   const contract = before ?? (contractLocation === null ? text : null);
   const { file, hash } = contractFileOf(text);
   await tx.run(
      `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, contract, contract_location, contract_file, contract_hash, contract_named, inputs_hash, capture_requests, captured_at, written_for, updated_at)
       VALUES (?, ?, ?, ?, CAST(? AS VARCHAR), CAST(? AS VARCHAR), CAST(? AS VARCHAR), ?, false, ?, CAST(? AS VARCHAR), CAST(? AS TIMESTAMP), ?, CAST(? AS TIMESTAMP))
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
         requests ?? null,
         capturedAt?.toISOString() ?? null,
         contractRowGuard({ contentHash, contract, contractLocation }),
         new Date().toISOString(),
      ],
   );
   return wholeContract(tx, key);
}

/**
 * Keep what the version's last capture asked for, unless it has a whole
 * contract. Call in a transaction.
 */
export async function putCaptureRequests(
   tx: CatalogQueries,
   key: VersionKey,
   contentHash: string,
   requests: string,
   over?: string,
): Promise<boolean> {
   if (over !== undefined && over !== (await markOf(tx, key))) return false;
   const row = await guardedRow(tx, key);
   if (wholeOf(row)) return false;
   const version = await tx.get(
      `SELECT version_id FROM versions WHERE ${KEY} AND content_hash = ?`,
      [...key, contentHash],
   );
   if (!version) return false;
   // Else the other added columns may be of before a stay on 0.30.x.
   const isNamed = row?.contract_named === true;
   await tx.run(
      `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, capture_requests, updated_at)
       SELECT ?, ?, ?, ?, ?, CAST(? AS TIMESTAMP) WHERE ${VERSION_EXISTS}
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
         ...key,
         contentHash,
         contentHash,
         isNamed,
         isNamed,
         isNamed,
      ],
   );
   await guardRow(tx, key);
   return true;
}

/**
 * Record the contract file that the version's host named (`nameVersionContract`).
 * Call in a transaction.
 */
export async function nameContract(
   tx: CatalogQueries,
   key: VersionKey,
   contentHash: string,
   { file, hash, location, inputsHash }: NamedVersionContract,
): Promise<boolean> {
   const version = await tx.get(
      `SELECT version_id FROM versions WHERE ${KEY} AND content_hash = ?`,
      [...key, contentHash],
   );
   if (!version) return false;
   const guarded = await guardedRow(tx, key);
   const kept = wholeOf(guarded);
   // The time of a capture is known here only for this server's own.
   const capturedAt = kept?.hash === hash ? kept.capturedAt : null;
   await tx.run(
      `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, contract_location, contract_file, contract_hash, contract_named, inputs_hash, capture_requests, captured_at, updated_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, true, CAST(? AS VARCHAR), CAST(? AS VARCHAR), CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))
    ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
       -- A capture of other content is none of this version's.
       contract = CASE
          WHEN version_contracts.content_hash = excluded.content_hash
          THEN version_contracts.contract
       END,
       content_hash = excluded.content_hash,
       contract_location = excluded.contract_location,
       contract_file = excluded.contract_file,
       contract_hash = excluded.contract_hash,
       contract_named = true,
       inputs_hash = excluded.inputs_hash,
       capture_requests = excluded.capture_requests,
       captured_at = excluded.captured_at,
       updated_at = excluded.updated_at`,
      [
         ...key,
         contentHash,
         location,
         file,
         hash,
         inputsHash,
         guarded?.capture_requests ?? null,
         capturedAt?.toISOString() ?? null,
         new Date().toISOString(),
      ],
   );
   await guardRow(tx, key);
   return true;
}

/**
 * The `version_contracts` table (migration 0022): a published version's input
 * contract, or where its host keeps one (docs/inputs.md, section 2); and
 * `version_input_checks` (migration 0039), what its last binding check found.
 */
export class VersionContractRepository {
   constructor(private readonly db: CatalogDriver) {}

   async get(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<StoredVersionContract | null> {
      const row = await this.db.get<Row>(
         `SELECT content_hash, contract, contract_location FROM version_contracts WHERE ${KEY}`,
         [environmentId, packageName, versionId],
      );
      if (!row) return null;
      return {
         contentHash: row.content_hash,
         contract: row.contract,
         contractLocation: row.contract_location,
      };
   }

   getWhole(...key: VersionKey): Promise<KeptVersionContract | null> {
      return wholeContract(this.db, key);
   }

   keepWhole(
      key: VersionKey,
      contentHash: string,
      contract: WholeVersionContract,
      over?: string,
   ): Promise<KeptVersionContract | null> {
      return this.db.transaction((tx) =>
         keepWholeContract(tx, key, contentHash, contract, over),
      );
   }

   /** See `replaceInputsHash`. One statement, so that nothing is written between. */
   async replaceInputsHash(
      key: VersionKey,
      contentHash: string,
      { from, to }: InputsHashChange,
   ): Promise<boolean> {
      const [column, where, read] =
         "requests" in from
            ? [
                 "capture_requests",
                 "capture_requests = ? AND inputs_hash IS NULL",
                 [from.requests],
              ]
            : [
                 "inputs_hash",
                 "inputs_hash = ? AND contract_hash = ?",
                 [from.inputsHash, from.hash],
              ];
      const written = await this.db.all(
         `UPDATE version_contracts SET ${column} = ?
          WHERE ${KEY} AND content_hash = ? AND ${where} AND ${VERSION_EXISTS}
          RETURNING version_id`,
         [to, ...key, contentHash, ...read, ...key, contentHash, contentHash],
      );
      return written.length > 0;
   }

   getMark(...key: VersionKey): Promise<string> {
      return markOf(this.db, key);
   }

   async getRequests(...key: VersionKey): Promise<string | null> {
      return (await guardedRow(this.db, key))?.capture_requests ?? null;
   }

   putRequests(
      key: VersionKey,
      contentHash: string,
      requests: string,
      over?: string,
   ): Promise<boolean> {
      return this.db.transaction((tx) =>
         putCaptureRequests(tx, key, contentHash, requests, over),
      );
   }

   name(
      key: VersionKey,
      contentHash: string,
      named: NamedVersionContract,
   ): Promise<boolean> {
      return this.db.transaction((tx) =>
         nameContract(tx, key, contentHash, named),
      );
   }

   /**
    * Record the contract a load captured for the version's content. A whole
    * one that it has is never changed: then this writes nothing.
    */
   async putCaptured(
      environmentId: string,
      packageName: string,
      versionId: string,
      captured: {
         contentHash: string | null;
         contract: string;
      },
   ): Promise<void> {
      const now = new Date().toISOString();
      const key = [environmentId, packageName, versionId] as const;
      await this.db.transaction(async (tx) => {
         const guarded = await guardedRow(tx, key);
         if (wholeOf(guarded)) return;
         await tx.run(
            `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, contract, updated_at)
          SELECT ?, ?, ?, ?, ?, CAST(? AS TIMESTAMP) WHERE ${VERSION_EXISTS}
          ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
             content_hash = excluded.content_hash,
             -- A location is tied to the content it was recorded for: a
             -- capture for other content forgets it.
             contract_location = CASE
                WHEN version_contracts.content_hash IS NOT DISTINCT FROM excluded.content_hash
                THEN version_contracts.contract_location
             END,
             contract = excluded.contract,
             updated_at = excluded.updated_at`,
            [
               environmentId,
               packageName,
               versionId,
               captured.contentHash,
               captured.contract,
               now,
               environmentId,
               packageName,
               versionId,
               captured.contentHash,
               captured.contentHash,
            ],
         );
         if (guarded) await guardRow(tx, key);
      });
   }

   /**
    * Record where the version's host keeps its contract; null forgets it. A
    * whole contract that the version has stays.
    */
   async setLocation(
      environmentId: string,
      packageName: string,
      versionId: string,
      location: string | null,
      contentHash: string | null,
   ): Promise<void> {
      const now = new Date().toISOString();
      const key = [environmentId, packageName, versionId] as const;
      await this.db.transaction(async (tx) => {
         const guarded = await guardedRow(tx, key);
         await tx.run(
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
         if (guarded) await guardRow(tx, key);
      });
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

   async getChecks(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<StoredVersionInputChecks | null> {
      const row = await this.db.get<{
         content_hash: string | null;
         check_state: string;
      }>(
         `SELECT content_hash, check_state FROM version_input_checks WHERE ${KEY}`,
         [environmentId, packageName, versionId],
      );
      return row
         ? { contentHash: row.content_hash, checkState: row.check_state }
         : null;
   }

   async putChecks(
      environmentId: string,
      packageName: string,
      versionId: string,
      checks: StoredVersionInputChecks,
   ): Promise<void> {
      await this.db.run(
         `INSERT INTO version_input_checks (environment_id, package_name, version_id, content_hash, check_state, updated_at)
          SELECT ?, ?, ?, ?, ?, CAST(? AS TIMESTAMP) WHERE ${VERSION_EXISTS}
          ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
             content_hash = excluded.content_hash,
             check_state = excluded.check_state,
             updated_at = excluded.updated_at`,
         [
            environmentId,
            packageName,
            versionId,
            checks.contentHash,
            checks.checkState,
            new Date().toISOString(),
            environmentId,
            packageName,
            versionId,
            checks.contentHash,
            checks.contentHash,
         ],
      );
   }
}
