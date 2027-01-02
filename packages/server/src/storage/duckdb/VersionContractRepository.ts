// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   contractFileOf,
   contractTextOf,
} from "../../service/address/contract_file";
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

/**
 * A row as it is stored. `contract` is the column of the releases before
 * 0.33.0, which this one only writes ({@link oldContractOf}); absent in a store
 * that a later release dropped it from.
 */
interface Row {
   content_hash: string | null;
   contract?: string | null;
   contract_location: string | null;
   contract_file: string | null;
   contract_hash: string | null;
   contract_named: boolean | null;
   inputs_hash: string | null;
   capture_requests: string | null;
   captured_at: unknown;
   written_for: string | null;
}

/** What migration 0041 added to a row: it counts only while `written_for` matches. */
type Added = Pick<
   Row,
   | "contract_file"
   | "contract_hash"
   | "contract_named"
   | "inputs_hash"
   | "capture_requests"
   | "captured_at"
>;

const NOTHING: Added = {
   contract_file: null,
   contract_hash: null,
   contract_named: null,
   inputs_hash: null,
   capture_requests: null,
   captured_at: null,
};

type VersionKey = readonly [
   environmentId: string,
   packageName: string,
   versionId: string,
];

const guardOf = (
   row: Pick<Row, "content_hash" | "contract" | "contract_location">,
): string =>
   contractRowGuard({
      contentHash: row.content_hash,
      contract: row.contract ?? null,
      contractLocation: row.contract_location,
   });

const isGuarded = (row: Row): boolean => row.written_for === guardOf(row);

const isWhole = (row: Added): boolean =>
   row.contract_file !== null && !!row.contract_hash && !!row.inputs_hash;

const rowOf = (db: CatalogQueries, key: VersionKey): Promise<Row | null> =>
   db.get<Row>(`SELECT * FROM version_contracts WHERE ${KEY}`, [...key]);

/** The version's row, for the content its row in `versions` has, when what was added to it counts. */
async function guardedRow(
   db: CatalogQueries,
   key: VersionKey,
): Promise<Row | null> {
   const row = await db.get<Row>(
      `SELECT c.* FROM version_contracts c JOIN versions v
          ON v.environment_id = c.environment_id AND v.package_name = c.package_name AND v.version_id = c.version_id
       WHERE c.environment_id = ? AND c.package_name = ? AND c.version_id = ?
          AND v.content_hash = c.content_hash`,
      [...key],
   );
   return row && isGuarded(row) ? row : null;
}

const wholeContract = async (
   db: CatalogQueries,
   key: VersionKey,
): Promise<KeptVersionContract | null> => wholeOf(await guardedRow(db, key));

function wholeOf(row: Row | null): KeptVersionContract | null {
   if (!row || !isWhole(row)) return null;
   return {
      file: row.contract_file!,
      hash: row.contract_hash!,
      named: row.contract_named === true,
      inputsHash: row.inputs_hash!,
      capturedAt:
         row.captured_at === null ? null : new Date(row.captured_at as string),
   };
}

/** See `getContractMark`. */
async function markOf(db: CatalogQueries, key: VersionKey): Promise<string> {
   const row = await rowOf(db, key);
   if (!row) return "none";
   return JSON.stringify([
      guardOf(row),
      isGuarded(row) && [
         row.contract_hash,
         row.contract_named,
         row.inputs_hash,
      ],
   ]);
}

/**
 * What the old column `contract` holds for 0.32.x, which reads it where a
 * version has no whole contract, and would capture that version again without
 * it: the text of a contract that this server captured and that is not whole.
 * Of a file that a host named, which is not whole, 0.32.x reads the location:
 * `before`, an earlier capture, stays. Of a whole one it reads `contract_file`.
 */
function oldContractOf(row: Added, before: string | null): string | null {
   if (row.contract_file === null || isWhole(row)) return null;
   return row.contract_named ? before : contractTextOf(row.contract_file);
}

/** Whether the store still has the old column, which 0.34.0 may have dropped. */
const hasOldColumn = async (db: CatalogQueries): Promise<boolean> =>
   (await db.get(
      `SELECT 1 AS one FROM information_schema.columns
        WHERE table_catalog = current_database() AND table_schema = current_schema()
           AND table_name = 'version_contracts' AND column_name = 'contract'`,
   )) !== null;

/** What `row` holds that counts for `contentHash`, or for whatever its content is (null). */
const countsFor = (row: Row | null, contentHash: string | null): Row | null =>
   row &&
   isGuarded(row) &&
   (contentHash === null || row.content_hash === contentHash)
      ? row
      : null;

const locationFor = (row: Row | null, contentHash: string | null) =>
   row && row.content_hash === contentHash ? row.contract_location : null;

/**
 * Write every column of the version's row, with its guard, while the version
 * has the content `contentHash` (null: whatever it has); false when it does
 * not. `before`: what counted in the row until now. Call in a transaction.
 */
async function writeRow(
   tx: CatalogQueries,
   key: VersionKey,
   contentHash: string | null,
   {
      location,
      before,
      content = contentHash,
      ...added
   }: Added & {
      location: string | null;
      before: Row | null;
      /** What the row says its content is, where the caller does not know the version's. */
      content?: string | null;
   },
): Promise<boolean> {
   const hasOld = await hasOldColumn(tx);
   const row = {
      content_hash: content,
      contract_location: location,
      ...(hasOld && {
         contract: oldContractOf(added, before?.contract ?? null),
      }),
   };
   const texts = {
      ...row,
      contract_file: added.contract_file,
      contract_hash: added.contract_hash,
      inputs_hash: added.inputs_hash,
      capture_requests: added.capture_requests,
      written_for: guardOf(row),
   };
   const columns = Object.keys(texts);
   const written = await tx.all(
      `INSERT INTO version_contracts (environment_id, package_name, version_id, ${columns.join(", ")}, contract_named, captured_at, updated_at)
       SELECT ?, ?, ?, ${columns.map(() => "CAST(? AS VARCHAR)").join(", ")}, CAST(? AS BOOLEAN), CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP)
        WHERE ${VERSION_EXISTS}
       ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
          ${[...columns, "contract_named", "captured_at", "updated_at"]
             .map((column) => `${column} = excluded.${column}`)
             .join(", ")}
       RETURNING version_id`,
      [
         ...key,
         ...Object.values(texts),
         added.contract_named,
         timestamp(added.captured_at),
         new Date().toISOString(),
         ...key,
         contentHash,
         contentHash,
      ],
   );
   return written.length > 0;
}

const timestamp = (value: unknown): string | null =>
   value == null ? null : new Date(value as string).toISOString();

/**
 * Keep `contract` as the version's, unless it has one, and answer the one it
 * has then. `contract_file` holds the exact file, and `contract_hash` its hash.
 * A location of the version's host stays. Call in a transaction.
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
   const { file, hash } = contractFileOf(text);
   await writeRow(tx, key, contentHash, {
      // It is tied to the content it was recorded for.
      location: locationFor(await rowOf(tx, key), contentHash),
      before: null,
      contract_file: file,
      contract_hash: hash,
      contract_named: false,
      inputs_hash: inputsHash,
      capture_requests: requests ?? null,
      captured_at: capturedAt,
   });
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
   const row = await rowOf(tx, key);
   if (await wholeContract(tx, key)) return false;
   const before = countsFor(row, contentHash);
   return writeRow(tx, key, contentHash, {
      ...(before ? addedOf(before) : NOTHING),
      location: locationFor(row, contentHash),
      before,
      inputs_hash: null,
      captured_at: null,
      capture_requests: requests,
   });
}

const addedOf = (row: Row): Added => ({
   contract_file: row.contract_file,
   contract_hash: row.contract_hash,
   contract_named: row.contract_named,
   inputs_hash: row.inputs_hash,
   capture_requests: row.capture_requests,
   captured_at: row.captured_at,
});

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
   const before = countsFor(await rowOf(tx, key), contentHash);
   const kept = wholeOf(before);
   return writeRow(tx, key, contentHash, {
      location,
      before,
      contract_file: file,
      contract_hash: hash,
      contract_named: true,
      inputs_hash: inputsHash,
      capture_requests: before?.capture_requests ?? null,
      // The time of a capture is known here only for this server's own.
      captured_at: kept?.hash === hash ? kept.capturedAt : null,
   });
}

/**
 * Record a contract that a load captured, as one that is not whole. One that is
 * whole, or that its host named, stays. Call in a transaction.
 */
export async function putCapturedContract(
   tx: CatalogQueries,
   key: VersionKey,
   contentHash: string | null,
   text: string,
): Promise<void> {
   const row = await rowOf(tx, key);
   const before =
      row?.content_hash === contentHash ? countsFor(row, null) : null;
   if (before && (isWhole(before) || before.contract_named)) return;
   const { file, hash } = contractFileOf(text);
   await writeRow(tx, key, contentHash, {
      ...NOTHING,
      location: locationFor(row, contentHash),
      before,
      contract_file: file,
      contract_hash: hash,
      capture_requests: before?.capture_requests ?? null,
   });
}

/**
 * Record where the version's host keeps its contract; null forgets it. What the
 * version has for this content stays; what is of other content is forgotten,
 * never relabelled as this one's. Call in a transaction.
 */
export async function putLocation(
   tx: CatalogQueries,
   key: VersionKey,
   contentHash: string | null,
   location: string | null,
): Promise<void> {
   const row = await rowOf(tx, key);
   const before = countsFor(row, contentHash);
   await writeRow(tx, key, contentHash, {
      ...(before ? addedOf(before) : NOTHING),
      location,
      before,
      content: contentHash ?? row?.content_hash ?? null,
   });
}

/** Forget what the version has: a publish that brings its own contract starts from it. */
export async function forgetContract(
   tx: CatalogQueries,
   key: VersionKey,
   contentHash: string,
): Promise<void> {
   await writeRow(tx, key, contentHash, {
      ...NOTHING,
      location: null,
      before: null,
   });
}

/** The rows that one transaction of {@link moveOldContracts} moves. */
const MOVED_AT_ONCE = 50;

/**
 * Move what the old column `contract` holds into `contract_file`, which alone
 * is read, so that 0.34.0 can drop the old one. Run at each open, since 0.32.x
 * may have written the store in between: where the two disagree over a contract
 * that is not whole, the old column is the later one.
 *
 * - A row that holds a text alone, or one that 0.30.x wrote over, gets its
 *   `contract_file`. The text stays too, for 0.32.x ({@link oldContractOf}).
 * - A row with a whole contract loses the text.
 *
 * Each row is moved in one transaction with its guard. A stop in between
 * leaves the others as they were, and the next open goes on.
 */
export async function moveOldContracts(db: CatalogDriver): Promise<void> {
   if (!(await hasOldColumn(db))) return;
   const keys = await keysWithOldText(db);
   for (let i = 0; i < keys.length; i += MOVED_AT_ONCE) {
      await db.transaction(async (tx) => {
         for (const key of keys.slice(i, i + MOVED_AT_ONCE)) {
            await moveOldContract(tx, key);
         }
      });
   }
}

/** Of the rows moved before, only those that are not whole have a text. */
export async function keysWithOldText(
   db: CatalogQueries,
): Promise<VersionKey[]> {
   const rows = await db.all<{
      environment_id: string;
      package_name: string;
      version_id: string;
   }>(
      "SELECT environment_id, package_name, version_id FROM version_contracts WHERE contract IS NOT NULL",
   );
   return rows.map((row) => [
      row.environment_id,
      row.package_name,
      row.version_id,
   ]);
}

/** Move one row ({@link moveOldContracts}). Call in a transaction. */
export async function moveOldContract(
   tx: CatalogQueries,
   key: VersionKey,
): Promise<void> {
   const row = await rowOf(tx, key);
   if (row?.contract == null) return;
   const counts = isGuarded(row);
   if (counts && row.contract_named && !isWhole(row)) return;
   let added = addedOf(row);
   if (!counts || !isWhole(row)) {
      const { file, hash } = contractFileOf(row.contract);
      if (counts && row.contract_file === file) return;
      added = {
         ...NOTHING,
         contract_file: file,
         contract_hash: hash,
         capture_requests: counts ? row.capture_requests : null,
      };
   }
   const contract = oldContractOf(added, null);
   await tx.run(
      `UPDATE version_contracts SET contract = CAST(? AS VARCHAR), contract_file = ?, contract_hash = ?, contract_named = CAST(? AS BOOLEAN), inputs_hash = CAST(? AS VARCHAR), capture_requests = CAST(? AS VARCHAR), captured_at = CAST(? AS TIMESTAMP), written_for = ? WHERE ${KEY}`,
      [
         contract,
         added.contract_file,
         added.contract_hash,
         added.contract_named,
         added.inputs_hash,
         added.capture_requests,
         timestamp(added.captured_at),
         guardOf({ ...row, contract }),
         ...key,
      ],
   );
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
      const row = await rowOf(this.db, [environmentId, packageName, versionId]);
      if (!row) return null;
      // A complete one of a version whose host keeps its contract is
      // `getWhole`'s to answer.
      const isHosts =
         row.contract_named || (row.contract_location !== null && isWhole(row));
      const file = isGuarded(row) && !isHosts ? row.contract_file : null;
      return {
         contentHash: row.content_hash,
         contract: file === null ? null : contractTextOf(file),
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

   /** See {@link putCapturedContract}. */
   putCaptured(
      environmentId: string,
      packageName: string,
      versionId: string,
      captured: {
         contentHash: string | null;
         contract: string;
      },
   ): Promise<void> {
      return this.db.transaction((tx) =>
         putCapturedContract(
            tx,
            [environmentId, packageName, versionId],
            captured.contentHash,
            captured.contract,
         ),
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
