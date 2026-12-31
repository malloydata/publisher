// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What retrieval made from the models and the databases, kept so that a
 * restart or a new version does not pay for it again. One table: a row belongs
 * to a package in its environment, and its key is a hash of everything it was
 * made from (service/address/derived_keys.ts), so a row that is found is
 * current, and two versions of a package, or two embedding models, never write
 * over each other. The payload's format belongs to the kind's own module.
 *
 * Every row can be made again. So a write that fails is counted and passed
 * over, and damage to the place that holds the table (derived_file.ts) leaves
 * the store empty, never broken.
 */

import { blobValue } from "@duckdb/node-api";
import { logger } from "../logger";
import {
   countDerivedFault,
   openDerivedPlace,
   type DerivedPlace,
} from "./derived_file";
import type { DuckDBConnection } from "./duckdb/DuckDBConnection";

export type DerivedKind =
   /** A search text's embedding (retrieval/index/vectors.ts). */
   | "vector"
   /** A stored value's embedding. */
   | "value_vector"
   /** The values of an `#(index)` dimension, read from its database. */
   | "value_read"
   /** A source's summary, written by the chat model. */
   | "summary";

export interface DerivedOwner {
   environmentName: string;
   packageName: string;
}

export interface DerivedRow {
   key: string;
   payload: Uint8Array;
   /** Epoch milliseconds. */
   writtenAt: number;
}

/** How long a row that no build wants is kept, for a version that comes back. */
export const UNWANTED_KEPT_MS = 30 * 24 * 60 * 60 * 1000;

/** Rows in one INSERT. */
const SAVE_BATCH = 256;

const OWNER = "environment_name = ? AND package_name = ?";

export class DerivedStore {
   private constructor(private readonly place: DerivedPlace) {}

   /** The store beside (or in) the database that holds the server's records. */
   static async open(records: DuckDBConnection): Promise<DerivedStore> {
      return new DerivedStore(await openDerivedPlace(records));
   }

   /** Every row of one kind that a package owns. */
   rows(owner: DerivedOwner, kind: DerivedKind): Promise<DerivedRow[]> {
      return this.place.use(async (db) => {
         const rows = await db.all<{
            key: string;
            payload: Uint8Array;
            written_ms: number;
         }>(
            `SELECT key, payload, CAST(epoch_ms(written_at) AS DOUBLE) AS written_ms
             FROM derived WHERE ${OWNER} AND kind = ?`,
            [owner.environmentName, owner.packageName, kind],
         );
         return rows.map((r) => ({
            key: r.key,
            payload: r.payload,
            writtenAt: r.written_ms,
         }));
      });
   }

   /**
    * Write rows, over the ones stored under the same keys. A row that cannot
    * be written is made again by the next build, so a failure is counted and
    * logged and never thrown.
    */
   async save(
      owner: DerivedOwner,
      kind: DerivedKind,
      rows: readonly { key: string; payload: Uint8Array }[],
      writtenAt: number = Date.now(),
   ): Promise<void> {
      // A key once: one INSERT cannot write a row twice.
      const byKey = [...new Map(rows.map((r) => [r.key, r])).values()];
      const at = new Date(writtenAt).toISOString();
      try {
         for (let i = 0; i < byKey.length; i += SAVE_BATCH) {
            const batch = byKey.slice(i, i + SAVE_BATCH);
            await this.place.use((db) =>
               db.run(
                  `INSERT INTO derived (environment_name, package_name, kind, key, payload, written_at)
                   VALUES ${batch.map(() => "(?, ?, ?, ?, ?, ?)").join(", ")}
                   ON CONFLICT (environment_name, package_name, kind, key) DO UPDATE SET
                     payload = EXCLUDED.payload, written_at = EXCLUDED.written_at`,
                  batch.flatMap((r) => [
                     owner.environmentName,
                     owner.packageName,
                     kind,
                     r.key,
                     blobValue(r.payload),
                     at,
                  ]),
               ),
            );
         }
      } catch (error) {
         countDerivedFault("not_saved");
         logger.warn(
            "Rows of a search index could not be saved; the next build makes them again",
            {
               ...owner,
               kind,
               // Its kind only ("IO Error"): DuckDB's text can quote a value.
               reason: /^[A-Z][A-Za-z ]* Error/.exec(
                  error instanceof Error ? error.message : "",
               )?.[0],
            },
         );
      }
   }

   /**
    * Delete the rows of one kind that a whole build did not want: all of
    * them, or with `keptMs` only those written longer ago than that. Answers
    * how many went.
    */
   deleteUnwanted(
      owner: DerivedOwner,
      kind: DerivedKind,
      wanted: Iterable<string>,
      keptMs?: number,
   ): Promise<number> {
      const keys = JSON.stringify([...wanted]);
      const before =
         keptMs === undefined
            ? []
            : [new Date(Date.now() - keptMs).toISOString()];
      return this.place.use(async (db) => {
         const gone = await db.all(
            `DELETE FROM derived WHERE ${OWNER} AND kind = ?
               AND key NOT IN (SELECT unnest(from_json(?::JSON, '["VARCHAR"]')))
               ${keptMs === undefined ? "" : "AND written_at < CAST(? AS TIMESTAMP)"}
             RETURNING kind`,
            [owner.environmentName, owner.packageName, kind, keys, ...before],
         );
         return gone.length;
      });
   }

   /** Delete everything a package owns, or with no package everything in the environment. */
   async deleteOwned(
      environmentName: string,
      packageName?: string,
   ): Promise<void> {
      await this.place.use((db) =>
         packageName === undefined
            ? db.run("DELETE FROM derived WHERE environment_name = ?", [
                 environmentName,
              ])
            : db.run(`DELETE FROM derived WHERE ${OWNER}`, [
                 environmentName,
                 packageName,
              ]),
      );
   }

   /** Delete the rows of every package that `named` leaves out. */
   async deleteUnnamed(
      named: readonly { environment: string; packages: readonly string[] }[],
   ): Promise<void> {
      const pairs = named.flatMap((e) =>
         e.packages.map((p) => [e.environment, p]),
      );
      await this.place.use((db) =>
         db.run(
            pairs.length === 0
               ? "DELETE FROM derived"
               : `DELETE FROM derived WHERE (environment_name, package_name) NOT IN (${pairs.map(() => "(?, ?)").join(", ")})`,
            pairs.flat(),
         ),
      );
   }

   close(): Promise<void> {
      return this.place.close();
   }
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** A payload that is JSON. A lone surrogate, which UTF-8 cannot hold, becomes U+FFFD. */
export function jsonPayload(value: unknown): Uint8Array {
   return encoder.encode(JSON.stringify(value));
}

/** The value of a JSON payload, or undefined when it is not JSON. */
export function readJsonPayload(payload: Uint8Array): unknown {
   try {
      return JSON.parse(decoder.decode(payload));
   } catch {
      return undefined;
   }
}
