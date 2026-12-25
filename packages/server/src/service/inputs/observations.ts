// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What checks have found of each input, kept over a restart. An observation
 * belongs to an environment's connection, not to a version: every version
 * that reads the input judges by the same one.
 *
 * Reads answer from memory, which holds every row from the start on, since
 * each query asks. A check writes once, when it ends.
 *
 * A connection deleted and made again under its name at another place has
 * another identity, so what was read at the old place judges nothing there.
 *
 * A package's own DuckDB is refused: every package has one, under one name, so
 * two packages would share an observation. Its inputs are never checked.
 *
 * Some observations stay in memory: those of a connection whose identity
 * holds in this process alone, and those whose path, text or column names
 * hold a credential (a signed link). After a restart they wait for a check.
 */

import type {
   InputObservationStore,
   StoredInputObservation,
} from "../../storage/DatabaseInterface";
import { redactSecrets } from "../../redaction";
import { inputKey } from "../address/input_key";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import { canonicalJson } from "../address/digest";
import type { ConnectionIdentity } from "../address/connection_identity";
import type { Observation, ObservedColumn } from "./judge";
import type { InputName, Reading } from "./read_inputs";

/** One check of a connection, by what held when it began. */
interface Check {
   startedAt: Date;
   identity: ConnectionIdentity;
   readerVersion: number;
}

/** An observation, and when a check of the input was last tried. */
interface Kept extends Observation {
   lastAttempt: Date;
   /** When a finished check last found other than the one before it. */
   changedAt?: Date;
   /**
    * Why the last check did not finish, for the operator, with no credential.
    * Absent when it finished, and after a restart until the next check: it is
    * not stored.
    */
   unfinished?: string;
}

/** An input, without the connection it is read through. */
type Asked = Pick<InputName, "kind" | "asked">;

export class InputObservations {
   private constructor(
      private readonly store: InputObservationStore,
      private readonly kept: Map<string, Kept>,
   ) {}

   /** The observations that `store` holds. */
   static async open(store: InputObservationStore): Promise<InputObservations> {
      const kept = new Map<string, Kept>();
      for (const row of await store.listInputObservations()) {
         const observation = fromRow(row);
         if (!observation) continue;
         kept.set(
            keyOf(row.environmentId, row.connectionName, row.inputKey),
            observation,
         );
      }
      return new InputObservations(store, kept);
   }

   /** What the last checks of `input` found, under whatever identity and reader they ran. */
   seen(
      environmentId: string,
      connectionName: string,
      { kind, asked }: Asked,
   ): Readonly<Kept> | undefined {
      refusePackageOwn(connectionName);
      return this.kept.get(
         keyOf(environmentId, connectionName, inputKey(kind, asked)),
      );
   }

   /**
    * What `check` found. A reading that did not finish changes only the last
    * attempt, its time and why; one older than what is kept changes nothing.
    */
   async record(
      environmentId: string,
      connectionName: string,
      check: Check,
      readings: readonly { input: Asked; reading: Reading }[],
   ): Promise<void> {
      refusePackageOwn(connectionName);
      const rows: StoredInputObservation[] = [];
      for (const { input, reading } of readings) {
         if ("notRechecked" in reading) continue;
         const digest = inputKey(input.kind, input.asked);
         const key = keyOf(environmentId, connectionName, digest);
         const before = this.kept.get(key);
         if (before && before.lastAttempt > check.startedAt) continue;
         const now = after(before, check, reading);
         this.kept.set(key, now);
         if (check.identity.lasting && !holdsCredential(input.asked)) {
            rows.push({
               environmentId,
               connectionName,
               inputKey: digest,
               ...toRow(now),
            });
         }
      }
      await this.store.putInputObservations(rows);
   }
}

const keyOf = (...parts: string[]): string => JSON.stringify(parts);

function refusePackageOwn(connectionName: string): void {
   if (connectionName === PACKAGE_SANDBOX_CONNECTION) {
      throw new Error(
         `No observation is kept of a package's own "${connectionName}"`,
      );
   }
}

function after(
   before: Kept | undefined,
   check: Check,
   reading: Exclude<Reading, { notRechecked: true }>,
): Kept {
   const { startedAt, readerVersion } = check;
   const connectionIdentity = check.identity.value;
   // What was read elsewhere, by another login or by another reader says
   // nothing here, and a difference from it is no change of the table.
   const last =
      before?.connectionIdentity === connectionIdentity &&
      before.readerVersion === readerVersion
         ? before
         : undefined;
   const attempt = {
      connectionIdentity,
      readerVersion,
      lastAttempt: startedAt,
   };
   if (!("columns" in reading || "gone" in reading)) {
      return { ...last, ...attempt, unfinished: reading.notFinished };
   }
   if (
      "gone" in reading &&
      reading.byCatalogOnly &&
      last?.columns &&
      !allNative(last.columns)
   ) {
      // The table was read though no catalog listed it, so that says nothing.
      return {
         ...last,
         ...attempt,
         unfinished:
            "the database's catalog does not list the table, and its schema was not read",
      };
   }
   const columns = "columns" in reading ? sorted(reading.columns) : undefined;
   if (
      last?.columns &&
      columns &&
      allNative(last.columns) &&
      !allNative(columns) &&
      // Of a table that the catalog no longer lists, what it said is past.
      !("notInCatalog" in reading)
   ) {
      // It says less than what is kept, and would hide a change that only the
      // database's own types show.
      return {
         ...last,
         ...attempt,
         unfinished: "only Malloy's types were read",
      };
   }
   const changed =
      last?.checkedAt !== undefined &&
      // The database's own types in place of Malloy's are no change.
      (!last.columns ||
         !columns ||
         allNative(last.columns) === allNative(columns)) &&
      canonicalJson(last.columns) !== canonicalJson(columns);
   const changedAt = changed ? startedAt : last?.changedAt;
   return {
      ...attempt,
      checkedAt: startedAt,
      ...(columns ? { columns } : {}),
      ...(changedAt ? { changedAt } : {}),
   };
}

const allNative = (columns: readonly ObservedColumn[]): boolean =>
   columns.every((c) => c.nativeType !== undefined);

/** By name, since a catalog may list columns in any order; and nothing but the name and the type. */
const sorted = (columns: readonly ObservedColumn[]): ObservedColumn[] =>
   columns
      .map((c): ObservedColumn => {
         const { name } = c;
         if (c.nativeType !== undefined)
            return { name, nativeType: c.nativeType };
         const { type, numberKind } = c;
         return { name, type, ...(numberKind ? { numberKind } : {}) };
      })
      .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));

const holdsCredential = (text: string): boolean =>
   redactSecrets(text, "operator") !== text;

function toRow(
   kept: Kept,
): Omit<
   StoredInputObservation,
   "environmentId" | "connectionName" | "inputKey"
> {
   const { connectionIdentity, readerVersion, lastAttempt } = kept;
   const schema = kept.columns ? JSON.stringify(kept.columns) : null;
   // A database may name an output column by its expression, a signed link in
   // it included. The row then says that no check has finished.
   const withheld = schema !== null && holdsCredential(schema);
   return {
      connectionIdentity,
      readerVersion,
      lastAttempt,
      checkedAt: withheld ? null : (kept.checkedAt ?? null),
      observedSchema: withheld ? null : schema,
      changedAt: withheld ? null : (kept.changedAt ?? null),
   };
}

/** Undefined for a row that cannot be read: its input waits for a check, and no start fails. */
function fromRow(row: StoredInputObservation): Kept | undefined {
   const { connectionIdentity, readerVersion, lastAttempt } = row;
   let columns: ObservedColumn[] | undefined;
   if (row.observedSchema !== null) {
      try {
         columns = JSON.parse(row.observedSchema) as ObservedColumn[];
      } catch {
         return undefined;
      }
   }
   return {
      connectionIdentity,
      readerVersion,
      lastAttempt,
      ...(row.checkedAt ? { checkedAt: row.checkedAt } : {}),
      ...(columns ? { columns } : {}),
      ...(row.changedAt ? { changedAt: row.changedAt } : {}),
   };
}
