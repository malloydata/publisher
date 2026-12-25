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
import { logger } from "../../logger";
import { redactSecrets } from "../../redaction";
import { inputKey } from "../address/input_key";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import { columnNamed } from "../materialization/domain/column_diff";
import type { ConnectionIdentity } from "../address/connection_identity";
import type { Observation, ObservedColumn } from "./judge";
import { type InputName, type Reading, withNative } from "./read_inputs";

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
    * Why the last check did not finish, or left a column that it looked for
    * unknown, for the operator, with no credential.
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
         if (byMalloy(now) && !byMalloy(before)) {
            logByMalloy(environmentId, connectionName, input, reading);
         }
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

/**
 * Told once, when it begins: from here on the input is judged by less than the
 * database's own types.
 */
function logByMalloy(
   environmentId: string,
   connectionName: string,
   { asked }: Asked,
   reading: Reading,
): void {
   const read = "columns" in reading ? reading : undefined;
   const reason =
      read?.unread ??
      (read?.notInCatalog
         ? "the catalog does not list the table"
         : read?.columns.some(isNative)
           ? "the catalog leaves out a column"
           : "the catalog gives no types for the table");
   logger.warn("An input is checked by the types that Malloy reads", {
      environmentId,
      connectionName,
      table: redactSecrets(asked, "operator"),
      reason: redactSecrets(reason, "operator"),
   });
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
      !believed(last, reading.byCatalogOnly)
   ) {
      return {
         ...last,
         ...attempt,
         unfinished:
            "the database's catalog does not list the table, and its schema was not read",
      };
   }
   let columns = "columns" in reading ? sorted(reading.columns) : undefined;
   // A column that Malloy alone reads now keeps the native type that the catalog
   // gave before. Of a table that it no longer lists, what it said is past.
   const said =
      columns && last?.columns && !("notInCatalog" in reading)
         ? stillSaid(last.columns, columns)
         : [];
   const keepsNative = said.length > 0;
   if (columns && keepsNative) columns = withNative(columns, said);
   // A column that the catalog leaves out is kept where Malloy was to read it
   // and could not: nothing new is known of it. Else it goes, and is a change
   // only if the catalog did list it.
   const unseen =
      columns?.some(isNative) && !columns.some((c) => c.type !== undefined)
         ? (last?.columns ?? []).filter((c) => !columnNamed(columns!, c.name))
         : [];
   // One with a native type goes without Malloy's, which would say that Malloy
   // read the table now.
   const kept =
      "unread" in reading
         ? unseen.map((c) =>
              isNative(c) ? { name: c.name, nativeType: c.nativeType! } : c,
           )
         : [];
   if (columns && kept.length > 0) columns = sorted([...columns, ...kept]);
   const unfinished = keepsNative
      ? "the database's own type of a column was not read, only Malloy's"
      : columns?.some(isNative) && "unread" in reading
        ? "the database's catalog does not list a column, and the table's schema was not read"
        : undefined;
   const changed =
      last?.checkedAt !== undefined &&
      !sameColumns(
         last.columns?.filter(
            (c) => kept.length > 0 || isNative(c) || !unseen.includes(c),
         ),
         columns,
      );
   const changedAt = changed ? startedAt : last?.changedAt;
   return {
      ...attempt,
      // Without the native types, which show more, or a column that was known,
      // no check has finished.
      checkedAt: keepsNative || kept.length > 0 ? last?.checkedAt : startedAt,
      ...(unfinished !== undefined ? { unfinished } : {}),
      ...(columns ? { columns } : {}),
      ...(changedAt ? { changedAt } : {}),
   };
}

/**
 * Whether a table is gone by its catalog's word alone: when the catalog did
 * list it, or it was gone already. With no check before, when Malloy's read
 * found nothing either: else its input would wait for ever. One that only
 * Malloy read stays as it was until Malloy's read ends, so a query of a dropped
 * one gets the database's own error.
 */
function believed(
   last: Kept | undefined,
   { malloyAnswered }: { malloyAnswered: boolean },
): boolean {
   if (last?.checkedAt === undefined) return malloyAnswered;
   return last.columns === undefined || last.columns.some(isNative);
}

/**
 * Those of `kept` whose native type still says something of a column of
 * `now`: where Malloy reads another type than it did beside it, the column has
 * changed since. With no earlier type of Malloy's to compare, it stays: a
 * column that was found changed, and was put right before Malloy first read it,
 * is broken until the catalog can be read again. And one that a check in
 * between did not look for is no longer in `kept`, nor what was found of it.
 */
const stillSaid = (
   kept: readonly ObservedColumn[],
   now: readonly ObservedColumn[],
): ObservedColumn[] =>
   kept.filter((c) => {
      const read = columnNamed(now, c.name);
      return (
         isNative(c) &&
         read !== undefined &&
         !isNative(read) &&
         (c.type === undefined ||
            (c.type === read.type && c.numberKind === read.numberKind))
      );
   });

/** Whether Malloy's read gave some of the types, since the catalog did not give them all. */
const byMalloy = (kept: Kept | undefined): boolean =>
   kept?.columns?.some((c) => c.type !== undefined) ?? false;

const isNative = (c: ObservedColumn): boolean => c.nativeType !== undefined;

/** Whether two readings agree in every kind of type that both have. */
function sameColumns(
   a: readonly ObservedColumn[] | undefined,
   b: readonly ObservedColumn[] | undefined,
): boolean {
   if (!a || !b) return a === b;
   const same = (x: string | undefined, y: string | undefined) =>
      x === undefined || y === undefined || x === y;
   return (
      a.length === b.length &&
      a.every(
         (c, i) =>
            c.name === b[i].name &&
            same(c.nativeType, b[i].nativeType) &&
            same(c.type, b[i].type) &&
            same(c.numberKind, b[i].numberKind),
      )
   );
}

/** By name, since a catalog may list columns in any order; and nothing but the name and the types. */
const sorted = (columns: readonly ObservedColumn[]): ObservedColumn[] =>
   columns
      .map(
         ({ name, nativeType, type, numberKind }) =>
            ({
               name,
               ...(nativeType !== undefined ? { nativeType } : {}),
               ...(type !== undefined ? { type } : {}),
               ...(numberKind !== undefined ? { numberKind } : {}),
            }) as ObservedColumn,
      )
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
