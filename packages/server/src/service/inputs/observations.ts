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
import { isGone, type Observation, type ObservedColumn } from "./judge";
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

type Found = Pick<Observation, "catalog" | "malloy" | "old">;

/** What `reading` says by itself. */
export function foundBy(
   reading: Extract<Reading, { columns: unknown } | { gone: true }>,
): Pick<Found, "catalog" | "malloy"> {
   if ("gone" in reading) {
      if (!reading.byCatalogOnly) return { malloy: null };
      return reading.byCatalogOnly.malloyAnswered
         ? { catalog: null, malloy: null }
         : { catalog: null };
   }
   const catalog = reading.columns.flatMap(({ name, nativeType }) =>
      nativeType === undefined ? [] : [{ name, nativeType }],
   );
   const malloy = reading.columns.flatMap(({ name, type, numberKind }) =>
      type === undefined
         ? []
         : [{ name, type, ...(numberKind ? { numberKind } : {}) }],
   );
   return {
      ...(reading.notInCatalog
         ? { catalog: null }
         : catalog.length > 0 || malloy.length === 0
           ? { catalog: sorted(catalog) }
           : {}),
      ...(malloy.length > 0 ? { malloy: sorted(malloy) } : {}),
   };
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
   if ("notFinished" in reading) {
      return { ...last, ...attempt, unfinished: reading.notFinished };
   }
   const now = foundBy(reading);
   const isGoneNow = now.malloy === null;
   // Whichever of the two was asked and gave no answer keeps its last one.
   const catalogFailed =
      !isGoneNow && now.catalog === undefined && last?.catalog !== undefined;
   const malloyFailed =
      now.malloy === undefined && ("unread" in reading || "gone" in reading);
   const catalog =
      now.catalog !== undefined
         ? now.catalog
         : isGoneNow && last?.catalog
           ? null
           : last?.catalog;
   const malloy = malloyFailed ? restOf(last?.malloy, catalog) : now.malloy;
   const old = catalogFailed
      ? ("catalog" as const)
      : malloyFailed && malloy !== undefined
        ? ("malloy" as const)
        : undefined;
   const found: Found = {
      ...(catalog !== undefined ? { catalog } : {}),
      ...(malloy !== undefined ? { malloy } : {}),
      ...(old ? { old } : {}),
   };
   const changedAt =
      last?.checkedAt !== undefined && !isSame(last, found)
         ? startedAt
         : last?.changedAt;
   const isFinished = !old && !(malloyFailed && !catalog);
   const checkedAt = isFinished ? startedAt : last?.checkedAt;
   const unfinished = catalogFailed
      ? "only Malloy's types were read"
      : malloyFailed
        ? "the database's catalog does not list the table or a column of it, and the table's schema was not read"
        : undefined;
   return {
      ...attempt,
      ...found,
      ...(checkedAt ? { checkedAt } : {}),
      ...(changedAt ? { changedAt } : {}),
      ...(unfinished ? { unfinished } : {}),
   };
}

/** What Malloy read last of the columns that `catalog` does not list now. */
function restOf(
   malloy: Found["malloy"],
   catalog: Found["catalog"],
): Found["malloy"] {
   if (!catalog) return malloy;
   const rest = malloy?.filter((c) => !columnNamed(catalog, c.name));
   return rest?.length ? rest : undefined;
}

/** Whether Malloy's read gave some of the types, since the catalog did not give them all. */
const byMalloy = (kept: Kept | undefined): boolean =>
   !!kept?.malloy &&
   (kept.old === "catalog" || !!restOf(kept.malloy, kept.catalog));

/** Whether `now` has what `last` has, as far as both say. */
const isSame = (last: Found, now: Found): boolean =>
   isGone(last) === isGone(now) &&
   isSameList(last.catalog, now.catalog) &&
   // What is left of a list says nothing of a column that it lacks.
   isSameList(
      last.malloy,
      now.malloy,
      last.old === "malloy",
      now.old === "malloy",
   );

function isSameList(
   last: readonly { name: string }[] | null | undefined,
   now: readonly { name: string }[] | null | undefined,
   lastIsRest = false,
   nowIsRest = false,
): boolean {
   if (last === undefined || now === undefined) return true;
   if (!last || !now) return last === now;
   const texts = (list: readonly { name: string }[]) =>
      new Map(list.map((c) => [c.name, JSON.stringify(c)]));
   const was = texts(last);
   const is = texts(now);
   return (
      [...was].every(([name, column]) =>
         is.has(name) ? is.get(name) === column : nowIsRest,
      ) && [...is.keys()].every((name) => was.has(name) || lastIsRest)
   );
}

const isNative = (c: ObservedColumn): boolean => c.nativeType !== undefined;

/** By name, since a catalog may list columns in any order. */
const sorted = <C extends { name: string }>(columns: readonly C[]): C[] =>
   [...columns].sort((a, b) =>
      a.name < b.name ? -1 : a.name > b.name ? 1 : 0,
   );

const holdsCredential = (text: string): boolean =>
   redactSecrets(text, "operator") !== text;

/** The stored schema holds what the database and Malloy each said last; NULL, while neither did. */
function toRow(
   kept: Kept,
): Omit<
   StoredInputObservation,
   "environmentId" | "connectionName" | "inputKey"
> {
   const { connectionIdentity, readerVersion, lastAttempt } = kept;
   const { catalog, malloy, old } = kept;
   const schema =
      catalog === undefined && malloy === undefined
         ? null
         : JSON.stringify({ catalog, malloy, old });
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
   let found: Found = {};
   if (row.observedSchema !== null) {
      try {
         found = JSON.parse(row.observedSchema) as Found;
      } catch {
         return undefined;
      }
   }
   return {
      connectionIdentity,
      readerVersion,
      lastAttempt,
      ...(row.checkedAt ? { checkedAt: row.checkedAt } : {}),
      ...found,
      ...(row.changedAt ? { changedAt: row.changedAt } : {}),
   };
}
