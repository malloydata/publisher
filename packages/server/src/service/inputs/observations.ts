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
 * two packages would share an observation. own_files.ts keeps those of each
 * version apart.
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
import { isPseudoColumn } from "./contract";
import {
   type Columns,
   isGone,
   lastFound,
   newestCatalog,
   type Observation,
   type ObservedColumn,
} from "./judge";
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
   /**
    * When the last check that got an answer began, where the last one tried
    * got none. Not stored: after a restart the last one tried counts for it.
    */
   answeredAt?: Date;
}

/** An input, without the connection it is read through. */
type Asked = Pick<InputName, "kind" | "asked">;

export class InputObservations {
   /**
    * The last key of each `of` that {@link seen} was given: a hash takes longer
    * the longer the SQL text, and every `/status` poll asks for each input.
    */
   private readonly keys = new WeakMap<object, Asked & { key: string }>();

   private constructor(
      private readonly store: InputObservationStore,
      private readonly kept: Map<string, Kept>,
      private readonly refuseShared = refusePackageOwn,
   ) {}

   /** Those of one version's own files, in memory only. */
   static ofOneVersion(): InputObservations {
      const nowhere = {
         listInputObservations: async () => [],
         putInputObservations: async () => {},
      };
      return new InputObservations(nowhere, new Map(), () => {});
   }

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

   /**
    * What the last checks of `input` found, under whatever identity and reader
    * they ran. Its key is kept with `of`, the object it was made from, if given.
    */
   seen(
      environmentId: string,
      connectionName: string,
      input: Asked,
      of?: object,
   ): Readonly<Kept> | undefined {
      this.refuseShared(connectionName);
      const key = of
         ? this.keyKeptWith(of, input)
         : inputKey(input.kind, input.asked);
      return this.kept.get(keyOf(environmentId, connectionName, key));
   }

   private keyKeptWith(of: object, { kind, asked }: Asked): string {
      // By what it was made from too: then no change of `of` leaves an old key.
      const last = this.keys.get(of);
      if (last?.kind === kind && last.asked === asked) return last.key;
      const key = inputKey(kind, asked);
      this.keys.set(of, { kind, asked, key });
      return key;
   }

   /**
    * What `check` found. A reading that did not finish changes only the last
    * attempt, its time and why; one older than what is kept changes nothing.
    * A later check that got no answer keeps nothing older out.
    */
   async record(
      environmentId: string,
      connectionName: string,
      check: Check,
      readings: readonly { input: Asked; reading: Reading }[],
   ): Promise<void> {
      this.refuseShared(connectionName);
      const rows: StoredInputObservation[] = [];
      for (const { input, reading } of readings) {
         const digest = inputKey(input.kind, input.asked);
         const key = keyOf(environmentId, connectionName, digest);
         const before = this.kept.get(key);
         if (before && isOlder(check, reading, before)) continue;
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
      read?.refused ??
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

/** Whether `check` read the same place as what is kept, by the same reader. */
const isOfSame = (check: Check, kept: Kept): boolean =>
   kept.connectionIdentity === check.identity.value &&
   kept.readerVersion === check.readerVersion;

/**
 * Whether what is kept is newer than `reading`, which `check` made. Of one
 * place, an answer is held against the last answer only; what was read
 * elsewhere never replaces a later attempt.
 */
function isOlder(check: Check, reading: Reading, kept: Kept): boolean {
   if ("notFinished" in reading || !isOfSame(check, kept)) {
      return kept.lastAttempt > check.startedAt;
   }
   if (kept.catalog === undefined && kept.malloy === undefined) return false;
   return (kept.answeredAt ?? kept.lastAttempt) > check.startedAt;
}

/** What `reading` says by itself. */
export function foundBy(
   reading: Extract<Reading, { columns: unknown } | { gone: true }>,
): Pick<Columns, "catalog" | "malloy"> {
   if ("gone" in reading) return { malloy: null };
   if (reading.byDescribe && reading.columns.length === 0) return {};
   const catalog = reading.columns.flatMap(({ name, nativeType }) =>
      nativeType === undefined ? [] : [{ name, nativeType }],
   );
   const malloy = reading.columns.flatMap(
      ({ name, nativeType: _, type, ...rest }) =>
         type === undefined ? [] : [{ name, type, ...rest }],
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

function after(before: Kept | undefined, check: Check, reading: Reading): Kept {
   const { startedAt, readerVersion } = check;
   const connectionIdentity = check.identity.value;
   // What was read elsewhere, by another login or by another reader says
   // nothing here, and a difference from it is no change of the table.
   const last = before && isOfSame(check, before) ? before : undefined;
   // But what was refused there stays so until a check has read it.
   const known = before && lastFound(before);
   const isLate = last !== undefined && last.lastAttempt > startedAt;
   const attempt = {
      connectionIdentity,
      readerVersion,
      lastAttempt: isLate ? last.lastAttempt : startedAt,
   };
   if ("notFinished" in reading) {
      const answeredAt = last?.answeredAt ?? last?.lastAttempt;
      return {
         ...last,
         ...attempt,
         unfinished: reading.notFinished,
         ...(answeredAt ? { answeredAt } : {}),
         ...(!last && known ? { elsewhere: known } : {}),
         ...(reading.listed !== undefined
            ? listedLater(last, reading.listed, startedAt)
            : {}),
      };
   }
   const isRefused = "columns" in reading && reading.refused !== undefined;
   const isDescribed = "columns" in reading && reading.byDescribe === true;
   const found: Columns = {
      ...foundBy(reading),
      ...(isDescribed
         ? { before: lastTold(known) }
         : isRefused
           ? { before: whenListed(known) }
           : {}),
      ...(isLate && last.later !== undefined ? { later: last.later } : {}),
   };
   const changedAt =
      last?.checkedAt !== undefined && !isSame(last, found)
         ? startedAt
         : last?.changedAt;
   // Why a later check got no answer still holds.
   const unfinished = isLate ? last.unfinished : undefined;
   return {
      ...attempt,
      ...(isLate ? { answeredAt: startedAt } : {}),
      ...found,
      checkedAt: startedAt,
      ...(changedAt ? { changedAt } : {}),
      ...(unfinished ? { unfinished } : {}),
   };
}

/** What was found when the login could last read the catalog; nothing, where the table was gone then. */
function whenListed(last: Columns | undefined): Columns {
   return !last || isGone(last) ? {} : (last.before ?? last);
}

/** Each column's last type that a describe told of, since the text was last gone. */
function lastTold(last: Columns | undefined): Columns {
   if (!last || isGone(last)) return {};
   const { catalog, malloy, before } = last;
   const isTold = ({ name }: { name: string }): boolean =>
      !!columnNamed(malloy ?? [], name);
   const isLeft = (c: { name: string }): boolean =>
      !isTold(c) && (!catalog || !!columnNamed(catalog, c.name));
   return {
      catalog: [
         ...(catalog ?? []).filter(isTold),
         ...(before?.catalog ?? []).filter(isLeft),
      ],
      malloy: [...(malloy ?? []), ...(before?.malloy ?? []).filter(isLeft)],
   };
}

/** What the catalog says since the last check that finished. */
function listedLater(
   last: Kept | undefined,
   listed: NonNullable<Columns["catalog"]> | null,
   startedAt: Date,
): Pick<Kept, "later" | "changedAt"> {
   const later = listed && sorted(listed);
   const isChanged =
      last?.checkedAt !== undefined && !isSameList(newestCatalog(last), later);
   return { later, ...(isChanged ? { changedAt: startedAt } : {}) };
}

/** Whether some column has no type but Malloy's. */
const byMalloy = ({ catalog, malloy }: Columns = {}): boolean =>
   !!malloy?.some(
      ({ name }) =>
         !columnNamed(catalog ?? [], name) &&
         !isPseudoColumn("standardsql", name),
   );

/** Whether `now` has what `last` has, as far as both say. */
const isSame = (last: Columns, now: Columns): boolean =>
   isGone(last) === isGone(now) &&
   isSameList(newestCatalog(last), newestCatalog(now)) &&
   isSameList(last.malloy, now.malloy);

const isSameList = (last: unknown, now: unknown): boolean =>
   last === undefined ||
   now === undefined ||
   JSON.stringify(last) === JSON.stringify(now);

const isNative = (c: ObservedColumn): boolean => c.nativeType !== undefined;

/** By name, since a catalog may list columns in any order. */
const sorted = <C extends { name: string }>(columns: readonly C[]): C[] =>
   [...columns].sort((a, b) =>
      a.name < b.name ? -1 : a.name > b.name ? 1 : 0,
   );

const holdsCredential = (text: string): boolean =>
   redactSecrets(text, "operator") !== text;

/** The stored schema holds what the database and Malloy each said last; NULL, while neither did. It has the refusals of another place too. */
function toRow(
   kept: Kept,
): Omit<
   StoredInputObservation,
   "environmentId" | "connectionName" | "inputKey"
> {
   const { connectionIdentity, readerVersion, lastAttempt } = kept;
   const { catalog, malloy, later, before, elsewhere } = kept;
   const found = JSON.stringify({ catalog, malloy, later, before, elsewhere });
   const schema = found === "{}" ? null : found;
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
   let found: Columns = {};
   if (row.observedSchema !== null) {
      try {
         found = JSON.parse(row.observedSchema) as Columns;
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
