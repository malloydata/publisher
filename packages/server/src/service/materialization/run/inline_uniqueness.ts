// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The join_one uniqueness check: before a
 * `#(materialize)` source that inlines a join_one is built, its joined source
 * is grouped on the join's key, and any key held twice fails the build. A
 * duplicate would store the parent row once per match, so every count over
 * the table would come up high while live, deduplicating through the join,
 * stayed right.
 *
 * The check's SQL is generated and compiled with the build companion at plan
 * time (build_file_generator.ts); here it only runs.
 *
 * It is skipped only when its answer provably cannot have changed since it
 * last passed (see {@link UniquenessLedger}): the joined source is itself a
 * persisted table the parent's build reads, that table was not written since
 * a check that ran over it passed, and the check's own SQL is the same. A
 * joined source that is a warehouse table (or anything the build reads live)
 * is checked on every build, because its rows change under a stable address.
 */

import { contractKeyName } from "../domain/column_contract";
import { placedLeafKey } from "../domain/physical_table";
import {
   collationOf,
   DUCKDB_COLLATE_DEFINITIONS,
   type TableCollations,
} from "../domain/collation";
import { readTableCollations } from "./database_column_read";
import { mixedKeyTypes } from "./key_type_probe";
import { logger } from "../../../logger";
import { runInternalSQL } from "../../duckdb/duckdb_lockdown";
import { recordKeyCheck } from "./run_telemetry";
import { isActiveRun } from "./run_status";
import type { Connection as MalloyConnection } from "@malloydata/malloy";
import type { KeyCheckRecord } from "./tier";
import {
   singleKeyColumn,
   type GrainJoinKeyCheck,
   type InlineUniquenessCheck,
   type KeyTypeProbe,
   type MaterializePlan,
} from "../domain/table_plans";
import { sha256Stream } from "../../address/digest";

/**
 * A `#(materialize)` source inlines a join_one (`inline=["j"]`) whose joined
 * source holds one key more than once, so its build would store a parent
 * row once per match and every count over the table would come up high. The
 * build fails before writing anything; the message names the join.
 */
export class InlinedJoinNotUniqueError extends Error {
   get kind(): "inlined_join_not_unique" {
      return "inlined_join_not_unique";
   }

   constructor(
      readonly sourceName: string,
      readonly join: string,
      /** The key's columns: one, or several for a key of several columns. */
      readonly keyColumns: readonly string[],
      /**
       * True when the plan carries no compiled check for the join (a plan from
       * a Publisher that did not compile one): refused rather than built
       * unchecked, and said so rather than claimed a duplicate.
       */
      readonly unchecked = false,
      /**
       * Set for a pair table's key check: the level of the path whose key
       * repeats or is null, 0 for the source's own (`join` is then empty).
       */
      readonly pairLevel?: number,
      /**
       * True when the check could not be compiled over the joined stored
       * table the build reads: refused, never checked against the origin
       * beside it.
       */
      readonly unproven = false,
   ) {
      super(
         unproven
            ? `'${sourceName}' is not built: it inlines the join_one '${join}', ` +
                 `but its uniqueness check could not be decided or compiled over the joined ` +
                 `source's stored table the build reads, so a duplicate ` +
                 `${keyColumns.map((c) => `'${c}'`).join(", ")} could not be ruled ` +
                 `out. The server log says why; fix that, then build it again.`
            : pairLevel !== undefined
              ? pairKeyMessage(
                   sourceName,
                   join,
                   keyColumns.join(", "),
                   unchecked,
                )
              : keyColumns.length > 1
                ? tupleKeyMessage(sourceName, join, keyColumns, unchecked)
                : unchecked
                  ? `'${sourceName}' is not built: it inlines the join_one '${join}', ` +
                    `and its build plan carries no uniqueness check for it, so a ` +
                    `duplicate '${keyColumns[0]}' could not be ruled out. Reload the ` +
                    `package to plan the check.`
                  : `'${sourceName}' is not built: it inlines the join_one '${join}', ` +
                    `but the joined source holds a '${keyColumns[0]}' value more than once, ` +
                    `so a row would be stored once per match. Make '${keyColumns[0]}' ` +
                    `unique in the joined source, or leave '${join}' out of inline=.`,
      );
      this.name = "InlinedJoinNotUniqueError";
   }
}

/** {@link InlinedJoinNotUniqueError}'s message for a key of several columns. */
function tupleKeyMessage(
   sourceName: string,
   join: string,
   keyColumns: readonly string[],
   unchecked: boolean,
): string {
   const tuple = `(${keyColumns.map((c) => `'${c}'`).join(", ")})`;
   return unchecked
      ? `'${sourceName}' is not built: it inlines the join_one '${join}', ` +
           `and its build plan carries no uniqueness check for it, so a ` +
           `duplicate ${tuple} combination could not be ruled out. Reload ` +
           `the package to plan the check.`
      : `'${sourceName}' is not built: it inlines the join_one '${join}', ` +
           `but the joined source holds a ${tuple} combination more than ` +
           `once (NULLs aside), so a row would be stored once per match. ` +
           `Make ${tuple} unique in the joined source, or leave '${join}' ` +
           `out of inline=.`;
}

/** Why {@link InlinedJoinCollationError}'s build could not prove one collation. */
const COLLATION_WHY = {
   differ: "the two columns' collations differ",
   unread: "a column's collation could not be read",
   instance:
      "the DuckDB instance sets a default_collation or holds a definition " +
      "naming a COLLATE, or could not be read",
} as const;

/**
 * An inlined join_one's string key column whose two sides a build could not
 * prove compare under one collation: the check grouped the joined column
 * under its own, and the join's `=` compares under the one both sides
 * resolve to, which can be coarser, so two rows the check told apart could
 * match one source row. Fails the build before anything is written; the
 * same kind as a repeated key, a property of the model.
 */
export class InlinedJoinCollationError extends InlinedJoinNotUniqueError {
   constructor(
      sourceName: string,
      join: string,
      readonly keyColumn: string,
      readonly why: "differ" | "unread" | "instance",
   ) {
      super(sourceName, join, [keyColumn]);
      this.message =
         `'${sourceName}' is not built: it inlines the join_one '${join}', ` +
         `whose key '${keyColumn}' is a string, and the build could not ` +
         `prove '${sourceName}' and the joined source compare it under one ` +
         `collation (${COLLATION_WHY[why]}), ` +
         `so two rows of '${join}' could match one source row. Give both ` +
         `columns one collation, or leave '${join}' out of inline=.`;
      this.name = "InlinedJoinCollationError";
   }
}

/**
 * An inlined join's bigint key whose two sides a build found, or could not
 * rule out, to be DuckDB's `HUGEINT` and `UHUGEINT`: its `=` converts both to
 * a DOUBLE, which holds 53 bits, so two keys the uniqueness check (or a
 * pair table's) tells apart can equal one value of the other side, and the
 * table would store a source row once per match. Fails the build before
 * anything is written; the same kind as a repeated key, a property of the
 * model.
 */
export class InlinedJoinKeyTypeError extends InlinedJoinNotUniqueError {
   constructor(
      sourceName: string,
      join: string,
      readonly keyColumn: string,
      /** The joined and the other side's native types; undefined when unread. */
      readonly types: readonly [string, string] | undefined,
   ) {
      super(sourceName, join, [keyColumn]);
      const key = `'${join}.${keyColumn}'`;
      this.message = types
         ? `'${sourceName}' is not built: it inlines '${join}', whose key ` +
           `${key} is a ${types[0]} compared to a ${types[1]}, which DuckDB ` +
           `compares as DOUBLE, so two rows of '${join}' the build tells apart ` +
           `can match one source row. Compare ${key} to a field of exactly its ` +
           `type, such as a dimension that casts the other side to ` +
           `${types[0]}, or leave '${join}' out of inline=.`
         : `'${sourceName}' is not built: it inlines '${join}', whose key ` +
           `${key} is a bigint, and the build could not read the native ` +
           `types its two sides compare in, so a HUGEINT compared to a ` +
           `UHUGEINT (which DuckDB compares as DOUBLE) could not be ruled ` +
           `out. Reload the package to plan the read, or leave '${join}' ` +
           `out of inline=.`;
      this.name = "InlinedJoinKeyTypeError";
   }
}

/**
 * Fail unless each bigint key of `probe` compares its two sides in an
 * integer type ({@link mixedKeyTypes}): no key's sides one `HUGEINT` and
 * one `UHUGEINT`. A probe that is not compiled, or not described, fails
 * closed.
 */
async function assertKeyTypes(
   sourceName: string,
   probe: KeyTypeProbe | undefined,
   connection: Pick<MalloyConnection, "runSQL">,
): Promise<void> {
   if (!probe) return;
   const found = probe.sql
      ? await mixedKeyTypes(connection, probe.sql, probe.keys.length)
      : "unread";
   if (found === undefined) return;
   recordKeyCheck("inline_join", "not_run");
   const key = probe.keys[found === "unread" ? 0 : found.index];
   throw new InlinedJoinKeyTypeError(
      sourceName,
      key?.join ?? "",
      key?.column ?? "",
      found === "unread" ? undefined : found.types,
   );
}

/**
 * What a build reads to prove a string key's two sides compare under one
 * collation, on the check's connection: tables' column collations, by the
 * table path given (a table absent from the answer was not read), and
 * whether every string in a DuckDB instance compares bytes (no
 * `default_collation`, no definition naming a `COLLATE`).
 */
export interface CollationReader {
   tables(
      paths: readonly string[],
   ): Promise<ReadonlyMap<string, TableCollations>>;
   instanceCompareBytes(): Promise<boolean>;
}

/**
 * Fail unless each string key column of `check` provably compares under one
 * collation on both sides ({@link InlineUniquenessCheck.collationKeys}):
 * the instance compares bytes, or both columns' collation identities read
 * and equal. The joined side is the table the build reads (`joinedTable`,
 * the joined source's stored table when the build reads that instead).
 */
async function assertKeyCollations(
   sourceName: string,
   check: InlineUniquenessCheck,
   read: CollationReader | undefined,
   joinedTable: string | undefined,
): Promise<void> {
   const keys = check.collationKeys ?? [];
   if (keys.length === 0) return;
   const fail = (column: string, why: "differ" | "unread" | "instance") => {
      recordKeyCheck("inline_join", "not_run");
      return new InlinedJoinCollationError(sourceName, check.join, column, why);
   };
   const instance = keys.filter((k) => k.scope === "instance");
   if (instance.length > 0) {
      const bytes = read
         ? await read.instanceCompareBytes().catch(() => false)
         : false;
      if (!bytes) throw fail(instance[0].column, "instance");
   }
   const columns = keys.flatMap((k) => (k.scope === "column" ? [k] : []));
   if (columns.length === 0) return;
   const joinedOf = (k: (typeof columns)[number]) =>
      joinedTable ?? k.joinedTable;
   const collations: ReadonlyMap<string, TableCollations> = read
      ? await read
           .tables([
              ...new Set(columns.flatMap((k) => [joinedOf(k), k.joiningTable])),
           ])
           .catch(() => new Map())
      : new Map();
   for (const k of columns) {
      const joined = collations.get(joinedOf(k));
      const joining = collations.get(k.joiningTable);
      const a = joined ? collationOf(joined, k.joinedColumn) : null;
      const b = joining ? collationOf(joining, k.joiningColumn) : null;
      if (a === null || b === null) throw fail(k.column, "unread");
      if (a !== b) throw fail(k.column, "differ");
   }
}

/** {@link InlinedJoinNotUniqueError}'s message for a pair table's key check. */
function pairKeyMessage(
   sourceName: string,
   join: string,
   keyColumn: string,
   unchecked: boolean,
): string {
   const whose = join
      ? `the source '${join}' joins through its pair table`
      : `'${sourceName}' itself`;
   return unchecked
      ? `'${sourceName}' is not built: its pair table keys one row flag on ` +
           `'${keyColumn}' of ${whose}, and its build plan carries no check ` +
           `of that key, so a repeated or null '${keyColumn}' could not be ` +
           `ruled out. Reload the package to plan the check.`
      : `'${sourceName}' is not built: its pair table keys one row flag on ` +
           `'${keyColumn}' of ${whose}, which holds a value more than once or ` +
           `a null, so that flag would mark one row where live counts each. ` +
           `Make '${keyColumn}' unique and never null, or leave that path out ` +
           `of inline=.`;
}

/**
 * The run metadata key a run records its uniqueness checks under: the passes
 * a later run may rely on, and what became of each check this run.
 */
export const INLINE_UNIQUENESS_KEY = "inlineUniquenessChecks";

/**
 * One passing check a later run may rely on, keyed by {@link checkDigest}.
 * Recorded only for a check that read a persisted joined table (a
 * {@link StoredJoin}); a check over anything read live is never relied on.
 */
interface UniquenessPass {
   /** The joined source's content address (its sourceEntityId). */
   joinedAddress: string;
   /** The table the check read: its connection and physical name. */
   joinedTable: string;
   /** The run whose check actually ran and passed (a skip carries it). */
   checkedInRun?: string;
}

/** What became of one check in a run, for the run's metadata. */
interface UniquenessCheckOutcome {
   sourceName: string;
   join: string;
   /** `ran`: the check ran (and passed). `skipped`: a recorded pass held. */
   outcome: "ran" | "skipped";
}

/**
 * The joined source of a check as the parent's build reads it: a persisted
 * table, substituted for the source in the parent's build SQL. Resolved by
 * the build loop (instructed_build.ts), which knows the run's manifest; any
 * doubt there resolves to undefined, and the check runs as compiled.
 */
export interface StoredJoin {
   /** The check compiled over the stored table: what this run runs. */
   sql: string;
   /** The joined source's content address. */
   address: string;
   /** The table's identity: its connection and physical name. */
   table: string;
   /** The stored table's physical name, whose column collations the join reads. */
   physicalTable?: string;
   /**
    * An incremental table, whose rows change under one name: checked every
    * build, never skipped on a pass recorded against it.
    */
   changesInPlace?: true;
}

/**
 * The identity a pass is keyed by: the table the check reads (its connection
 * and name) and the exact SQL it runs, which names the join's key.
 */
function checkDigest(table: string, sql: string): string {
   // Its own NUL framing, kept: a run's metadata stores it.
   return sha256Stream().update(table).update("\u0000").update(sql).hex();
}

/**
 * The passes a run may rely on, read from the metadata of the run before it,
 * and this run's own, for its metadata.
 *
 * A pass is relied on only when the previous run is the one every other run
 * of the package finished before (see `priorUniquenessPasses` in
 * materialization_service.ts): then nothing Publisher runs wrote the joined
 * table between that run's check and this one, unless this run did. Every
 * table this run starts to write is marked ({@link markWritten}): a check over
 * it then runs, and a pass recorded against it before loses its place, so the
 * next run checks the new generation.
 */
export class UniquenessLedger {
   private readonly passes = new Map<string, UniquenessPass>();
   private readonly outcomes: UniquenessCheckOutcome[] = [];
   private readonly writtenAddresses = new Set<string>();
   private readonly writtenTables = new Set<string>();

   constructor(
      /** The previous run's passes; undefined when none may be relied on. */
      private readonly prior:
         | Readonly<Record<string, UniquenessPass>>
         | undefined,
      private readonly runId?: string,
   ) {}

   /** The recorded pass for `digest` that still describes `stored`, if any. */
   heldPass(digest: string, stored: StoredJoin): UniquenessPass | undefined {
      if (
         this.writtenAddresses.has(stored.address) ||
         this.writtenTables.has(stored.table)
      ) {
         return undefined;
      }
      const pass = this.prior?.[digest];
      if (
         !pass ||
         pass.joinedAddress !== stored.address ||
         pass.joinedTable !== stored.table
      ) {
         return undefined;
      }
      return pass;
   }

   record(digest: string, pass: UniquenessPass): void {
      this.passes.set(digest, pass);
   }

   outcome(outcome: UniquenessCheckOutcome): void {
      this.outcomes.push(outcome);
   }

   /**
    * This run is about to write `table` (a build of the source at `address`),
    * whether or not that build succeeds: no pass recorded so far holds for
    * either, and none is relied on for them for the rest of the run.
    */
   markWritten(address: string, table: string): void {
      this.writtenAddresses.add(address);
      this.writtenTables.add(table);
      for (const [digest, pass] of this.passes) {
         if (pass.joinedAddress === address || pass.joinedTable === table) {
            this.passes.delete(digest);
         }
      }
   }

   get id(): string | undefined {
      return this.runId;
   }

   /** The run metadata value, or undefined when no check was reached. */
   toMetadata():
      | {
           passes: Record<string, UniquenessPass>;
           checks: UniquenessCheckOutcome[];
        }
      | undefined {
      if (this.outcomes.length === 0 && this.passes.size === 0) {
         return undefined;
      }
      return {
         passes: Object.fromEntries(this.passes),
         checks: [...this.outcomes],
      };
   }
}

/**
 * The passes a run's metadata records, or undefined when it records none or
 * the value is not the shape this Publisher writes.
 */
export function uniquenessPassesIn(
   metadata: Record<string, unknown> | null | undefined,
): Record<string, UniquenessPass> | undefined {
   const value = metadata?.[INLINE_UNIQUENESS_KEY] as
      | { passes?: unknown }
      | undefined;
   const passes = value?.passes;
   if (!passes || typeof passes !== "object" || Array.isArray(passes)) {
      return undefined;
   }
   const out: Record<string, UniquenessPass> = {};
   for (const [digest, pass] of Object.entries(passes)) {
      const p = pass as Partial<UniquenessPass> | null;
      if (
         p &&
         typeof p.joinedAddress === "string" &&
         typeof p.joinedTable === "string"
      ) {
         out[digest] = {
            joinedAddress: p.joinedAddress,
            joinedTable: p.joinedTable,
            ...(typeof p.checkedInRun === "string"
               ? { checkedInRun: p.checkedInRun }
               : {}),
         };
      }
   }
   return out;
}

/**
 * `metadata` without the passes it records, keeping what became of each
 * check, or undefined when it records none. A pass is relied on only while
 * its run is the newest of the package and no other run overlapped it, which
 * the run records alone prove; deleting a record takes that proof away (a
 * newer run that rewrote the table, or an older one that overlapped), so the
 * passes left behind are forgotten first (`deleteMaterialization`).
 */
export function withoutUniquenessPasses(
   metadata: Record<string, unknown> | null | undefined,
): Record<string, unknown> | undefined {
   const value = metadata?.[INLINE_UNIQUENESS_KEY];
   if (!metadata || !value || typeof value !== "object") return undefined;
   const { passes, ...rest } = value as { passes?: unknown };
   if (!passes || typeof passes !== "object") return undefined;
   if (Object.keys(passes).length === 0) return undefined;
   return { ...metadata, [INLINE_UNIQUENESS_KEY]: { ...rest, passes: {} } };
}

/**
 * Run every uniqueness check `plan` carries on `connection`, throwing
 * {@link InlinedJoinNotUniqueError} for the first join whose key repeats. A
 * plan with no inlined join checks nothing. First, the native types of its
 * bigint keys ({@link assertKeyTypes}), read on every build: a type is a
 * property of a column, not of rows a pass describes.
 *
 * With `ledger` and `storedJoin` (a build run), a check whose joined source
 * the parent's build reads as a persisted table runs over that table, and is
 * skipped when the ledger holds a pass that still describes it. Every other
 * check runs as compiled.
 *
 * `findsRow` answers whether a check's SQL finds a row: a build reads one
 * row; a simulated build counts them, so no key value comes back.
 */
export async function assertInlinedJoinsUnique(
   plan: MaterializePlan | undefined,
   connection: Pick<MalloyConnection, "runSQL">,
   ledger?: UniquenessLedger,
   storedJoin?: (
      check: InlineUniquenessCheck,
   ) => Promise<StoredJoin | undefined>,
   /**
    * Reads tables' column collations on `connection`, for a check with
    * string key columns ({@link InlineUniquenessCheck.collationKeys});
    * without it such a check fails closed.
    */
   readCollations?: CollationReader,
   findsRow: (sql: string) => Promise<boolean> = async (sql) =>
      // One row answers: any row is a repeated key.
      (await connection.runSQL(sql, { rowLimit: 1 })).rows.length > 0,
): Promise<void> {
   await assertKeyTypes(plan?.sourceName ?? "", plan?.keyTypeProbe, connection);
   for (const check of plan?.uniquenessChecks ?? []) {
      // A pair table's leaf key check never fails the build: an auto-run
      // runs it once the table is written ({@link pairLeafKeyChecksOf}).
      if (check.recordOnly) continue;
      // A plan from a Publisher that did not compile the check: refuse rather
      // than build unchecked.
      if (!check.sql) {
         recordKeyCheck("inline_join", "not_run");
         throw new InlinedJoinNotUniqueError(
            plan?.sourceName ?? "",
            check.join,
            check.keyColumns,
            true,
            check.pairLevel,
         );
      }
      // The relation the build reads, ledger or not: a check over the
      // origin beside a build over the stored table would judge other rows.
      const stored = storedJoin ? await storedJoin(check) : undefined;
      // Read every build, never skipped with the check: a collation is a
      // property of a column, not of rows a pass describes.
      await assertKeyCollations(
         plan?.sourceName ?? "",
         check,
         readCollations,
         stored?.physicalTable,
      );
      const sql = stored?.sql ?? check.sql;
      const digest =
         stored && !stored.changesInPlace
            ? checkDigest(stored.table, stored.sql)
            : undefined;
      const held =
         ledger && stored && digest
            ? ledger.heldPass(digest, stored)
            : undefined;
      if (ledger && digest && held) {
         recordKeyCheck("inline_join", "reused");
         ledger.record(digest, held);
         ledger.outcome({
            sourceName: plan?.sourceName ?? "",
            join: check.join,
            outcome: "skipped",
         });
         continue;
      }
      let found: boolean;
      try {
         found = await findsRow(sql);
      } catch (err) {
         recordKeyCheck("inline_join", "not_run");
         throw err;
      }
      if (found) {
         recordKeyCheck("inline_join", "not_unique");
         throw new InlinedJoinNotUniqueError(
            plan?.sourceName ?? "",
            check.join,
            check.keyColumns,
            false,
            check.pairLevel,
         );
      }
      recordKeyCheck("inline_join", "unique");
      if (ledger) {
         if (stored && digest) {
            ledger.record(digest, {
               joinedAddress: stored.address,
               joinedTable: stored.table,
               ...(ledger.id ? { checkedInRun: ledger.id } : {}),
            });
         }
         ledger.outcome({
            sourceName: plan?.sourceName ?? "",
            join: check.join,
            outcome: "ran",
         });
      }
   }
}

/**
 * A `#(materialize)` plan's pair-table leaf key checks
 * (`InlineUniquenessCheck.recordOnly`), each as a key check a build records
 * in the contract of the table it wrote (`contractKey`): the leaf source's
 * sourceID, its key, and the compiled SQL (one row when a value repeats or is NULL). A check that was not
 * compiled is left out, so the leaf's key stays unknown.
 */
export function pairLeafKeyChecksOf(
   plan: MaterializePlan | undefined,
): { sourceID: string; keyColumn: string; sql: string; contractKey: string }[] {
   return (plan?.uniquenessChecks ?? []).flatMap((check) =>
      check.recordOnly && check.sql
         ? [
              {
                 sourceID: check.joinedSourceID,
                 keyColumn: singleKeyColumn(check),
                 sql: check.sql,
                 contractKey: contractKeyName(
                    "leaf",
                    check.join,
                    singleKeyColumn(check),
                 ),
              },
           ]
         : [],
   );
}

/**
 * Run a key check on `connection` and say what it found: unique when no
 * key value repeats or is NULL. Undefined when the check could not run,
 * which a reader reads as unknown and declines; the build itself never
 * fails for it.
 */
export async function runKeyCheck(
   check: { keyColumn: string; sql: string },
   connection: Pick<MalloyConnection, "runSQL">,
): Promise<KeyCheckRecord | undefined> {
   try {
      const result = await connection.runSQL(check.sql, { rowLimit: 1 });
      return { keyColumn: check.keyColumn, unique: result.rows.length === 0 };
   } catch {
      return undefined;
   }
}

/**
 * Run a `#(rollup)` grain join key check ({@link runKeyCheck}), first its key
 * type probe when it has one (`GrainJoinKeyCheck.keyTypesSql`): the key is
 * recorded repeated when its two sides are one `HUGEINT` and one `UHUGEINT`,
 * since DuckDB compares the pair as DOUBLE and two keys the check tells
 * apart can meet one base row, and unknown when the types cannot be read.
 */
export async function runGrainJoinKeyCheck(
   check: GrainJoinKeyCheck,
   connection: Pick<MalloyConnection, "runSQL">,
): Promise<KeyCheckRecord | undefined> {
   if (check.keyTypesSql !== undefined) {
      const found = await mixedKeyTypes(connection, check.keyTypesSql, 1);
      if (found === "unread") return undefined;
      if (found) {
         logger.warn(
            "A #(rollup) rollup's grain join compares a HUGEINT key with a UHUGEINT one, which DuckDB compares as DOUBLE, so its key is recorded as repeated",
            {
               join: check.join,
               keyColumn: check.keyColumn,
               types: found.types,
            },
         );
         return { keyColumn: check.keyColumn, unique: false };
      }
   }
   return runKeyCheck(check, connection);
}

/**
 * The newest of a package's runs, when its records may be relied on: it is
 * the most recently created, it committed, it was an auto-run, and every
 * other run was terminal and had finished before it began. Then nothing
 * Publisher runs wrote a table between that run's checks and now, so a table
 * it holds unchanged is the table its checks read or wrote. Undefined on any
 * doubt (a run still active, one that overlapped, an orchestrated one, an
 * unreadable time).
 */
export function uncontestedAutoRun<
   R extends {
      status: string;
      metadata?: Record<string, unknown> | null;
      createdAt?: Date | string | null;
      startedAt?: Date | string | null;
      completedAt?: Date | string | null;
      updatedAt?: Date | string | null;
   },
>(runs: readonly R[]): R | undefined {
   if (runs.length === 0) return undefined;
   const at = (d: Date | string | null | undefined) =>
      d ? new Date(d).getTime() : NaN;
   const previous = runs.reduce((a, b) =>
      at(b.createdAt) > at(a.createdAt) ? b : a,
   );
   if (
      previous.status !== "MANIFEST_FILE_READY" ||
      previous.metadata?.mode !== "auto"
   ) {
      return undefined;
   }
   const began = at(previous.startedAt ?? previous.createdAt);
   for (const other of runs) {
      if (other === previous) continue;
      if (isActiveRun(other.status)) return undefined;
      const ended = at(other.completedAt ?? other.updatedAt);
      if (!(ended <= began)) return undefined;
   }
   return previous;
}

/**
 * The identity a uniqueness record names a table by: where it lives and its
 * name as `leafKey` (domain/physical_table.ts) reads it. Two names a
 * warehouse may read as one table get one identity, so a write to either
 * loses the record: the safe direction.
 */
export function tableIdentityKey(
   kind: "connection" | "destination",
   where: string,
   physicalTableName: string,
): string {
   return placedLeafKey({
      place: { kind, name: where },
      name: physicalTableName,
   });
}

/**
 * What an inlined join_one's string key check reads on the build's
 * connection: tables' column collations from their catalogs
 * (`readTableCollations`), and, for DuckDB, whether the instance compares
 * every string by bytes (no `default_collation`, no definition naming a
 * `COLLATE`), as the serve side's DuckDB collation reader judges it.
 */
export function keyCollationReader(
   connectionName: string,
   connection: MalloyConnection,
): CollationReader {
   return {
      tables: (tables) =>
         readTableCollations({
            tables: tables.map((t) => ({
               key: t,
               connectionName,
               tableName: t,
            })),
            connection: async () => connection,
         }),
      instanceCompareBytes: async () => {
         // Catalog reads Publisher makes itself, past a locked-down
         // instance's guard on user statements.
         const first = async (sql: string) =>
            (await runInternalSQL(connection, sql)).rows[0] as
               | Record<string, unknown>
               | undefined;
         const c = (
            await first("SELECT current_setting('default_collation') AS c")
         )?.c;
         if (String(c ?? "").trim() !== "") return false;
         const n = (await first(DUCKDB_COLLATE_DEFINITIONS))?.n;
         return Number(n ?? 1) === 0;
      },
   };
}
