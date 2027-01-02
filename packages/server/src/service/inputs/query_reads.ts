// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a compiled query reads live, from its compiled form alone: the inputs
 * of its version's contract, any relation the contract does not hold, and the
 * author SQL it reaches. Both take
 * everything the query's sources hold, used by the query or not.
 */

import {
   authorSqlInventory,
   type AuthorSqlInventory,
} from "../model/author_sql_inventory";
import { inputKey, inputOfKey } from "../model/ir/column_reads";
import { isObj } from "../model/ir/sql_embeds";
import type { VersionInput } from "./checker";
import type { InputContract, VersionContract } from "./contract";
import { type CompiledQuery, relationsReached, sourcesNamed } from "./refusal";

/** What a query reads live, by the contract of its version. */
export interface LiveReads {
   inputs: VersionInput[];
   /** Each relation it reads that is neither an input nor a stored table. */
   outside: { connectionName: string; handle: string }[];
   /** Every relation it reaches, by `inputKey`: a table that Publisher built among them. */
   reached: ReadonlySet<string>;
}

interface ReadSettings {
   /** The table a `virtual()` handle is bound to. */
   tableOf(connectionName: string, handle: string): string;
   /** Whether it names a table that Publisher built, which is no input. */
   isStored(connectionName: string, handle: string): boolean;
}

/** What a query is judged by, of its version's contract. */
export type HeldContract = Pick<VersionContract, "capturedBy" | "inputs"> & {
   /** By `inputKey`: what an earlier release did not answer from. */
   refusedBefore?: ReadonlyMap<string, VersionInput["refusedBefore"]>;
};

/** `input` of `contract`, as the checker is asked about it. */
export function versionInput(
   { capturedBy, refusedBefore }: HeldContract,
   input: InputContract,
   settings: Pick<ReadSettings, "tableOf">,
): VersionInput {
   const why = refusedBefore?.get(inputKey(input.connectionName, input.handle));
   return {
      name: nameOf(input, settings),
      contract: input,
      capturedBy,
      ...(why ? { refusedBefore: why } : {}),
   };
}

/** The live reads of `compiled`, by `contract`. */
export function liveReads(
   { query, contents, build, asWritten, inputs = [] }: CompiledQuery,
   contract: HeldContract,
   settings: ReadSettings,
): LiveReads {
   const reached = relationsReached(query, contents, {
      build,
      asWritten,
   });
   for (const key of inputs) reached.add(key);
   const keyOf = (input: InputContract) =>
      inputKey(input.connectionName, input.handle);
   const held = new Set(contract.inputs.map(keyOf));
   return {
      reached,
      inputs: contract.inputs
         .filter((input) => reached.has(keyOf(input)))
         .map((input) => versionInput(contract, input, settings)),
      outside: [...reached]
         .filter((key) => !held.has(key))
         .map(inputOfKey)
         .filter(
            (read) => !settings.isStored(read.connectionName, read.handle),
         ),
   };
}

/** `input` as its database is asked for it. */
export function nameOf(
   { connectionName, handle, kind, selectStr }: InputContract,
   { tableOf }: Pick<ReadSettings, "tableOf">,
): VersionInput["name"] {
   if (kind === "sql") {
      // A contract that is read holds the text of each `.sql()` input.
      return { connectionName, kind, asked: selectStr as string };
   }
   return {
      connectionName,
      kind: "table",
      asked: kind === "virtual" ? tableOf(connectionName, handle) : handle,
   };
}

/** A compiled query, with the givens its model has, or `undefined` for none. */
export interface QueryWithGivens extends CompiledQuery {
   givens: unknown;
}

type ReachedSql = AuthorSqlInventory["byConnection"];

/** The author SQL of one source, with every definition that it was read from. */
interface SqlOfSource {
   named: readonly (readonly [string, unknown])[];
   givens: unknown;
   sql: ReachedSql;
}

/**
 * {@link sqlReached}, which lists what a source of a model holds once for all the
 * queries that add nothing to it. The query itself is read each time.
 */
export class ReachedSqlLists {
   /**
    * By the source's own array of fields, which Malloy hands on as it is to the model
    * of each query, in a copy of the definition: a list goes when its model goes, and
    * a model that is compiled or read again has none. Then by name, as sources can
    * share the array.
    */
   private readonly bySource = new WeakMap<object, Map<string, SqlOfSource>>();

   /**
    * `declares`: whether the model itself has a source of that name. The text of a query
    * can declare others, with the array of one of the model's: no list is kept of those.
    */
   of(
      compiled: QueryWithGivens,
      declares: (name: string) => boolean,
   ): ReachedSql {
      const { query, contents = {}, givens } = compiled;
      const name = isObj(query) ? query.structRef : undefined;
      if (
         !isObj(query) ||
         typeof name !== "string" ||
         !Object.hasOwn(contents, name) ||
         !declares(name)
      ) {
         return sqlReached(compiled);
      }
      const source = contents[name];
      if (
         !isObj(source) ||
         !Array.isArray(source.fields) ||
         !addsNothing(query, name, source)
      ) {
         return sqlReached(compiled);
      }
      const byName =
         this.bySource.get(source.fields) ?? new Map<string, SqlOfSource>();
      this.bySource.set(source.fields, byName);
      const held = byName.get(name);
      if (
         held?.named.every(([other, def]) => isCopy(contents[other], def)) &&
         isCopy(givens, held.givens)
      ) {
         return held.sql;
      }
      const sql = sqlReached(compiled);
      const named = [...sourcesNamed(query, contents)];
      byName.set(name, {
         named: named.map((other) => [other, contents[other]]),
         givens,
         sql,
      });
      return sql;
   }
}

/** Stands in a given's default, so it is listed once for each place that a query runs in. */
const PROBE = { node: "genericSQLExpr", kids: { args: [] }, src: ["1"] };

/** Whether `query` adds nothing to the list of the source it is on: no text, no other source and no other place. */
function addsNothing(
   query: unknown,
   name: string,
   { dialect, connection }: Record<string, unknown>,
): boolean {
   const { byConnection } = authorSqlInventory(
      {
         contents: { [name]: { dialect, connection } },
         givens: { probe: PROBE },
      },
      [query],
   );
   return (
      byConnection.length <= 1 &&
      byConnection.every((text) => text.connection === connection) &&
      sourcesNamed(query, {}).size === 1
   );
}

/**
 * Whether `one` holds what `other` does, each of its parts being the very same. So it
 * relies on nobody changing a part of a compiled definition in place.
 */
function isCopy(one: unknown, other: unknown): boolean {
   if (one === other) return true;
   if (!isObj(one) || !isObj(other)) return false;
   const keys = Object.keys(one);
   return (
      keys.length === Object.keys(other).length &&
      keys.every((key) => Object.hasOwn(other, key) && one[key] === other[key])
   );
}

/**
 * The author SQL that `compiled` reaches, on connections of the DuckDB
 * dialect. Every given's default counts, whether the query reads the given or not.
 */
export function sqlReached({
   query,
   contents,
   givens,
}: QueryWithGivens): ReachedSql {
   const named = [...sourcesNamed(query, contents)].map((name) => [
      name,
      contents?.[name],
   ]);
   return authorSqlInventory({ contents: Object.fromEntries(named), givens }, [
      query,
   ]).byConnection;
}
