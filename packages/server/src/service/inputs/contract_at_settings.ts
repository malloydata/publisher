// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The contract of a version where its environment has `tableMoves: follow`: a BigQuery
 * table that is asked for as a dataset and a table is held in the project that the
 * connection names now, with the columns that the version was published with. It is made
 * in memory, and the contract in the store stays as it is. Pure: the settings are handed
 * in, and no database is asked.
 */

import { isDeepStrictEqual } from "util";
import type { TableSourceDef } from "@malloydata/malloy";
import type { TableMoves } from "../../storage/DatabaseInterface";
import { underBigQueryProject } from "../connections/connection_type";
import { isPlaceOfExtract } from "../extracts/extract_scan";
import { upstreamTableKey } from "../materialization/domain/upstream_schemas";
import { inputKey } from "../model/ir/column_reads";
import {
   type InputContract,
   otherPathsOf,
   type VersionContract,
} from "./contract";
import { type ReadAt, saysEachPath } from "./contract_schemas";
import {
   leadsTo,
   PROJECT_UNSAID,
   type ReadsThrough,
   whereRead,
} from "./where_read";

/** A dataset and a table, as a model asks for them, and where the contract holds them. */
export interface ShortName {
   connection: string;
   asked: string;
   /** One, unless the contract was captured under several projects. */
   places: readonly string[];
   /** The tables of the contract that no entry can hold together with this one. */
   unlike: readonly string[];
   /** It stays where it is, whatever the settings say. */
   isFixed: boolean;
}

/** A name that is read at another table than the contract in the store says. */
export interface MovedName {
   connection: string;
   asked: string;
   from: string;
   to: string;
}

type TableInput = InputContract & { schema: TableSourceDef };

const isTable = (input: InputContract): input is TableInput =>
   input.kind === "table" && input.schema !== undefined;

/** Each such name of `contract`. None of one that does not say every name of a table. */
export function shortNamesOf(contract: VersionContract): ShortName[] {
   if (!saysEachPath(contract.capturedBy)) return [];
   const tables = contract.inputs.filter(isTable);
   const found = new Map<string, { asked: string; inputs: TableInput[] }>();
   for (const input of tables) {
      if (input.schema.dialect !== "standardsql") continue;
      const { connectionName, handle } = input;
      for (const asked of otherPathsOf(input)) {
         if (underBigQueryProject("p", asked) === undefined) continue;
         if (isPlaceOfExtract(connectionName, asked, handle)) continue;
         const key = inputKey(connectionName, asked);
         const one = found.get(key) ?? { asked, inputs: [] };
         one.inputs.push(input);
         found.set(key, one);
      }
   }
   return [...found.values()].map(({ asked, inputs }) => {
      const connection = inputs[0].connectionName;
      const places = [...new Set(inputs.map(({ handle }) => handle))];
      return {
         connection,
         asked,
         places,
         unlike: tables
            .filter(
               (other) =>
                  other.connectionName === connection &&
                  !inputs.every((input) => canShare(input, other)),
            )
            .map(({ handle }) => handle),
         isFixed:
            places.includes(underBigQueryProject(PROJECT_UNSAID, asked)!) ||
            places.some((place) => isInText(contract, connection, place)),
      };
   });
}

/**
 * Whether one entry can hold both tables: each has the fields of the other, and a column
 * that both are checked for is checked for the same type.
 */
function canShare(one: TableInput, other: TableInput): boolean {
   const fieldsOf = ({ schema }: TableInput) =>
      new Map(schema.fields.map((field) => [field.as ?? field.name, field]));
   const columns = new Map(other.columns.map((each) => [each.name, each]));
   return (
      isDeepStrictEqual(fieldsOf(one), fieldsOf(other)) &&
      one.columns.every((column) => {
         const same = columns.get(column.name);
         return same === undefined || isDeepStrictEqual(column, same);
      })
   );
}

/** Whether an SQL text names the table in full, as one does that has a source inside it. */
function isInText(
   { inputs }: VersionContract,
   connection: string,
   place: string,
): boolean {
   const bare = (text: string) => text.replaceAll("`", "");
   return inputs.some(
      ({ kind, connectionName, selectStr }) =>
         kind === "sql" &&
         connectionName === connection &&
         selectStr !== undefined &&
         bare(selectStr).includes(bare(place)),
   );
}

const ledTo = (
   { asked }: ShortName,
   on: ReadsThrough | undefined,
): string | undefined => {
   const place = on && whereRead(on, asked);
   return place && "at" in place ? (place.at ?? undefined) : undefined;
};

/** The table that the name is followed to, where it can be. */
function followedTo(
   name: ShortName,
   on: ReadsThrough | undefined,
): string | undefined {
   const { places, unlike, isFixed } = name;
   if (isFixed || on?.connectionType !== "bigquery" || on.movesTo) {
      return undefined;
   }
   const led = ledTo(name, on);
   if (led === undefined || unlike.includes(led)) return undefined;
   return places.includes(led) || places.length === 1 ? led : undefined;
}

/**
 * The table that `name` is read at by the settings of now, `on`: with `follow`, the one
 * where the connection leads it, if it can be followed; else one that the contract holds
 * it at. `held`: where the version was compiled to read it, which counts while the
 * contract says it too.
 */
export function placeOf(
   name: ShortName,
   on: ReadsThrough | undefined,
   moves: TableMoves,
   held: string,
): string {
   const followed = moves === "follow" ? followedTo(name, on) : undefined;
   if (followed !== undefined) return followed;
   const { places } = name;
   if (places.includes(held)) return held;
   const led = ledTo(name, on);
   return led !== undefined && places.includes(led) ? led : places[0];
}

/**
 * The connections that lead a name of `contract` to another table than it holds. What
 * the contract lacks there is not read either: it would be of another project.
 */
export function connectionsLeft(
   contract: VersionContract,
   on: (connectionName: string) => ReadsThrough | undefined,
): ReadonlySet<string> {
   return new Set(
      shortNamesOf(contract).flatMap(({ connection, asked, places }) => {
         const now = on(connection);
         const isLeft =
            now !== undefined &&
            places.every(
               (held) => typeof leadsTo(now, asked, held) === "object",
            );
         return isLeft ? [connection] : [];
      }),
   );
}

/** A contract with its names where the connections lead them now. */
export interface ContractNow {
   contract: VersionContract;
   moved: readonly MovedName[];
   /**
    * By `inputKey`, the tables that no short name leads to any more. A model may read
    * one in full, which a contract does not say of a table that has another name.
    */
   left: ReadonlySet<string>;
}

/**
 * Where `input`, of the contract in the store, is read by `now`, the contract that the
 * version goes by: first the tables that a name of it moved to.
 */
export function placesNow(
   { kind, connectionName, handle, ...input }: InputContract,
   now: VersionContract,
): string[] {
   if (kind !== "table") return [handle];
   const names = new Set(
      otherPathsOf({ kind, connectionName, handle, ...input }),
   );
   const moved = now.inputs.filter(
      (other) =>
         other.kind === "table" &&
         other.connectionName === connectionName &&
         other.handle !== handle &&
         otherPathsOf(other).some((path) => names.has(path)),
   );
   return [...moved.map((other) => other.handle), handle];
}

/** Undefined: `stored` holds each name where it is read now. */
export function contractAtSettings(
   stored: VersionContract,
   on: (connectionName: string) => ReadsThrough | undefined,
): ContractNow | undefined {
   const names = shortNamesOf(stored).flatMap((name) => {
      const at = followedTo(name, on(name.connection));
      // Under several projects, only the one of now is said.
      return at === undefined || name.places.every((place) => place === at)
         ? []
         : [{ ...name, at }];
   });
   if (names.length === 0) return undefined;
   const inputs = new Map(
      stored.inputs.map((input) => [
         keyOf(input.kind, input.connectionName, input.handle),
         input,
      ]),
   );
   const left = new Set<string>();
   const upstreamSchemas = stored.upstreamSchemas && {
      ...stored.upstreamSchemas,
   };
   for (const { connection, asked, places, at } of names) {
      const to = keyOf("table", connection, at);
      left.delete(inputKey(connection, at));
      for (const place of places) {
         if (place === at) continue;
         const from = keyOf("table", connection, place);
         const input = inputs.get(from) as TableInput;
         const rest = otherPathsOf(input).filter((path) => path !== asked);
         inputs.set(from, askedAs(input, rest));
         if (rest.length === 0) left.add(inputKey(connection, place));
         const there = inputs.get(to) as TableInput | undefined;
         const schema = { ...input.schema, tablePath: at };
         inputs.set(
            to,
            there
               ? askedAs(withColumnsOf(there, input), [
                    ...new Set([...otherPathsOf(there), asked]),
                 ])
               : askedAs({ ...input, handle: at, schema }, [asked]),
         );
         if (upstreamSchemas) {
            const typesOf = (table: string) =>
               upstreamTableKey({ connectionName: connection, table });
            const types = upstreamSchemas[typesOf(place)];
            if (types) upstreamSchemas[typesOf(at)] ??= types;
         }
      }
   }
   return {
      contract: {
         ...stored,
         inputs: [...inputs.values()],
         ...(upstreamSchemas && { upstreamSchemas }),
      },
      moved: names.flatMap(({ connection, asked, places, at }) =>
         places.includes(at)
            ? []
            : [{ connection, asked, from: places[0], to: at }],
      ),
      left,
   };
}

const keyOf = (kind: string, connectionName: string, handle: string) =>
   JSON.stringify([kind, connectionName, handle]);

/** `input` as asked for by `paths`, beside its handle. */
function askedAs(
   { alsoAskedAs: _, ...input }: TableInput,
   paths: readonly string[],
): TableInput {
   const [name = input.handle, ...others] = paths;
   return {
      ...input,
      schema: { ...input.schema, name: `${input.connectionName}:${name}` },
      ...(others.length > 0 && { alsoAskedAs: others }),
   };
}

/** `held`, checked for the columns of `input` too. */
function withColumnsOf(held: TableInput, input: TableInput): TableInput {
   const has = new Set(held.columns.map(({ name }) => name));
   return {
      ...held,
      columns: [
         ...held.columns,
         ...input.columns.filter(({ name }) => !has.has(name)),
      ],
      ...(input.wholeRelation && { wholeRelation: true as const }),
   };
}

/** `contract` without the tables of `left` that `readAt`, of a compiled version, does not say. */
export function withoutLeft(
   contract: VersionContract,
   left: ReadonlySet<string>,
   readAt: readonly ReadAt[] = [],
): VersionContract {
   if (left.size === 0) return contract;
   const read = new Set(
      readAt.map(({ connection, held }) => inputKey(connection, held)),
   );
   return {
      ...contract,
      inputs: contract.inputs.filter(({ kind, connectionName, handle }) => {
         const key = inputKey(connectionName, handle);
         return kind !== "table" || !left.has(key) || read.has(key);
      }),
   };
}
