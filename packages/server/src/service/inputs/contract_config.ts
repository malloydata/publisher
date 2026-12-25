// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's connections as a compile of a published version on the main
 * thread uses them (docs/inputs.md, §8): a table or `.sql()` read the
 * version's contract holds is answered from it, as the load worker's
 * connections answer it, and any other goes to the connection. For compiles
 * only: a query runs on the package's own connections, whose identity
 * (their recorded type, sessions, extract scope) these views do not carry.
 */

import {
   MalloyConfig,
   type Connection,
   type SQLSourceDef,
   type TableSourceDef,
} from "@malloydata/malloy";
import { connectionTypeOf } from "../connections/connection_type";
import {
   carryExtractBinder,
   destinationMoveOf,
   extractAddressesOf,
} from "../extracts/extract_binding";
import type { VersionContract } from "./contract";
import { ContractSchemas, type ConnectionReads } from "./contract_schemas";

/** `config`, its schema reads answered from `contract` where it holds them. */
export function contractConfig(
   config: MalloyConfig,
   contract: VersionContract,
): MalloyConfig {
   const answer = contractAnswers(contract);
   const answering = new MalloyConfig({ connections: {} });
   answering.wrapConnections(() => ({
      lookupConnection: async (name?: string) =>
         answer(await config.connections.lookupConnection(name)),
   }));
   carryExtractBinder(config, answering);
   return answering;
}

/** A connection as a compile against `contract` reads it: what {@link contractConfig} wraps each in. */
export function contractAnswers(
   contract: VersionContract,
): (connection: Connection) => Connection {
   const schemas = new ContractSchemas(contract);
   return (connection) => answeringFrom(schemas, connection);
}

type TableAnswer = {
   schemas: Record<string, TableSourceDef>;
   errors: Record<string, string>;
};
type SqlAnswer =
   | { structDef: SQLSourceDef; error?: undefined }
   | { error: string; structDef?: undefined };

function answeringFrom(
   contract: ContractSchemas,
   connection: Connection,
): Connection {
   const on: ConnectionReads = {
      name: connection.name,
      connectionType: connectionTypeOf(connection),
      movesTo: destinationMoveOf(connection),
      extractAddresses: extractAddressesOf(connection) ?? new Map(),
   };
   const fetchSchemaForTables = async (
      tables: Record<string, string>,
      options: Parameters<Connection["fetchSchemaForTables"]>[1],
   ): Promise<TableAnswer> => {
      const answer: TableAnswer = { schemas: {}, errors: {} };
      const live: Record<string, string> = {};
      for (const [key, path] of Object.entries(tables)) {
         const at = contract.heldTable(on, path);
         const held =
            at &&
            contract.answerTable(
               on.name,
               connection.dialectName,
               path,
               at.handle,
            );
         if (!held) live[key] = path;
         else if ("refused" in held) answer.errors[key] = held.refused;
         else answer.schemas[key] = held.schema;
      }
      if (Object.keys(live).length === 0) return answer;
      const read = await connection.fetchSchemaForTables(live, options);
      return {
         schemas: { ...read.schemas, ...answer.schemas },
         errors: { ...read.errors, ...answer.errors },
      };
   };
   const fetchSchemaForSQLStruct = async (
      sentence: Parameters<Connection["fetchSchemaForSQLStruct"]>[0],
      options: Parameters<Connection["fetchSchemaForSQLStruct"]>[1],
   ): Promise<SqlAnswer> => {
      const held = contract.answerSql(
         on.name,
         connection.dialectName,
         sentence.selectStr,
      );
      if (!held) return connection.fetchSchemaForSQLStruct(sentence, options);
      return "refused" in held
         ? { error: held.refused }
         : { structDef: held.schema };
   };
   return new Proxy(connection, {
      get(target, prop) {
         if (prop === "fetchSchemaForTables") return fetchSchemaForTables;
         if (prop === "fetchSchemaForSQLStruct") return fetchSchemaForSQLStruct;
         const value = Reflect.get(target, prop, target) as unknown;
         return typeof value === "function"
            ? (value as (...a: unknown[]) => unknown).bind(target)
            : value;
      },
   });
}
