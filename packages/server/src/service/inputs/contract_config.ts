// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's connections as a compile of a published version on the main
 * thread uses them (docs/inputs.md, §8): a table or `.sql()` read the
 * version's contract holds is answered from it, as the load worker's
 * connections answer it, and any other as the caller says. For compiles
 * only: a query runs on the package's own connections, whose identity
 * (their recorded type, sessions, extract scope) these views do not carry.
 */

import {
   MalloyConfig,
   type Connection,
   type InfoConnection,
} from "@malloydata/malloy";
import {
   bigQueryDefaultProject,
   connectionConfigOf,
   connectionTypeOf,
} from "../connections/connection_type";
import {
   carryExtractBinder,
   destinationMoveOf,
   movedTextOf,
   extractAddressesOf,
} from "../extracts/extract_binding";
import type { VersionContract } from "./contract";
import { ContractSchemas, type ConnectionReads } from "./contract_schemas";
import { withSchemaReads } from "./schema_reader";
import { type HeldSchemas, type OnMiss, schemaAnswers } from "./schema_source";

/** `config`, its schema reads answered from `contract`, and one it lacks as `onMiss` says. */
export function contractConfig(
   config: MalloyConfig,
   contract: VersionContract,
   onMiss: OnMiss,
): MalloyConfig {
   const answer = contractAnswers(contract, onMiss);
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
   onMiss: OnMiss,
): (connection: Connection) => Connection {
   const heldFor = heldByContract(contract);
   return (connection) =>
      withSchemaReads(
         connection,
         schemaAnswers(connection, heldFor(connection), onMiss),
      );
}

interface HeldByContract extends HeldSchemas {
   /** The answer for a text that the contract holds in just these words. */
   text(selectStr: string): ReturnType<ContractSchemas["answerSql"]>;
}

/**
 * The schemas `contract` holds for a connection, as a `SchemaSource` takes them.
 * `bigQueryProject`: what the connection's configuration says
 * (`bigQueryDefaultProject`), for a connection that is not looked up and so
 * has none recorded.
 */
export function heldByContract(
   contract: VersionContract,
   /** As {@link ContractSchemas} takes it. */
   from?: { isOwn?: boolean },
): (connection: InfoConnection, bigQueryProject?: string) => HeldByContract {
   const schemas = new ContractSchemas(contract, from);
   return (connection, bigQueryProject) => {
      const project =
         bigQueryProject ??
         bigQueryDefaultProject(connectionConfigOf(connection));
      const on: ConnectionReads = {
         name: connection.name,
         connectionType: connectionTypeOf(connection),
         ...(project !== undefined && { bigQueryProject: project }),
         movesTo: destinationMoveOf(connection),
         extractAddresses: extractAddressesOf(connection) ?? new Map(),
      };
      const text = (selectStr: string) =>
         schemas.answerSql(on.name, connection.dialectName, selectStr);
      return {
         text,
         table: (path) => {
            const at = schemas.heldTable(on, path);
            return (
               at &&
               schemas.answerTable(
                  on.name,
                  connection.dialectName,
                  path,
                  at.handle,
               )
            );
         },
         // By the text that the connection itself makes of it, never by likeness:
         // the text held is what the model runs.
         sql: (written) =>
            text(written) ??
            movedTextOf(connection, written)?.then((moved) =>
               moved === undefined ? undefined : text(moved),
            ),
      };
   };
}
