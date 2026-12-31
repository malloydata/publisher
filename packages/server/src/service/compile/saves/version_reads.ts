// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the maker reads a version's inputs from at a start: the version's contract
 * alone. No table is read. Only `dialectOf` may open a connection.
 */

import type { InfoConnection, TableSourceDef } from "@malloydata/malloy";
import {
   recordConnectionType,
   underBigQueryProject,
} from "../../connections/connection_type";
import { targetSchemaOfJob } from "../../extracts/extract_binding";
import { savedTargetPath } from "../../core/saved_target";
import { extractTargetTableOf } from "../../extracts/extract_scan";
import type { VersionContract } from "../../inputs/contract";
import { heldByContract } from "../../inputs/contract_config";
import { upstreamTableKey } from "../../materialization/domain/upstream_schemas";
import type {
   GivenConnection,
   GivenInput,
   Read,
   ReadInputs,
} from "./given_schemas";
import type { MissingInput } from "./model_keys";

/** The version needs an input that its contract does not hold: a capture has to read it. */
export class ContractLacksInputError extends Error {
   /** `why`: said in place of the plain sentence, where more is known. */
   constructor(
      readonly missing: readonly MissingInput[],
      why?: string,
   ) {
      super(
         why ?? "The version's contract does not hold every input it reads.",
      );
   }
}

/**
 * Why `lacking` is not found, where a BigQuery connection is the cause: its
 * configuration names no project (no `defaultProjectId`, no key, no
 * `billingProjectId`), so no one can say under which project the contract
 * holds a table written as a dataset and a table. Undefined: another cause.
 * The names are told as JSON strings, not as Malloy.
 */
function projectUnsaid(
   lacking: readonly MissingInput[],
   connections: Connections,
): string | undefined {
   const tables = lacking.flatMap((input) => {
      if (input.kind !== "table") return [];
      const { type, bigQueryProject } = connections.get(input.connection) ?? {};
      return type === "bigquery" &&
         bigQueryProject === undefined &&
         underBigQueryProject("p", input.name) !== undefined
         ? [
              `${JSON.stringify(input.name)} on connection ${JSON.stringify(input.connection)}`,
           ]
         : [];
   });
   if (tables.length === 0) return undefined;
   return `The version's contract holds ${tables.join(", ")} under a BigQuery project, and the connection's configuration names none (no defaultProjectId, no service account key, no billingProjectId), so the table cannot be found there. Set defaultProjectId on the connection, or write the table as project.dataset.table.`;
}

/** What a job is given at once, and how it reads the rest. */
interface VersionReads extends ReadInputs {
   read: Read<ReadInputs>;
}

/** A connection that a version may use, as far as it is known without asking its database. */
export interface UsableConnection {
   /** As configured, `postgres` say. */
   type?: string;
   /** Of a BigQuery connection: `bigQueryDefaultProject` of its configuration. */
   bigQueryProject?: string;
   /** What the package's compiles read through, where it answers an extract's target. */
   bound?: InfoConnection;
}

type Connections = ReadonlyMap<string, UsableConnection>;

type AskedSchema = Exclude<MissingInput, { kind: "connection" }>;

/**
 * No table is read: `read` throws a {@link ContractLacksInputError} for what
 * the contract lacks. A connection that only the contract names is added to
 * `connections`, so that what it held is still compiled.
 * `dialectOf`: the dialect of a connection on which the contract holds nothing;
 * undefined when it is not known.
 */
export function readsOfContract(
   contract: VersionContract,
   connections: Connections,
   dialectOf: (name: string) => Promise<string | undefined>,
   /** The contract is known to lack some: what reads those is refused, and the rest compiles. */
   { isPart = false }: { isPart?: boolean } = {},
): VersionReads {
   const dialects = new Map<string, string>();
   for (const { connectionName, schema } of contract.inputs) {
      const { dialect } = (schema ?? {}) as { dialect?: unknown };
      if (typeof dialect === "string") dialects.set(connectionName, dialect);
   }
   const heldFor = heldByContract(contract);
   const typesOf = (connectionName: string, schema: object) => {
      const { tablePath: table } = schema as TableSourceDef;
      const types =
         contract.upstreamSchemas?.[
            upstreamTableKey({ connectionName, table })
         ];
      // Said of a file of the package too, or it would get an address without them.
      return { types: types ?? { unread: "not_read" as const } };
   };
   const heldOn = (name: string, dialect: string) => {
      const { type, bound, bigQueryProject } = connections.get(name) ?? {};
      return heldFor(
         bound ?? recordConnectionType(asNamed(name, dialect), type),
         bigQueryProject,
      );
   };
   const answer = async (
      input: AskedSchema,
   ): Promise<GivenInput | undefined> => {
      const held = heldOn(input.connection, input.dialect);
      const found =
         input.kind === "table"
            ? held.table(input.name)
            : await held.sql(input.sql);
      if (!found) return undefined;
      if ("refused" in found) {
         return { ...input, schema: null, refused: found.refused };
      }
      return {
         ...input,
         schema: found.schema,
         ...(input.kind === "table" && typesOf(input.connection, found.schema)),
      } as GivenInput;
   };
   return {
      // The SQL texts at once: a file that reads one compiles again for each it
      // was not given. The tables cost a parse only, and the contract does not
      // say by which of its paths a table is asked for.
      inputs: contract.inputs.flatMap((held) => {
         const dialect = dialects.get(held.connectionName);
         if (held.kind !== "sql" || !held.selectStr || !dialect) return [];
         const { connectionName: connection, selectStr: sql } = held;
         const found = heldOn(connection, dialect).text(sql);
         return found && "schema" in found
            ? [{ kind: "sql", connection, dialect, sql, schema: found.schema }]
            : [];
      }),
      connections: [...new Set([...connections.keys(), ...dialects.keys()])]
         .sort()
         .map((name) => given(name, dialects.get(name))),
      read: async (missing) => {
         const read: ReadInputs = { inputs: [], connections: [] };
         const lacking: MissingInput[] = [];
         for (const input of missing) {
            if (input.kind === "connection") {
               const dialect = await dialectOf(input.connection);
               if (dialect !== undefined) {
                  read.connections.push(given(input.connection, dialect));
               } else if (input.forExtract) {
                  const { connection: name } = input;
                  read.connections.push({ name, refused: notHeld(input) });
               } else lacking.push(input);
               continue;
            }
            const bound = connections.get(input.connection)?.bound;
            const target = await extractTarget(input, bound);
            const error =
               target && "error" in target ? target.error : undefined;
            const found =
               target && "schema" in target ? target : await answer(input);
            if (found) read.inputs.push(found);
            else if (input.forExtract || (isPart && error !== undefined)) {
               const refused = error ?? notHeld(input);
               read.inputs.push({ ...input, schema: null, refused });
            } else lacking.push(input);
         }
         if (lacking.length > 0 && !isPart)
            throw new ContractLacksInputError(
               lacking,
               projectUnsaid(lacking, connections),
            );
         return read;
      },
   };
}

/**
 * The columns an extract will write, when `input` is its target: no contract holds
 * them. The job compiled the extract's query over the contract (`input.compiled`), and
 * `bound` turns what that gave into the columns of a table. An error: the query gave
 * none, for the contract lacks what it reads. Given by the name it is declared as
 * ({@link savedTargetPath}), never by where its copy is, so that a save holds no address.
 */
async function extractTarget(
   input: AskedSchema,
   bound: InfoConnection | undefined,
): Promise<GivenInput | { error: string } | undefined> {
   if (input.kind !== "table" || !bound) return undefined;
   const target = extractTargetTableOf(input.connection, input.name);
   if (target === undefined) return undefined;
   const found = await targetSchemaOfJob(bound, input.name, input.compiled);
   if (!found || "error" in found) return found;
   return {
      ...input,
      schema: { ...found.schema, tablePath: savedTargetPath(target) },
   };
}

/** Why what reads `input` is refused. It names no table: a caller may hear it. */
const notHeld = ({ kind, connection }: MissingInput) =>
   `The version's input contract does not hold ${
      kind === "connection"
         ? `the dialect of connection "${connection}"`
         : `${kind === "table" ? "a table" : "an SQL text"} that is read on connection "${connection}"`
   }.`;

const given = (name: string, dialect: string | undefined): GivenConnection => ({
   name,
   ...(dialect !== undefined && { dialect }),
});

/** For a connection that is not looked up: only its name and dialect are asked of it. */
const asNamed = (name: string, dialectName: string) =>
   ({ name, dialectName }) as InfoConnection;
