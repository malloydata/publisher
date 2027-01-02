// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The schemas a version's compiles are given. The keys are made from the same
 * list, so a model is saved only under a key that holds every schema it read.
 *
 * A compile that asks for one the list lacks gives no save, whatever else it
 * gave: under that key, a change of the missing schema would go unseen.
 */

import type {
   Connection,
   LookupConnection,
   SQLSourceDef,
   TableSourceDef,
} from "@malloydata/malloy";
import { UnconfiguredConnectionError } from "../../../errors";
import { PACKAGE_SANDBOX_CONNECTION } from "../../connections/connection_config";
import type { CompileInput } from "../../address/compiled_model_key";
import { SchemaSource, type HeldSchemas } from "../../inputs/schema_source";
import type { UpstreamSchemaReading } from "../../materialization/domain/upstream_schemas";
import {
   InputsNotWholeError,
   InputsRefusedError,
   type MissingInput,
} from "./model_keys";

/** Its schema, or why none could be read. A file that asks for it has no save. */
type GivenSchema<T> = { schema: T } | { schema: null; refused: string };

/** One input of a version, with what its compiles are given for it. */
export type GivenInput = { connection: string; dialect: string } & (
   | ({
        kind: "table";
        name: string;
        /**
         * The types that the warehouse's catalog names for its columns, or why it
         * gave none. No compile reads them; the address of a stored table holds
         * them. Absent: they were not read, and a table built from this one is
         * not stored.
         */
        types?: UpstreamSchemaReading;
     } & GivenSchema<TableSourceDef>)
   | ({ kind: "sql"; sql: string } & GivenSchema<SQLSourceDef>)
);

/** A connection the version may use. */
export interface GivenConnection {
   name: string;
   /** Needed where no input is on it yet. */
   dialect?: string;
   /** Why its dialect cannot be known. A file that asks for it has no save. */
   refused?: string;
}

/** What was read for a job, beside what it was given. */
export interface ReadInputs {
   inputs: GivenInput[];
   connections: GivenConnection[];
}

/** Reads inputs. What it does not answer counts as refused. */
export type Read<Answer> = (missing: MissingInput[]) => Promise<Answer>;

const inputId = (kind: string, connection: string, text: string) =>
   JSON.stringify([kind, connection, text]);

export class GivenSchemas {
   private readonly byId = new Map<string, GivenInput>();
   /** The inputs as keys hold them: not the types, nor why one could not be read. */
   readonly inputs: readonly CompileInput[];
   private readonly connections: ReadonlyMap<string, GivenConnection>;
   /** Every connection's dialect that is known. Null: it cannot be. */
   readonly dialects = new Map<string, string | null>();

   /**
    * `inputs`: what the version's keys are made from too.
    * `connections`: the names of those the version may use.
    */
   constructor(
      inputs: readonly GivenInput[],
      connections: readonly GivenConnection[],
   ) {
      this.inputs = inputs.map((input) => {
         const {
            refused: _,
            types: _types,
            ...held
         } = { refused: undefined, types: undefined, ...input };
         return held;
      });
      this.connections = new Map(connections.map((one) => [one.name, one]));
      for (const { name, dialect, refused } of connections) {
         if (dialect !== undefined) this.dialects.set(name, dialect);
         else if (refused !== undefined) this.dialects.set(name, null);
      }
      for (const input of inputs) {
         const text = input.kind === "table" ? input.name : input.sql;
         this.byId.set(inputId(input.kind, input.connection, text), input);
         // One that was refused may be of before the connection became another kind.
         if (input.schema !== null || !this.dialects.get(input.connection)) {
            this.dialects.set(input.connection, input.dialect);
         }
      }
   }

   /**
    * What `compile` gives over these schemas alone. Throws an
    * `InputsNotWholeError` when it asked for another, and an
    * `InputsRefusedError` when it asked for one that could not be read, also
    * when `compile` made a result of the failure.
    *
    * `held`: the connections whose dialects the key holds. Another one's is
    * refused too.
    */
   async over<T>(
      compile: (connections: LookupConnection<Connection>) => Promise<T>,
      held: ReadonlySet<string>,
   ): Promise<T> {
      const missed = new Map<string, MissingInput>();
      const refused = new Map<string, MissingInput>();
      let isUnconfigured = false;
      const dialectOf = (name = ""): string => {
         const connection = this.connections.get(name);
         if (!connection) {
            // It may be configured later, so no save holds this.
            refused.set(name, { kind: "connection", connection: name });
            isUnconfigured = true;
            throw new UnconfiguredConnectionError(name, {
               known: [...this.connections.keys()].filter(
                  (known) => known !== PACKAGE_SANDBOX_CONNECTION,
               ),
            });
         }
         const dialect = this.dialects.get(name);
         if (dialect === undefined) {
            missed.set(name, { kind: "connection", connection: name });
            throw new Error(`The dialect of "${name}" is not known.`);
         }
         if (dialect === null || !held.has(name)) {
            refused.set(name, { kind: "connection", connection: name });
         }
         if (dialect === null) throw new Error(connection.refused);
         return dialect;
      };
      const { connections } = new SchemaSource(
         async (name) => ({
            name: name!,
            dialectName: dialectOf(name),
            // Nothing of a model may depend on which database it is for.
            getDigest: () => name!,
            fetchSchemaForTables: unasked,
            fetchSchemaForSQLStruct: unasked,
         }),
         ({ name }) => this.heldOn(name, missed, refused),
         "error",
      );
      const settled = await compile(connections).then(
         (value) => ({ value }),
         (error: unknown) => ({ error }),
      );
      if (missed.size > 0) throw new InputsNotWholeError([...missed.values()]);
      if (refused.size > 0) {
         throw new InputsRefusedError(
            [...refused.values()],
            isUnconfigured && "value" in settled ? settled.value : undefined,
         );
      }
      if ("error" in settled) throw settled.error;
      return settled.value;
   }

   private heldOn(
      connection: string,
      missed: Map<string, MissingInput>,
      refused: Map<string, MissingInput>,
   ): HeldSchemas {
      const dialect = this.dialects.get(connection)!;
      const answer = <T>(
         input: GivenSchema<T> | undefined,
         missing: MissingInput,
         id: string,
      ) => {
         if (!input) {
            missed.set(id, missing);
            return undefined;
         }
         if (input.schema !== null) return { schema: copy(input.schema) };
         const reason = (input as { refused: string }).refused;
         refused.set(id, missing);
         return { refused: reason };
      };
      return {
         table: (name) => {
            const id = inputId("table", connection, name);
            const input = this.byId.get(id);
            return answer(
               input?.kind === "table" ? input : undefined,
               { kind: "table", connection, dialect, name },
               id,
            );
         },
         sql: (sql) => {
            const id = inputId("sql", connection, sql);
            const input = this.byId.get(id);
            return answer(
               input?.kind === "sql" ? input : undefined,
               { kind: "sql", connection, dialect, sql },
               id,
            );
         },
      };
   }
}

/** A compile adds to the schema it is given. */
const copy = <T>(schema: T): T => structuredClone(schema);

/** Never reached: a schema that is not held is an error before any read. */
const unasked = () => Promise.reject(new Error("no database is read here"));
