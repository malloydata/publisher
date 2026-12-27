// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Runs a column's change of type through a capture, two checks and the judge,
// for type_changes*.spec.ts.

import { modelColumns } from "./model_columns";
import { type Connection, Runtime } from "@malloydata/malloy";
import { expect } from "bun:test";
import { describeOutputTypes } from "../service/extracts/describe_extract";
import { Capture } from "../service/inputs/capture";
import {
   type ContractRelease,
   contractColumnOf,
   type InputContract,
} from "../service/inputs/contract";
import { judge, neededColumns } from "../service/inputs/judge";
import { InputObservations } from "../service/inputs/observations";
import {
   type InputName,
   nativeTypes,
   readInputs,
} from "../service/inputs/read_inputs";

/** How a version's input stands after the change. */
export type Stand = "refused" | "warns" | "silent";

const NOW: ContractRelease = { publisher: "0.31.0" };
const BEFORE_031: ContractRelease = { publisher: "0.30.0" };

/** The inputs over one column, before and after its type changes. */
export class Change {
   private readonly observations = InputObservations.ofOneVersion();
   private checks = 0;

   private constructor(
      private readonly connection: Connection,
      private readonly dialect: string,
      private readonly inputs: {
         name: InputName;
         contract: InputContract;
         by: ContractRelease;
      }[],
   ) {}

   /**
    * Contracts of `table` and of a `.sql()` text over it, as they are now: one
    * of this release and one as 0.30 wrote it, for each.
    */
   static async of(connection: Connection, table: string): Promise<Change> {
      const text = `SELECT c FROM ${table}`;
      const lookup = async () => connection;
      const capture = new Capture(lookup);
      const model = await new Runtime({
         urlReader: { readURL: async () => "" },
         connections: capture.source.connections,
      })
         .loadModel(
            `source: x is ${connection.name}.sql("""${text}""")
             source: y is ${connection.name}.table('${table}')`,
         )
         .getModel();
      const { inputs, missing } = await capture.finish(
         await modelColumns([model._modelDef]),
         nativeTypes(lookup, describeOutputTypes),
      );
      expect(missing).toEqual([]);
      const change = new Change(
         connection,
         connection.dialectName,
         inputs.flatMap((contract) => {
            const name: InputName = {
               connectionName: connection.name,
               kind: contract.kind === "sql" ? "sql" : "table",
               asked: contract.kind === "sql" ? text : table,
            };
            return [
               { name, contract, by: NOW },
               { name, contract: asOf030(contract), by: BEFORE_031 },
            ];
         }),
      );
      await change.check();
      expect(await change.stands()).toEqual({
         table: "silent",
         sql: "silent",
         oldTable: "silent",
         oldSql: "silent",
      });
      return change;
   }

   /** Checks both inputs, for both contracts, through `connection`. */
   async check(connection = this.connection): Promise<void> {
      const names = this.inputs.map(({ name, contract, by }) => ({
         ...name,
         columns: neededColumns(contract, by),
      }));
      const readings = await readInputs(
         nativeTypes(async () => connection, describeOutputTypes),
         names,
      );
      for (const [i, input] of names.entries()) {
         await this.observations.record(
            "env",
            // Each contract's own, as if it were the only version.
            `${input.connectionName}${i}`,
            {
               startedAt: new Date(++this.checks),
               identity: { value: "a", lasting: false },
               readerVersion: 1,
            },
            [{ input, reading: readings[i] }],
         );
      }
   }

   /** How each contract's input stands by the last check. */
   async stands(): Promise<
      Record<"table" | "sql" | "oldTable" | "oldSql", Stand>
   > {
      const out: Record<string, Stand> = {};
      this.inputs.forEach(({ name, contract, by }, i) => {
         const verdict = judge(
            contract,
            this.observations.seen("env", `${name.connectionName}${i}`, name),
            { identity: "a", dialect: this.dialect, readerVersion: 1 },
            by,
         );
         if (verdict.state === "waiting") throw new Error("nothing was read");
         const key =
            by === NOW
               ? name.kind
               : `old${name.kind === "sql" ? "Sql" : "Table"}`;
         out[key] =
            verdict.state === "broken"
               ? "refused"
               : verdict.widened.length > 0 ||
                   verdict.narrowed ||
                   verdict.remapped
                 ? "warns"
                 : "silent";
      });
      return out as ReturnType<Change["stands"]> extends Promise<infer R>
         ? R
         : never;
   }
}

/** `contract` with the types that 0.30 kept: of a `.sql()` text, Malloy's own words alone. */
function asOf030(contract: InputContract): InputContract {
   const { fields } = contract.schema as {
      fields: Parameters<typeof contractColumnOf>[0][];
   };
   return {
      ...contract,
      columns: contract.columns.map((column) => {
         const field = fields.find(({ name }) => name === column.name)!;
         return contractColumnOf(
            field,
            contract.kind === "sql" ? undefined : column.nativeType,
         )!;
      }),
   };
}
