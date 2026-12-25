// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type {
   Connection,
   InfoConnection,
   LookupConnection,
   TableSourceDef,
} from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import type { CheckRead, LiveRelation } from "../../inputs/binding_check";
import type { VersionContract } from "../../inputs/contract";
import { runBindingCheck, type BindingCheckJob } from "./run_binding_check";

const TARGET = "lake.extracts.orders__xaddress";

function schemaOf(columns: Record<string, string>): TableSourceDef {
   return {
      type: "table",
      name: "orders",
      dialect: "duckdb",
      connection: "lake",
      tablePath: TARGET,
      fields: Object.entries(columns).map(([name, type]) => {
         const [base, numberType] = type.split(":");
         return { name, type: base, ...(numberType ? { numberType } : {}) };
      }),
   } as TableSourceDef;
}

/** An extract's target, as a version's contract holds it: with no native types. */
const contract: VersionContract = {
   formatVersion: 1,
   capturedAt: "2026-01-01T00:00:00.000Z",
   inputs: [
      {
         connectionName: "lake",
         handle: TARGET,
         kind: "table",
         origin: "inferred",
         columns: [
            { name: "id", type: "number", numberKind: "bigint" },
            { name: "name", type: "string" },
         ],
      },
   ],
};

const reads: CheckRead[] = [
   {
      connectionName: "lake",
      handle: TARGET,
      kind: "table",
      path: TARGET,
      asked: "orders",
      extractTarget: true,
      sources: ["orders"],
   },
];

function check(
   extractTarget: () => Promise<LiveRelation | undefined>,
   job: Partial<BindingCheckJob> = {},
) {
   return runBindingCheck({
      packageName: "p",
      contract,
      reads,
      connections: {
         lookupConnection: async () =>
            ({ name: "lake", dialectName: "duckdb" }) as unknown as Connection,
      } as LookupConnection<InfoConnection>,
      nativeTypes: async () => ({}),
      extractTarget,
      contractLargeColumns: 1000,
      deadline: performance.now() + 5_000,
      ...job,
   });
}

describe("the binding check of an extract's target", () => {
   it("finds nothing in a target not built yet, or built as its contract says", async () => {
      expect((await check(async () => undefined)).findings).toEqual([]);
      const built = await check(async () => ({
         schema: schemaOf({ id: "number:bigint", name: "string" }),
      }));
      expect(built.findings).toEqual([]);
      expect(built.checked).toEqual([
         { connectionName: "lake", handle: TARGET },
      ]);
   });

   it("takes a number's kind from the contract, which predicted it before the first build", async () => {
      for (const kind of ["integer", "bigint", "float"]) {
         const built = await check(async () => ({
            schema: schemaOf({ id: `number:${kind}`, name: "string" }),
         }));
         expect(built.findings).toEqual([]);
      }
   });

   it("reports a column its bound generation lacks or retyped, with a table's codes", async () => {
      const { findings } = await check(async () => ({
         schema: schemaOf({ id: "string" }),
      }));
      expect(findings.map((f) => [f.code, f.severity]).sort()).toEqual([
         ["load-type-field-mismatch", "error"],
         ["load-type-field-missing", "error"],
      ]);
   });

   it("compares nothing with a contract whose columns no describe predicted", async () => {
      const [target] = contract.inputs;
      const { findings } = await check(
         async () => ({ schema: schemaOf({ id: "number:bigint" }) }),
         {
            contract: {
               ...contract,
               inputs: [
                  {
                     ...target,
                     columns: [{ name: "extract_refused", type: "string" }],
                  },
               ],
            },
         },
      );
      expect(findings).toEqual([]);
   });

   it("leaves a target it cannot read incomplete, refusing nothing", async () => {
      const { findings } = await check(async () => {
         throw new Error("connect ECONNREFUSED 127.0.0.1:5432");
      });
      expect(findings.map((f) => [f.code, f.severity])).toEqual([
         ["load-check-incomplete", "warn"],
      ]);
   });
});

describe("the binding check", () => {
   it("reads nothing for an input no compiled model reads", async () => {
      const result = await check(
         async () => {
            throw new Error("read");
         },
         { reads: [] },
      );
      expect(result).toEqual({ findings: [], checked: [] });
   });

   it("ends at its deadline, with what it had not read incomplete", async () => {
      const { findings } = await check(() => new Promise(() => {}), {
         deadline: performance.now() + 50,
      });
      expect(findings.map((f) => f.code)).toEqual(["load-check-incomplete"]);
   });
});
