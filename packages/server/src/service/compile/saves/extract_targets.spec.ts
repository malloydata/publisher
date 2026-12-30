// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The job compiles an extract's own query over what it is given, and asks for the target with it. */

import { expect, it } from "bun:test";
import type { ExtractOwnQuery } from "../../extracts/own_query";
import { withExtractTargets } from "./extract_targets";
import type { GivenInput, ReadInputs } from "./given_schemas";
import type { MissingInput } from "./model_keys";

const own = (target: string, from: string): ExtractOwnQuery => ({
   connection: "credible",
   target,
   text: `query: x is ${from} -> { select: id }`,
   name: "x",
});
const table = (connection: string, name: string): MissingInput => ({
   connection,
   dialect: "duckdb",
   kind: "table",
   name,
});
const ORDERS = table("credible", "orders");
const columns = (connection: string, name: string) => ({
   type: "table" as const,
   name,
   dialect: "duckdb",
   connection,
   tablePath: name,
   fields: [
      { type: "number" as const, numberType: "integer" as const, name: "id" },
   ],
});

/** What was asked, and the answer to `ORDERS`. `lacks`: what the contract does not hold. */
async function answers(queries: ExtractOwnQuery[], lacks: string[] = []) {
   const asked: MissingInput[] = [];
   const read = withExtractTargets(
      {
         extracts: { queries },
         inputs: [],
         connections: [{ name: "pg" }, { name: "credible" }],
      },
      async (missing) => {
         const found: ReadInputs = { inputs: [], connections: [] };
         for (const input of missing) {
            asked.push(input);
            const { connection } = input;
            if (input.kind === "connection") {
               found.connections.push({ name: connection, dialect: "duckdb" });
            } else if (input.kind === "table") {
               const compiled = input.compiled;
               const refused = lacks.includes(input.name)
                  ? "not held"
                  : compiled && "error" in compiled
                    ? compiled.error
                    : undefined;
               found.inputs.push(
                  (refused !== undefined
                     ? { ...input, schema: null, refused }
                     : {
                          ...input,
                          schema: columns(connection, input.name),
                       }) as GivenInput,
               );
            }
         }
         return found;
      },
   );
   const { inputs } = await read([ORDERS]);
   return { asked, inputs, again: () => read([ORDERS]) };
}
const tablesAsked = (asked: MissingInput[]) =>
   asked.flatMap((one) => (one.kind === "table" ? [one] : []));

it("asks for a target with its query compiled, and gives the files the target alone", async () => {
   const { asked, inputs } = await answers([own("orders", "pg.table('raw')")]);
   const [raw, target] = tablesAsked(asked);
   expect(raw).toMatchObject({ name: "raw", forExtract: true });
   expect(target).toMatchObject({
      name: "orders",
      compiled: { connectionName: "pg", fields: [{ name: "id" }] },
   });
   expect(target).not.toHaveProperty("forExtract");
   // An input is hashed with every field it has.
   expect(inputs).toEqual([
      { ...ORDERS, schema: columns("credible", "orders") } as GivenInput,
   ]);
});

it("compiles a target's query once", async () => {
   const { asked, again } = await answers([own("orders", "pg.table('raw')")]);
   const before = asked.length;
   await again();
   expect(asked.slice(before)).toHaveLength(1);
});

it("refuses the target, with the reason, where the contract lacks what its query reads", async () => {
   const { asked, inputs } = await answers(
      [own("orders", "pg.table('raw')")],
      ["raw"],
   );
   expect(tablesAsked(asked)[1]).toMatchObject({
      compiled: { error: expect.stringContaining("not held"), isUnread: true },
   });
   expect(inputs).toMatchObject([
      { schema: null, refused: expect.stringContaining("not held") },
   ]);
});

it("says that a query which does not compile is at fault itself", async () => {
   const { asked } = await answers([
      {
         ...own("orders", "pg.table('raw')"),
         text: "query: x is nowhere -> { select: id }",
      },
   ]);
   const [target] = tablesAsked(asked);
   expect(target!.compiled).toEqual({
      error: expect.stringContaining("nowhere"),
   });
});

it("compiles an extract that another one reads first", async () => {
   const { asked, inputs } = await answers([
      own("orders", "credible.table('base')"),
      own("base", "pg.table('raw')"),
   ]);
   expect(tablesAsked(asked).map(({ name }) => name)).toEqual([
      "raw",
      "base",
      "orders",
   ]);
   expect(inputs.map((input) => input.kind === "table" && input.name)).toEqual([
      "orders",
   ]);
});

it("ends where extracts read each other", async () => {
   const { inputs } = await answers([
      own("orders", "credible.table('base')"),
      own("base", "credible.table('orders')"),
   ]);
   expect(inputs).toMatchObject([
      { refused: expect.stringContaining("reads its own target") },
   ]);
});

it("ends where a read gives no answer", async () => {
   const asked: MissingInput[] = [];
   const read = withExtractTargets(
      {
         extracts: { queries: [own("orders", "pg.table('raw')")] },
         inputs: [],
         connections: [{ name: "pg" }],
      },
      async (missing) => {
         asked.push(...missing);
         return { inputs: [], connections: [{ name: "pg" }] };
      },
   );
   await read([ORDERS]);
   expect(asked).toMatchObject([
      { kind: "connection", connection: "pg" },
      { name: "orders", compiled: { isUnread: true } },
   ]);
});
