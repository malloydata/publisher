// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The job compiles an extract's own query over what it is given, and asks for the target with it. */

import { Runtime } from "@malloydata/malloy";
import { expect, it, spyOn } from "bun:test";
import type { ExtractOwnQuery } from "../../extracts/own_query";
import { extractTargetsOf, withExtractTargets } from "./extract_targets";
import type { GivenInput, ReadInputs } from "./given_schemas";
import type { MissingInput } from "./model_keys";
import { runSavesJob } from "./whole_saves";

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
async function answers(
   queries: ExtractOwnQuery[],
   lacks: string[] = [],
   definitions: string[] = [],
) {
   const asked: MissingInput[] = [];
   const read = withExtractTargets(
      {
         extracts: { definitions, queries },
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
                    ? `<${input.name}> ${compiled.error}`
                    : undefined;
               found.inputs.push(
                  (refused !== undefined
                     ? { ...input, schema: null, refused }
                     : {
                          ...input,
                          schema: columns(connection, input.name),
                       }) as GivenInput,
               );
            } else {
               const { dialect, sql: selectStr } = input;
               const fields = columns(connection, "").fields;
               found.inputs.push({
                  ...input,
                  schema: {
                     type: "sql_select",
                     name: "text",
                     connection,
                     dialect,
                     selectStr,
                     fields,
                  },
               });
            }
         }
         return found;
      },
   );
   const { inputs } = await read([ORDERS]);
   return { asked, inputs, read };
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
   const { asked, read } = await answers([own("orders", "pg.table('raw')")]);
   const before = asked.length;
   await read([ORDERS]);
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
   const { inputs, read } = await answers([
      own("orders", "credible.table('base')"),
      own("base", "credible.table('orders')"),
   ]);
   const { inputs: others } = await read([table("credible", "base")]);
   expect(inputs).toMatchObject([
      {
         refused: expect.stringMatching(
            /^<orders> <base> .* reads its own target/,
         ),
      },
   ]);
   // The second tells the ring once too, though the first is refused by now.
   expect(others).toMatchObject([
      { refused: expect.stringMatching(/^<base> [^<]* reads its own target/) },
   ]);
});

it("ends where a read gives no answer", async () => {
   const asked: MissingInput[] = [];
   const read = withExtractTargets(
      {
         extracts: {
            definitions: [],
            queries: [own("orders", "pg.table('raw')")],
         },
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

it("gives the files each SQL text that a query reads, for it is in every key", async () => {
   const sql = "SELECT 1 AS id";
   const { inputs, read } = await answers([
      own("orders", `pg.sql("""${sql}""")`),
   ]);
   expect(inputs).toMatchObject([
      { kind: "table", name: "orders" },
      { kind: "sql", connection: "pg", sql },
   ]);
   // Once: the files have it now.
   expect((await read([ORDERS])).inputs).toHaveLength(1);
});

it("compiles the definitions that extracts share once, and each query after them", async () => {
   const definitions =
      "source: s is pg.table('raw') extend { dimension: n is id + 1 }";
   const after = (target: string, field: string): ExtractOwnQuery => ({
      ...own(target, ""),
      text: `query: x is s -> { select: ${field} }`,
      follows: 0,
   });
   const compiles = spyOn(Runtime.prototype, "loadModel");
   try {
      const { asked, read } = await answers(
         [after("orders", "id"), after("more", "n")],
         [],
         [definitions],
      );
      const first = compiles.mock.calls.length;
      await read([table("credible", "more")]);
      expect(compiles).toHaveBeenCalledTimes(first);
      expect(
         tablesAsked(asked).map(({ name, compiled }) => [
            name,
            compiled && "fields" in compiled
               ? compiled.fields.map((field) => field.name)
               : undefined,
         ]),
      ).toEqual([
         ["raw", undefined],
         ["orders", ["id"]],
         ["more", ["n"]],
      ]);
   } finally {
      compiles.mockRestore();
   }
});

it("refuses each query whose definitions the contract lacks something of", async () => {
   const { inputs, read } = await answers(
      ["orders", "more"].map((target) => ({
         ...own(target, ""),
         text: "query: x is s -> { select: id }",
         follows: 0,
      })),
      ["raw"],
      ["source: s is pg.table('raw')"],
   );
   const { inputs: others } = await read([table("credible", "more")]);
   for (const input of [...inputs, ...others]) {
      expect(input).toMatchObject({
         schema: null,
         refused: expect.stringContaining("not held"),
      });
   }
});

it.each([
   ["no queries", { queries: undefined }],
   ["a query with no text", { queries: [{ ...own("orders", ""), text: 1 }] }],
   ["no definitions", { definitions: undefined }],
   ["a definition that is no text", { definitions: [1] }],
   [
      "a query after none of them",
      { queries: [{ ...own("orders", ""), follows: 0 }] },
   ],
])("refuses a job with %s", async (_, wrong) => {
   const job = {
      folder: "",
      directory: "",
      paths: [],
      inputs: [],
      connections: [],
      queriesLimited: false,
      extracts: {
         bound: [],
         rewrites: [],
         definitions: [],
         queries: [],
         ...wrong,
      },
   };
   await expect(
      runSavesJob(job, async () => ({ inputs: [], connections: [] })),
   ).rejects.toThrow("no valid extracts");
});

it.each([
   ["compiles", "", 3],
   ["does not compile", "source: bad is nothing extend {}\n", 0],
])(
   "compiles a file that declares several extracts once, for the comparison of all: it %s",
   async (_, before, compared) => {
      const file = `${before}source: raw is pg.table('src')`;
      const queries = ["a", "b", "c"].map((target) => ({
         ...own(target, "pg.table('src')"),
         compared: {
            id: target,
            modelPath: "m.malloy",
            expression: "raw -> { select: id }",
            text: `query: x is pg.table('src') -> { select: id }`,
            declared: { queryName: target },
         },
      }));
      const targets = extractTargetsOf(
         {
            extracts: { definitions: [], queries },
            inputs: [
               {
                  ...table("pg", "src"),
                  schema: columns("pg", "src"),
               } as GivenInput,
            ],
            connections: ["pg", "credible"].map((name) => ({
               name,
               dialect: "duckdb",
            })),
         },
         async () => ({ inputs: [], connections: [] }),
      );
      let reads = 0;
      const sides = await targets!.compare({
         readURL: async () => {
            reads++;
            return file;
         },
      });
      expect(sides).toHaveLength(compared);
      for (const { stored, live } of sides) expect(live).toEqual(stored);
      expect(reads).toBe(1);
   },
);
