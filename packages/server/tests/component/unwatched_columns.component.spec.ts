// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A column the scan (`service/inputs/watched_columns.ts`) leaves unwatched can
 * go from its table and nothing changes. For each package of
 * `contract_packages.ts`, each such column is dropped in turn, and then every
 * route that makes SQL runs: each query a caller can make, its SQL alone, the
 * compile routes, a build of every stored table and the reads that follow it,
 * and all of it again after the version is unloaded and loads from the
 * contract its publish captured. The connection's own cache of schemas is
 * emptied after each drop: until it expires it hides what reads the table.
 *
 * Two compile routes are meant to, and {@link READS_THE_TABLE} names them.
 *
 * The columns come from the scan and the queries from the compiled models, so
 * a new Malloy release is judged by running this again. A package is added
 * with a new way to take a column off a table, or a new thing that makes SQL.
 */

import { modelColumns } from "../../src/test_helpers/model_columns";
import type { ModelDef } from "@malloydata/malloy";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import { inputKey } from "../../src/service/model/ir/column_reads";
import { watchedColumns } from "../../src/service/inputs/watched_columns";
import { withModel } from "../../src/service/package/load_package";
import type { Package } from "../../src/service/package/package";
import {
   CONTRACT_PACKAGES,
   type ContractPackage,
} from "../../src/test_helpers/contract_packages";
import {
   type ContractServer,
   CONTRACT_TABLES,
} from "../../src/test_helpers/contract_server";
import {
   answerTo,
   type Caller,
   everyQuery,
   plain,
   refusal,
} from "../../src/test_helpers/every_query";
import {
   type HeldServer,
   heldServer,
} from "../../src/test_helpers/held_server";

setDefaultTimeout(600_000);

type Answers = Record<string, unknown>;

/** What every route that makes SQL answers now, each under a name of its own. */
async function everyRoute(
   server: ContractServer,
   { callers = [], files }: ContractPackage,
   stores: boolean,
): Promise<Answers> {
   const answers: Answers = {};
   const pkg = await server.loaded();
   const queriesOf = (asked: string) => async () => {
      for (const modelPath of pkg.getModelPaths()) {
         await withModel(pkg, modelPath, async (model) => {
            for (const givens of [{}, ...callers] as Caller[]) {
               for (const query of everyQuery(model!)) {
                  const name = [
                     asked,
                     modelPath,
                     query,
                     JSON.stringify(givens),
                  ];
                  answers[name.join(" | ")] = await answerTo(
                     model!,
                     query,
                     givens,
                  );
               }
            }
         });
      }
   };
   await queriesOf("query")();
   for (const modelPath of pkg.getModelPaths()) {
      if (!modelPath.endsWith(".malloy")) continue;
      const compiled = async (
         name: string,
         source: string | undefined,
         scope: "append" | "file" | "package",
      ) => {
         answers[`compile ${scope} | ${modelPath} | ${name}`] = await server
            .compile(modelPath, source, scope)
            .then(({ problems, sql }) => plain({ problems, sql }), refusal);
      };
      await compiled("as a file", files[modelPath], "file");
      await compiled("the package", undefined, "package");
      const queries = await withModel(pkg, modelPath, async (model) =>
         everyQuery(model!),
      );
      for (const query of queries) {
         await compiled(query, query, "append");
      }
   }
   if (stores) {
      answers.build = await server.build();
      await queriesOf("stored")();
   }
   answers.refusedInputs = pkg.refusedInputCount();
   return answers;
}

const TABLES = Object.keys(CONTRACT_TABLES) as (keyof typeof CONTRACT_TABLES)[];

async function capturedTables(
   server: ContractServer,
): Promise<Parameters<typeof watchedColumns>[0]> {
   return Promise.all(
      TABLES.map(async (path) => ({
         connectionName: "warehouse",
         path,
         columns: (
            (
               await server.warehouse.runSQL(`DESCRIBE ${path}`, {
                  rowLimit: 1000,
               })
            ).rows as unknown as { column_name: string }[]
         ).map((row) => row.column_name),
      })),
   );
}

/** The routes whose answer differs, with both answers. */
const changed = (before: Answers, after: Answers) =>
   Object.keys({ ...before, ...after })
      .filter((k) => !Bun.deepEquals(before[k], after[k]))
      .map((route) => ({
         route,
         before: before[route],
         after: after[route],
      }));

/**
 * The compiles that ask the database for each table as it is now, as docs/inputs.md
 * says: an author checks a text with them. Each fails once a column that the text
 * names is gone, though no compiled model holds it.
 */
const READS_THE_TABLE = ["compile file", "compile package"];

interface Answer {
   problems?: { severity: string }[];
   refused?: { name: string };
}

const compiles = ({ problems }: Answer) =>
   problems !== undefined && !problems.some((p) => p.severity === "error");

/**
 * The kind of {@link READS_THE_TABLE} a changed answer shows: a compile that now
 * fails over `column`. The whole change when it is none.
 */
function kindOf(
   { route, before, after }: ReturnType<typeof changed>[number],
   column: string,
): unknown {
   const kind = route.split(" | ")[0]!;
   return READS_THE_TABLE.includes(kind) &&
      !compiles(after as Answer) &&
      JSON.stringify(after).includes(column)
      ? kind
      : { route, before, after };
}

/** The kinds a package can show: those that answer before a column goes. */
const kindsThatAnswer = (before: Answers) =>
   READS_THE_TABLE.filter((kind) =>
      Object.entries(before).some(
         ([route, answer]) =>
            route.startsWith(`${kind} |`) && compiles(answer as Answer),
      ),
   );

/** How many answers were refused, by the error's name. */
function refusals(answers: Answers): Record<string, number> {
   const byName: Record<string, number> = {};
   for (const answer of Object.values(answers) as Answer[]) {
      const name = answer.refused?.name;
      if (name) byName[name] = (byName[name] ?? 0) + 1;
   }
   return byName;
}

/** Every compiled model of `pkg`. */
const modelDefsOf = async (pkg: Package): Promise<ModelDef[]> => {
   const defs = pkg
      .getModelPaths()
      .map((modelPath) =>
         withModel(pkg, modelPath, async (model) => model?.getModelDef() ?? []),
      );
   return (await Promise.all(defs)).flat();
};

describe("a column no compiled model holds", () => {
   let dropped = 0;

   for (const example of CONTRACT_PACKAGES) {
      describe(example.name, () => {
         let stand: HeldServer;
         let server: ContractServer;
         let pkg: Package;
         const stores = /#\((materialize|rollup)\)/.test(
            Object.values(example.files).join("\n"),
         );

         beforeAll(async () => {
            stand = await heldServer();
            ({ server } = stand);
            pkg = await server.publish(example.files);
         });
         afterAll(() => stand?.close());

         it("is found by the scan, which watches all that the contract does", async () => {
            const captured = await capturedTables(server);
            const watched = watchedColumns(
               captured,
               await modelColumns(await modelDefsOf(pkg)),
            );
            for (const { path, columns } of captured) {
               const free = columns.filter(
                  (c) => !watched.get(inputKey("warehouse", path))!.has(c),
               );
               expect({ path, free: free.sort() }).toEqual({
                  path,
                  free: [...(example.unwatched[path as "orders"] ?? [])].sort(),
               });
            }
            for (const input of (await server.contract()).inputs) {
               if (input.kind !== "table") continue;
               const names = watched.get(inputKey("warehouse", input.handle))!;
               const extra = input.columns.filter((c) => !names.has(c.name));
               expect(extra).toEqual([]);
            }
         });

         it("can be dropped, and every route but the listed answers as before", async () => {
            const answers = () => everyRoute(server, example, stores);
            // The first build binds its tables: before it, every query is live.
            if (stores) await server.build();
            const before = await answers();
            expect(refusals(before)).toEqual(example.refused ?? {});
            const text = Object.values(example.files).join("\n");
            const answering = kindsThatAnswer(before);
            for (const [table, columns] of Object.entries(example.unwatched)) {
               for (const column of columns) {
                  await server.warehouse.runSQL(
                     `ALTER TABLE ${table} DROP COLUMN ${column}`,
                  );
                  server.forgetSchemas();
                  const named = new RegExp(`\\b${column}\\b`).test(text);
                  const expectOnlyTheListed = async (
                     when: "loaded" | "loaded again",
                  ) => {
                     const kinds = new Set(
                        changed(before, await answers()).map((c) =>
                           kindOf(c, column),
                        ),
                     );
                     expect({
                        when,
                        table,
                        column,
                        changed: [...kinds].sort(),
                     }).toEqual({
                        when,
                        table,
                        column,
                        changed: named ? answering : [],
                     });
                  };
                  await expectOnlyTheListed("loaded");
                  await server.reload();
                  server.forgetSchemas();
                  const checked = await server.environment.checkVersionInputs(
                     "pkg",
                     "1.0.0",
                  );
                  expect(checked.refusedInputCount()).toBe(0);
                  await expectOnlyTheListed("loaded again");
                  await server.seed();
                  await server.reload();
                  dropped++;
               }
            }
         });
      });
   }

   it("was dropped for each case that frees one", () => {
      const listed = CONTRACT_PACKAGES.flatMap(({ unwatched }) =>
         Object.values(unwatched).flat(),
      );
      expect(dropped).toBe(listed.length);
   });
});

it("sees the change when a column that is read goes", async () => {
   const example = CONTRACT_PACKAGES[0]!;
   const stand = await heldServer();
   const { server } = stand;
   try {
      await server.publish(example.files);
      const before = await everyRoute(server, example, false);
      await server.warehouse.runSQL("ALTER TABLE orders DROP COLUMN amount");
      expect(
         changed(before, await everyRoute(server, example, false)).length,
      ).toBeGreaterThan(0);
   } finally {
      await stand.close();
   }
});

it("is never one an access rule of the same source reads: that is not published", async () => {
   const stand = await heldServer();
   const { server } = stand;
   try {
      const published = server.publish({
         "m.malloy": `##! experimental.givens
#(secure)
given: ORGS :: string[]

#(access_filter) org_id in $ORGS
source: orders is warehouse.table('orders') extend { except: org_id }
`,
      });
      await expect(published).rejects.toThrow(/Invalid #\(access_filter\)/);
   } finally {
      await stand.close();
   }
});
