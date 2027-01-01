// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What answers from stored tables with no compile: the forms and the small models
 * are saved by one job, and a query that reads a table compiles none.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { SavedServedCopy } from "../../materialization/serve/saved_copy";
import { contractKeyName } from "../../materialization/domain/column_contract";
import { observeCompiles } from "../../materialization/serve/compile_timing";
import { logger } from "../../../logger";
import { COMPILE_ROOT } from "../../core/compile_root";
import { unrecordedAudit } from "../../governance/access_record";
import stated from "../../address/compiler_output.json";
import { digest } from "../../address/digest";
import {
   withoutFolder,
   withSteadyNames,
} from "../../../test_helpers/steady_names";
import { EMBEDS_ALIKE } from "../../inputs/embedded_texts";
import { answerTo } from "../../../test_helpers/every_query";
import { copyReportsIn, reportKeyOf } from "./copy_reports";
import { SaveStore } from "./save_store";
import { makeWrittenSaves } from "./written_saves";
import type { WrittenModel } from "../../materialization";
import {
   addressesOf,
   makeVersion,
   type ServedVersion,
   servedVersion,
} from "../../../test_helpers/saved_version";

const FILES = {
   "base.malloy": `source: raw is duckdb.table("raw")

#(materialize)
source: mat is raw extend {
   primary_key: id
   measure: n is count()
}

source: orders is raw extend {
   #(rollup) grain=["category"]
   measure: total is amount.sum()

   #(materialize)
   view: by_cat is { group_by: category; aggregate: t is amount.sum() }
}
source: renamed is orders
source: opened is orders extend {}
source: extended is orders extend { dimension: twice is amount * 2 }

#(materialize)
query: top_cat is raw -> { group_by: category; aggregate: m is amount.max() }
`,
   "other.malloy": `import { raw, orders, o is orders, r is renamed, m is mat, top_cat } from "base.malloy"
source: here is o
source: joined is duckdb.table("raw") extend {
   join_one: m with id
}
`,
};

const GATED = {
   "base.malloy": `##! experimental.givens
given: role :: string
source: raw is duckdb.table("raw")
#(materialize)
#(authorize) $role = 'one'
source: mat is raw extend { measure: n is count() }
#(authorize) $role = 'one'
source: orders is raw extend {
   #(rollup) grain=["category"]
   measure: total is amount.sum()
}
source: again is orders
`,
};

const FILTERED = {
   "base.malloy": `##! experimental.givens
given: cat :: string
source: raw is duckdb.table("raw")
#(access_filter) category = $cat
source: orders is raw extend {
   #(rollup) grain=["category"]
   measure: total is amount.sum()
}
source: again is orders
`,
   "other.malloy": `##! experimental.givens
import "base.malloy"
source: here is again
`,
   "twice.malloy": `##! experimental.givens
import "base.malloy"
import { o is orders } from "base.malloy"
`,
   "named.malloy": `##! experimental.givens
import { cat, orders, again } from "base.malloy"
source: here is again
`,
};

/** Each text over a query on a stored source, and one that is stored itself. */
const EMBEDS = {
   "base.malloy": `source: raw is duckdb.table("raw")
#(materialize)
source: x is raw extend {
   measure: n is count()
   #(rollup) grain=["category"]
   measure: total is amount.sum()
}
source: rows_of is duckdb.sql("""SELECT id FROM %{ x -> { select: id } } AS t""")
source: cats_of is duckdb.sql("""SELECT * FROM %{ x -> { select: category } } AS t""")
source: both_of is duckdb.sql("""SELECT * FROM %{ x -> { select: id, category } } AS t""")
#(materialize)
source: kept is duckdb.sql("""SELECT count(*)::INT AS c FROM %{ x -> { select: id } } AS t""")
`,
   "other.malloy": `import { x, both_of } from "base.malloy"
source: here is both_of extend { measure: ids is id.sum() }
`,
};

/** Two texts that are the same around their embeds, each with one column of `x`. */
const alike = (one: string, other: string) => ({
   "base.malloy": `source: raw is duckdb.table("raw")
#(materialize) freshness.window=1h freshness.fallback=refuse
source: x is raw extend {
   dimension: next is id + 1, loud is upper(category)
   measure: n is count()
}
source: numbers is duckdb.sql("""SELECT * FROM %{ x -> { select: ${one} } } AS t""")
source: texts is duckdb.sql("""SELECT * FROM %{ x -> { select: ${other} } } AS t""")
`,
});

const PAIRS = {
   "base.malloy": `source: raw is duckdb.table("raw")
source: lines is raw extend { primary_key: id }
source: notes is raw extend { primary_key: id }
#(materialize) inline=["lines", "notes"]
source: ord is raw extend {
   primary_key: id
   join_many: lines on lines.id = id
   join_many: notes on notes.id = id
   measure:
      a is lines.amount.sum()
      b is notes.amount.sum()
}
`,
};

let root: string;
let duckdb: DuckDBConnection;
let compiled: string[];
let before: ReturnType<typeof observeCompiles>;

beforeEach(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "written-"));
   // A file, for specs in one process share what is `:memory:`.
   duckdb = new DuckDBConnection("duckdb", path.join(root, "data.duckdb"));
   await duckdb.runSQL(
      "CREATE TABLE raw AS SELECT * FROM (VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 4)) t(id, category, amount)",
   );
   compiled = [];
   before = observeCompiles({
      started: (leg) => {
         compiled.push(leg);
         return () => {};
      },
   });
});

afterEach(async () => {
   observeCompiles(before!);
   await duckdb.close();
   fs.rmSync(root, { recursive: true, force: true });
});

const version = (name = "one", files: Record<string, string> = FILES) =>
   makeVersion(
      { folder: path.join(root, name), directory: path.join(root, "saves") },
      files,
      duckdb,
   );

/** Each table holds other rows than the source, so an answer says where it is from. */
const TABLES = {
   mat: "SELECT * FROM raw WHERE category = 'a'",
   orders__by_cat__view: "SELECT 'stored view' AS category, 7::BIGINT AS t",
   top_cat__query: "SELECT 'stored query' AS category, 8::INT AS m",
   orders__rollup__category__4fa32cd8:
      "SELECT 'rollup' AS category, 9::HUGEINT AS total__partial",
};
const FROM_ROLLUP = [{ category: "rollup", total: 9 }];

async function ask(
   served: ServedVersion,
   file: string,
   query: string,
   { how, givens }: { how?: "compiling"; givens?: Record<string, never> } = {},
) {
   const model = await served.model(file, how);
   compiled = [];
   const answer = (await answerTo(model, query, givens)) as {
      rows?: string[];
      servedFrom: string | null;
      servedBy?: { origin?: string };
   };
   const { rows, servedFrom, servedBy } = answer;
   if (!rows) throw new Error(JSON.stringify({ file, query, answer }));
   return {
      rows: rows.map((row) => JSON.parse(row)),
      servedFrom,
      by: servedBy?.origin,
   };
}

const isRollup = (name: string) => name.includes("rollup");

/** What is saved of each model of `served`, which says what each is of. */
const savesOf = ({ record, written, models }: ServedVersion) =>
   Promise.all(
      written.map(async (one) => {
         const { kind, modelPath, key } = one;
         const save =
            one.kind === "form"
               ? await models.form(modelPath, one.block)
               : await models.small(modelPath, one.table.sourceID);
         expect(save!.key).toBe(key);
         const report = record.current.binding.reports!.get(key);
         expect(report !== undefined).toBe(
            one.kind === "form" && one.block === 0,
         );
         return { kind, modelPath, save: save!.value, report };
      }),
   );

describe("the saves of what answers from stored tables", () => {
   it("answer each query that reads a table with no compile", async () => {
      const served = await servedVersion(await version(), TABLES);
      const asked: [file: string, query: string, rows: object[]][] = [
         ["base.malloy", "run: mat -> { aggregate: n }", [{ n: 2 }]],
         ["other.malloy", "run: m -> { aggregate: n }", [{ n: 2 }]],
         ["other.malloy", "run: joined -> { aggregate: m.n }", [{ n: 2 }]],
         [
            "base.malloy",
            "run: orders -> by_cat",
            [{ category: "stored view", t: 7 }],
         ],
         [
            "other.malloy",
            "run: orders -> by_cat",
            [{ category: "stored view", t: 7 }],
         ],
         ["base.malloy", "run: top_cat", [{ category: "stored query", m: 8 }]],
         ["other.malloy", "run: top_cat", [{ category: "stored query", m: 8 }]],
         ...["orders", "renamed", "opened"].map(
            (name): [string, string, object[]] => [
               "base.malloy",
               `run: ${name} -> { group_by: category; aggregate: total }`,
               FROM_ROLLUP,
            ],
         ),
         ...["o", "r", "here"].map((name): [string, string, object[]] => [
            "other.malloy",
            `run: ${name} -> { group_by: category; aggregate: total }`,
            FROM_ROLLUP,
         ]),
      ];
      for (const [file, query, rows] of asked) {
         const answer = await ask(served, file, query);
         expect({ query, compiled, ...answer }).toMatchObject({
            query,
            compiled: [],
            rows,
            servedFrom: "database",
         });
      }
      // With no saves, the same answer takes a compile.
      const [file, query, rows] = asked[0]!;
      expect(
         (await ask(served, file, query, { how: "compiling" })).rows,
      ).toEqual(rows);
      expect(compiled).not.toEqual([]);
   });

   it("leave to live, with no compile, what reads a rollup through an extension or a join", async () => {
      const files = {
         "base.malloy": `${FILES["base.malloy"]}
source: joining is raw extend { join_one: at is orders on id = at.id }
`,
      };
      const served = await servedVersion(await version("one", files), TABLES);
      for (const query of [
         "run: extended -> { group_by: category; aggregate: total }",
         "run: joining -> { group_by: at.category; aggregate: at.total }",
      ]) {
         const answer = await ask(served, "base.malloy", query);
         expect({ query, compiled, ...answer }).toMatchObject({
            query,
            compiled: [],
            rows: [
               { category: "a", total: 3 },
               { category: "b", total: 4 },
            ],
            servedFrom: null,
         });
      }
   });

   it("are shared by two versions with the same files and tables", async () => {
      const one = await servedVersion(await version("one"), TABLES);
      const two = await servedVersion(await version("two"), TABLES, {
         build: "build_2",
      });
      expect(one.jobs.flat()).toEqual(one.written);
      expect(two.jobs).toEqual([]);
      const keys = ({ written }: ServedVersion) =>
         written.map(({ kind, modelPath, key }) => [kind, modelPath, key]);
      expect(keys(two)).toEqual(keys(one));
      expect(new Set(one.written.map(({ kind }) => kind))).toEqual(
         new Set(["form", "rollup", "view", "query"]),
      );
   });

   it("are made when the environment has got a connection that no file names", async () => {
      const made = await version();
      // The bind's job is given the environment's connections of now: the one
      // the version's saves were made with, and one more.
      made.saves = {
         ...made.saves,
         connections: [
            ...made.saves.connections,
            { name: "added", dialect: "duckdb" },
         ],
      };
      const served = await servedVersion(made, TABLES);
      expect(served.jobs.flat()).toEqual(served.written);
      expect(
         await ask(served, "base.malloy", "run: mat -> { aggregate: n }"),
      ).toMatchObject({ rows: [{ n: 2 }], servedFrom: "database" });
   });

   it("are not made of a file whose key has moved, and say which file", async () => {
      const made = await version("edited");
      // The folder no longer holds the text that the save was made of.
      fs.appendFileSync(path.join(made.folder, "base.malloy"), "\n// edited");
      const unsaved = await servedVersion(made, TABLES).then(
         () => [] as { modelPath: string }[],
         (error: Error) => JSON.parse(error.message) as { modelPath: string }[],
      );
      // The file itself, and each that imports it.
      const paths = unsaved.map(({ modelPath }) => modelPath);
      expect(paths).toContain("base.malloy");
      for (const one of unsaved) {
         expect(one).toMatchObject({
            state: "unsaved",
            keyMoved: true,
            reason: `${one.modelPath} is not the file its save was made of.`,
         });
      }
   });

   describe("where an SQL text of another file could not be read", () => {
      const OTHER = { name: "other", dialect: "duckdb" };
      const withRefused = () => {
         const folder = path.join(root, "refused");
         fs.mkdirSync(folder);
         fs.writeFileSync(path.join(folder, "look.json"), "{}");
         return makeVersion(
            { folder, directory: path.join(root, "saves") },
            {
               ...FILES,
               "base.malloy": `--! styles look.json\n${FILES["base.malloy"]}`,
               "refused.malloy": `source: bad is other.sql("""SELECT * FROM gone""")`,
            },
            duckdb,
            null,
            [OTHER],
         );
      };
      const unsavedOf = (made: Awaited<ReturnType<typeof withRefused>>) =>
         servedVersion(made, TABLES).then(
            () => [],
            (error: Error) => JSON.parse(error.message) as object[],
         );

      it("are made when the job is given the text that its version file records", async () => {
         const made = await withRefused();
         expect(made.version.refusedSql).toEqual([
            {
               connection: "other",
               dialect: "duckdb",
               sql: "SELECT * FROM gone",
            },
         ]);
         expect(await unsavedOf(made)).toEqual([]);
      });

      it("are not made when a column, a file's text or a style is another", async () => {
         const edits: Record<
            string,
            (made: Awaited<ReturnType<typeof withRefused>>) => void
         > = {
            column: ({ saves }) => {
               saves.inputs = structuredClone(saves.inputs);
               const raw = saves.inputs.find(({ kind }) => kind === "table")!;
               raw.schema!.fields.pop();
            },
            text: ({ folder }) =>
               fs.appendFileSync(
                  path.join(folder, "base.malloy"),
                  "\n// edited",
               ),
            style: ({ folder }) =>
               fs.writeFileSync(path.join(folder, "look.json"), '{"id": {}}'),
         };
         for (const [what, edit] of Object.entries(edits)) {
            const made = await withRefused();
            edit(made);
            const unsaved = await unsavedOf(made);
            expect({ what, unsaved }).toEqual({
               what,
               unsaved: expect.arrayContaining([
                  expect.objectContaining({
                     modelPath: "base.malloy",
                     keyMoved: true,
                  }),
               ]),
            });
            fs.rmSync(root, { recursive: true, force: true });
            fs.mkdirSync(root);
         }
      });

      it("are not made in another dialect than the connection has now", async () => {
         const { folder, directory, saves } = await withRefused();
         const { key } = saves.made.find(
            (one) => one.path === "refused.malloy",
         )!;
         const madeOver = (dialect: string) =>
            makeWrittenSaves(
               {
                  folder,
                  directory,
                  queriesLimited: false,
                  inputs: saves.inputs,
                  connections: saves.connections.map((one) =>
                     one.name === "other" ? { ...one, dialect } : one,
                  ),
                  written: [
                     {
                        kind: "form",
                        modelPath: "refused.malloy",
                        key: "a".repeat(64),
                        baseKey: key,
                     } as unknown as WrittenModel,
                  ],
               },
               async () => ({ inputs: [], connections: [] }),
            );
         const [same] = await madeOver("duckdb");
         expect(same).not.toHaveProperty("keyMoved");
         expect(await madeOver("postgres")).toMatchObject([{ keyMoved: true }]);
      });
   });

   it("hold no folder and no name of a table", async () => {
      const made = await version();
      const served = await servedVersion(made, TABLES);
      const text = JSON.stringify([await savesOf(served), served.written]);
      expect(text).not.toContain(made.folder);
      expect(text).not.toContain("build_1");
   });

   it("are what this release says it writes", async () => {
      const rows =
         "SELECT 'a' AS category, 1 AS id, 9::HUGEINT AS total__partial";
      const parts = await version("parts", PAIRS);
      const [ord] = Object.values(parts.storedTables.plan.plan!.sources!);
      const gated = await version("gated", GATED);
      const [altered] = Object.keys(addressesOf(gated)).filter(isRollup);
      const saves = [
         await servedVersion(await version(), TABLES),
         await servedVersion(parts, { ord: ord!.sql! }),
         await servedVersion(
            gated,
            { mat: TABLES.mat, [altered!]: rows },
            { build: "gated", asDouble: { [altered!]: ["id"] } },
         ),
         await servedVersion(
            await version("embeds", EMBEDS),
            { x: "SELECT * FROM raw", kept: "SELECT 5::INT AS c" },
            { build: "embeds" },
         ),
      ].map(savesOf);
      const steady = withoutFolder(
         withSteadyNames(await Promise.all(saves)),
         COMPILE_ROOT,
      );
      expect(
         digest(["written", steady]),
         "This change can give the models over stored tables another content, so servers must compile them again. " +
            "Write the received value into packages/server/src/service/address/compiler_output.json. " +
            'For a change that this value does not show, add a sentence to its "writtenChanges".',
      ).toBe(stated.written);
   });

   it("read the tables of a later build with no job", async () => {
      const made = await version();
      await servedVersion(made, TABLES);
      const later = await servedVersion(
         made,
         {
            mat: "SELECT * FROM raw",
            orders__by_cat__view:
               "SELECT 'later view' AS category, 1::BIGINT AS t",
            top_cat__query: "SELECT 'later query' AS category, 2::INT AS m",
            orders__rollup__category__4fa32cd8:
               "SELECT 'later' AS category, 3::HUGEINT AS total__partial",
         },
         { build: "build_2" },
      );
      expect(later.jobs).toEqual([]);
      for (const [query, rows] of [
         ["run: mat -> { aggregate: n }", [{ n: 3 }]],
         ["run: orders -> by_cat", [{ category: "later view", t: 1 }]],
         ["run: top_cat", [{ category: "later query", m: 2 }]],
         [
            "run: orders -> { group_by: category; aggregate: total }",
            [{ category: "later", total: 3 }],
         ],
      ] as const) {
         const answer = await ask(later, "base.malloy", query);
         expect({ query, compiled, ...answer }).toMatchObject({
            query,
            compiled: [],
            rows,
            servedFrom: "database",
         });
      }
   });

   it("are made again when the report of one is gone", async () => {
      const made = await version();
      const first = await servedVersion(made, TABLES);
      const form = first.written.find(
         (one) => one.kind === "form" && one.modelPath === "base.malloy",
      )!;
      const store = new SaveStore(made.directory);
      await store.delete(reportKeyOf(form)!);
      const again = await servedVersion(made, TABLES, { build: "build_2" });
      expect(again.jobs.flat()).toEqual([form]);
      expect(await copyReportsIn(store, first.written)).toEqual(
         new Map(again.record.current.binding.reports),
      );
   });

   it("answer nothing from a table past its bound, and all from those within", async () => {
      const files = {
         "base.malloy": `source: raw is duckdb.table("raw")
#(materialize) freshness.window="1m"
source: one is raw extend { primary_key: id; measure: n is count() }
#(materialize)
source: two is raw extend { where: amount > 0; measure: n is count(); join_one: one with id }
`,
      };
      const served = await servedVersion(
         await version("one", files),
         { one: "SELECT * FROM raw LIMIT 1", two: "SELECT * FROM raw LIMIT 2" },
         {
            entries: {
               one: { dataAsOf: "2020-01-01T00:00:00.000Z" },
            },
         },
      );
      for (const [query, rows, servedFrom] of [
         ["run: one -> { aggregate: n }", [{ n: 3 }], null],
         ["run: two -> { aggregate: n }", [{ n: 2 }], "database"],
         ["run: two -> { aggregate: one.n }", [{ n: 3 }], null],
      ] as const) {
         const answer = await ask(served, "base.malloy", query);
         expect({ query, compiled, ...answer }).toMatchObject({
            query,
            compiled: [],
            rows,
            servedFrom,
         });
      }
   });

   it("read each join of a table that stores several from its own rows", async () => {
      const made = await version("one", PAIRS);
      const [ord] = Object.values(made.storedTables.plan.plan!.sources!);
      const served = await servedVersion(
         made,
         {
            ord: `SELECT * REPLACE (lines__amount * 10 AS lines__amount, notes__amount * 100 AS notes__amount) FROM (${ord!.sql})`,
         },
         {
            unique: {
               ord: [
                  [
                     "parent",
                     contractKeyName("parent", "ord@base.malloy", "id"),
                  ],
                  ["leaf", contractKeyName("leaf", "lines", "id")],
                  ["leaf", contractKeyName("leaf", "notes", "id")],
               ],
            },
         },
      );
      expect(served.written).toMatchObject([
         { kind: "form", block: 0 },
         { kind: "form", block: 1 },
      ]);
      for (const [query, rows, servedFrom] of [
         ["run: ord -> { aggregate: a }", [{ a: 70 }], "database"],
         ["run: ord -> { aggregate: b }", [{ b: 700 }], "database"],
         ["run: ord -> { aggregate: a, b }", [{ a: 7, b: 7 }], null],
      ] as const) {
         const answer = await ask(served, "base.malloy", query);
         expect({ query, compiled, ...answer }).toMatchObject({
            query,
            compiled: [],
            rows,
            servedFrom,
         });
      }
   });

   it("leave a source out that may not read its table, and say why", async () => {
      const files = {
         "base.malloy": `source: raw is duckdb.table("raw")
#(materialize)
source: kept is raw extend { where: id > 0; measure: n is count() }
#(materialize)
source: odd is raw -> { select: *; where: id > 1 } extend { measure: n is count() }
source: embeds is duckdb.sql("""SELECT count(*)::INT AS c FROM %{ odd } AS o""")
`,
      };
      const served = await servedVersion(await version("one", files), {
         kept: "SELECT * FROM raw LIMIT 1",
         odd: "SELECT * FROM raw LIMIT 1",
      });
      const [form] = served.written;
      expect(served.written).toMatchObject([{ kind: "form" }]);
      const { value } = (await served.models.form(form!.modelPath, 0))!;
      const { copy } = value as SavedServedCopy;
      expect(copy).toMatchObject({
         problems: [{ sourceName: "odd", reason: "sql_embed_bare" }],
      });
      for (const [query, rows, servedFrom] of [
         ["run: kept -> { aggregate: n }", [{ n: 1 }], "database"],
         ["run: odd -> { aggregate: n }", [{ n: 2 }], null],
         ["run: embeds -> { group_by: c }", [{ c: 2 }], null],
      ] as const) {
         const answer = await ask(served, "base.malloy", query);
         expect({ query, compiled, ...answer }).toMatchObject({
            query,
            compiled: [],
            rows,
            servedFrom,
         });
      }
   });

   it("keep the access rules of the source they answer for", async () => {
      const made = await version("one", GATED);
      const rollup = Object.keys(addressesOf(made)).find(isRollup)!;
      const served = await servedVersion(made, {
         mat: TABLES.mat,
         [rollup]: "SELECT 'rollup' AS category, 9::HUGEINT AS total__partial",
      });
      for (const query of [
         "run: mat -> { aggregate: n }",
         "run: orders -> { group_by: category; aggregate: total }",
         "run: again -> { group_by: category; aggregate: total }",
      ]) {
         const as = (role: string) =>
            ask(served, "base.malloy", query, { givens: { role } as never });
         expect(await as("one")).toMatchObject({ servedFrom: "database" });
         await expect(as("two")).rejects.toThrow("AccessDenied");
      }
   });

   it("read a rollup with a row filter under each name of its source", async () => {
      const made = await version("one", FILTERED);
      const rollup = Object.keys(addressesOf(made)).find(isRollup)!;
      const served = await servedVersion(made, {
         [rollup]:
            "SELECT * FROM (VALUES ('a', 9::HUGEINT), ('b', 70::HUGEINT)) t(category, total__partial)",
      });
      for (const [file, name] of [
         ["base.malloy", "orders"],
         ["base.malloy", "again"],
         ["other.malloy", "orders"],
         ["other.malloy", "again"],
         ["other.malloy", "here"],
         ["twice.malloy", "orders"],
         ["twice.malloy", "o"],
         ["named.malloy", "orders"],
         ["named.malloy", "again"],
         ["named.malloy", "here"],
      ] as const) {
         for (const [cat, total] of [
            ["a", 9],
            ["b", 70],
         ] as const) {
            const query = `run: ${name} -> { aggregate: total }`;
            const answer = await ask(served, file, query, {
               givens: { cat } as never,
            });
            expect({ file, query, compiled, ...answer }).toMatchObject({
               file,
               query,
               compiled: [],
               rows: [{ total }],
               servedFrom: "database",
            });
            // A text that names the source by its other name as well.
            for (const other of ["orders", "again"]) {
               const text = `query: z is ${other} -> { aggregate: total }\n${query}`;
               const named = await ask(served, file, text, {
                  givens: { cat } as never,
               });
               expect({ file, text, ...named }).toMatchObject({
                  file,
                  text,
                  rows: [{ total }],
                  servedFrom: "database",
               });
            }
         }
      }
   });

   it("open again over the connections of a new context", async () => {
      const made = await version("one", FILTERED);
      const rollup = Object.keys(addressesOf(made)).find(isRollup)!;
      const served = await servedVersion(made, {
         [rollup]: "SELECT 'a' AS category, 9::HUGEINT AS total__partial",
      });
      const query = "run: again -> { aggregate: total }";
      const model = await served.model("base.malloy");
      const givens = { cat: "a" } as never;
      const answered = { servedFrom: "database" };
      expect(await answerTo(model, query, givens)).toMatchObject(answered);
      let asked = 0;
      const other = new Proxy(duckdb, {
         get(target, name) {
            if (name === "getDigest") asked++;
            const value = Reflect.get(target, name);
            return typeof value === "function" ? value.bind(target) : value;
         },
      });
      model.setServedCopyContext(
         made.folder,
         new Map([["duckdb", other]]),
         served.bound.plan!.materializePlans,
      );
      asked = 0;
      expect(await answerTo(model, query, givens)).toMatchObject(answered);
      expect(asked).toBeGreaterThan(0);
   });

   it("read each table that a SQL text embeds a query on", async () => {
      const made = await version("one", EMBEDS);
      const rollup = Object.keys(addressesOf(made)).find(isRollup)!;
      const served = await servedVersion(made, {
         x: "SELECT 7 AS id, 'stored' AS category, 1 AS amount",
         kept: "SELECT 5::INT AS c",
         [rollup]: "SELECT 'rollup' AS category, 9::HUGEINT AS total__partial",
      });
      const both = { id: 7, category: "stored" };
      const total = "run: x -> { group_by: category; aggregate: total }";
      for (const [file, query, rows] of [
         ["base.malloy", "run: x -> { aggregate: n }", [{ n: 1 }]],
         ["base.malloy", total, FROM_ROLLUP],
         ["base.malloy", "run: rows_of -> { group_by: id }", [{ id: 7 }]],
         [
            "base.malloy",
            "run: cats_of -> { group_by: category }",
            [{ category: "stored" }],
         ],
         ["base.malloy", "run: both_of -> { group_by: id, category }", [both]],
         ["base.malloy", "run: kept -> { group_by: c }", [{ c: 5 }]],
         ["other.malloy", "run: here -> { aggregate: ids }", [{ ids: 7 }]],
         ["other.malloy", total, FROM_ROLLUP],
      ] as const) {
         const answer = await ask(served, file, query);
         expect({ file, query, compiled, ...answer }).toMatchObject({
            file,
            query,
            compiled: [],
            rows,
            servedFrom: "database",
         });
      }
   });

   it("give texts that are alike around their embeds the columns of each", async () => {
      const entries = {
         x: {
            freshnessFallback: "refuse",
            dataAsOf: new Date().toISOString(),
         },
      } as const;
      const tables = {
         x: "SELECT 7 AS id, 'stored' AS category, 1 AS amount, 8 AS next, 'STORED' AS loud",
      };
      const answers = async (
         build: string,
         [number, text]: readonly [string, string],
      ) => {
         const made = await version(build, alike(number, text));
         const served = await servedVersion(made, tables, { build, entries });
         const model = await served.model("base.malloy");
         const [form] = served.written;
         const { value } = (await served.models.form(form!.modelPath, 0))!;
         const { problems } = (value as SavedServedCopy).copy;
         const rows = await Promise.all(
            ["numbers", "texts"].map((source) =>
               answerTo(model, `run: ${source} -> { select: * }`),
            ),
         );
         return { problems, rows };
      };
      expect(await answers("named", ["next", "loud"])).toMatchObject({
         problems: [],
         rows: [{ next: 8 }, { loud: "STORED" }].map((row) => ({
            rows: [JSON.stringify(row)],
            servedFrom: "database",
         })),
      });
      // Under one name: which is which?
      for (const [build, columns] of [
         ["read", ["v is id", "v is category"]],
         ["computed", ["v is next", "v is loud"]],
      ] as const) {
         const { problems } = await answers(build, columns);
         expect(problems).toMatchObject([{ reason: "compile_failed" }]);
         expect(problems[0]!.detail).toContain(EMBEDS_ALIKE);
      }
   });

   it("give a text no columns of one that is the same but embeds another source", async () => {
      const files = {
         "base.malloy": `source: raw is duckdb.table("raw")
source: nums is duckdb.table("nums")
#(materialize)
source: a is raw extend { dimension: k is concat('0', id::string); measure: n is count() }
source: b is nums extend {}
source: ea is duckdb.sql("""SELECT * FROM (%{ a -> { group_by: k } }) AS q""")
source: eb is duckdb.sql("""SELECT * FROM (%{ b -> { group_by: k } }) AS q""")
`,
      };
      await duckdb.runSQL("CREATE TABLE nums AS SELECT 10 AS k");
      const served = await servedVersion(await version("one", files), {
         a: "SELECT *, concat('0', id) AS k FROM raw",
      });
      const largest = "aggregate: largest is max(k)";
      for (const [query, rows] of [
         [`run: ea -> { ${largest} }`, [{ largest: "03" }]],
         [`run: eb -> { ${largest} }`, [{ largest: 10 }]],
         ["run: a -> { aggregate: n }", [{ n: 3 }]],
      ] as const) {
         const answer = await ask(served, "base.malloy", query);
         expect({ query, ...answer }).toMatchObject({
            query,
            rows,
            servedFrom: null,
         });
      }
   });

   it("say of a rollup whose save is gone that it is not served, and warn once", async () => {
      const made = await version();
      const served = await servedVersion(made, TABLES);
      fs.rmSync(made.directory, { recursive: true });
      fs.mkdirSync(made.directory);
      const model = await served.model("base.malloy");
      const warn = spyOn(logger, "warn");
      try {
         for (const query of [
            "run: orders -> { group_by: category; aggregate: total }",
            "run: orders -> { group_by: category; aggregate: total }",
         ]) {
            const { servedFrom, path: answered } = await model.runQuery(
               unrecordedAudit(),
               { query },
            );
            expect(servedFrom).toBeNull();
            expect(JSON.stringify(answered?.considered)).toContain(
               "could not be loaded",
            );
         }
         const said = warn.mock.calls.filter(([text]) =>
            String(text).startsWith("The saved model over a rollup"),
         );
         expect(said).toHaveLength(1);
      } finally {
         warn.mockRestore();
      }
   });

   it("answer live, with no compile, where a save is gone, and from the table once it is back", async () => {
      const made = await version();
      const served = await servedVersion(made, TABLES);
      const away = path.join(root, "away");
      fs.renameSync(made.directory, away);
      fs.mkdirSync(made.directory);
      const query = "run: mat -> { aggregate: n }";
      const model = await served.model("base.malloy");
      const answer = async () =>
         (await answerTo(model, query)) as { rows: string[] };
      compiled = [];
      expect((await answer()).rows).toEqual([JSON.stringify({ n: 3 })]);
      fs.rmSync(made.directory, { recursive: true });
      fs.renameSync(away, made.directory);
      expect((await answer()).rows).toEqual([JSON.stringify({ n: 2 })]);
      expect(compiled).toEqual([]);
   });

   it("leave out a column that no read of the table gives as declared", async () => {
      const files = {
         "base.malloy": `source: raw is duckdb.table("raw")
source: orders is raw extend {
   #(rollup) grain=["category", "id"]
   measure: total is amount.sum()
}
`,
      };
      const made = await version("one", files);
      const [name] = Object.keys(addressesOf(made));
      const served = await servedVersion(
         made,
         {
            [name]:
               "SELECT 'rollup' AS category, 5 AS id, 9::HUGEINT AS total__partial",
         },
         { asDouble: { [name]: ["id"] } },
      );
      expect(served.written).toMatchObject([
         { kind: "rollup", table: { leftOut: ["id"], binding: {} } },
      ]);
      for (const [by, servedFrom] of [
         ["category", "database"],
         ["id", null],
      ]) {
         const answer = await ask(
            served,
            "base.malloy",
            `run: orders -> { group_by: ${by}; aggregate: total }`,
         );
         expect({ compiled, ...answer }).toMatchObject({
            compiled: [],
            servedFrom,
         });
      }
   });
});
