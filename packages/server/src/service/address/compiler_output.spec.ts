// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   Runtime,
   type Connection,
   type InfoConnection,
   type SQLSourceDef,
   type TableSourceDef,
} from "@malloydata/malloy";
import { expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { NOTEBOOK_FILE_SUFFIX } from "../../constants";
import {
   withoutFolder,
   withSteadyNames,
} from "../../test_helpers/steady_names";
import {
   notebookOf,
   savedFailureOf,
   savedModelOf,
} from "../compile/saves/saved_model";
import { acceptBundledExperimentalDialects } from "../model/experimental_dialects";
import {
   COMPILER_OUTPUT,
   outputsOf,
   outputsOfGoodModels,
   VERSION_OUTPUT,
} from "./compiler_output";
import stated from "./compiler_output.json";
import { digest, sha256Hex } from "./digest";

const REPOSITORY = path.resolve(import.meta.dir, "../../../../..");
const MODULES = path.join(REPOSITORY, "node_modules");
const WHAT_TO_DO =
   "This change can give compiled models another content, so servers must compile theirs again. " +
   "Write the received values into packages/server/src/service/address/compiler_output.json. " +
   'For a change of Publisher\'s own that no value here shows, add a sentence to its "changes", ' +
   'or, where it changes only the plan of stored tables, to its "planChanges".';

/** The compiler's own packages: they and what they need are in the file. */
const COMPILER = [
   "@malloydata/malloy",
   "@malloydata/malloy-filter",
   "@malloydata/malloy-interfaces",
   "@malloydata/malloy-sql",
   "@malloydata/malloy-tag",
];
/** What else shapes a save: the reader of an author's SQL, and the chart tag checker. */
const BESIDE = [
   "@duckdb/node-api",
   "@malloydata/render",
   "@malloydata/render-validator",
];

/** The packages that carry Malloy's own release number. */
const MALLOY_RELEASED = new Set([
   ...COMPILER,
   "@malloydata/render",
   "@malloydata/render-validator",
]);

const manifest = (name: string, from?: string) => {
   const own = path.join(MODULES, from ?? "", "node_modules", name);
   const dir = from && fs.existsSync(own) ? own : path.join(MODULES, name);
   return JSON.parse(
      fs.readFileSync(path.join(dir, "package.json"), "utf8"),
   ) as { version: string; dependencies?: Record<string, string> };
};

function installedVersions(): Record<string, string> {
   const versions = new Map(
      [...COMPILER, ...BESIDE].map((name) => [name, manifest(name).version]),
   );
   for (const from of COMPILER) {
      for (const name of Object.keys(manifest(from).dependencies ?? {})) {
         versions.set(name, manifest(name, from).version);
      }
   }
   return Object.fromEntries(
      [...versions].sort(([a], [b]) => (a < b ? -1 : 1)),
   );
}

function patchHashes(): Record<string, string> {
   const dir = path.join(REPOSITORY, "patches");
   return Object.fromEntries(
      fs
         .readdirSync(dir)
         .sort()
         .map((name) => [
            name,
            // A checkout on Windows may have other line ends.
            sha256Hex(
               fs
                  .readFileSync(path.join(dir, name), "utf8")
                  .replaceAll("\r\n", "\n"),
            ),
         ]),
   );
}

/** What each model's save holds of an author's SQL. */
const SQL_FACTS = [
   "core/native_type_names.ts",
   "model/author_sql_inventory.ts",
];
/** What judges it, for a version's file: its names, separators and statements. */
const SQL_RULES = [
   "connections/managed_catalog_scope.ts",
   "core/quoting.ts",
   "core/saved_target.ts",
   "duckdb/duckdb_introspection.ts",
   "duckdb/duckdb_lockdown.ts",
   "duckdb/single_select.ts",
];

const sourceHashes = (files: string[]): Record<string, string> =>
   Object.fromEntries(
      files.map((file) => [
         file,
         sha256Hex(
            fs
               .readFileSync(path.resolve(import.meta.dir, "..", file), "utf8")
               .replaceAll("\r\n", "\n"),
         ),
      ]),
   );

/** The dialects of the connections we have, as Malloy names them. */
const DIALECTS = [
   "databricks",
   "duckdb",
   "mysql",
   "postgres",
   "snowflake",
   "sqlserver",
   "standardsql",
   "trino",
];
const COLUMNS = [
   { type: "number", name: "id", numberType: "integer" },
   { type: "string", name: "state" },
   { type: "number", name: "amount", numberType: "float" },
   { type: "timestamp", name: "sold_at" },
];
// SQL Server has no nested queries, nor a total beside its parts.
const WHOLE = (dialect: string) =>
   dialect === "sqlserver" ? "10" : "all(total)";
const NEST = (dialect: string) =>
   dialect === "sqlserver"
      ? ""
      : "nest: top_states is { group_by: state; aggregate: total; limit: 3 }";
const ORDERS = (dialect: string) => `##! experimental.givens
given:
  region :: string is "CA"
#(secure)
given:
  TEAMS :: string[]

#(doc) Every order.
source: orders is ${dialect}.table('shop.orders') extend {
  primary_key: id
  # currency
  measure: total is amount.sum()
  dimension: sold_on is sold_at.day
  where: state = $region
  # line_chart { colour="red" }
  view: by_month is {
    group_by: sold_month is sold_at.month
    aggregate: total
    where: sold_at > @2024-02-29 and state ? 'CA' | 'NY'
    ${NEST(dialect)}
  }
}

#(authorize) 'sales' in $TEAMS
source: sales_orders is orders extend { measure: order_count is count() }

#(access_filter) state in $TEAMS
source: team_orders is orders extend { measure: order_count is count() }`;
const REPORTS = (
   dialect: string,
) => `## artifact { layout=linear tiles=["orders -> by_month", "by_state"] }
import "orders.malloy"

source: states is ${dialect}.sql("""
  SELECT state, count(*) AS id FROM (%{ orders -> { group_by: state; aggregate: total } }) GROUP BY 1
""")
source: joined is orders extend {
  join_one: same is states on state = same.state
  join_many: others is orders on id = others.id
  measure: share is total / ${WHOLE(dialect)}
}
source: team_joined is team_orders extend { join_one: same is states on state = same.state }
query: by_state is joined -> { group_by: same.state; aggregate: share } -> { select: * }
`;

const NOTEBOOK = `>>>markdown
# Orders
>>>malloy
import "orders.malloy"
>>>malloy
run: orders -> by_month
`;

/** Texts that each load check refuses: a check made looser changes one of them. */
const REFUSED = [
   "source: a is missing",
   "source: a is nowhere.table('shop.orders')",
   'import "none.malloy"',
   "#(authorize)\nsource: a is duckdb.table('shop.orders')",
   "#(authorize) \"state = 'CA'\"\nsource: a is duckdb.table('shop.orders')",
   "#(authorize) nothing = 1\nsource: a is duckdb.table('shop.orders')",
   "#(partition) state = 'CA'\nsource: a is duckdb.table('shop.orders')",
   "source: a is duckdb.table('shop.orders')\n#(authorize) true\nquery: q is a -> { select: * }",
   `#(access_filter) state = 'CA'
source: a is duckdb.table('shop.orders')
source: b is duckdb.sql("SELECT * FROM (%{ a -> { select: * } })")`,
];

const FOLDER = path.resolve("/package");

/** What is saved of the fixed texts over fixed schemas, by dialect, with nothing read. */
async function fixedSaves(): Promise<string> {
   const saves: unknown[] = [];
   for (const dialect of DIALECTS) {
      const given: InfoConnection = {
         name: dialect,
         dialectName: dialect,
         getDigest: () => dialect,
         fetchSchemaForTables: async (tables) => ({
            schemas: Object.fromEntries(
               Object.entries(tables).map(([key, tablePath]) => [
                  key,
                  {
                     type: "table",
                     name: key,
                     tablePath,
                     connection: dialect,
                     dialect,
                     fields: structuredClone(COLUMNS),
                  } as TableSourceDef,
               ]),
            ),
            errors: {},
         }),
         fetchSchemaForSQLStruct: async ({ selectStr }) => ({
            structDef: {
               type: "sql_select",
               name: sha256Hex(selectStr),
               selectStr,
               connection: dialect,
               dialect,
               fields: structuredClone(COLUMNS),
            } as SQLSourceDef,
         }),
      };
      const texts = new Map([
         [path.join(FOLDER, "orders.malloy"), ORDERS(dialect)],
         [path.join(FOLDER, "reports.malloy"), REPORTS(dialect)],
         [path.join(FOLDER, "notebook.malloynb"), NOTEBOOK],
      ]);
      if (dialect === "duckdb") {
         REFUSED.forEach((text, i) =>
            texts.set(path.join(FOLDER, `refused ${i}.malloy`), text),
         );
      }
      const connections = {
         lookupConnection: async (name?: string) => {
            if (name === dialect) return given as Connection;
            throw new Error(`No connection found with name ${name}.`);
         },
      };
      const textOf = async (url: string) => texts.get(fileURLToPath(url));
      const urlReader = {
         readURL: async (url: URL) => {
            const text = await textOf(url.href);
            if (text === undefined) throw new Error("There is no such file.");
            return text;
         },
      };
      const runtime = new Runtime({ urlReader, connections });
      for (const [file, text] of texts) {
         const url = pathToFileURL(file);
         const { materializer, cells } = file.endsWith(NOTEBOOK_FILE_SUFFIX)
            ? await notebookOf(runtime, new URL(".", url), file, text)
            : { materializer: runtime.loadModel(url) };
         const saved = await savedModelOf(
            materializer,
            {
               path: path.basename(file),
               compiledAt: { file, folder: FOLDER },
               text,
               styles: {},
               texts,
               connections,
               queriesLimited: false,
            },
            cells,
         ).catch((error: unknown) =>
            savedFailureOf(error, { texts, textOf, connections }),
         );
         const refused = path.basename(file).startsWith("refused");
         expect([text, "failed" in saved]).toEqual([text, refused]);
         saves.push(withSteadyNames(saved));
      }
   }
   return digest(["saved", withoutFolder(saves, FOLDER)]);
}

acceptBundledExperimentalDialects();

it("names what is installed, our patches, and what the fixed models are", async () => {
   expect(COMPILER_OUTPUT).toHaveLength(64);
   const { versions, patches, models, sqlFacts, sqlRules } = stated;
   expect(
      {
         versions: installedVersions(),
         patches: patchHashes(),
         models: await fixedSaves(),
         sqlFacts: sourceHashes(SQL_FACTS),
         sqlRules: sourceHashes(SQL_RULES),
      },
      WHAT_TO_DO,
   ).toEqual({ versions, patches, models, sqlFacts, sqlRules });
});

it("lists versions again after a change of what judges an author's SQL, and compiles no model", () => {
   const now = outputsOf(stated);
   expect(now.compilerOutput).toBe(COMPILER_OUTPUT);
   for (const file of SQL_RULES) {
      const other = outputsOf({
         ...stated,
         sqlRules: { ...stated.sqlRules, [file]: "another" },
      });
      expect(other.versionOutput).not.toBe(now.versionOutput);
      expect(other).toMatchObject({
         compilerOutput: now.compilerOutput,
         writtenOutput: now.writtenOutput,
      });
   }
});

it("plans versions again after a change of what is planned, and compiles no model", () => {
   const now = outputsOf(stated);
   const other = outputsOf({ ...stated, storedTables: "another" });
   expect(other.versionOutput).not.toBe(now.versionOutput);
   expect(other).toMatchObject({
      compilerOutput: now.compilerOutput,
      writtenOutput: now.writtenOutput,
   });
});

it("counts a row's models as good only where this release wrote them", () => {
   // 0.31.0 to 0.32.2 differ by more than their listings: a model file's key
   // is made another way since (`changes`). An earlier release's `listings`
   // goes into EARLIER_LISTINGS again once one differs by its listings alone.
   expect([...outputsOfGoodModels(stated)]).toEqual([VERSION_OUTPUT]);
   // Those releases were on Malloy 0.0.442, with its two patches, whatever
   // Malloy the file states now.
   const before = outputsOf({
      ...stated,
      versions: Object.fromEntries(
         Object.entries(stated.versions).map(([name, version]) => [
            name,
            MALLOY_RELEASED.has(name) ? "0.0.442" : version,
         ]),
      ) as typeof stated.versions,
      patches: {
         "@malloydata%2Fdb-duckdb@0.0.442.patch":
            "0e69e8e91bc9b434edfb88fa9a304ac994f6f688fdddafc7d80a443562eb0e19",
         "@malloydata%2Frender@0.0.442.patch":
            "86bedc0c27a5514784805c36414f05e9ecdce45a1c22b0d91754d60fde5faff4",
      } as unknown as typeof stated.patches,
      changes: stated.changes.slice(0, 1),
      planChanges: [],
      sqlRules: {
         ...stated.sqlRules,
         "duckdb/duckdb_introspection.ts":
            "a569130d6a640ce0cbef815b17ff25f9d7f8fd0b5bc1e964f8a399729d5a338f",
         "duckdb/duckdb_lockdown.ts":
            "f3124a4e73d8d821ed2529f542cec54c4575ceb2edc7c52e7203afbca84ab6ef",
      },
      listings:
         "38af39aed097b5b7a2786a7bdf439a3af282407123bb5bf9903892d51bfbe51b",
      storedTables:
         "bc3d8792f6fc0da08184b9742e679e985f477abbd386ac8299d2fd7c1027d071",
   });
   if (path.sep === "/") {
      // What 0.31.0 to 0.31.3 write in a binding's row.
      expect(before.versionOutput).toBe(
         "cd3ebfec9bc788e882061ea95e38fe5d69d3103ee49b60df6c7b8ae1ba3ce005",
      );
   }
   expect(outputsOfGoodModels(stated).has(before.versionOutput)).toBe(false);
   expect(before.compilerOutput).not.toBe(COMPILER_OUTPUT);
   for (const change of [
      { changes: [...stated.changes, "Another."] },
      { versions: { ...stated.versions, "@malloydata/malloy": "9.9.9" } },
      { storedTables: "other" },
   ]) {
      const good = outputsOfGoodModels({ ...stated, ...change });
      expect(good.has(VERSION_OUTPUT)).toBe(false);
   }
});
