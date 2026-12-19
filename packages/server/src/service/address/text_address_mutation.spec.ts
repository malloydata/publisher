// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Mutation guards on the text address (docs/addressing-design.md §3):
 *
 * - each text mutation that moves what a build computes (today's address,
 *   its SQL, under this Malloy) moves the text address: the declaration, an
 *   ancestor, an imported file, a `given:` default, an `import` rename, a
 *   `%{}` embed and a content key of the annotation (`inline=`);
 * - a respelling the build does not see moves neither: a comment, a note
 *   that defines no content, and `#@ persist` against `#(materialize)`;
 * - each Connection field, by the OpenAPI schema, moves the stored identity
 *   when it is `identity` or `session`, and leaves it when it is
 *   `principal`, `cost`, `metadata` or `secret`.
 */

import { afterEach, describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import type { components } from "../../api";
import { compilePackageBuildPlan } from "../materialization/plan/build_plan_compile";
import {
   ROWS,
   textAddressesIn,
   textAddressPackages,
} from "../../test_helpers/text_address_packages";
import {
   CONNECTION_CLASSES,
   type ClassTable,
   type FieldClass,
   isFieldClass,
   TYPE_CONFIG_FIELD,
} from "./connection_classes";
import { storedIdentity, UnknownConnectionKeys } from "./stored_identity";

type ApiConnection = components["schemas"]["Connection"];

const packages = textAddressPackages();
afterEach(async () => {
   await packages.cleanup();
});

/** Today's address and the text address of the table of source `name`. */
async function addresses(
   files: Record<string, string>,
   name = "stored",
): Promise<{ today: string; text: string }> {
   const compiled = await compilePackageBuildPlan(await packages.create(files));
   const id = Object.keys(compiled.tables).find(
      (k) => compiled.tables[k].source.name === name,
   );
   if (!id) throw new Error(`no table for ${name}`);
   const today = compiled.addresses?.[id];
   if (typeof today !== "string") throw new Error(`${name} has no address`);
   return { today, text: textAddressesIn(compiled)[name] };
}

const BASE = `source: base is ${ROWS} extend { dimension: doubled is amount * 2 }`;

const MUTATIONS: Record<
   string,
   [Record<string, string>, Record<string, string>]
> = {
   declaration: [
      {
         "m.malloy": `${BASE}\n#(materialize)\nsource: stored is base -> { group_by: doubled; aggregate: n is count() }`,
      },
      {
         "m.malloy": `${BASE}\n#(materialize)\nsource: stored is base -> { group_by: doubled; aggregate: n is amount.sum() }`,
      },
   ],
   ancestor: [
      {
         "m.malloy": `${BASE}\n#(materialize)\nsource: stored is base -> { group_by: doubled }`,
      },
      {
         "m.malloy": `${BASE.replace("amount * 2", "amount * 3")}\n#(materialize)\nsource: stored is base -> { group_by: doubled }`,
      },
   ],
   "imported file": [
      {
         "b.malloy": BASE,
         "m.malloy": `import "b.malloy"\n#(materialize)\nsource: stored is base -> { group_by: doubled }`,
      },
      {
         "b.malloy": BASE.replace("amount * 2", "amount * 5"),
         "m.malloy": `import "b.malloy"\n#(materialize)\nsource: stored is base -> { group_by: doubled }`,
      },
   ],
   "given default": [
      {
         "m.malloy": `##! experimental.givens\ngiven: K :: number is 2\nsource: base is ${ROWS} extend { dimension: k is amount * $K }\n#(materialize)\nsource: stored is base -> { group_by: k }`,
      },
      {
         "m.malloy": `##! experimental.givens\ngiven: K :: number is 3\nsource: base is ${ROWS} extend { dimension: k is amount * $K }\n#(materialize)\nsource: stored is base -> { group_by: k }`,
      },
   ],
   "import rename": [
      {
         "b.malloy": `${BASE}\nsource: other is ${ROWS} extend { dimension: doubled is amount * 7 }`,
         "m.malloy": `import { src is base } from "b.malloy"\n#(materialize)\nsource: stored is src -> { group_by: doubled }`,
      },
      {
         "b.malloy": `${BASE}\nsource: other is ${ROWS} extend { dimension: doubled is amount * 7 }`,
         "m.malloy": `import { src is other } from "b.malloy"\n#(materialize)\nsource: stored is src -> { group_by: doubled }`,
      },
   ],
   "%{} embed": [
      {
         "m.malloy": `${BASE}\n#(materialize)\nsource: stored is duckdb.sql("""SELECT * FROM %{ base -> { group_by: doubled } }""")`,
      },
      {
         "m.malloy": `${BASE}\n#(materialize)\nsource: stored is duckdb.sql("""SELECT * FROM %{ base -> { group_by: amount } }""")`,
      },
   ],
   "inline=": [
      {
         "m.malloy": `source: dim is duckdb.sql("SELECT 'A' AS category, 5 AS more")\n#(materialize)\nsource: stored is ${ROWS} extend { join_one: dim on category = dim.category }`,
      },
      {
         "m.malloy": `source: dim is duckdb.sql("SELECT 'A' AS category, 5 AS more")\n#(materialize) inline=["dim"]\nsource: stored is ${ROWS} extend { join_one: dim on category = dim.category }`,
      },
   ],
};

describe("a text mutation that moves what a build computes moves the text address", () => {
   for (const [name, [before, after]] of Object.entries(MUTATIONS)) {
      it(name, async () => {
         const one = await addresses(before);
         const two = await addresses(after);
         // A mutation of the text a build computes from.
         expect(two.today).not.toBe(one.today);
         expect(two.text).not.toBe(one.text);
      });
   }
});

describe("an upstream column the build reads moves the text address", () => {
   // The model's text never changes: only the data's types do.
   const TABLE = `#(materialize)\nsource: stored is duckdb.table('data/o.csv') -> { group_by: id }`;
   const SQL = `#(materialize)\nsource: stored is duckdb.sql("""SELECT * FROM 'data/o.csv'""") -> { group_by: id }`;
   const text = async (model: string, csv: string, name?: string) =>
      (await addresses({ "m.malloy": model, "data/o.csv": csv }, name)).text;

   it("a column a table read reads, retyped", async () => {
      expect(await text(TABLE, "id,note\n1,a\n")).not.toBe(
         await text(TABLE, "id,note\nx,a\n"),
      );
   });

   it("not a column beside the ones a query-shaped read reads", async () => {
      // The build reads `id` alone of a query's input; its table source's
      // every column is stored, so the column beside is one the query's
      // own read set leaves out.
      const query = `source: o is duckdb.table('data/o.csv')\n#(materialize)\nsource: stored is o -> { group_by: id }`;
      expect(await text(query, "id,note\n1,a\n")).toBe(
         await text(query, "id,note\n1,2\n"),
      );
   });

   it("a .sql() read's output, retyped", async () => {
      expect(await text(SQL, "id\n1\n")).not.toBe(await text(SQL, "id\nx\n"));
   });

   it("a named query's .sql() input's output, retyped", async () => {
      // The query names its input rather than embedding it.
      const query = `source: raw is duckdb.sql("""SELECT * FROM 'data/o.csv'""")\n#(materialize)\nquery: stored is raw -> { group_by: id }`;
      expect(await text(query, "id\n1\n", "stored__query")).not.toBe(
         await text(query, "id\nx\n", "stored__query"),
      );
   });
});

describe("a respelling the build does not see moves nothing", () => {
   const stored = (note: string) => ({
      "m.malloy": `##! experimental.persistence\n${BASE}\n${note}\nsource: stored is base -> { group_by: doubled }`,
   });

   it("#@ persist and #(materialize)", async () => {
      const persist = await addresses(stored("#@ persist"));
      const materialize = await addresses(stored("#(materialize)"));
      expect(materialize.text).toBe(persist.text);
   });

   it("a comment, a doc note and a freshness window", async () => {
      const plain = await addresses(stored("#(materialize)"));
      const noted = await addresses({
         "m.malloy": `// a comment\n${stored('#(materialize) freshness.window="1h"\n#(doc) "stored"')["m.malloy"]}`,
      });
      expect(noted.text).toBe(plain.text);
   });
});

// ---------------------------------------------------------------------------
// Connection fields, by class.
// ---------------------------------------------------------------------------

type Schema = {
   $ref?: string;
   type?: string | string[];
   items?: Schema;
   properties?: Record<string, Schema>;
   enum?: unknown[];
};

const schemas = parse(
   readFileSync(
      resolve(import.meta.dir, "../../../../../api-doc.yaml"),
      "utf8",
   ),
).components.schemas as Record<string, Schema>;

const deref = (s: Schema): Schema =>
   s.$ref ? schemas[s.$ref.split("/").pop() as string] : s;

/** One configuration per type with an identity of its own, every sub-object set. */
function base(type: string): ApiConnection {
   const pg = { host: "db", port: 5433, databaseName: "d", userName: "u" };
   const sub: Record<string, unknown> = {
      postgres: pg,
      bigquery: { defaultProjectId: "p", billingProjectId: "b" },
      snowflake: { account: "acct", database: "D", schema: "S" },
      trino: { server: "https://trino", catalog: "c", schema: "s" },
      databricks: { host: "adb", defaultCatalog: "c", defaultSchema: "s" },
      mysql: { host: "m", database: "d" },
      sqlserver: { server: "s", database: "d" },
      duckdb: {
         attachedDatabases: [
            {
               name: "a",
               type: "postgres",
               postgresConnection: pg,
               bigqueryConnection: { defaultProjectId: "p" },
               snowflakeConnection: { account: "acct" },
               gcsConnection: { keyId: "k" },
               s3Connection: { region: "r" },
               azureConnection: { accountName: "acct" },
            },
         ],
      },
      motherduck: { database: "d" },
      ducklake: {
         storage: { bucketUrl: "s3://b/x" },
         catalog: { postgresConnection: pg, metadataSchema: "m" },
      },
      publisher: {
         connectionUri:
            "https://r.example.com/api/v0/environments/e/connections/c",
      },
   };
   return {
      name: "c",
      type: type as ApiConnection["type"],
      [TYPE_CONFIG_FIELD[type as keyof typeof TYPE_CONFIG_FIELD]]: sub[type],
   } as ApiConnection;
}

/** A value for the field at `path` unlike `was`, of its schema's type. */
function mutated(path: string, schema: Schema, was: unknown): unknown {
   const key = path.split(".").pop()!.replace(/\[\]$/, "");
   if (key === "connectionString")
      return "postgresql://other:5555/other?search_path=x";
   if (/Url$|Uri$|^endpoint$|^server$/.test(key)) {
      return "https://other.example.com:9443/x/environments/e2/connections/c2";
   }
   const type = Array.isArray(schema.type) ? schema.type[0] : schema.type;
   if (schema.enum) return schema.enum.find((v) => v !== was) ?? "other";
   if (type === "integer" || type === "number") return 4242;
   if (type === "boolean") return !(was === true);
   if (type === "array") return ["other"];
   if (type === "object") return { other: 1 };
   return `other-${key}`;
}

/** Set `value` at `path` (an array's elements as `[]`, its first one). */
function setAt(config: unknown, path: string, value: unknown): void {
   const parts = path.split(".");
   let at = config as Record<string, unknown>;
   for (const [i, part] of parts.entries()) {
      const isArray = part.endsWith("[]");
      const key = part.replace(/\[\]$/, "");
      if (i === parts.length - 1) {
         at[key] = value;
         return;
      }
      if (isArray) {
         const list = (at[key] ??= [{}]) as Record<string, unknown>[];
         at = list[0];
      } else {
         at = (at[key] ??= {}) as Record<string, unknown>;
      }
   }
}

function getAt(config: unknown, path: string): unknown {
   let at: unknown = config;
   for (const part of path.split(".")) {
      const key = part.replace(/\[\]$/, "");
      at = (at as Record<string, unknown> | undefined)?.[key];
      if (part.endsWith("[]")) at = (at as unknown[] | undefined)?.[0];
   }
   return at;
}

/** Each leaf of `table` under `prefix`, with its class and schema. */
function leaves(
   table: ClassTable,
   schema: Schema,
   prefix: string,
): { path: string; cls: FieldClass; schema: Schema }[] {
   const out: { path: string; cls: FieldClass; schema: Schema }[] = [];
   const props = deref(schema).properties ?? {};
   for (const [key, field] of Object.entries(table)) {
      const at = prefix ? `${prefix}.${key}` : key;
      const sub = props[key] ?? {};
      if (isFieldClass(field))
         out.push({ path: at, cls: field, schema: deref(sub) });
      else if (Array.isArray(field)) {
         out.push(...leaves(field[0], deref(sub).items ?? {}, `${at}[]`));
      } else {
         out.push(...leaves(field as ClassTable, sub, at));
      }
   }
   return out;
}

/**
 * Fields whose mutation answers otherwise than their class, each with why:
 * the D3 rule, which a class alone does not say. A key `<type> <path>`
 * holds for that type alone.
 */
const D3: Record<string, string> = {
   "duckdbConnection.setupSQL":
      "a DuckDB connection with setupSQL has no identity of its own: it takes the driver's digest",
   "databricksConnection.setupSQL":
      "a Databricks connection with setupSQL has no identity of its own: it takes the driver's digest",
   "motherduckConnection.database":
      "a MotherDuck connection always takes the driver's digest: its organization is its token's",
   "motherduck managed":
      "a MotherDuck connection always takes the driver's digest: its organization is its token's",
};

describe("each Connection field moves the stored identity by its class", () => {
   const identity = (config: ApiConnection) =>
      storedIdentity(config, {
         driverDigest: () => "driver-digest",
         unknownKeys: new UnknownConnectionKeys(() => {}),
      });

   for (const type of Object.keys(TYPE_CONFIG_FIELD)) {
      it(type, () => {
         const own = TYPE_CONFIG_FIELD[type as keyof typeof TYPE_CONFIG_FIELD];
         const table: ClassTable = Object.fromEntries(
            Object.entries(CONNECTION_CLASSES).filter(
               ([key]) =>
                  key === own ||
                  key === "type" ||
                  !(Object.values(TYPE_CONFIG_FIELD) as string[]).includes(key),
            ),
         );
         const wrong: string[] = [];
         for (const leaf of leaves(table, schemas.Connection, "")) {
            if (leaf.path === "type") continue;
            const config = structuredClone(base(type));
            const before = identity(config);
            setAt(
               config,
               leaf.path,
               mutated(leaf.path, leaf.schema, getAt(config, leaf.path)),
            );
            const moved = identity(config) !== before;
            const hashed = leaf.cls === "identity" || leaf.cls === "session";
            const d3 = D3[leaf.path] ?? D3[`${type} ${leaf.path}`];
            const expected = d3 !== undefined ? !hashed : hashed;
            if (moved !== expected) {
               wrong.push(
                  `${leaf.path} (${leaf.cls}): ${moved ? "moved" : "did not move"}`,
               );
            }
         }
         expect(wrong).toEqual([]);
      });
   }
});
