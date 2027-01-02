// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A sum of BIGINTs, stored and served with every digit (#3575).
 *
 * Postgres stores the sum as `numeric`, and a build into DuckLake as
 * DECIMAL(38,0): both hold every digit, and Malloy reads both as a float. Each
 * was left out of the served copy, which took the whole source out of serving
 * where the model's own text reads the column.
 *
 * Built by the real production path (Environment, Package,
 * MaterializationService's build and bind), on a Postgres origin and on a
 * DuckLake one, for each thing that stores the sum: a source under each
 * fallback, a rollup, a stored view, a stored query, an inlined join_one and
 * an inlined join_many's pair table. Each query is answered live before the
 * build and from the table after it, and the two must be equal in value and in
 * type. The sums are 9007199254740993 (2^53 + 1), 12000000000000000002 (past
 * 2^63) and a negative one. Live on Postgres reads its rows through JSON and
 * so rounds past 2^53: there the stored answer must round the same way, and a
 * cast of the sum to a string, which no JSON rounds, shows that the table
 * holds every digit.
 *
 * A sum in an inlined join is served in DuckLake only. On Postgres the column is
 * left out and answers live, and a pair table, which leaves no column out, answers
 * live whole.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create and
 * drop databases on, with a password. The DuckLake catalog is in the same
 * database, and its files in the test's own folder.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { PostgresConnection } from "@malloydata/db-postgres";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import { mkdirSync } from "fs";
import * as path from "path";
import { unrecordedAudit } from "../../../src/service/governance/access_record";
import { Environment } from "../../../src/service/environment/environment";
import { parsePackageName } from "../../../src/service/core/identity";
import type { MaterializationService } from "../../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../../src/service/query/model_query_request";
import type {
   Materialization,
   ResourceRepository,
} from "../../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../../src/storage/duckdb/DuckDBConnection";
import { freshLoadPool } from "../../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { heldModel } from "../../../src/test_helpers/spec_environment";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../src/test_helpers/temp_storage";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";

setDefaultTimeout(600_000);

/** Each k's sum: 12000000000000000002, 9007199254740993 and -2. */
const EVENTS = `(1, 6000000000000000001), (1, 6000000000000000001),
   (2, 9007199254740992), (2, 1), (3, 5), (3, -7)`;
/** Two rows of one k, so a join fans its sum out, and one k no sum has. */
const FACTS = "(10, 1, 1), (11, 1, 2), (12, 2, 3), (13, 3, 4), (14, 9, 5)";

const ORIGINS = { pg: "Postgres", lake: "DuckLake" } as const;
type Origin = keyof typeof ORIGINS;

const SUM_TEXT: Record<Origin, { rounded: string[]; total: string }> = {
   pg: {
      rounded: ["12000000000000000000", "9007199254740992", "-2"],
      total: "12009007199254740000",
   },
   lake: {
      rounded: ["12000000000000000002", "9007199254740993", "-2"],
      total: "12009007199254740993",
   },
};

interface Shape {
   name: string;
   /** The path report's `servedBy` kind when a table answers. */
   servedBy: string;
   model: (table: (name: string) => string, tag: string) => string;
   queries: Record<string, string>;
   /** The queries that Postgres answers live. */
   liveOnPostgres?: readonly string[];
   /** A query whose `s`, by row, is the sums themselves. */
   sums?: string;
   /** A query whose one `s` is the sum of them. */
   total?: string;
   /** A query giving each sum as a string, `t`: no JSON number to round it. */
   text?: string;
}

const sourceShape = (fallback: "live" | "refuse"): Shape => ({
   name: `a source that an extension reads, fallback=${fallback}`,
   servedBy: "materialized",
   model: (
      table,
      tag,
   ) => `#(materialize) name="${tag}_src_${fallback}" freshness.window="1h" freshness.fallback="${fallback}"
source: totals is ${table("events")} -> {
  where: k < ${fallback === "live" ? 100 : 101}
  group_by: k
  aggregate: n is count(), s is v.sum()
}
source: reader is totals extend { measure: total is s.sum() }
`,
   queries: {
      sums: "run: totals -> { select: k, s; order_by: k }",
      text: "run: totals -> { select: k, t is s::string; order_by: k }",
      total: "run: reader -> { aggregate: s is total }",
      "a filter past 2^53":
         "run: totals -> { where: s > 9007199254740992; select: k, s; order_by: k }",
      "a max, a min and a product past 2^63":
         "run: totals -> { aggregate: a is s.max(), b is s.min(), c is s.max() * 1000 }",
      "a quotient": "run: totals -> { select: k, q is s / 3; order_by: k }",
      "no stored sum": "run: totals -> { aggregate: c is n.sum() }",
   },
   sums: "sums",
   text: "text",
   total: "total",
});

const SHAPES: Shape[] = [
   sourceShape("live"),
   sourceShape("refuse"),
   {
      name: "a rollup",
      servedBy: "rollup",
      model: (table, tag) => `source: ev is ${table("events")} extend {
  #(rollup) name="${tag}_rollup" grain=["k"]
  measure: total is v.sum()
}
`,
      queries: {
         "at its grain":
            "run: ev -> { group_by: k; aggregate: s is total; order_by: k }",
         "summed up": "run: ev -> { aggregate: s is total }",
      },
      sums: "at its grain",
      total: "summed up",
   },
   {
      name: "a stored view",
      servedBy: "view",
      model: (table, tag) => `source: ev is ${table("events")} extend {
  #(materialize) name="${tag}_view"
  view: by_k is { group_by: k; aggregate: s is v.sum(); order_by: k }
}
`,
      queries: { "the view": "run: ev -> by_k" },
      sums: "the view",
   },
   {
      name: "a stored query",
      servedBy: "query",
      model: (table, tag) => `#(materialize) name="${tag}_query"
query: by_k is ${table("events")} -> { group_by: k; aggregate: s is v.sum(); order_by: k }
`,
      queries: { "the query": "run: by_k" },
      sums: "the query",
   },
   {
      name: "an inlined join_one",
      servedBy: "materialized",
      model: (table, tag) => `source: sums is ${table("events")} -> {
  group_by: k
  aggregate: s is v.sum()
} extend { primary_key: k }
#(materialize) name="${tag}_inline" inline=["sums"]
source: facts is ${table("facts")} extend {
  primary_key: id
  join_one: sums with k
}
`,
      queries: {
         "one row per sum":
            "run: facts -> { where: id != 11 and id != 14; select: id, sums.s; order_by: id }",
         text: "run: facts -> { where: id != 11 and id != 14; select: id, t is sums.s::string; order_by: id }",
         "a row with no match":
            "run: facts -> { select: id, sums.s; order_by: id }",
         "a filter past 2^53":
            "run: facts -> { where: sums.s > 9007199254740992; aggregate: c is count() }",
         "the join's key": "run: facts -> { select: id, sums.k; order_by: id }",
         "no stored sum": "run: facts -> { select: id, amt; order_by: id }",
      },
      liveOnPostgres: [
         "the join's key",
         "one row per sum",
         "text",
         "a row with no match",
         "a filter past 2^53",
      ],
      sums: "one row per sum",
      text: "text",
   },
   {
      name: "a pair table (an inlined join_many)",
      servedBy: "materialized",
      model: (table, tag) => `source: sums is ${table("events")} -> {
  group_by: k
  aggregate: s is v.sum()
} extend { primary_key: k }
#(materialize) name="${tag}_pair" inline=["sums"]
source: facts is ${table("facts")} extend {
  primary_key: id
  join_many: sums on sums.k = k
}
`,
      queries: {
         "one row per sum":
            "run: facts -> { where: id != 11 and id != 14; group_by: id, sums.s; order_by: id }",
         text: "run: facts -> { where: id != 11 and id != 14; group_by: id, t is sums.s::string; order_by: id }",
         "a parent with no child":
            "run: facts -> { group_by: id, sums.s; order_by: id }",
         "a filter past 2^53":
            "run: facts -> { where: sums.s > 9007199254740992; group_by: id; order_by: id }",
      },
      liveOnPostgres: [
         "one row per sum",
         "text",
         "a parent with no child",
         "a filter past 2^53",
      ],
      sums: "one row per sum",
      text: "text",
   },
];

const ROUNDLESS = ["12000000000000000002", "9007199254740993", "-2"];

interface Answer {
   rows: Record<string, unknown>[];
   fields: { name: string; type: unknown }[];
   servedBy: string;
   servedFrom: string | null;
   why: string;
}
type Outcome = Answer | { error: string };

/** A value with its kind, every digit: a BigInt is never read as a number. */
const exact = (v: unknown) => `${typeof v}:${String(v)}`;
const exactRows = (rows: Answer["rows"]) =>
   rows.map((r) =>
      Object.fromEntries(Object.entries(r).map(([k, v]) => [k, exact(v)])),
   );

describe.skipIf(!POSTGRES_URL)("a stored sum of BIGINTs (#3575)", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const warehouse = `bigint_sums_${token}`;
   const fileOf = (origin: Origin, i: number) => `${origin}_${i}.malloy`;
   const live = new Map<string, Outcome>();
   const served = new Map<string, Outcome>();
   const keyOf = (origin: Origin, i: number, q: string) =>
      `${fileOf(origin, i)}|${q}`;
   let admin: PostgresConnection;
   let seed: PostgresConnection | undefined;
   let root: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment | undefined;
   let service: MaterializationService;
   let restore = () => {};
   let run: Materialization | undefined;
   let warnings: unknown;

   async function ask(file: string, malloy: string): Promise<Outcome> {
      const pkg = await env!.getPackage(parsePackageName(PKG), false);
      const model = await heldModel(pkg, file);
      if (!model) return { error: `${file} did not load` };
      const query = malloy.startsWith("run: by_k")
         ? { queryName: "by_k" }
         : { query: malloy };
      try {
         const result = await model.runQuery(
            unrecordedAudit(),
            query as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
         return {
            rows: result.compactResult as unknown as Answer["rows"],
            fields: (result.result?.schema?.fields ?? []).map((f) => ({
               name: f.name,
               type: (f as { type?: unknown }).type,
            })),
            servedBy: result.path?.servedBy?.kind ?? "live",
            servedFrom: result.servedFrom ?? null,
            why: (result.path?.considered ?? [])
               .map(
                  (c) => `${c.kind} ${c.reason ?? c.outcome} ${c.detail ?? ""}`,
               )
               .join("; "),
         };
      } catch (error) {
         return { error: error instanceof Error ? error.message : `${error}` };
      }
   }

   async function askAll(into: Map<string, Outcome>): Promise<void> {
      for (const origin of Object.keys(ORIGINS) as Origin[]) {
         for (const [i, shape] of SHAPES.entries()) {
            for (const [q, malloy] of Object.entries(shape.queries)) {
               into.set(
                  keyOf(origin, i, q),
                  await ask(fileOf(origin, i), malloy),
               );
            }
         }
      }
   }

   async function build(): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, PKG, {});
      const { runningAbortControllers: running } = service as unknown as {
         runningAbortControllers: Map<string, unknown>;
      };
      const deadline = Date.now() + 300_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status) &&
            !running.has(created.id)
         ) {
            return (await repo.getMaterializationById(created.id)) ?? m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 50));
      }
   }

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      ({ root, db, repo } = await openTempStorage("bigint-sums-", {
         id: ENV_ID,
         name: ENV,
      }));
      admin = new PostgresConnection({
         name: "admin",
         connectionString: POSTGRES_URL!,
      });
      await admin.runSQL(`CREATE DATABASE ${warehouse}`);
      const url = new URL(POSTGRES_URL!);
      const pg = {
         host: url.hostname,
         port: Number(url.port || 5432),
         userName: decodeURIComponent(url.username),
         password: decodeURIComponent(url.password),
      };
      seed = new PostgresConnection({
         name: "seed",
         connectionString: `${url.protocol}//${url.username}:${url.password}@${url.host}/${warehouse}`,
      });
      for (const sql of [
         "CREATE TABLE events (k int8, v int8)",
         `INSERT INTO events VALUES ${EVENTS}`,
         "CREATE TABLE facts (id int8, k int8, amt int4)",
         `INSERT INTO facts VALUES ${FACTS}`,
      ]) {
         await seed.runSQL(sql);
      }
      // A catalog made elsewhere: the connection names no storage and uses the
      // data path the catalog recorded. No row stays inlined in it, where a
      // 128-bit integer would keep the digits its Parquet loses.
      const data = path.join(root, "lake");
      mkdirSync(data, { recursive: true });
      const instance = await DuckDBInstance.create(":memory:");
      const session = await instance.connect();
      try {
         for (const sql of [
            "INSTALL ducklake",
            "LOAD ducklake",
            "INSTALL postgres",
            "LOAD postgres",
            `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} user=${pg.userName} password=${pg.password} dbname=${warehouse}' AS lake (DATA_PATH '${data}/', DATA_INLINING_ROW_LIMIT 0)`,
            "CALL lake.set_option('data_inlining_row_limit', 0)",
            "CREATE TABLE lake.events (k BIGINT, v BIGINT)",
            `INSERT INTO lake.events VALUES ${EVENTS}`,
            "CREATE TABLE lake.facts (id BIGINT, k BIGINT, amt INTEGER)",
            `INSERT INTO lake.facts VALUES ${FACTS}`,
            "DETACH lake",
         ]) {
            await session.run(sql);
         }
      } finally {
         session.closeSync();
         instance.closeSync();
      }
      const files: Record<string, string> = {};
      for (const [i, shape] of SHAPES.entries()) {
         files[fileOf("pg", i)] = shape.model(
            (t) => `pg.table('public.${t}')`,
            "pg",
         );
         files[fileOf("lake", i)] = shape.model(
            (t) => `lake.table('${t}')`,
            "lake",
         );
      }
      const envPath = path.join(root, "env");
      writePackageFiles(path.join(envPath, PKG), files, {
         manifest: { name: PKG, description: "stored sums of BIGINTs" },
      });
      const postgresConnection = { ...pg, databaseName: warehouse };
      env = await Environment.create(ENV, envPath, [
         { name: "pg", type: "postgres", postgresConnection } as never,
         {
            name: "lake",
            type: "ducklake",
            ducklakeConnection: {
               catalog: { postgresConnection },
               storage: {},
            },
         } as never,
      ]);
      await env.addPackage(PKG);
      service = serviceOverEnvironment(
         () => repo,
         () => env!,
      );
      await askAll(live);
      run = await build();
      await askAll(served);
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      warnings = pkg.getPackageMetadata().warnings ?? [];
   });

   afterAll(async () => {
      await seed?.close().catch(() => undefined);
      await env?.closeAllConnections().catch(() => undefined);
      if (db) await disposeTempStorage({ db, root });
      await admin
         ?.runSQL(`DROP DATABASE IF EXISTS ${warehouse} WITH (FORCE)`)
         .catch(() => undefined);
      await admin?.close().catch(() => undefined);
      restore();
      await freshLoadPool();
   });

   it("builds every table, and warns only of Postgres's pair table", () => {
      expect([run?.status, run?.error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      expect(
         (run?.manifest as { failures?: unknown } | undefined)?.failures ?? {},
      ).toEqual({});
      const notServed = (warnings as { code?: string }[])
         .filter((w) => w.code === "served-copy-not-served")
         .map((w) => /(?:pg|lake)_\d+\.malloy/.exec(JSON.stringify(w))?.[0]);
      expect(notServed).toEqual([fileOf("pg", SHAPES.length - 1)]);
   });

   it("stores each sum as the type this is about", () => {
      const types = new Map<string, Set<string>>();
      for (const e of Object.values(run?.manifest?.entries ?? {})) {
         const origin = e.physicalTableName?.includes("lake") ? "lake" : "pg";
         for (const c of e.nativeSchema ?? []) {
            if (!/^(numeric|decimal)/i.test(c.type ?? "")) continue;
            types.set(origin, (types.get(origin) ?? new Set()).add(c.type!));
         }
      }
      expect([...(types.get("pg") ?? [])]).toEqual(["numeric"]);
      expect([...(types.get("lake") ?? [])]).toEqual(["DECIMAL(38,0)"]);
   });

   for (const [origin, label] of Object.entries(ORIGINS) as [
      Origin,
      string,
   ][]) {
      for (const [i, shape] of SHAPES.entries()) {
         describe(`${label}: ${shape.name}`, () => {
            /** Live's answer: a `refuse` source's is its `live` twin's. */
            const liveOf = (q: string) => {
               const twin = shape.name.endsWith("fallback=refuse") ? i - 1 : i;
               return live.get(keyOf(origin, twin, q))!;
            };
            const both = (q: string) => {
               const l = liveOf(q);
               const s = served.get(keyOf(origin, i, q))!;
               if ("error" in l) throw new Error(`live: ${l.error}`);
               if ("error" in s) throw new Error(`served: ${s.error}`);
               return { l, s };
            };

            for (const q of Object.keys(shape.queries)) {
               const fromTable =
                  origin !== "pg" || !shape.liveOnPostgres?.includes(q);
               it(`${q}: ${fromTable ? "from its table" : "live"}, equal to live`, () => {
                  const { l, s } = both(q);
                  expect(l.servedBy).toBe("live");
                  expect(l.rows.length).toBeGreaterThan(0);
                  expect([s.servedBy, s.servedFrom, s.why]).toEqual([
                     fromTable ? shape.servedBy : "live",
                     fromTable ? "database" : null,
                     s.why,
                  ]);
                  // The reason names the warehouse's type, not the DOUBLE of
                  // the schema derived from it.
                  const isOfSum = q !== "the join's key";
                  if (
                     !fromTable &&
                     isOfSum &&
                     shape.name === "an inlined join_one"
                  ) {
                     expect(s.why).toContain("stored as numeric");
                  }
                  expect(exactRows(s.rows)).toEqual(exactRows(l.rows));
                  // The big integers' own type: any other number loses its
                  // subtype in a stored table (known limitation 12).
                  const bigints = (a: Answer) =>
                     a.fields
                        .filter((f) =>
                           JSON.stringify(f.type).includes('"bigint"'),
                        )
                        .map((f) => f.name);
                  expect(bigints(s)).toEqual(bigints(l));
               });
            }

            const column = (q: string, name: string) =>
               both(q).s.rows.map((r) => String(r[name]));
            if (shape.sums) {
               it("gives the sums live gives, past 2^53 and past 2^63", () => {
                  expect(column(shape.sums!, "s")).toEqual(
                     SUM_TEXT[origin].rounded,
                  );
               });
            }
            if (shape.total) {
               it("gives the sum of the stored sums", () => {
                  expect(column(shape.total!, "s")).toEqual([
                     SUM_TEXT[origin].total,
                  ]);
               });
            }
            if (shape.text) {
               it("holds every digit, as a string shows", () => {
                  expect(column(shape.text!, "t")).toEqual(ROUNDLESS);
               });
            }
         });
      }
   }
});
