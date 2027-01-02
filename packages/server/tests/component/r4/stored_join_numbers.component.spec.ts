// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The numbers of an inlined join, read from a stored table on Postgres.
 *
 * Each query is asked live, before the build, and again after it. The answers must be
 * equal, and the spec says which of them the table gives. Two keys are 9007199254740992
 * (2^53) and the next one, two are near 6 * 10^18, two decimals have 20 digits, and one
 * row of `facts` matches no account.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create and
 * drop databases on.
 */

import { PostgresConnection } from "@malloydata/db-postgres";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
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

const KEY = "9007199254740993";
const DECIMAL = "1234567890123456.0001";

const TABLES = [
   "CREATE DOMAIN wide_id AS numeric(30,0)",
   "CREATE DOMAIN rate AS real",
   `CREATE TABLE accounts (k int primary key, big int8, wide numeric(30,0), dec numeric(20,4),
      short numeric(9,0), small int, r real, f float8, name text)`,
   `INSERT INTO accounts VALUES
      (1, 9007199254740992, 9007199254740992, 1234567890123456.0002, 1, 1, 0.1, 0.1, 'A'),
      (2, 9007199254740993, 9007199254740993, 1234567890123456.0001, 2, 2, 1.5, 1.5, 'B'),
      (3, 5, 5, 10.25, 3, 3, 0.1, 0.1, 'C'),
      (4, 6000000000000000001, 6000000000000000001, 4, 4, 4, 4, 4, 'D'),
      (5, 6000000000000000002, 6000000000000000002, 5, 5, 5, 5, 5, 'E')`,
   "CREATE TABLE typed (k int primary key, big int8, wide wide_id, r rate, name text)",
   "INSERT INTO typed SELECT k, big, wide, r, name FROM accounts",
   "CREATE TABLE facts (id int primary key, k int)",
   "INSERT INTO facts SELECT i, 1 + (i - 1) % 5 FROM generate_series(1, 10) i",
   "INSERT INTO facts VALUES (11, 99)",
   "CREATE TABLE grants (big int8 primary key, who text)",
   "INSERT INTO grants SELECT big, lower(name) FROM accounts",
   "CREATE TABLE items (item int8 primary key, id int, qty int)",
   "INSERT INTO items VALUES (9007199254740992, 1, 2), (9007199254740993, 1, 3), (5, 2, 7)",
   "CREATE TABLE tags (tag int8 primary key, item int8, label text, amt numeric(10,2), cost float8)",
   `INSERT INTO tags VALUES (9007199254740992, 9007199254740992, 'x', 0.10, 0.10),
      (9007199254740993, 9007199254740992, 'y', 0.20, 0.20), (7, 9007199254740993, 'x', 19.99, 19.99)`,
];

const ACCOUNTS = `source: acc is pg.table('public.accounts') extend {
  primary_key: k
  dimension: less is big - 1
}
`;
const GIVENS = `##! experimental { givens access_modifiers }
given:
  TID :: number
  IDS :: number[]
  #(secure)
  MINE :: number
`;

/** `facts`, stored with its account inlined under `rule`, its name by `tag`. */
const stored = (tag: string, { rule = "", own = "" } = {}) =>
   `${ACCOUNTS}${rule}#(materialize) name="${tag}" inline=["acc"] freshness.window="1h" freshness.fallback="live"
source: s is pg.table('public.facts') extend {
  primary_key: id
  join_one: acc with k
  ${own}
}
`;

interface Shape {
   name: string;
   model: (tag: string) => string;
   givens?: Record<string, unknown>;
   /** Each answered from the table. */
   fromTable?: Record<string, string>;
   /** Each answered live. */
   live?: Record<string, string>;
   /** The ids of every answer, of a source that answers 409 until its table is built. */
   ids?: number[];
}

const IDS = "run: s -> { select: id; order_by: id }";
const where = (condition: string) =>
   `run: s -> { where: ${condition}; select: id; order_by: id }`;

const ruled = (field: string, value: string, fromTable = false): Shape => ({
   name: `a rule on ${field} = ${value}`,
   model: (tag) =>
      GIVENS + stored(tag, { rule: `#(access_filter) ${field} = $TID\n` }),
   givens: { TID: value },
   [fromTable ? "fromTable" : "live"]: { rows: IDS },
});

const secured = (
   place: string,
   {
      own = "",
      after = "",
      query = "run: top -> { select: id; order_by: id }",
      fromTable = false,
   },
): Shape => ({
   name: `a secure given ${place}`,
   model: (tag) => GIVENS + stored(tag, { own }) + after,
   givens: { MINE: fromTable ? "3" : KEY },
   [fromTable ? "fromTable" : "live"]: { rows: query },
});

const refusing = (text: string) =>
   text.replace('fallback="live"', 'fallback="refuse"');

/** {@link stored} over a table whose numbers are of domains. */
const typed = (text: string) => text.replace("accounts", "typed");

/** A second stored source, with a column `flag`. */
const FLAGS = (tag: string) =>
   `#(materialize) name="${tag}_flags" freshness.window="1h" freshness.fallback="live"
source: u is pg.table('public.items') extend { primary_key: item dimension: flag is qty > 0 }
`;
const EMBEDDED = `run: s -> { where: acc.big = ${KEY}; select: id }`.slice(5);

const SHAPES: Shape[] = [
   {
      name: "a rule on a number of a domain",
      model: (tag) =>
         GIVENS +
         typed(stored(tag, { rule: "#(access_filter) acc.wide = $TID\n" })),
      givens: { TID: KEY },
      live: { rows: IDS },
   },
   {
      name: "a secure given on a number of a domain",
      model: (tag) =>
         GIVENS +
         typed(stored(tag)) +
         "source: top is s extend { where: acc.wide = $MINE }\n",
      givens: { MINE: KEY },
      live: { rows: "run: top -> { select: id; order_by: id }" },
   },
   {
      name: "filters on numbers of domains",
      model: (tag) => typed(stored(tag)),
      live: {
         "over a numeric": where(`acc.wide = ${KEY}`),
         "over a real": where("acc.r = 0.1"),
      },
      fromTable: { "a string beside them": where("acc.name = 'B'") },
   },
   {
      name: "a field named as another stored source's column",
      model: (tag) =>
         GIVENS +
         stored(tag, { own: "dimension: flag is acc.big = $MINE" }) +
         FLAGS(tag) +
         `source: both is s extend { join_one: u on u.id = id }
source: ruled is both extend { where: flag }
`,
      givens: { MINE: KEY },
      live: {
         "a source's where:":
            "run: ruled -> { select: id, f is u.flag; order_by: id }",
         "a filter":
            "run: both -> { where: flag; select: id, f is u.flag; order_by: id }",
      },
   },
   {
      name: "a text of SQL that embeds a query",
      model: (tag) => `${stored(tag)}
source: e is pg.sql("""SELECT id FROM (%{ ${EMBEDDED} }) q""")
source: twice is pg.sql("""SELECT id FROM (%{ e -> { select: id } }) q""")
source: over is pg.table('public.facts') extend { join_one: e on e.id = id }
source: counted is pg.sql("""SELECT count(*) AS n FROM (%{ s -> { group_by: acc.big } }) q""")
`,
      live: {
         filter: "run: e -> { select: id; order_by: id }",
         "a filter, twice": "run: twice -> { select: id; order_by: id }",
         "a filter, joined":
            "run: over -> { where: e.id is not null; select: id; order_by: id }",
         "a group": "run: counted -> { select: n }",
      },
   },
   {
      name: "a source that refuses, and a filter",
      model: (tag) => refusing(stored(tag)),
      live: { rows: where(`acc.big = ${KEY}`) },
      fromTable: { "by name": where("acc.name = 'B'") },
      ids: [2, 7],
   },
   {
      name: "a source that refuses, and a rule",
      model: (tag) =>
         GIVENS +
         refusing(stored(tag, { rule: "#(access_filter) acc.big = $TID\n" })),
      givens: { TID: KEY },
      live: { rows: IDS },
      ids: [2, 7],
   },
   ruled("acc.big", KEY),
   ruled("acc.wide", KEY),
   ruled("acc.dec", DECIMAL),
   ruled("acc.dec", "10.25"),
   ruled("acc.r", "0.1"),
   ruled("acc.less", "9007199254740992"),
   ruled("acc.small", "3", true),
   ruled("acc.short", "3", true),
   ruled("acc.f", "0.1", true),
   {
      name: "a rule that takes a list",
      model: (tag) =>
         GIVENS + stored(tag, { rule: "#(access_filter) acc.big in $IDS\n" }),
      givens: { IDS: [KEY] },
      live: { rows: IDS },
   },
   {
      name: "a rule on a dimension of the source itself",
      model: (tag) =>
         GIVENS +
         stored(tag, {
            rule: "#(access_filter) own = $TID\n",
            own: "dimension: own is acc.big",
         }),
      givens: { TID: KEY },
      fromTable: { rows: IDS },
   },
   secured("in an extension", {
      after: "source: top is s extend { where: acc.big = $MINE }\n",
   }),
   secured("on a small number in an extension", {
      after: "source: top is s extend { where: acc.small = $MINE }\n",
      fromTable: true,
   }),
   secured("in a view", {
      own: "view: mine is { where: acc.big = $MINE; select: id; order_by: id }",
      query: "run: s -> mine",
   }),
   secured("in a dimension", {
      after: `source: top is s extend {
  dimension: seen is pick acc.name when acc.big = $MINE else 'hidden'
}
`,
      query: "run: top -> { select: id, seen; order_by: id }",
   }),
   secured("in a source that joins it", {
      after: `source: top is pg.table('public.facts') extend {
  primary_key: id
  join_one: s on s.id = id
  where: s.acc.big = $MINE
}
`,
   }),
   secured("in a redefined field", {
      own: "dimension: own is acc.small",
      after: `source: top is s include { *; except: own } extend {
  dimension: own is acc.big
  where: own = $MINE
}
`,
   }),
   {
      name: "a filter of the caller's",
      model: (tag) => stored(tag),
      live: {
         "=": where(`acc.big = ${KEY}`),
         ">": where("acc.big > 9007199254740992"),
         "on a numeric": where(`acc.wide = ${KEY}`),
         "on a decimal": where(`acc.dec = ${DECIMAL}`),
         "on a real": where("acc.r = 0.1"),
         "on a sum with it": where(`acc.big + 1 = 9007199254740994`),
         "of a measure": `run: s -> { aggregate: n is count() { where: acc.big = ${KEY} } }`,
         "after the aggregation": `run: s -> { group_by: acc.name; aggregate: m is max(acc.big); having: m = ${KEY} }`,
         "in a nest": `run: s -> { aggregate: n is count(); nest: z is { where: acc.big = ${KEY}; group_by: id; order_by: id } }`,
         "in a second stage": `run: s -> { select: id, t is acc.big } -> { where: t = ${KEY}; select: id; order_by: id }`,
      },
      fromTable: {
         "on an int": where("acc.small = 3"),
         "on a short numeric": where("acc.short = 3"),
         "on a float8": where("acc.f = 0.1"),
         "on a string": where("acc.name = 'B'"),
         "on a column of its own": where("k = 2"),
      },
   },
   {
      name: "a filter on a rollup's joined grain",
      model: (tag) => `${ACCOUNTS}source: s is pg.table('public.facts') extend {
  primary_key: id
  join_one: acc with k
  #(rollup) name="${tag}" grain=["acc.big", "acc.small"]
  measure: n is count()
}
`,
      live: { big: `run: s -> { where: acc.big = ${KEY}; aggregate: n }` },
      fromTable: {
         small: "run: s -> { where: acc.small = 3; aggregate: n }",
      },
   },
   {
      name: "a source that refuses, and a number that the caller reads",
      model: (tag) => refusing(stored(tag)),
      live: {
         rows: "run: s -> { where: acc.name = 'B'; group_by: id, acc.big } -> { select: id; order_by: id }",
      },
      ids: [2, 7],
   },
   {
      name: "a number that the caller reads",
      model: (tag) => stored(tag, { own: "dimension: own is acc.big" }),
      live: {
         "a bigint":
            "run: s -> { select: id, v is acc.big::string; order_by: id }",
         "a numeric":
            "run: s -> { select: id, v is acc.wide::string; order_by: id }",
         "a decimal":
            "run: s -> { select: id, v is acc.dec::string; order_by: id }",
         "a real": "run: s -> { select: id, v is acc.r; order_by: id }",
         "a group":
            "run: s -> { group_by: v is acc.big::string; aggregate: n is count(); order_by: v }",
         "a distinct count": "run: s -> { aggregate: n is count(acc.big) }",
      },
      fromTable: {
         "an int": "run: s -> { select: id, acc.small; order_by: id }",
         "a short numeric": "run: s -> { select: id, acc.short; order_by: id }",
         "a float8": "run: s -> { select: id, acc.f; order_by: id }",
         "a string": "run: s -> { select: id, acc.name; order_by: id }",
         "a dimension of the source itself":
            "run: s -> { select: id, v is own::string; order_by: id }",
      },
   },
   {
      name: "a pair table of two hops",
      model: (
         tag,
      ) => `source: tag is pg.table('public.tags') extend { primary_key: tag }
source: item is pg.table('public.items') extend {
  primary_key: item
  join_many: tag on tag.item = item
}
#(materialize) name="${tag}" inline=["item.tag"] freshness.window="1h" freshness.fallback="live"
source: s is pg.table('public.facts') extend {
  primary_key: id
  join_many: item on item.id = id
}
`,
      live: {
         "the first hop's key":
            "run: s -> { group_by: id, v is item.item::string; order_by: id, v }",
         "the second hop's key":
            "run: s -> { group_by: id, v is item.tag.tag::string; order_by: id, v }",
         "a sum of a decimal":
            "run: s -> { group_by: id; aggregate: v is item.tag.amt.sum(); order_by: id }",
         "a filter on it": `run: s -> { where: item.item = ${KEY}; group_by: id; order_by: id }`,
      },
      fromTable: {
         "a sum of a float8":
            "run: s -> { group_by: id; aggregate: v is item.tag.cost.sum(); order_by: id }",
         "an int of the first hop":
            "run: s -> { group_by: id, item.qty; order_by: id, qty }",
      },
   },
   {
      name: "a rollup whose grain is joined",
      model: (tag) => `${ACCOUNTS}source: s is pg.table('public.facts') extend {
  primary_key: id
  join_one: acc with k
  dimension: own is acc.wide
  #(rollup) name="${tag}" grain=["acc.big", "acc.name", "own"]
  measure: n is count()
}
`,
      live: {
         "by the path":
            "run: s -> { group_by: v is acc.big::string; aggregate: n; order_by: v }",
         "by the path of its dimension":
            "run: s -> { group_by: v is acc.wide::string; aggregate: n; order_by: v }",
      },
      fromTable: {
         "by its dimension":
            "run: s -> { group_by: v is own::string; aggregate: n; order_by: v }",
         "by a string":
            "run: s -> { group_by: acc.name; aggregate: n; order_by: name }",
         "by nothing": "run: s -> { aggregate: n }",
      },
   },
];

interface Answer {
   rows: unknown;
   from: string;
   why: string;
}

describe.skipIf(!POSTGRES_URL)("the numbers of an inlined join", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const warehouse = `join_numbers_${token}`;
   const live = new Map<string, Answer>();
   const built = new Map<string, Answer>();
   let admin: PostgresConnection;
   let root: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment | undefined;
   let service: MaterializationService;
   let restore = () => {};
   let run: Materialization | undefined;

   async function askAll(into: Map<string, Answer>): Promise<void> {
      const pkg = await env!.getPackage(parsePackageName(PKG), false);
      for (const [i, { givens, ids, ...shape }] of SHAPES.entries()) {
         const model = await heldModel(pkg, `m${i}.malloy`);
         const queries = { ...shape.live, ...shape.fromTable };
         for (const [name, query] of Object.entries(queries)) {
            const asked = model!.runQuery(
               unrecordedAudit(),
               { query, givens } as never,
               QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
            );
            if (ids && into === live) {
               const refused = await asked.then(
                  () => undefined,
                  (error: unknown) => String(error),
               );
               expect(refused).toContain("refuse");
               const rows = ids.map((id) => ({ id }));
               into.set(`${i}|${name}`, { rows, from: "live", why: "" });
               continue;
            }
            const result = await asked;
            into.set(`${i}|${name}`, {
               rows: result.compactResult,
               from: result.servedFrom ?? "live",
               why: JSON.stringify(result.path?.considered ?? []),
            });
         }
      }
   }

   async function build(): Promise<Materialization> {
      const { id } = await service.createMaterialization(ENV, PKG, {});
      const { runningAbortControllers: running } = service as unknown as {
         runningAbortControllers: Map<string, unknown>;
      };
      for (const end = Date.now() + 300_000; Date.now() < end; ) {
         const m = await repo.getMaterializationById(id);
         const isOver = ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
            m?.status ?? "",
         );
         if (isOver && !running.has(id)) return m!;
         await new Promise((resolve) => setTimeout(resolve, 50));
      }
      throw new Error("the run never settled");
   }

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      ({ root, db, repo } = await openTempStorage("join-numbers-", {
         id: ENV_ID,
         name: ENV,
      }));
      admin = new PostgresConnection({
         name: "admin",
         connectionString: POSTGRES_URL!,
      });
      await admin.runSQL(`CREATE DATABASE ${warehouse}`);
      const url = new URL(POSTGRES_URL!);
      url.pathname = `/${warehouse}`;
      const seed = new PostgresConnection({
         name: "seed",
         connectionString: url.href,
      });
      for (const sql of TABLES) await seed.runSQL(sql);
      await seed.close();
      const envPath = path.join(root, "env");
      writePackageFiles(
         path.join(envPath, PKG),
         Object.fromEntries(
            SHAPES.map(({ model }, i) => [`m${i}.malloy`, model(`t${i}`)]),
         ),
         { manifest: { name: PKG, description: "numbers of inlined joins" } },
      );
      const postgresConnection = {
         host: url.hostname,
         port: Number(url.port || 5432),
         userName: decodeURIComponent(url.username),
         password: decodeURIComponent(url.password),
         databaseName: warehouse,
      };
      env = await Environment.create(ENV, envPath, [
         { name: "pg", type: "postgres", postgresConnection } as never,
      ]);
      await env.addPackage(PKG);
      service = serviceOverEnvironment(
         () => repo,
         () => env!,
      );
      await askAll(live);
      run = await build();
      await askAll(built);
   });

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      if (db) await disposeTempStorage({ db, root });
      await admin
         ?.runSQL(`DROP DATABASE IF EXISTS ${warehouse} WITH (FORCE)`)
         .catch(() => undefined);
      await admin?.close().catch(() => undefined);
      restore();
      await freshLoadPool();
   });

   it("builds every table", () => {
      expect([run?.status, run?.error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
   });

   it("answersInexactLive: a joined bigint is read live, a smaller number from the table", () => {
      const i = SHAPES.findIndex(
         ({ name }) => name === "a number that the caller reads",
      );
      const from = (q: string) => built.get(`${i}|${q}`)?.from;
      expect([from("a bigint"), from("an int")]).toEqual(["live", "database"]);
   });

   it("says that a sum of a joined decimal is live for the number it reads", () => {
      const i = SHAPES.findIndex(({ name }) => name.startsWith("a pair table"));
      expect(built.get(`${i}|a sum of a decimal`)?.why).toContain(
         "MISSING_FIELD",
      );
   });

   for (const [i, shape] of SHAPES.entries()) {
      describe(shape.name, () => {
         const expected = [
            ...Object.keys(shape.fromTable ?? {}).map((q) => [q, "database"]),
            ...Object.keys(shape.live ?? {}).map((q) => [q, "live"]),
         ];
         for (const [q, from] of expected) {
            it(`${q}: from ${from}, equal to live`, () => {
               const before = live.get(`${i}|${q}`)!;
               const after = built.get(`${i}|${q}`)!;
               expect(before.from).toBe("live");
               expect(after.rows).toEqual(before.rows);
               expect([after.from, after.why]).toEqual([from, after.why]);
            });
         }
      });
   }
});
