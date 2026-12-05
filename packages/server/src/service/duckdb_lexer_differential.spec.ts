// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The statements read from DuckDB SQL (duckdb_lockdown.ts), checked against
 * DuckDB itself: every ATTACH, SET and USE a DuckDB connection's setupSQL
 * runs is one an extract's connection identity reads, target and alias, or
 * the identity is refused; and every ATTACH DuckDB runs is one
 * `attachesCatalog` sees.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { DuckDBConnection as MalloyDuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { attachesCatalog } from "./duckdb_hard_close";
import { setupSqlParts } from "./duckdb_lockdown";
import { setupSqlDatasets } from "./extracts/extract_connection_identity";

const dir = fs.realpathSync(
   fs.mkdtempSync(path.join(os.tmpdir(), "lexer-differential-")),
);

afterAll(() => {
   fs.rmSync(dir, { recursive: true, force: true });
});

/** DuckDB's whitespace outside ASCII, and the characters JavaScript's `\s` adds. */
const UNICODE = [
   "\u00a0",
   "\u2000",
   "\u200b",
   "\u202f",
   "\u205f",
   "\u2060",
   "\u3000",
   "\ufeff",
   "\u1680",
   "\u2028",
   "\u2029",
];

/** `payload` placed where a reader that misreads a construct would not see it. */
function hidden(payload: string): string[] {
   const out = [
      `SELECT $1$;\n${payload};\nSELECT $1$`,
      `SELECT $1$ AS x; ${payload}`,
      `SELECT 1 -- c\r; ${payload}`,
      `-- c\r${payload}`,
      `\v${payload}`,
      `SELECT 1;\v${payload}`,
      `/* a /* b */ ${payload}; */ SELECT 1`,
      `/* a /* b */ c */ ${payload}`,
      `SELECT E'x\\';${payload};'`,
      `SELECT E'x\\''; ${payload}`,
      `SELECT $t$x$t$; ${payload}`,
      `SELECT $t$;\n${payload};\n$t$`,
      `SELECT $é$ ; $é$; ${payload}`,
      `/* c;\n${payload};\n*/`,
      `SELECT 'a;\n${payload};\n'`,
      `-- c;\n${payload}`,
      // A comment with a letter in it between the `;` and the statement.
      `SELECT 1;/*z*/${payload}`,
      `SELECT 1;--z\n${payload}`,
      `SELECT 1;/* set */\n${payload}`,
   ];
   for (const c of UNICODE) {
      out.push(
         `SELECT 1 AS ${c}$a$;\n${payload};\nSELECT 1 AS ${c}$a$`,
         `SELECT 1 AS ${c}$a$; ${payload}; SELECT 1 AS ${c}$a$`,
         `SELECT varchar${c}$a$${c}$a$;\n${payload};\nSELECT varchar${c}$a$${c}$a$`,
         `SELECT 1;${c}${payload}`,
         payload.replace(/ /g, c),
         // A space DuckDB reads as whitespace or not, by what came before.
         `/* ' */ SELECT 1 AS x${c}$a$;/*z*/${payload};/* '' */SELECT 1 AS y${c}$a$`,
         `SELECT E'\\'';\nSELECT 1 AS x${c}$a$;/*z*/${payload};SELECT E'\\'', 1 AS y${c}$a$`,
      );
   }
   return out;
}

/**
 * What `setupSQL` did on a fresh DuckDB, run as Malloy runs it (each part on
 * its own, stopping at the first failure): each attached database as
 * `attach <path> as <alias>`, whether a USE moved off the default, and
 * whether `file_search_path` was set.
 */
async function executed(setupSQL: string): Promise<{
   attached: string[];
   used: boolean;
   searchPath: boolean;
}> {
   const db = await DuckDBInstance.create(":memory:");
   const c = await db.connect();
   try {
      for (const part of setupSqlParts(setupSQL)) {
         try {
            await c.run(part);
         } catch {
            break;
         }
      }
      const rows = async (sql: string) =>
         (await c.runAndReadAll(sql)).getRows().map((r) => r.map(String));
      return {
         attached: (
            await rows("SELECT database_name, path FROM duckdb_databases()")
         )
            .filter(([name]) => !["memory", "system", "temp"].includes(name))
            .map(([name, file]) => `attach ${file} as ${name.toLowerCase()}`),
         used: (await rows("SELECT current_database()"))[0][0] !== "memory",
         searchPath:
            (await rows("SELECT current_setting('file_search_path')"))[0][0] !==
            "",
      };
   } finally {
      c.closeSync();
      db.closeSync();
   }
}

describe("an extract's identity reads every statement DuckDB's setup runs", () => {
   it("Malloy splits setupSQL at each ; ending a line, even inside a string", async () => {
      const runs = async (setupSQL: string) => {
         const malloy = new MalloyDuckDBConnection({
            name: "split",
            databasePath: ":memory:",
            setupSQL,
         });
         try {
            await malloy.runSQL("SELECT 1");
            return true;
         } catch {
            return false;
         } finally {
            await malloy.close();
         }
      };
      expect(await runs("SELECT 'a;b'")).toBe(true);
      expect(await runs("SELECT 'a;\nb'")).toBe(false);
   });

   const evil = `ATTACH '${dir}/evil.db' AS evil`;
   const cases = [
      ...hidden(evil),
      ...hidden("SET file_search_path='/x'"),
      ...hidden(`ATTACH OR REPLACE '${dir}/other.db' AS evil`).map(
         (sql) => `${evil};\n${sql}`,
      ),
      ...hidden("USE evil").map((sql) => `${evil};\n${sql}`),
      `ATTACH '${dir}/a.db' AS "My DB";\nUSE "My DB"`,
      `ATTACH '${dir}/a.db' AS x;\nATTACH OR REPLACE '${dir}/b.db' AS x`,
      ...[
         "INSTALL json;\nLOAD json;\n",
         "LOAD json /* ; */; ",
         "CREATE SECRET s (TYPE s3, KEY_ID 'k'); ",
         "CREATE SECRET s (TYPE s3, SCOPE 's3://b/;'); ",
         "CREATE SECRET s (TYPE s3, KEY_ID 'k;\n",
         "CREATE TEMPORARY SECRET IF NOT EXISTS s IN memory (TYPE s3, KEY_ID E'k\\'; '); ",
      ].map((before) => `${before}${evil}`),
   ];

   it(`reads, target and alias, or refuses, all ${cases.length} cases`, async () => {
      const missed: string[] = [];
      let ran = 0;
      for (const setupSQL of cases) {
         const did = await executed(setupSQL);
         if (did.attached.length > 0 || did.used || did.searchPath) ran++;
         const read = setupSqlDatasets(setupSQL);
         if (read.unread.length > 0) continue;
         const covered =
            did.attached.every((attach) => read.datasets.includes(attach)) &&
            (!did.used || read.datasets.some((d) => d.startsWith("use "))) &&
            !did.searchPath;
         if (!covered) missed.push(JSON.stringify(setupSQL));
      }
      expect(missed).toEqual([]);
      // Not vacuous: DuckDB ran the hidden statement in most cases.
      expect(ran).toBeGreaterThan(cases.length / 2);
   });

   it("keeps the identity of ordinary commented setupSQL", () => {
      for (const [setupSQL, datasets] of [
         [
            "-- set up the warehouse\nATTACH '/srv/wh.db' AS wh (READ_ONLY);\nUSE wh",
            ["attach /srv/wh.db as wh", "use wh"],
         ],
         [
            "-- Use the lake catalog\nATTACH '/srv/lake.db' AS lake",
            ["attach /srv/lake.db as lake"],
         ],
         [
            "/* attach the shared catalog */\nATTACH '/srv/cat.db' AS cat",
            ["attach /srv/cat.db as cat"],
         ],
         [
            "-- Attach: warehouse\nATTACH '/srv/wh.db' AS wh",
            ["attach /srv/wh.db as wh"],
         ],
         [
            "ATTACH '/srv/wh.db' AS wh; -- read only; use wh for all tables\nUSE wh",
            ["attach /srv/wh.db as wh", "use wh"],
         ],
         [
            "SET threads = 4; -- tune; set memory too\nSET memory_limit='2GB'",
            [],
         ],
         ["INSTALL httpfs;\nLOAD httpfs;\n-- settings\nSET threads=4", []],
         [
            "CREATE SECRET lake (TYPE s3, KEY_ID 'AKIA', SECRET 'x', SCOPE 's3://bucket');\nINSTALL httpfs;\nLOAD httpfs;\nATTACH 's3://bucket/lake.duckdb' AS lake (READ_ONLY);\nUSE lake",
            ["attach s3://bucket/lake.duckdb as lake", "use lake"],
         ],
      ] as const) {
         expect(setupSqlDatasets(setupSQL)).toEqual({
            datasets: [...datasets],
            unread: [],
         });
      }
   });

   it("refuses ordinary setupSQL that runs any other statement, naming it, never for a word in a comment or string", () => {
      for (const [setupSQL, unread] of [
         [
            "ATTACH '/srv/wh.db' AS wh;\nCOMMENT ON TABLE wh.orders IS 'one row per order; use order_id';\nUSE wh",
            ["setupSQL runs COMMENT, which an extract's identity cannot read"],
         ],
         [
            "ATTACH '/srv/wh.db' AS wh;\nCREATE VIEW v AS SELECT * FROM read_csv('x.csv', delim=';', header=true)",
            ["setupSQL runs CREATE, which an extract's identity cannot read"],
         ],
         [
            "SELECT 1; -- (set later)",
            ["setupSQL runs SELECT, which an extract's identity cannot read"],
         ],
      ] as const) {
         expect(setupSqlDatasets(setupSQL).unread).toEqual([...unread]);
      }
   });

   it("sees an ATTACH wherever DuckDB runs one, for the hard-close check too", async () => {
      const missed: string[] = [];
      // One text, run whole: no `;` ends a line.
      for (const sql of hidden(evil)) {
         const text = sql.replace(/;\n/g, "; ");
         const did = await executed(text);
         if (did.attached.length > 0 && !attachesCatalog(text)) {
            missed.push(JSON.stringify(text));
         }
      }
      expect(missed).toEqual([]);
   });
});
