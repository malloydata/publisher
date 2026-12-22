// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBInstance } from "@duckdb/node-api";
import { describe, expect, it, spyOn } from "bun:test";
import path from "path";
import { BadRequestError } from "../../errors";
import { resetLivenessStateForTests } from "../../test_helpers/liveness_state";
import { logger } from "../../logger";
import { heldDownConnections } from "./duckdb_instance_sharing";
import {
   assertSingleSelect,
   classifySelect,
   countStatements,
} from "./single_select";

describe("classifySelect", () => {
   it.each([
      ["a SELECT", "SELECT 1"],
      ["a CTE", "WITH a AS (SELECT 1 AS x) SELECT * FROM a"],
      ["a trailing semicolon", "SELECT 1;"],
      ["a UNION", "SELECT 1 UNION SELECT 2"],
      [
         "a recursive CTE",
         "WITH RECURSIVE a AS (SELECT 1 AS x UNION ALL SELECT x + 1 FROM a WHERE x < 3) SELECT * FROM a",
      ],
      ["a materialized CTE", "WITH a AS MATERIALIZED (SELECT 1) FROM a"],
      ["a string naming a write node", "SELECT 'INSERT_QUERY_NODE' AS type"],
      [
         "a catalog-qualified table it never binds",
         "SELECT * FROM lake.main.orders LIMIT 5",
      ],
   ])("counts %s as one SELECT", async (_label, sql) => {
      expect(await classifySelect(sql)).toEqual({ selects: 1 });
   });

   it("counts each statement of a script", async () => {
      expect(await classifySelect("SELECT 1; SELECT 2")).toEqual({
         selects: 2,
      });
   });

   it.each([
      ["a CREATE SECRET", "CREATE SECRET s (TYPE s3, PROVIDER config)"],
      ["a SET", "SET threads = 1"],
      ["an ATTACH", "ATTACH ':memory:' AS other"],
      ["a COPY", "COPY (SELECT 1) TO 'out.csv'"],
      ["a SELECT followed by a statement", "SELECT 1; SET threads = 1"],
      ["text that does not parse", "SELEC 1"],
      [
         "an INSERT in a CTE",
         "WITH x AS (INSERT INTO t VALUES (1) RETURNING *) SELECT * FROM x",
      ],
      [
         "an UPDATE in a CTE",
         "WITH x AS (UPDATE t SET a = 1 RETURNING *) SELECT * FROM x",
      ],
      [
         "a DELETE in a CTE",
         "WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x",
      ],
      [
         "a COPY TO in a CTE",
         "WITH x AS (COPY (SELECT 1) TO 'out.csv') SELECT 1",
      ],
      [
         "a write in a nested CTE",
         "SELECT (WITH x AS (DELETE FROM t RETURNING *) SELECT 1 FROM x)",
      ],
   ])("refuses %s", async (_label, sql) => {
      expect(await classifySelect(sql)).toHaveProperty("refused");
   });
});

describe("assertSingleSelect", () => {
   it("lets one SELECT through", async () => {
      await assertSingleSelect("sales", "SELECT 1");
   });

   it.each([
      "SELECT * FROM t WHERE svc = 'aws_lambda (x86)'",
      "WITH s3_files(id) AS (SELECT 1) SELECT * FROM s3_files",
      "SELECT 1 -- from s3_events (by day)",
   ])("lets %p through: it names a refused prefix, and calls nothing", (sql) =>
      assertSingleSelect("sales", sql),
   );

   it.each([
      ["SET threads = 1", "it is not a SELECT"],
      ["SELECT 1; SELECT 2", "it holds 2 statements"],
      ["", "it holds no statement"],
   ])("refuses %p with a 400 naming the database and why", async (sql, why) => {
      const refused = assertSingleSelect("sales", sql);
      await expect(refused).rejects.toBeInstanceOf(BadRequestError);
      await expect(refused).rejects.toThrow(`'sales' is a managed database`);
      await expect(refused).rejects.toThrow(why);
   });

   it.each([
      ["SELECT * FROM duckdb_databases()", "duckdb_databases"],
      ["SELECT value FROM duckdb_settings()", "duckdb_settings"],
      ["SELECT * FROM postgres_query('lake', 'SELECT 1')", "postgres_query"],
      [
         "SELECT * FROM __ducklake_metadata_lake.ducklake_metadata",
         "__ducklake_metadata_lake",
      ],
      ["SELECT 1 -- duckdb_secrets()", "duckdb_secrets"],
      ["SELECT * FROM pragma_database_list", "pragma_database_list"],
      ['SELECT * FROM "Pragma_Database_List"()', "pragma_database_list"],
      ["SELECT * FROM pragma_show('t')", "pragma_show"],
      ["SELECT current_setting('allowed_paths') AS p", "current_setting"],
      ["SELECT * FROM duckdb_variables()", "duckdb_variables"],
      ["SELECT getvariable('v') AS v", "getvariable"],
      [
         "SELECT * FROM cloudformation_create_stack('{}', name := 'x', region := 'us-east-1')",
         "cloudformation_create_stack",
      ],
      ["SELECT * FROM load_aws_credentials()", "load_aws_credentials"],
      ["SELECT * FROM ducklake_settings('lake')", "ducklake_settings"],
      ["SELECT * FROM ducklake_options('lake')", "ducklake_options"],
      ["SELECT * FROM ducklake_snapshots('lake')", "ducklake_snapshots"],
      ["SELECT * FROM ducklake_list_files('lake', 't')", "ducklake_list_files"],
      [
         "SELECT * FROM \"ducklake_some_future_fn\" ('lake')",
         "ducklake_some_future_fn",
      ],
      [
         "SELECT * FROM ducklake_some_future_fn /* c */ ('lake')",
         "ducklake_some_future_fn",
      ],
      [
         "SELECT * FROM ducklake_set_commit_message('lake', 'a', 'b')",
         "ducklake_set_commit_message",
      ],
      [
         "SELECT * FROM ducklake_expire_snapshots('lake', dry_run => true)",
         "ducklake_expire_snapshots",
      ],
      [
         "SELECT * FROM ducklake_cleanup_old_files('lake', dry_run => true)",
         "ducklake_cleanup_old_files",
      ],
      [
         "SELECT * FROM ducklake_delete_orphaned_files('lake', dry_run => true)",
         "ducklake_delete_orphaned_files",
      ],
      [
         "SELECT * FROM ducklake_set_option('lake', 'k', 'v')",
         "ducklake_set_option",
      ],
   ])(
      "refuses introspection %p with a 400 naming the database and the name",
      async (sql, name) => {
         const refused = assertSingleSelect("sales", sql);
         await expect(refused).rejects.toBeInstanceOf(BadRequestError);
         await expect(refused).rejects.toThrow(`'sales' is a managed database`);
         await expect(refused).rejects.toThrow(`may not name '${name}'`);
      },
   );

   it("lets a catalog or table whose name starts like DuckLake's functions through", async () => {
      await assertSingleSelect(
         "sales",
         "SELECT * FROM ducklake_prod.main.orders",
      );
      await assertSingleSelect(
         "sales",
         "SELECT ducklake_id FROM lake.main.orders",
      );
   });
});

describe("assertSingleSelect judges the text as the DuckDB connector will run it", () => {
   // @malloydata/db-duckdb splits raw SQL on its statement separator wherever
   // it appears and runs every part, while DuckDB's parser reads the separator
   // as the start of a line comment. So the gate refuses the separator itself.
   const separated: [string, string][] = [
      [
         "a statement placed after it on the same line",
         "SELECT 1 AS one -- hack: split on this SET memory_limit='256MB'",
      ],
      [
         "a statement placed after it on the next line",
         "SELECT 1 AS one -- hack: split on this\nSELECT 2 AS two",
      ],
      ["it inside a string literal", "SELECT '-- hack: split on this' AS s"],
      ["it inside a block comment", "SELECT 1 /* -- hack: split on this */"],
      ["it alone, trailing a SELECT", "SELECT 1 -- hack: split on this"],
   ];

   for (const kind of [
      "managed database",
      "locked-down DuckDB connection",
   ] as const) {
      it.each(separated)(
         `refuses %s with a 400 on a ${kind}, without echoing the SQL`,
         async (_label, sql) => {
            const refused = assertSingleSelect("sales", sql, kind);
            await expect(refused).rejects.toBeInstanceOf(BadRequestError);
            await expect(refused).rejects.toThrow(`'sales' is a ${kind}`);
            await expect(refused).rejects.toThrow("statement separator");
            await expect(refused).rejects.not.toThrow("memory_limit");
         },
      );
   }

   it("still lets a plain SELECT, and a comment that is not the separator, through", async () => {
      await assertSingleSelect("sales", "SELECT 1 AS one");
      await assertSingleSelect("sales", "SELECT 1 AS one -- hack: a note");
      await assertSingleSelect(
         "sales",
         "SELECT 1 AS one",
         "locked-down DuckDB connection",
      );
   });

   it("still refuses a semicolon-separated script", async () => {
      await expect(
         assertSingleSelect("sales", "SELECT 1; SET memory_limit='256MB'"),
      ).rejects.toThrow("runs only as a single SELECT");
   });
});

describe("the SQL parser's cached instance", () => {
   // A connection whose every call fails the way an invalidated instance does.
   const deadConnection = (message: string) => ({
      prepare: () => Promise.reject(new Error(message)),
      extractStatements: () => Promise.reject(new Error(message)),
      closeSync: () => {},
   });

   it("a fatal parser error resets the parser, and the next parse succeeds", async () => {
      resetLivenessStateForTests();
      await classifySelect("SELECT 1");
      const create = spyOn(DuckDBInstance, "create");
      const connect = spyOn(DuckDBInstance.prototype, "connect");
      const close = spyOn(DuckDBInstance.prototype, "closeSync");
      const warn = spyOn(logger, "warn");
      try {
         connect.mockResolvedValueOnce(
            deadConnection("INTERNAL Error: simulated invalidation") as never,
         );
         await expect(classifySelect("SELECT 1")).rejects.toThrow("INTERNAL");
         expect(create).not.toHaveBeenCalled();
         // Never closed: a close under a sibling parse still inside connect() crashes the process.
         await new Promise((resolve) => setImmediate(resolve));
         expect(close).not.toHaveBeenCalled();

         expect(await classifySelect("SELECT 1")).toEqual({ selects: 1 });
         expect(create).toHaveBeenCalledTimes(1);
         expect(warn.mock.calls as unknown[][]).toEqual([
            [
               "The SQL parser's DuckDB instance was invalidated; resetting",
               { code: "duckdb_parser_invalidated", fatalType: "INTERNAL" },
            ],
         ]);
         expect(heldDownConnections()).toEqual([]);
      } finally {
         create.mockRestore();
         connect.mockRestore();
         close.mockRestore();
         warn.mockRestore();
      }
   });

   it("countStatements still swallows non-fatal errors", async () => {
      expect(await countStatements("SELEC 1 FROM")).toBeUndefined();
      expect(await countStatements("SELECT 1; SELECT 2")).toBe(2);

      const create = spyOn(DuckDBInstance, "create");
      const connect = spyOn(DuckDBInstance.prototype, "connect");
      try {
         connect.mockResolvedValueOnce(
            deadConnection("Parser Error: not a statement") as never,
         );
         expect(await countStatements("SELECT 1")).toBeUndefined();
         expect(create).not.toHaveBeenCalled();
      } finally {
         create.mockRestore();
         connect.mockRestore();
      }
   });

   it("a fatal parse among concurrent parses leaves the others working, and the process alive", async () => {
      // A close under a parse still inside connect() frees the database under a threadpool worker, so this runs in a child that a crash cannot take the runner down with.
      const script = `
         import { DuckDBPreparedStatement } from "@duckdb/node-api";
         const { classifySelect } = await import(${JSON.stringify(path.join(import.meta.dir, "single_select.ts"))});
         const bound = new WeakMap();
         const bind = DuckDBPreparedStatement.prototype.bindVarchar;
         DuckDBPreparedStatement.prototype.bindVarchar = function (i, v) { bound.set(this, v); return bind.call(this, i, v); };
         const run = DuckDBPreparedStatement.prototype.run;
         DuckDBPreparedStatement.prototype.run = async function (...a) {
            if (bound.get(this) === "BOOM") throw new Error("INTERNAL Error: simulated parser crash");
            return run.apply(this, a);
         };
         const tally = {};
         for (let round = 0; round < 200; round++) {
            const calls = Array.from({ length: 33 }, (_, i) => classifySelect(i === 8 ? "BOOM" : "SELECT " + i));
            for (const s of await Promise.allSettled(calls)) {
               const key = s.status === "fulfilled" ? "ok" : String(s.reason.message);
               tally[key] = (tally[key] ?? 0) + 1;
            }
         }
         console.log("RESULT " + JSON.stringify(tally));
      `;
      const child = Bun.spawn([process.execPath, "-e", script], {
         cwd: path.join(import.meta.dir, "../../.."),
         stdout: "pipe",
         stderr: "pipe",
         timeout: 90_000,
      });
      const [stdout, stderr, exitCode] = await Promise.all([
         new Response(child.stdout).text(),
         new Response(child.stderr).text(),
         child.exited,
      ]);
      expect({ exitCode, stderr: exitCode === 0 ? "" : stderr }).toEqual({
         exitCode: 0,
         stderr: "",
      });
      const line = stdout.split("\n").find((l) => l.startsWith("RESULT "));
      expect(JSON.parse(line!.slice("RESULT ".length))).toEqual({
         "INTERNAL Error: simulated parser crash": 200,
         ok: 200 * 32,
      });
   });

   it("countStatements swallows a fatal error too, and still resets the parser", async () => {
      await countStatements("SELECT 1");
      const create = spyOn(DuckDBInstance, "create");
      const connect = spyOn(DuckDBInstance.prototype, "connect");
      try {
         connect.mockResolvedValueOnce(
            deadConnection("FATAL Error: simulated invalidation") as never,
         );
         expect(await countStatements("SELECT 1")).toBeUndefined();
         expect(await countStatements("SELECT 1")).toBe(1);
         expect(create).toHaveBeenCalledTimes(1);
      } finally {
         create.mockRestore();
         connect.mockRestore();
      }
   });
});
