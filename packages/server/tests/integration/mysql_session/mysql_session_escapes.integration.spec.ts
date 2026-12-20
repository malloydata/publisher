// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * A MySQL connection Publisher serves reads a Malloy string literal as the
 * value it was written for, on a server whose default sql_mode includes
 * NO_BACKSLASH_ESCAPES.
 *
 * Opt-in: set PUBLISHER_TEST_MYSQL_URL (`mysql://user:password@host:port`) to
 * a server the test may create and drop a database on and whose global
 * sql_mode it may change; it restores the mode afterwards (CI's
 * connection-integration job).
 */

import { MySQLConnection } from "@malloydata/db-mysql";
import { Runtime } from "@malloydata/malloy";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import {
   buildEnvironmentMalloyConfig,
   type EnvironmentMalloyConfig,
} from "../../../src/service/connections/connection";
import { installSettings } from "../../../src/test_helpers/settings_env";

const url = process.env.PUBLISHER_TEST_MYSQL_URL;
setDefaultTimeout(120_000);

describe.skipIf(!url)("MySQL session string escaping", () => {
   const db = `esc_${Math.random().toString(36).slice(2, 8)}`;
   const server = () => {
      const u = new URL(url!);
      return {
         host: u.hostname,
         port: Number(u.port || 3306),
         user: decodeURIComponent(u.username),
         password: decodeURIComponent(u.password),
      };
   };
   let admin: MySQLConnection;
   let globalMode: string;
   let environment: EnvironmentMalloyConfig;
   let restoreSettings: () => void;

   async function count(where: string): Promise<number> {
      const runtime = new Runtime({ config: environment.malloyConfig });
      const result = await runtime
         .loadQuery(
            `run: my.table('${db}.t') -> { where: ${where}; aggregate: n is count() }`,
         )
         .run();
      return Number(result.data.value[0]["n"]);
   }

   beforeAll(async () => {
      restoreSettings = installSettings().restore;
      admin = new MySQLConnection("admin", server());
      const [row] = (await admin.runSQL("SELECT @@GLOBAL.sql_mode AS m"))
         .rows as { m: string }[];
      globalMode = row.m;
      await admin.runSQL(`CREATE DATABASE ${db}`);
      await admin.runSQL(`CREATE TABLE ${db}.t (tenant VARCHAR(64), v INT)`);
      // Tenants whose names hold a backslash, and a backslash before a
      // quote, written so that either mode reads them the same.
      await admin.runSQL(
         `INSERT INTO ${db}.t VALUES ('a', 1), (CONCAT('b', CHAR(92), 'c'), 2), (CONCAT('d', CHAR(92), '''e'), 3)`,
      );
      await admin.runSQL(
         `SET GLOBAL sql_mode = CONCAT_WS(',', NULLIF(@@GLOBAL.sql_mode, ''), 'NO_BACKSLASH_ESCAPES')`,
      );
      environment = buildEnvironmentMalloyConfig([
         {
            name: "my",
            type: "mysql",
            mysqlConnection: { ...server(), database: db },
         },
      ]);
   });

   afterAll(async () => {
      await environment?.releaseConnections();
      if (admin) {
         if (globalMode !== undefined) {
            await admin.runSQL(
               `SET GLOBAL sql_mode = '${globalMode.replace(/'/g, "''")}'`,
            );
         }
         await admin.runSQL(`DROP DATABASE IF EXISTS ${db}`);
         await admin.close();
      }
      restoreSettings?.();
   });

   it("is under test: a new session on this server defaults to the mode", async () => {
      const plain = new MySQLConnection("plain", server());
      try {
         const [row] = (await plain.runSQL("SELECT @@SESSION.sql_mode AS m"))
            .rows as { m: string }[];
         expect(row.m).toContain("NO_BACKSLASH_ESCAPES");
      } finally {
         await plain.close();
      }
   });

   it("clears it on the session Publisher opens", async () => {
      const connection =
         await environment.malloyConfig.connections.lookupConnection("my");
      const [row] = (await connection.runSQL("SELECT @@SESSION.sql_mode AS m"))
         .rows as { m: string }[];
      expect(row.m).not.toContain("NO_BACKSLASH_ESCAPES");
   });

   it("reads a literal holding a backslash or a quote as written", async () => {
      // Malloy `'b\\c'` is the value b\c, and `'d\\\'e'` is d\'e.
      expect(await count(`tenant = 'b\\\\c'`)).toBe(1);
      expect(await count(`tenant = 'd\\\\\\'e'`)).toBe(1);
      expect(await count(`tenant = 'a'`)).toBe(1);
   });

   it("clears it on the session that replaces one the server killed", async () => {
      const connection =
         await environment.malloyConfig.connections.lookupConnection("my");
      const session = async () =>
         (
            await connection.runSQL(
               "SELECT CONNECTION_ID() AS id, @@SESSION.sql_mode AS m",
            )
         ).rows[0] as { id: number; m: string };
      const before = await session();
      await admin.runSQL(`KILL ${Number(before.id)}`);
      // The statement that meets the killed session may fail with it.
      await session().catch(() => undefined);
      const after = await session();
      expect(after.id).not.toBe(before.id);
      expect(after.m).not.toContain("NO_BACKSLASH_ESCAPES");
      expect(await count(`tenant = 'b\\\\c'`)).toBe(1);
   });

   it("fails a statement in flight promptly when the server kills its session", async () => {
      const connection =
         await environment.malloyConfig.connections.lookupConnection("my");
      const [{ id }] = (await connection.runSQL("SELECT CONNECTION_ID() AS id"))
         .rows as { id: number }[];
      const running = connection
         .runSQL("SELECT SLEEP(5) AS s")
         .then(() => "finished")
         .catch((e: Error) => e.message);
      await new Promise((resolve) => setTimeout(resolve, 200));
      const killed = Date.now();
      await admin.runSQL(`KILL ${Number(id)}`);
      expect(await running).not.toBe("finished");
      expect(Date.now() - killed).toBeLessThan(1000);

      const [row] = (
         await connection.runSQL(
            "SELECT CONNECTION_ID() AS id, @@SESSION.sql_mode AS m",
         )
      ).rows as { id: number; m: string }[];
      expect(row.id).not.toBe(id);
      expect(row.m).not.toContain("NO_BACKSLASH_ESCAPES");
   });
});
