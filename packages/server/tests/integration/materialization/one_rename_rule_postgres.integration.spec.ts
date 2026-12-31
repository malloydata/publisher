// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { PostgresConnection } from "@malloydata/db-postgres";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import fs from "fs";
import path from "path";
import {
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";
import { pollFor, TERMINAL_STATUSES } from "./polling";

/**
 * The one rename rule, through a real server on a Postgres warehouse: a table
 * at an author's exact `name=` that changes is kept, listed on the run
 * (`author_name`) and warned about, never dropped, and the warning is read
 * again from the run record after a restart. Every table is checked against
 * the warehouse itself. Each change of the annotation is a new version: a
 * published version's files are never edited, and a run builds what was
 * published.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create
 * and drop databases on, e.g. `postgresql://postgres:pw@127.0.0.1:5432/postgres`.
 */

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
setDefaultTimeout(300_000);

const model = (persist: string) =>
   [
      "##! experimental.persistence",
      persist,
      `source: summary is pg.sql("SELECT 'pa' AS who") -> { group_by: who }`,
      "",
   ].join("\n");

interface Run {
   id: string;
   status: string;
   error?: string | null;
   metadata?: Record<string, unknown> | null;
   manifest?: {
      entries?: Record<string, { physicalTableName: string }>;
   };
}

describe.skipIf(!url)("the one rename rule, on Postgres", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const warehouse = `rr_wh_${token}`;
   let admin: PostgresConnection;
   let wh: PostgresConnection;
   let server: SpawnedServer;
   const dirs: { cleanup(): void }[] = [];
   /** Start the server, on the same root each time. */
   let boot: () => Promise<SpawnedServer>;
   const api = () => `${server.baseUrl}/api/v0/environments/e1/packages/pa`;

   /** The package's own directory, which each version is published from. */
   let source: string;
   const write = (version: string, persist: string) => {
      fs.writeFileSync(
         path.join(source, "publisher.json"),
         JSON.stringify({ name: "pa", version, description: "x" }),
      );
      fs.writeFileSync(path.join(source, "model.malloy"), model(persist));
   };

   /** Publish the package with this annotation as its next version, the latest. */
   async function publish(version: string, persist: string): Promise<void> {
      write(version, persist);
      const res = await fetch(
         `${server.baseUrl}/api/v0/environments/e1/packages`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name: "pa", location: source }),
         },
      );
      expect(`${res.status} ${await res.text()}`).toStartWith("200 ");
      const latest = (await (await fetch(api())).json()) as {
         versionId?: string;
      };
      expect(latest.versionId).toBe(version);
   }

   async function build(): Promise<Run> {
      const created = (await (
         await fetch(`${api()}/materializations`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: "{}",
         })
      ).json()) as { id?: string; message?: string };
      if (!created.id) throw new Error(`no run: ${created.message}`);
      const run = await pollFor(
         async () =>
            (await (
               await fetch(`${api()}/materializations/${created.id}`)
            ).json()) as Run,
         (m) => TERMINAL_STATUSES.includes(m.status),
         "the build did not settle",
         120_000,
      );
      expect(`${run.status} ${run.error ?? ""}`).toBe("MANIFEST_FILE_READY ");
      // The reclaim runs after the commit: settled once the run's record
      // no longer names a table to decide.
      return pollFor(
         async () =>
            (await (
               await fetch(`${api()}/materializations/${created.id}`)
            ).json()) as Run,
         (m) =>
            m.metadata?.renamedTables === undefined &&
            m.metadata?.autoLoad !== undefined,
         "the reclaim did not settle",
         60_000,
      );
   }

   const tableOf = (run: Run) =>
      Object.values(run.manifest?.entries ?? {})[0].physicalTableName;

   // Malloy's Postgres runSQL returns each row's one `row` column.
   const rows = async (connection: PostgresConnection, sql: string) =>
      (
         await connection.runSQL(
            `SELECT row_to_json(q) AS "row" FROM (${sql}) q`,
         )
      ).rows as Record<string, unknown>[];
   const warehouseTables = async () =>
      (
         await rows(
            wh,
            "SELECT tablename AS name FROM pg_tables WHERE schemaname = 'public'",
         )
      ).map((r) => String(r.name));
   async function who(): Promise<string> {
      const res = await fetch(`${api()}/models/model.malloy/query`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({
            query: "run: summary -> { select: who }",
            compactJson: true,
         }),
      });
      const body = (await res.json()) as { result: string };
      return (JSON.parse(body.result) as { who: string }[])[0].who;
   }

   beforeAll(async () => {
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
      await admin.runSQL(`CREATE DATABASE ${warehouse}`);
      const parsed = new URL(url!);
      const pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      const at = (db: string) =>
         `${parsed.protocol}//${parsed.username}:${parsed.password}@${parsed.host}/${db}`;
      wh = new PostgresConnection({
         name: "wh",
         connectionString: at(warehouse),
      });
      const pkg = tempDir("rr-pa-");
      dirs.push(pkg);
      source = pkg.dir;
      write("1.0.0", "#(materialize)");
      const root = tempDir("rr-root-");
      dirs.push(root);
      boot = () =>
         spawnServer({
            serverRoot: root.dir,
            config: {
               frozenConfig: false,
               environments: [
                  {
                     name: "e1",
                     packages: [{ name: "pa", location: source }],
                     connections: [
                        {
                           name: "pg",
                           type: "postgres",
                           postgresConnection: {
                              ...pg,
                              databaseName: warehouse,
                           },
                        },
                     ],
                  },
               ],
            },
            env: {},
         });
      server = await boot();
      await server.waitUntilServing();
   });

   afterAll(async () => {
      await server?.stop();
      await wh?.close().catch(() => undefined);
      await admin
         ?.runSQL(`DROP DATABASE IF EXISTS ${warehouse} WITH (FORCE)`)
         .catch(() => undefined);
      await admin?.close().catch(() => undefined);
      for (const dir of dirs) dir.cleanup();
   });

   it("keeps an author's exact name= that changed, lists it, and warns", async () => {
      await publish("1.0.1", '#(materialize) name="summary_t"');
      await build();
      expect(await warehouseTables()).toContain("summary_t");
      await publish("1.0.2", '#(materialize) name="summary_v2"');
      const renamed = await build();
      expect(tableOf(renamed)).toBe("summary_v2");
      expect(await warehouseTables()).toEqual(
         expect.arrayContaining(["summary_t", "summary_v2"]),
      );
      expect(renamed.metadata?.keptTables).toContainEqual(
         expect.objectContaining({
            physicalTableName: "summary_t",
            connectionName: "pg",
            reason: "author_name",
         }),
      );
      // Set on the package as the reclaim finishes.
      const kept = await pollFor(
         async () =>
            (
               (
                  (await (await fetch(api())).json()) as {
                     warnings?: {
                        code?: string;
                        subject?: string;
                        message: string;
                     }[];
                  }
               ).warnings ?? []
            ).filter(
               (w) =>
                  w.code === "table-kept" && w.message.includes("`summary_t`"),
            ),
         (warnings) => warnings.length > 0,
         "no table-kept warning",
         30_000,
      );
      expect(kept).toHaveLength(1);
      expect(kept[0].subject).toBe("summary");
      expect(kept[0].message).toContain("never drops");
      expect(await who()).toBe("pa");

      // Read again from the run record when the package loads after a
      // restart.
      await server.stop();
      server = await boot();
      await server.waitUntilServing();
      const afterRestart = await pollFor(
         async () =>
            (
               (
                  (await (await fetch(api())).json()) as {
                     warnings?: { code?: string; message: string }[];
                  }
               ).warnings ?? []
            ).filter((w) => w.code === "table-kept"),
         (warnings) => warnings.length > 0,
         "no table-kept warning after a restart",
         60_000,
      );
      expect(afterRestart.map((w) => w.message).join("\n")).toContain(
         "`summary_t`",
      );
   });
});
