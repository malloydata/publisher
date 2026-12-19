// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The text a load generates for a hand-written `#(extract)` (its re-root on
 * its copy, and an extract chained on another's copy) compiles whatever
 * notes and layout the author's text has, on a real server: a DuckDB origin
 * and a managed DuckLake destination. Each package loads, builds and serves.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres server the test may
 * create and drop databases on (the DuckLake catalog).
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
import * as fs from "fs";
import * as path from "path";
import {
   pollUntil,
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";

setDefaultTimeout(300_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e";

const EVENTS = "data/events.csv";

/** Each package, by layout: its model, and a query over its served copy with the rows it answers. */
const PACKAGES: Record<
   string,
   { model: string; query: string; rows: Record<string, unknown>[] }
> = {
   // An extract over another extract, whose output carries a multi-line
   // `#|(doc)` note.
   chained_block_note: {
      model: `#(extract) into="credible.base_rows"
source: base_rows is duckdb.table('${EVENTS}') -> {
  group_by:
    #(column) compare="exact"
    #|(doc)
      A multi-line doc
      on an output field.
    |#
    kind
    id
}

#(extract) into="credible.derived_rows"
source: derived_rows is base_rows -> {
  group_by: kind
  aggregate: n is count()
}
`,
      query: "run: derived_rows -> { group_by: kind, n; order_by: kind }",
      rows: [
         { kind: "a", n: 2 },
         { kind: "b", n: 1 },
      ],
   },
   // `#(column)` and `#|` notes in the last stage of a multi-stage query,
   // with an extension after it.
   last_stage_column_note: {
      model: `#(extract) into="credible.accounts"
source: accounts is duckdb.sql("SELECT 1::BIGINT AS id, {'name': 'x'} AS raw UNION ALL SELECT 2, {'name': NULL}") -> {
  select: id, raw
} -> {
  select:
    id
    #(column) compare="exact"
    #|(doc)
      The account's name.
    |#
    name is raw.name
} extend {
  dimension: has_name is name is not null
}
`,
      query: "run: accounts -> { group_by: id, has_name; order_by: id }",
      rows: [
         { id: 1, has_name: true },
         { id: 2, has_name: false },
      ],
   },
   // As reported: `#(column)` notes alone in the last stage.
   last_stage_column_note_reported: {
      model: `#(extract) into="credible.accounts_reported"
source: accounts_reported is duckdb.sql("SELECT 1::BIGINT AS id, {'name': 'x'} AS raw UNION ALL SELECT 2, {'name': NULL}") -> {
  select: id, raw
} -> {
  select:
    id
    #(column) compare="exact"
    name is raw.name
} extend {
  dimension: has_name is name is not null
}
`,
      query: "run: accounts_reported -> { group_by: id, has_name; order_by: id }",
      rows: [
         { id: 1, has_name: true },
         { id: 2, has_name: false },
      ],
   },
   // A window calculation over a computed numeric, a `#(column)` note in its
   // stage.
   window_over_cast: {
      model: `#(extract) into="credible.stays"
source: stays is duckdb.table('${EVENTS}') -> {
  group_by:
    #(column) compare="exact"
    kind
    entered_epoch is id * 1.5
  calculate: left_epoch is lead(entered_epoch) {
    partition_by: kind
    order_by: entered_epoch asc
  }
}
`,
      query: "run: stays -> { group_by: kind, entered_epoch, left_epoch; order_by: entered_epoch }",
      rows: [
         { kind: "a", entered_epoch: 1.5, left_epoch: 3 },
         { kind: "a", entered_epoch: 3, left_epoch: null },
         { kind: "b", entered_epoch: 4.5, left_epoch: null },
      ],
   },
};

interface Run {
   id: string;
   status: string;
   error?: string | null;
   manifest?: {
      entries?: Record<string, Record<string, unknown>>;
      failures?: Record<string, { reason?: string }>;
   };
}

describe.skipIf(!url)("an extract's generated text, end to end", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `extract_text_catalog_${token}`;
   let admin: PostgresConnection;
   const cleanups: (() => void)[] = [];
   let server: SpawnedServer;

   const api = (pkg: string) =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}`;

   async function run(pkg: string): Promise<Run> {
      const res = await fetch(`${api(pkg)}/materializations`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: "{}",
      });
      const created = (await res.json()) as Record<string, unknown>;
      expect([res.status, created.message ?? null]).toEqual([201, null]);
      let settled: Run | undefined;
      const done = await pollUntil(async () => {
         settled = (await (
            await fetch(`${api(pkg)}/materializations/${created.id}`)
         ).json()) as Run;
         return [
            "MANIFEST_FILE_READY",
            "FAILED",
            "CANCELLED",
            "MANIFEST_FAILED",
         ].includes(settled.status);
      }, 240_000);
      if (!done) throw new Error(`${pkg}'s run did not settle`);
      return settled!;
   }

   async function rowsOf(pkg: string, malloy: string) {
      const res = await fetch(`${api(pkg)}/models/${pkg}.malloy/query`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ query: malloy, compactJson: true }),
      });
      const body = (await res.json()) as Record<string, unknown>;
      return res.status === 200
         ? (JSON.parse(String(body.result)) as Record<string, unknown>[])
         : { status: res.status, message: body.message };
   }

   beforeAll(async () => {
      const parsed = new URL(url!);
      const pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
      await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
      const data = tempDir("extract-text-data-");
      cleanups.push(data.cleanup);
      const dataPath = data.dir + "/";
      const instance = await DuckDBInstance.create(":memory:");
      const w = await instance.connect();
      await w.run(
         "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
      );
      await w.run(
         `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${dataPath}')`,
      );
      await w.run("CREATE SCHEMA credible.extracts");
      w.closeSync();
      instance.closeSync();
      const dirs: Record<string, string> = {};
      for (const [name, { model }] of Object.entries(PACKAGES)) {
         const dir = tempDir(`extract-text-${name}-`);
         cleanups.push(dir.cleanup);
         fs.writeFileSync(path.join(dir.dir, `${name}.malloy`), model);
         fs.mkdirSync(path.join(dir.dir, "data"));
         fs.writeFileSync(
            path.join(dir.dir, EVENTS),
            "kind,id\na,1\na,2\nb,3\n",
         );
         fs.writeFileSync(
            path.join(dir.dir, "publisher.json"),
            JSON.stringify({ name, version: "0.0.1" }),
         );
         dirs[name] = dir.dir;
      }
      const catalog = {
         postgresConnection: { ...pg, databaseName: catalogDb },
      };
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: Object.entries(dirs).map(([name, location]) => ({
                     name,
                     location,
                  })),
                  connections: [
                     {
                        name: "credible",
                        type: "ducklake",
                        managed: true,
                        ducklakeConnection: {
                           catalog,
                           storage: { bucketUrl: dataPath },
                        },
                     },
                  ],
                  storageDestinations: [
                     {
                        name: "credible",
                        type: "ducklake",
                        ducklakeConnection: {
                           catalog,
                           storage: { bucketUrl: dataPath },
                           destinationSchema: "extracts",
                        },
                     },
                  ],
               },
            ],
         },
      });
      await server.waitUntilServing(150_000);
   });

   afterAll(async () => {
      await server?.stop();
      await admin
         ?.runSQL(`DROP DATABASE IF EXISTS ${catalogDb} WITH (FORCE)`)
         .catch(() => undefined);
      await admin?.close();
      for (const cleanup of cleanups) cleanup();
   });

   it("loads every package, with no load error", async () => {
      const status = (await (
         await fetch(`${server.baseUrl}/api/v0/status`)
      ).json()) as { loadErrors?: { package?: string; message?: string }[] };
      expect(
         (status.loadErrors ?? []).map((e) => [e.package, e.message]),
      ).toEqual([]);
   });

   for (const [name, { query, rows }] of Object.entries(PACKAGES)) {
      it(`builds and serves ${name.replaceAll("_", " ")}`, async () => {
         const done = await run(name);
         expect([
            done.status,
            done.error ?? null,
            done.manifest?.failures ?? {},
         ]).toEqual(["MANIFEST_FILE_READY", null, {}]);
         let answered: unknown;
         await pollUntil(async () => {
            answered = await rowsOf(name, query);
            return Array.isArray(answered) && answered.length === rows.length;
         }, 30_000);
         expect(answered).toEqual(rows);
      });
   }
});
