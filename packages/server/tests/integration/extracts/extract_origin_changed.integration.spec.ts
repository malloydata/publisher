// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's table is named for the database its origin connection led to
 * when the extract was planned. After an edit that leads the connection to
 * another database, a host's build of the name before writes nothing, nor
 * does one that reads while the edit comes; the next check of the version
 * plans the extract again, and so does a standalone or scheduled run before
 * it builds. An edit that keeps the database changes nothing. Plans are
 * counted (preload/counted_plans.ts).
 *
 * A server process over a DuckLake catalog in Postgres and three
 * Postgres origins that hold the same tables with other rows. Opt-in: set
 * PUBLISHER_TEST_POSTGRES_URL to a server the test may create databases on.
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
import { Client } from "pg";
import {
   pollUntil,
   spawnServer,
   tempDir,
   writeSourcePackage,
   type SpawnedServer,
} from "../../harness/spawn_server";

setDefaultTimeout(300_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
type Json = Record<string, unknown>;

/** Each case has a package and an origin connection `pg_<case>` of its own. */
const CASES = [
   "hosted",
   "back",
   "auto",
   "timed",
   "during",
   "password",
] as const;
type Case = (typeof CASES)[number];

const modelOf = (c: Case) => `source: d is pg_${c}.table('public.${c}')
#(extract) into="credible.${c}"
query: x is d -> { select: id, org }
`;

describe.skipIf(!url)("an extract whose origin's database changed", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `origin_changed_catalog_${token}`;
   const databases = {
      one: `origin_changed_one_${token}`,
      two: `origin_changed_two_${token}`,
      three: `origin_changed_three_${token}`,
   };
   const otherUser = `origin_changed_${token}`;
   const cleanups: (() => void)[] = [];
   const temp = (prefix: string) => {
      const made = tempDir(`origin-changed-${prefix}-`);
      cleanups.push(made.cleanup);
      return made.dir;
   };
   const plansFile = path.join(temp("plans"), "plans");
   /** How many plans of the package's extracts were made so far. */
   const plansOf = (c: Case) =>
      fs
         .readFileSync(plansFile, "utf8")
         .split("\n")
         .filter((line) => line === c).length;
   /** How many `act` made. */
   async function plansMade(c: Case, act: () => Promise<unknown>) {
      const before = plansOf(c);
      await act();
      return plansOf(c) - before;
   }
   let pg: { host: string; port: number; userName: string; password: string };
   let admin: PostgresConnection;
   let server: SpawnedServer;
   let lake: DuckDBInstance;

   const origins: Partial<Record<keyof typeof databases, PostgresConnection>> =
      {};

   async function send(method: string, at: string, body?: unknown) {
      const res = await fetch(`${server.baseUrl}/api/v0/environments/e${at}`, {
         method,
         ...(body === undefined
            ? {}
            : {
                 headers: { "content-type": "application/json" },
                 body: JSON.stringify(body),
              }),
      });
      const text = await res.text();
      return {
         status: res.status,
         body: (text ? JSON.parse(text) : {}) as Json,
      };
   }

   const connectionOf = (
      c: Case,
      database: keyof typeof databases,
      as: Partial<typeof pg> = {},
   ) => ({
      name: `pg_${c}`,
      type: "postgres",
      postgresConnection: { ...pg, ...as, databaseName: databases[database] },
   });
   async function lead(...to: Parameters<typeof connectionOf>) {
      const edited = connectionOf(...to);
      const { status, body } = await send(
         "PATCH",
         `/connections/${edited.name}`,
         edited,
      );
      expect([status, body.code]).toEqual([200, undefined]);
   }

   async function publish(c: Case, schedule?: string) {
      const dir = temp(c);
      fs.writeFileSync(path.join(dir, "m.malloy"), modelOf(c));
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({
            name: c,
            version: "1.0.0",
            ...(schedule ? { materialization: { schedule } } : {}),
         }),
      );
      const { status, body } = await send("POST", "/packages", {
         name: c,
         location: dir,
      });
      expect([status, body.message]).toEqual([200, undefined]);
      // Its first check is the one that learns what the origins hold.
      await check(c);
   }

   /** The address the plan gives the package's extract now. */
   async function addressOf(c: Case): Promise<string> {
      const { status, body } = await send("GET", `/packages/${c}/build-plan`);
      expect(status).toBe(200);
      const [entry] = Object.values(body.sources as Record<string, Json>);
      return String(entry!.sourceEntityId);
   }
   /** Asks the origins of the package's extracts again, which plans them again. */
   async function check(c: Case) {
      const { status } = await send(
         "POST",
         `/packages/${c}/versions/1.0.0/checks`,
         { mode: "refused" },
      );
      expect(status).toBe(200);
   }

   const instructing = (address: string, generation = 1) => ({
      buildInstructions: {
         sources: [
            {
               sourceEntityId: address,
               materializedTableId: `g${generation}`,
               physicalTableName: `${address}__g${generation}`,
               destination: "credible",
               generation,
               extract: {},
            },
         ],
      },
   });
   const ENDED = [
      "MANIFEST_FILE_READY",
      "MANIFEST_FAILED",
      "FAILED",
      "CANCELLED",
   ];
   async function start(c: Case, body: unknown): Promise<string> {
      const made = await send(
         "POST",
         `/packages/${c}/materializations?versionId=1.0.0`,
         body,
      );
      expect([made.status, made.body.message]).toEqual([201, undefined]);
      return String(made.body.id);
   }
   async function ended(c: Case, id: string): Promise<Json> {
      let run: Json = {};
      const isEnded = await pollUntil(async () => {
         run = (await send("GET", `/packages/${c}/materializations/${id}`))
            .body;
         return ENDED.includes(String(run.status));
      }, 120_000);
      expect(isEnded).toBe(true);
      return run;
   }
   const run = async (c: Case, body: unknown) => ended(c, await start(c, body));
   /** How the run failed the extract at `address`. */
   const failureOf = (made: Json, address: string): Json | undefined =>
      (made.manifest as { failures?: Record<string, Json> } | undefined)
         ?.failures?.[address];
   const REFUSED = {
      code: "extract_finding",
      extractFinding: { code: "extract-origin-changed", fix: [] },
      retryable: false,
   };

   /** The generations' tables at `address`, with the rows of each. */
   async function written(address: string): Promise<Record<string, string[]>> {
      const session = await lake.connect();
      try {
         const tables = await session.runAndReadAll(
            `SELECT table_name FROM information_schema.tables
             WHERE table_catalog = 'lake' AND starts_with(table_name, '${address}__g')
             ORDER BY table_name`,
         );
         const found: Record<string, string[]> = {};
         for (const [table] of tables.getRows()) {
            const rows = await session.runAndReadAll(
               `SELECT org FROM lake.extracts."${String(table)}" ORDER BY id`,
            );
            found[String(table).slice(address.length + 2)] = rows
               .getRows()
               .map(([org]) => String(org));
         }
         return found;
      } finally {
         session.closeSync();
      }
   }

   beforeAll(async () => {
      const parsed = new URL(url!);
      pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
      await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
      await admin.runSQL(
         `CREATE ROLE ${otherUser} LOGIN SUPERUSER PASSWORD 'other'`,
      );
      for (const name of ["one", "two", "three"] as const) {
         await admin.runSQL(`CREATE DATABASE ${databases[name]}`);
         const origin = new PostgresConnection({
            name,
            connectionString: `postgres://${pg.userName}:${pg.password}@${pg.host}:${pg.port}/${databases[name]}`,
         });
         origins[name] = origin;
         for (const c of CASES) {
            await origin.runSQL(
               `CREATE TABLE public.${c} (id bigint, org text)`,
            );
            await origin.runSQL(
               `INSERT INTO public.${c} VALUES (1, '${name}')`,
            );
         }
      }
      const data = `${temp("data")}/`;
      // The catalog, made as a writer makes it, and read by the cases.
      lake = await DuckDBInstance.create(":memory:");
      const session = await lake.connect();
      await session.run(
         "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
      );
      await session.run(
         `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${data}')`,
      );
      await session.run("CREATE SCHEMA lake.extracts");
      session.closeSync();
      // An environment with no package is not created.
      const first = writeSourcePackage("first");
      cleanups.push(first.cleanup);
      const ducklake = {
         catalog: { postgresConnection: { ...pg, databaseName: catalogDb } },
         storage: { bucketUrl: data },
      };
      server = await spawnServer({
         serverRoot: temp("root"),
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: "e",
                  packages: [{ name: "first", location: first.dir }],
                  connections: [
                     ...CASES.map((c) => connectionOf(c, "one")),
                     {
                        name: "credible",
                        type: "ducklake",
                        managed: true,
                        ducklakeConnection: ducklake,
                     },
                  ],
                  storageDestinations: [
                     {
                        name: "credible",
                        type: "ducklake",
                        ducklakeConnection: {
                           ...ducklake,
                           destinationSchema: "extracts",
                        },
                     },
                  ],
               },
            ],
         },
         env: {
            PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED: "true",
            PUBLISHER_MATERIALIZATION_SCHEDULER_INTERVAL_MS: "1000",
            COUNTED_PLANS_FILE: plansFile,
         },
         preload: path.join(import.meta.dir, "preload", "counted_plans.ts"),
      });
      await server.waitUntilServing();
   });

   afterAll(async () => {
      await server?.stop();
      lake?.closeSync();
      for (const origin of Object.values(origins)) await origin.close();
      for (const db of [catalogDb, ...Object.values(databases)]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin
         ?.runSQL(`DROP ROLE IF EXISTS ${otherUser}`)
         .catch(() => undefined);
      await admin?.close();
      for (const cleanup of cleanups) cleanup();
   });

   it("a host's build sent between the edit and the next plan is refused, and the next plan's is built", async () => {
      await publish("hosted");
      const one = await addressOf("hosted");
      let refused: Json = {};
      const whileRefused = await plansMade("hosted", async () => {
         await lead("hosted", "two");
         refused = await run("hosted", instructing(one));
      });
      expect(whileRefused).toBe(0);
      expect(failureOf(refused, one)).toMatchObject(REFUSED);
      expect(String(failureOf(refused, one)?.reason)).not.toContain(
         databases.two,
      );
      expect(await written(one)).toEqual({});

      // Planned again, it has another name, which the other database's rows are under.
      expect(await plansMade("hosted", () => check("hosted"))).toBe(1);
      expect(await plansMade("hosted", () => check("hosted"))).toBe(0);
      const two = await addressOf("hosted");
      expect(two).not.toBe(one);
      expect(failureOf(await run("hosted", instructing(two)), two)).toBe(
         undefined,
      );
      expect([await written(one), await written(two)]).toEqual([
         {},
         { g1: ["two"] },
      ]);
   });

   it("a check plans again after each edit that leads elsewhere, there, back and twice in a row, and not when the names still hold", async () => {
      await publish("back");
      const one = await addressOf("back");
      const checked = () => plansMade("back", () => check("back"));
      await lead("back", "two");
      expect(await checked()).toBe(1);
      const two = await addressOf("back");
      await lead("back", "one");
      expect(await checked()).toBe(1);
      expect(await addressOf("back")).toBe(one);
      expect(await checked()).toBe(0);
      await lead("back", "two");
      await lead("back", "three");
      expect(await checked()).toBe(1);
      const three = await addressOf("back");
      expect(new Set([one, two, three]).size).toBe(3);
      // Away and back before anything asks: the names never stopped holding.
      await lead("back", "one");
      await lead("back", "three");
      expect(await checked()).toBe(0);
      await lead("back", "one");
      expect(await checked()).toBe(1);

      expect(failureOf(await run("back", instructing(one)), one)).toBe(
         undefined,
      );
      expect([
         await written(one),
         await written(two),
         await written(three),
      ]).toEqual([{ g1: ["one"] }, {}, {}]);
   });

   it("a standalone run plans again and builds under the new name", async () => {
      await publish("auto");
      const one = await addressOf("auto");
      await lead("auto", "two");
      let built: Json = {};
      expect(
         await plansMade("auto", async () => {
            built = await run("auto", {});
         }),
      ).toBe(1);
      const two = await addressOf("auto");
      expect([built.status, failureOf(built, two)]).toEqual([
         "MANIFEST_FILE_READY",
         undefined,
      ]);
      expect([await written(one), await written(two)]).toEqual([
         {},
         { g1: ["two"] },
      ]);
   });

   it("so does a scheduled run", async () => {
      await publish("timed", "* * * * *");
      const one = await addressOf("timed");
      const before = plansOf("timed");
      await lead("timed", "two");
      const isBuilt = await pollUntil(async () => {
         const { body } = await send("GET", "/packages/timed/materializations");
         return (body as unknown as Json[]).some((m) =>
            ENDED.includes(String(m.status)),
         );
      }, 150_000);
      expect(isBuilt).toBe(true);
      expect(plansOf("timed") - before).toBe(1);
      const two = await addressOf("timed");
      expect(two).not.toBe(one);
      expect(await written(one)).toEqual({});
      expect((await written(two)).g1).toEqual(["two"]);
   });

   it("an edit made and undone while the build reads is refused", async () => {
      await publish("during");
      const one = await addressOf("during");
      const holder = new Client({
         connectionString: `postgres://${pg.userName}:${pg.password}@${pg.host}:${pg.port}/${databases.one}`,
      });
      await holder.connect();
      await holder.query(
         "BEGIN; LOCK TABLE public.during IN ACCESS EXCLUSIVE MODE",
      );
      const isReadWaiting = () =>
         pollUntil(async () => {
            const { rows } = await holder.query(
               "SELECT 1 FROM pg_locks WHERE relation = 'public.during'::regclass AND NOT granted",
            );
            return rows.length > 0;
         }, 30_000);
      const id = await start("during", instructing(one));
      expect(await isReadWaiting()).toBe(true);
      await lead("during", "two");
      await lead("during", "one");
      await holder.end();
      await ended("during", id);
      expect(await written(one)).toEqual({});
      // The name is free: the next run writes it.
      expect(failureOf(await run("during", instructing(one)), one)).toBe(
         undefined,
      );
      expect(await written(one)).toEqual({ g1: ["one"] });
   });

   it("an edit of who signs in changes nothing", async () => {
      await publish("password");
      const one = await addressOf("password");
      await lead("password", "one", {
         userName: otherUser,
         password: "other",
      });
      let built: Json = {};
      const whileBuilt = await plansMade("password", async () => {
         built = await run("password", instructing(one));
      });
      expect([whileBuilt, failureOf(built, one)]).toEqual([0, undefined]);
      expect(await plansMade("password", () => check("password"))).toBe(0);
      expect(await addressOf("password")).toBe(one);
      expect(await written(one)).toEqual({ g1: ["one"] });
   });
});
