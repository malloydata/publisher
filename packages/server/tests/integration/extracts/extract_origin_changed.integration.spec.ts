// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's table is named for the database its origin connection led to
 * when the extract was planned. After an edit that leads the connection to
 * another database, a host's run of the name before is refused as it is
 * created, and one that reads while the edit comes writes nothing. That
 * refusal plans the extract again, as the next check of the version does, and
 * a standalone or scheduled run before it builds. An edit that keeps the
 * database changes nothing. Plans are counted (preload/counted_plans.ts).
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
   "append",
   "merge",
   "back",
   "older",
   "slow",
   "slowauto",
   "slowmove",
   "busy",
   "auto",
   "timed",
   "during",
   "password",
   "named",
   "namedfail",
   "namedaway",
] as const;
type Case = (typeof CASES)[number];

const INCREMENTAL: Partial<Record<Case, string>> = {
   append: ' refresh="incremental" watermark="at"',
   merge: ' refresh="incremental" watermark="at" merge_key="id"',
};
const modelOf = (c: Case) => `source: d is pg_${c}.table('public.${c}')
#(extract) into="credible.${c}"${INCREMENTAL[c] ?? ""}
query: x is d -> { select: id, org, at }
`;

describe.skipIf(!url)("an extract whose origin's database changed", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `origin_changed_catalog_${token}`;
   const databases = {
      one: `origin_changed_one_${token}`,
      two: `origin_changed_two_${token}`,
      three: `origin_changed_three_${token}`,
   };
   /** When each origin's row is from: a later database's is newer. */
   const AT = { one: "2026-01-01", two: "2026-06-01", three: "2026-09-01" };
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
         .split(/\r?\n/)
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

   async function publish(c: Case, schedule?: string, version = "1.0.0") {
      const dir = temp(c);
      fs.writeFileSync(path.join(dir, "m.malloy"), modelOf(c));
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({
            name: c,
            version,
            ...(schedule ? { materialization: { schedule } } : {}),
         }),
      );
      const { status, body } = await send("POST", "/packages", {
         name: c,
         location: dir,
      });
      expect([status, body.message]).toEqual([200, undefined]);
      // Its first check is the one that learns what the origins hold.
      await check(c, version);
   }

   /** The address the plan gives the package's extract now. */
   async function addressOf(c: Case, version = "1.0.0"): Promise<string> {
      const { status, body } = await send(
         "GET",
         `/packages/${c}/build-plan?versionId=${version}`,
      );
      expect(status).toBe(200);
      const [entry] = Object.values(body.sources as Record<string, Json>);
      return String(entry!.sourceEntityId);
   }
   const planLanded = async (c: Case) => {
      const isLanded = await pollUntil(
         async () =>
            (await send("GET", `/packages/${c}/build-plan`)).status === 200,
         30_000,
      );
      expect(isLanded).toBe(true);
   };
   /** Asks the origins of the package's extracts again, which plans them again. */
   async function check(c: Case, version = "1.0.0") {
      const { status } = await send(
         "POST",
         `/packages/${c}/versions/${version}/checks`,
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
   const create = (c: Case, body: unknown) =>
      send("POST", `/packages/${c}/materializations?versionId=1.0.0`, body);
   async function start(c: Case, body: unknown): Promise<string> {
      const made = await create(c, body);
      expect([made.status, made.body.message]).toEqual([201, undefined]);
      return String(made.body.id);
   }
   /** That a host's run of `body` is refused as it is created, and starts none. */
   async function expectRefused(c: Case, body: unknown) {
      const runs = async () =>
         (await send("GET", `/packages/${c}/materializations`)).body;
      const before = await runs();
      const { status, body: refused } = await create(c, body);
      expect({ ...refused, status }).toMatchObject({
         status: 409,
         reason: "EXTRACT_ORIGIN_CHANGED",
         retry: "none",
      });
      expect(String(refused.message)).not.toContain(databases.two);
      expect(await runs()).toEqual(before);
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

   /** The run of `body` as it ended, `edit` made while its read of the first origin waits. */
   async function whileItReads(
      c: Case,
      body: unknown,
      edit: () => Promise<void>,
   ): Promise<Json> {
      await lead(c, "one");
      await check(c);
      const holder = new Client({
         connectionString: `postgres://${pg.userName}:${pg.password}@${pg.host}:${pg.port}/${databases.one}`,
      });
      await holder.connect();
      try {
         await holder.query(
            `BEGIN; LOCK TABLE public.${c} IN ACCESS EXCLUSIVE MODE`,
         );
         const id = await start(c, body);
         const isReadWaiting = await pollUntil(async () => {
            const { rows } = await holder.query(
               `SELECT 1 FROM pg_locks WHERE relation = 'public.${c}'::regclass AND NOT granted`,
            );
            return rows.length > 0;
         }, 30_000);
         expect(isReadWaiting).toBe(true);
         await edit();
         await holder.query("COMMIT");
         return await ended(c, id);
      } finally {
         await holder.end();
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
               `CREATE TABLE public.${c} (id bigint PRIMARY KEY, org text, at timestamp)`,
            );
            await origin.runSQL(
               `INSERT INTO public.${c} VALUES (1, '${name}', '${AT[name]}')`,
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

   it("a host's run of the name before is refused as it is created, and the plan then has the new name", async () => {
      await publish("hosted");
      const one = await addressOf("hosted");
      await lead("hosted", "two");
      expect(
         await plansMade("hosted", () =>
            expectRefused("hosted", instructing(one)),
         ),
      ).toBe(1);
      const two = await addressOf("hosted");
      expect(two).not.toBe(one);
      // The first check since the edit holds what it found; no later one plans.
      await check("hosted");
      expect(await plansMade("hosted", () => check("hosted"))).toBe(0);
      expect(failureOf(await run("hosted", instructing(two)), two)).toBe(
         undefined,
      );
      // Sent again, it names no extract of the plan.
      const again = await create("hosted", instructing(one));
      expect([again.status, again.body.reason]).toEqual([
         400,
         "BUILD_INSTRUCTIONS_INVALID",
      ]);
      expect([await written(one), await written(two)]).toEqual([
         {},
         { g1: ["two"] },
      ]);
   });

   it.each(["append", "merge"] as const)(
      "an incremental extract (%s) never takes the other database's rows, and goes on from its own once set back",
      async (c) => {
         await publish(c);
         const one = await addressOf(c);
         const first = await run(c, instructing(one));
         const base = (first.manifest as { entries: Record<string, Json> })
            .entries[one]!;
         const next = {
            buildInstructions: {
               sources: [
                  {
                     sourceEntityId: one,
                     materializedTableId: "g2",
                     physicalTableName: base.physicalTableName,
                     destination: "credible",
                     generation: 2,
                     extract: {
                        mode: "incremental",
                        base: { generation: 1, entry: base },
                     },
                  },
               ],
            },
         };
         await lead(c, "two");
         await expectRefused(c, next);
         expect(await written(one)).toEqual({ g1: ["one"] });

         const overtaken = await whileItReads(c, next, async () => {
            await lead(c, "two");
            await lead(c, "one");
         });
         expect(overtaken.status).toBe("FAILED");
         expect(await written(one)).toEqual({ g1: ["one"] });

         await origins.one!.runSQL(
            `INSERT INTO public.${c} VALUES (2, 'one, later', '2026-02-01')`,
         );
         expect(failureOf(await run(c, next), one)).toBe(undefined);
         expect(await written(one)).toEqual({ g1: ["one", "one, later"] });
      },
   );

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

   it("an older version is refused the name of before too, once a newer one was published after the edit", async () => {
      await publish("older");
      const one = await addressOf("older");
      await lead("older", "two");
      await publish("older", undefined, "2.0.0");
      const newer = await addressOf("older", "2.0.0");
      expect(newer).not.toBe(one);
      await expectRefused("older", instructing(one));
      expect(await addressOf("older")).toBe(newer);
      expect(await written(one)).toEqual({});
   });

   it("runs asked for while a slow plan is made join it, and the one after it lands is built", async () => {
      await publish("slow");
      const one = await addressOf("slow");
      await lead("slow", "two");
      const made = await plansMade("slow", async () => {
         fs.writeFileSync(`${plansFile}.hold`, "");
         try {
            const answerOf = async () => {
               const { status, body } = await create("slow", instructing(one));
               return [status, body.reason];
            };
            // Each asked before the one before it was answered, at 10 s.
            const first = answerOf();
            await Bun.sleep(4_000);
            const second = answerOf();
            await Bun.sleep(4_000);
            const third = answerOf();
            expect(await Promise.all([first, second, third])).toEqual([
               [409, "EXTRACT_ORIGIN_CHANGED"],
               [409, "EXTRACT_ORIGIN_CHANGED"],
               [409, "EXTRACT_ORIGIN_CHANGED"],
            ]);
            // And the ones after it, which wait for no plan.
            expect(await answerOf()).toEqual([503, "BUILD_PLAN_REFRESHING"]);
         } finally {
            fs.rmSync(`${plansFile}.hold`, { force: true });
         }
         await planLanded("slow");
      });
      expect(made).toBe(1);
      const two = await addressOf("slow");
      expect(failureOf(await run("slow", instructing(two)), two)).toBe(
         undefined,
      );
      expect([await written(one), await written(two)]).toEqual([
         {},
         { g1: ["two"] },
      ]);
   });

   it("a further edit while a slow plan is made starts another, which lands", async () => {
      await publish("slowmove");
      const one = await addressOf("slowmove");
      await lead("slowmove", "two");
      const made = await plansMade("slowmove", async () => {
         fs.writeFileSync(`${plansFile}.hold`, "");
         try {
            const first = create("slowmove", instructing(one));
            await Bun.sleep(3_000);
            await lead("slowmove", "three");
            const second = create("slowmove", instructing(one));
            await Bun.sleep(1_000);
            fs.rmSync(`${plansFile}.hold`);
            expect((await first).status).toBe(409);
            expect((await second).status).toBe(409);
         } finally {
            fs.rmSync(`${plansFile}.hold`, { force: true });
         }
         await planLanded("slowmove");
      });
      expect(made).toBe(2);
      const three = await addressOf("slowmove");
      expect(failureOf(await run("slowmove", instructing(three)), three)).toBe(
         undefined,
      );
      expect(await written(three)).toEqual({ g1: ["three"] });
   });

   it("with its connections as they were, no check, query or create starts a plan, while one is made or after it", async () => {
      const at = "/packages/busy/versions/1.0.0";
      const planned: Record<string, number> = {};
      const count = async (step: string, act: () => Promise<unknown>) => {
         planned[step] = await plansMade("busy", async () => {
            await act();
            // What a step leaves to go on after its answer counts too.
            await Bun.sleep(2_000);
         });
      };
      await publish("busy");
      const address = await addressOf("busy");
      const built = await run("busy", instructing(address));
      const { entries } = built.manifest as Json;
      // A manifest named again at the same place is not bound again, and starts no
      // plan: each bind here names the other of two that hold the same.
      const files = ["m1.json", "m2.json"].map((name) =>
         path.join(temp("manifest"), name),
      );
      for (const file of files) {
         fs.writeFileSync(
            file,
            JSON.stringify({
               builtAt: new Date().toISOString(),
               strict: false,
               entries,
            }),
         );
      }
      const bind = async () => {
         const file = files.shift()!;
         files.push(file);
         const { status, body } = await send("PUT", `${at}/manifest`, {
            manifestLocation: file,
         });
         expect([status, body.message]).toEqual([200, undefined]);
      };
      const query = () =>
         send("POST", "/packages/busy/models/m.malloy/query", {
            query: "run: x",
         });
      const ask = async () => {
         await check("busy");
         await query();
         return (await create("busy", instructing(address, 2))).status;
      };
      await count("bind", bind);
      await count("check", () => check("busy"));
      await count("three checks", async () => {
         for (let n = 0; n < 3; n++) await check("busy");
      });
      await count("query", query);
      fs.writeFileSync(`${plansFile}.hold`, "");
      try {
         await count("bind held", bind);
         await count("asks while held", async () => {
            for (let n = 0; n < 3; n++) planned[`create ${n}`] = await ask();
         });
         await count("bind held again", bind);
      } finally {
         fs.rmSync(`${plansFile}.hold`, { force: true });
      }
      await count("landing", () => planLanded("busy"));
      await count("new password", async () => {
         await lead("busy", "one", {
            userName: otherUser,
            password: "other",
         });
         for (let n = 0; n < 2; n++) await check("busy");
      });
      await count("create", async () => {
         planned["create status"] = await ask();
      });
      // A bind may make the plan again itself, once.
      for (const step of ["bind", "bind held", "bind held again"]) {
         expect(planned[step]).toBeLessThanOrEqual(1);
      }
      expect(planned).toMatchObject({
         check: 0,
         "three checks": 0,
         query: 0,
         "create 0": 503,
         "create 1": 503,
         "create 2": 503,
         "asks while held": 0,
         landing: 0,
         "new password": 0,
         "create status": 201,
         create: 0,
      });
   });

   it("so do standalone runs, and a later edit is planned again", async () => {
      await publish("slowauto");
      await lead("slowauto", "two");
      const made = await plansMade("slowauto", async () => {
         fs.writeFileSync(`${plansFile}.hold`, "");
         try {
            const first = await run("slowauto", {});
            expect(first.status).toBe("FAILED");
            for (let n = 0; n < 2; n++) {
               const { status, body } = await create("slowauto", {});
               expect([status, body.reason]).toEqual([
                  503,
                  "BUILD_PLAN_REFRESHING",
               ]);
            }
         } finally {
            fs.rmSync(`${plansFile}.hold`, { force: true });
         }
         await planLanded("slowauto");
      });
      expect(made).toBe(1);
      const two = await addressOf("slowauto");
      await lead("slowauto", "three");
      expect(
         await plansMade("slowauto", async () => {
            expect((await run("slowauto", {})).status).toBe(
               "MANIFEST_FILE_READY",
            );
         }),
      ).toBe(1);
      const three = await addressOf("slowauto");
      expect([await written(two), await written(three)]).toEqual([
         {},
         { g1: ["three"] },
      ]);
   });

   /** A host's manifest of the case's one generation, and how it names it. */
   async function hostOf(c: Case) {
      await publish(c);
      const address = await addressOf(c);
      const { manifest } = await run(c, instructing(address));
      const manifestLocation = path.join(temp("manifest"), "m.json");
      fs.writeFileSync(
         manifestLocation,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: (manifest as Json).entries,
         }),
      );
      const name = async () => {
         const at = `/packages/${c}/versions/1.0.0/manifest`;
         const { status, body } = await send("PUT", at, { manifestLocation });
         expect([status, body.message]).toEqual([200, undefined]);
      };
      return { address, name };
   }
   /** An edit binds its versions again after its answer. */
   const editIsBound = () => Bun.sleep(2_000);

   it("the same manifest named after an edit plans over where the connection leads, there and back, and once", async () => {
      const { address: one, name } = await hostOf("named");
      await name();
      expect(await plansMade("named", name)).toBe(0);
      await lead("named", "two");
      await editIsBound();
      await name();
      const two = await addressOf("named");
      expect(two).not.toBe(one);
      await lead("named", "one");
      await editIsBound();
      await name();
      expect(await addressOf("named")).toBe(one);
      expect(await plansMade("named", name)).toBe(0);
      // A reload in between takes nothing from it.
      const reloaded = await send(
         "GET",
         "/packages/named?versionId=1.0.0&reload=true",
      );
      expect(reloaded.status).toBe(200);
      await name();
      expect(await addressOf("named")).toBe(one);
   });

   it("the same manifest named after a plan that failed makes it again", async () => {
      const { address, name } = await hostOf("namedfail");
      fs.writeFileSync(`${plansFile}.fail`, "");
      try {
         await name();
      } finally {
         fs.rmSync(`${plansFile}.fail`, { force: true });
      }
      await name();
      expect(await addressOf("namedfail")).toBe(address);
   });

   it("the same manifest named after its managed database was away answers from the copy", async () => {
      const { name } = await hostOf("namedaway");
      const open = (isOpen: boolean) =>
         admin.runSQL(
            `ALTER DATABASE ${catalogDb} WITH ALLOW_CONNECTIONS ${isOpen}`,
         );
      const ask = async () => {
         const at = "/packages/namedaway/models/m.malloy/query";
         const { status, body } = await send("POST", at, { query: "run: x" });
         return [status, body.reason ?? body.servedFrom];
      };
      await open(false);
      try {
         await admin.runSQL(
            `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '${catalogDb}'`,
         );
         await name();
         expect(await ask()).toEqual([503, "EXTRACT_CATALOG_UNREADABLE"]);
      } finally {
         await open(true);
      }
      await name();
      expect(await ask()).toEqual([200, "extract"]);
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

   it("an edit made and undone while the build reads fails the run, which writes nothing", async () => {
      await publish("during");
      const one = await addressOf("during");
      const overtaken = await whileItReads(
         "during",
         instructing(one),
         async () => {
            await lead("during", "two");
            await lead("during", "one");
         },
      );
      expect(overtaken.status).toBe("FAILED");
      expect(String(overtaken.error)).toContain("was edited to");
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
