// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version captured in part is captured again: each input is read again, what cannot be
 * read now is as the kept part has it, and the part stays where a file that answers would
 * be lost all the same. `away` does not open when the version is published.
 */

import { afterEach, beforeEach, expect, it, mock, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { components } from "../../api";
import { VersionController } from "../../controller/version.controller";
import { internalErrorToHttpError } from "../../errors";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { CaptureTries } from "../inputs/capture_tries";
import * as inputReads from "../inputs/read_inputs";
import { withModel } from "../package/load_package";

type ApiConnection = components["schemas"]["Connection"];

const VERSION = {
   environmentName: "e1",
   packageName: "pkg",
   versionId: "2.0.0",
};
/** `strict` answers from its table or not at all. */
const GOOD = `source: s is warehouse.table('orders') extend { measure: n is count() }
#(materialize)
source: kept is s -> { group_by: region; aggregate: n }
#(materialize) freshness.window=1h freshness.fallback=refuse
source: strict is s -> { group_by: region; aggregate: n; order_by: region }`;
const NOT_OPENED = {
   connectionName: "away",
   handle: "connection:",
   reason: "not_finished",
};
const GONE = {
   connectionName: "away",
   handle: "gone",
   reason: "table_unreadable",
};
const STORED = { kept: "database", strict: "database" };

let stand: HeldServer;
let restore: () => void;
beforeEach(async () => {
   stand = await heldServer();
   ({ restore } = installSettings({
      env: {
         PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true",
         PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
      },
   }));
   await closes();
}, 60_000);
afterEach(async () => {
   mock.restore();
   restore();
   await stand.close();
}, 60_000);

const versions = () => stand.server.environment.getVersionService()!;
const loaded = async () =>
   (await versions().getLoaded("pkg", VERSION.versionId))!.loaded;

async function configureAway(connection: ApiConnection) {
   const { environment } = stand.server;
   const others = environment
      .listApiConnections()
      .filter(({ name }) => name !== "away");
   await environment.update({
      name: environment.getEnvironmentName(),
      connections: [...others, connection],
   });
   stand.server.forgetSchemas();
}
/** Nothing listens there, and only an open connection tells its dialect. */
const closes = () =>
   configureAway({
      name: "away",
      type: "publisher",
      publisherConnection: {
         connectionUri:
            "http://127.0.0.1:1/api/v0/environments/e/connections/c",
      },
   });
/** From here on `away` opens. It has a table `t`. */
const opens = (
   setupSQL = "CREATE OR REPLACE TABLE t AS SELECT 1 AS id",
   fingerprint?: string,
) =>
   configureAway({
      name: "away",
      type: "duckdb",
      duckdbConnection: { setupSQL },
      ...(fingerprint && { fingerprint }),
   });
/** What a query of the version, and time, bring: its next capture. */
async function captured() {
   await stand.held.tryNow(VERSION);
   await stand.held.captureWaiting();
}

/** Publishes `GOOD` beside a file over `table`, and `more`, and binds a table to each stored source. */
async function publish(
   table: string,
   connection = "away",
   more: Record<string, string> = {},
) {
   const source = path.join(stand.directory, "source");
   writePackageFiles(
      source,
      {
         "good.malloy": GOOD,
         "other.malloy": `source: s is ${connection}.table('${table}')`,
         ...more,
      },
      { manifest: { name: "pkg", version: VERSION.versionId } },
   );
   await versions().publish(
      "pkg",
      (to) => fs.promises.cp(source, to, { recursive: true }),
      { sourceLocation: source, promotion: "on-publish", accepted: true },
   );
   await stand.server.warehouse.runSQL(
      "CREATE TABLE built AS SELECT 'east' AS region, 9::BIGINT AS n",
   );
   const { sources } = (await loaded()).getBuildPlan()!;
   const entries = Object.values(sources ?? {}).map(
      ({ sourceEntityId, name }) => [
         sourceEntityId,
         {
            ...withNativeSchema(
               {
                  sourceEntityId: sourceEntityId!,
                  sourceName: name!,
                  physicalTableName: "built",
                  connectionName: "warehouse",
               },
               [
                  { name: "region", type: "VARCHAR" },
                  { name: "n", type: "BIGINT" },
               ],
            ),
            dataAsOf: new Date().toISOString(),
         },
      ],
   );
   const manifest = path.join(stand.directory, "manifest.json");
   fs.writeFileSync(
      manifest,
      JSON.stringify({ strict: false, entries: Object.fromEntries(entries) }),
   );
   await versions().setManifest("pkg", VERSION.versionId, manifest);
   expect(await stored()).toEqual(STORED);
}

const ask = async (file: string, query: string) =>
   withModel(await loaded(), file, (model) => answerTo(model!, query));
/** Where each stored source answers from. */
async function stored(): Promise<Record<string, unknown>> {
   const from = async (source: string) => {
      const answer = await ask(
         "good.malloy",
         `run: ${source} -> { select: * }`,
      );
      const { refused, servedFrom } = answer as {
         refused?: { name: string };
         servedFrom?: unknown;
      };
      return refused?.name ?? servedFrom;
   };
   return { kept: await from("kept"), strict: await from("strict") };
}
const answers = async (file: string) =>
   !("refused" in ((await ask(file, "run: s -> { select: * }")) as object));

/** The list of a publish's answer, and that of the contract route. */
async function lists(): Promise<unknown[]> {
   const route = new VersionController({
      getEnvironment: async () => stand.server.environment,
   } as never).getContract("e1", "pkg", VERSION.versionId);
   const refused = await route.then(
      () => undefined,
      (error: Error) => internalErrorToHttpError(error),
   );
   return [
      (await loaded()).missingInputs().missingInputs,
      (refused!.json as { missingInputs?: unknown }).missingInputs,
   ];
}

type Reader = ReturnType<typeof inputReads.nativeTypes>;
const typesUnread = (path: string) => typesUnreadOf(new Set([path]));
/** Until it is called back, no catalog says the types of a table that one of `paths` names then. */
function typesUnreadOf(paths: ReadonlySet<string>): () => void {
   const { nativeTypes, typesBefore031 } = inputReads;
   const unread = {
      unread: "catalog_query_failed" as const,
      detail: "Its catalog gave no answer.",
   };
   const without = (reader: Reader): Reader => ({
      ...reader,
      tables: async (tables) =>
         Object.fromEntries(
            Object.entries(await reader.tables(tables)).map(
               ([key, reading]) => [
                  key,
                  [...paths].some((path) => key.includes(path))
                     ? unread
                     : reading,
               ],
            ),
         ),
   });
   // A version that a manifest is named for is captured by the rule of 0.30.x too.
   const reads = [
      spyOn(inputReads, "nativeTypes").mockImplementation((...args) =>
         without(nativeTypes(...args)),
      ),
      spyOn(inputReads, "typesBefore031").mockImplementation((...args) =>
         without(typesBefore031(...args) as Reader),
      ),
   ];
   return () => reads.forEach((read) => read.mockRestore());
}

const over = (table: string, more = "") =>
   `source: s is warehouse.table('${table}')${more}`;
async function run(...statements: string[]) {
   for (const sql of statements) await stand.server.warehouse.runSQL(sql);
   stand.server.forgetSchemas();
}
const heldNow = () => {
   const version = stand.held.get(VERSION)!;
   if (version.state !== "loaded") throw new Error(version.state);
   return version;
};
const savedFiles = () =>
   heldNow()
      .record.current.compiled!.version.files.flatMap(({ path, state }) =>
         state === "saved" ? path : [],
      )
      .sort();
const isWhole = () => heldNow().uncaptured !== true;
/** The contract, whole or not: each input's columns as `name:type/the database's type`. */
async function contract(): Promise<Record<string, string[]>> {
   const { store } = stand.server;
   const key = ["env-1", "pkg", VERSION.versionId] as const;
   const whole = await store.getWholeVersionContract!(...key);
   const { inputs } = (
      whole
         ? JSON.parse(whole.file).schema
         : JSON.parse((await store.getCaptureRequests!(...key))!).part.contract
   ) as {
      inputs: {
         handle: string;
         columns: { name: string; type: string; nativeType?: string }[];
      }[];
   };
   return Object.fromEntries(
      inputs.map(({ handle, columns }) => [
         handle,
         columns.map((c) => `${c.name}:${c.type}/${c.nativeType ?? "-"}`),
      ]),
   );
}
const UNREAD = {
   connectionName: "warehouse",
   handle: "orders",
   reason: "not_finished",
};

for (const table of ["gone", "t"]) {
   it(`says what is in the way once the connection has opened, and keeps the stored sources, restarts included: ${table}`, async () => {
      await publish(table);
      expect(await lists()).toEqual([[NOT_OPENED], [NOT_OPENED]]);
      const back = typesUnread("orders");
      await opens();
      const lacks = table === "gone" ? [GONE] : [];
      for (const restarts of [false, true, false]) {
         if (restarts) await stand.restart({ captures: false });
         else await captured();
         expect(await stored()).toEqual(STORED);
         expect(await lists()).toEqual([
            [...lacks, UNREAD],
            [...lacks, UNREAD],
         ]);
         expect(await answers("other.malloy")).toBe(table === "t");
      }
      back();
      await captured();
      expect(await stored()).toEqual(STORED);
      expect(isWhole()).toBe(table === "t");
      if (table === "gone") expect(await lists()).toEqual([[GONE], [GONE]]);
   }, 60_000);
}

it("keeps a file that answered once, and the stored sources, through faults that follow each other", async () => {
   await publish("t", "away", { "mid.malloy": over("mid") });
   const back = typesUnread("orders");
   await run("CREATE TABLE mid AS SELECT 1 AS id");
   await captured();
   expect(savedFiles()).toEqual(["good.malloy", "mid.malloy"]);
   await run("DROP TABLE mid");
   back();
   await opens();
   await captured();
   expect(savedFiles()).toEqual(["good.malloy", "mid.malloy", "other.malloy"]);
   expect(await stored()).toEqual(STORED);
}, 60_000);

it("answers at the first try in an outage of six hours, and is whole at the first after it", async () => {
   await publish("orders", "warehouse", { "mid.malloy": over("mid") });
   const back = typesUnread("orders");
   await run("CREATE TABLE mid AS SELECT 1 AS id");
   const began = Date.now();
   const begin = spyOn(CaptureTries.prototype, "begin");
   /** The minutes in which queries, one each minute, start a try. */
   const tries = async (from: number, to: number, until: () => boolean) => {
      const at: number[] = [];
      for (let minute = from; minute <= to && !until(); minute++) {
         const before = begin.mock.calls.length;
         stand.held.triedByQuery(VERSION, new Date(began + minute * 60_000));
         if (begin.mock.calls.length === before) continue;
         at.push(minute);
         await stand.held.tryNow(VERSION);
      }
      return at;
   };
   expect(
      await tries(1, 360, () => savedFiles().includes("mid.malloy")),
   ).toHaveLength(1);
   const { loadedAt } = heldNow();
   await tries(2, 360, () => false);
   // A capture that finds the same is not loaded.
   expect(heldNow().loadedAt).toBe(loadedAt);
   expect(await stored()).toEqual(STORED);
   back();
   expect(await tries(361, 1800, isWhole)).toHaveLength(1);
   expect(isWhole()).toBe(true);
}, 60_000);

it("loses no file that answers for one that could, where its connection does not open", async () => {
   await opens();
   await publish("t", "away", { "mid.malloy": over("mid") });
   await closes();
   await run("CREATE TABLE mid AS SELECT 1 AS id");
   await captured();
   await stand.restart({ captures: false });
   expect(savedFiles()).toEqual(["good.malloy", "other.malloy"]);
   await opens();
   await captured();
   expect(isWhole()).toBe(true);
}, 60_000);

it("uses a kept reading whatever it lacks", async () => {
   const back = typesUnread("customers");
   await publish("t", "away", { "live.malloy": over("customers") });
   await run("ALTER TABLE customers RENAME TO moved");
   await opens();
   await captured();
   expect(savedFiles()).toEqual(["good.malloy", "live.malloy", "other.malloy"]);
   await run("ALTER TABLE moved RENAME TO customers");
   back();
   await captured();
   expect(isWhole()).toBe(true);
   expect((await contract()).customers).toContain("id:number/INTEGER");
}, 60_000);

it.each([
   ["as it was", "one", "id:number/INTEGER"],
   ["changed", "two", "id:number/-"],
])(
   "a kept reading of a connection whose settings are %s",
   async (_, to, id) => {
      const trips = "CREATE OR REPLACE TABLE trips AS SELECT 1 AS id";
      await opens(trips, "one");
      await publish("trips", "away", {
         "late.malloy": "source: s is away.table('late')",
      });
      const back = typesUnread("trips");
      await opens(
         `${trips}; CREATE OR REPLACE TABLE late AS SELECT 1 AS id`,
         to,
      );
      await captured();
      expect(await contract()).toMatchObject({ trips: [id] });
      expect(savedFiles()).toHaveLength(3);
      back();
      await captured();
      expect(isWhole()).toBe(true);
      expect(await contract()).toMatchObject({ trips: ["id:number/INTEGER"] });
   },
   60_000,
);

it("mends a version whose connection led elsewhere, once it is corrected", async () => {
   await opens();
   await publish("t", "away", {
      "late.malloy": "source: s is away.table('late')",
   });
   await opens(
      "CREATE OR REPLACE TABLE t AS SELECT 'x' AS id, 2 AS more; CREATE OR REPLACE TABLE late AS SELECT 1 AS id",
   );
   await captured();
   for (const restarts of [false, true]) {
      if (restarts) await stand.restart();
      expect(isWhole()).toBe(true);
      expect(await answers("other.malloy")).toBe(true);
      expect(await answers("late.malloy")).toBe(true);
      expect((await contract()).t).toEqual([
         "id:string/VARCHAR",
         "more:number/INTEGER",
      ]);
   }
}, 60_000);

it("takes the types of a table that is only read live, once they are read", async () => {
   const back = typesUnread("customers");
   await publish("late", "warehouse", { "live.malloy": over("customers") });
   expect((await contract()).customers).toContain("id:number/-");
   // Its columns were read now, and the kept reading has no types either.
   await run(
      "ALTER TABLE customers ADD COLUMN vip VARCHAR",
      "CREATE TABLE late AS SELECT 1 AS id",
   );
   await captured();
   expect(savedFiles()).toHaveLength(3);
   expect((await contract()).customers).toContain("vip:string/-");
   back();
   await captured();
   expect(isWhole()).toBe(true);
   expect((await contract()).customers).toContain("id:number/INTEGER");
}, 60_000);

it("keeps no reading for a text with an unnamed column, which a new read names again", async () => {
   const { nativeTypes } = inputReads;
   spyOn(inputReads, "nativeTypes").mockImplementation((...args) => {
      const reader = nativeTypes(...args);
      return {
         ...reader,
         output: async (...of) => ({
            ...((await reader.output(...of)) as { columns: [] }),
            unnamed: [2],
         }),
      };
   });
   await publish("late", "warehouse", {
      "live.malloy": `source: s is warehouse.sql("SELECT id, 1 + 1 FROM customers")`,
   });
   await run(
      "CREATE TABLE late AS SELECT 1 AS id",
      "ALTER TABLE customers ALTER id TYPE VARCHAR",
   );
   await captured();
   expect(savedFiles()).toHaveLength(3);
   expect(Object.values(await contract())).toContainEqual(
      expect.arrayContaining(["id:string/VARCHAR"]),
   );
   expect(await lists()).toEqual(
      Array(2).fill([
         { connectionName: "warehouse", handle: "sql:", reason: "sql_refused" },
      ]),
   );
}, 60_000);

it("mends a file that lacked a column, beside one that reads the same table", async () => {
   await publish("late", "warehouse", {
      "live.malloy": over("customers"),
      "vip.malloy": over(
         "customers",
         " extend { dimension: v is concat(vip, 'x') }",
      ),
   });
   expect(await answers("vip.malloy")).toBe(false);
   await run("ALTER TABLE customers ADD COLUMN vip VARCHAR");
   await captured();
   expect(await answers("vip.malloy")).toBe(true);
   expect(await answers("live.malloy")).toBe(true);
}, 60_000);

it("reads the types of a table again with its columns", async () => {
   await run("CREATE TABLE things AS SELECT 1 AS id, 'a' AS name");
   await publish("late", "warehouse", {
      "vip.malloy": `source: b is warehouse.table('things') extend { dimension: v is concat(vip, 'x') }
#(materialize)
source: s is b -> { group_by: v, name }`,
   });
   await run(
      "CREATE OR REPLACE TABLE things AS SELECT 1 AS id, 7 AS name, 'v' AS vip",
      "CREATE TABLE late AS SELECT 1 AS id",
   );
   await captured();
   expect(isWhole()).toBe(true);
   expect((await contract()).things).toContain("name:number/INTEGER");
   expect((await contract()).things).toContain("vip:string/VARCHAR");
   expect(await answers("vip.malloy")).toBe(true);
}, 60_000);

it("is refused what reads a changed table until it answers more, restarts included", async () => {
   await publish("late", "warehouse", { "live.malloy": over("customers") });
   const before = await contract();
   await run("CREATE OR REPLACE TABLE customers AS SELECT 'x' AS id");
   for (let i = 0; i < 2; i++) {
      await stand.restart();
      expect(await answers("live.malloy")).toBe(false);
      expect(await contract()).toEqual(before);
   }
   await run("CREATE TABLE late AS SELECT 1 AS id");
   await captured();
   expect(isWhole()).toBe(true);
   expect((await contract()).customers).toEqual(["id:string/VARCHAR"]);
}, 60_000);

it("takes what a corrected connection leads to, while it waits for another input", async () => {
   const t = (id: string) => `CREATE OR REPLACE TABLE t AS SELECT ${id} AS id`;
   await opens(t("1"), "one");
   await publish("t", "away", { "late.malloy": over("late") });
   await opens(t("'x'"), "two");
   await captured();
   for (const restarts of [false, true]) {
      if (restarts) await stand.restart({ captures: false });
      expect(await answers("other.malloy")).toBe(true);
      expect((await contract()).t).toEqual(["id:string/VARCHAR"]);
      expect(isWhole()).toBe(false);
   }
}, 60_000);

it("waits with a new file while a changed table takes away one that answers", async () => {
   await publish("late", "warehouse", {
      "live.malloy": over(
         "customers",
         " extend { dimension: twice is id * 2 }",
      ),
   });
   await run(
      "CREATE OR REPLACE TABLE customers AS SELECT 5 AS num",
      "CREATE TABLE late AS SELECT 1 AS id",
   );
   await captured();
   expect(savedFiles()).toEqual(["good.malloy", "live.malloy"]);
   // Gone, it cannot be read, so its kept reading counts.
   await run("DROP TABLE customers");
   await captured();
   expect(savedFiles()).toHaveLength(3);
   await run("CREATE TABLE customers AS SELECT 5 AS id");
   await captured();
   expect(isWhole()).toBe(true);
}, 60_000);

for (const seed of [2, 5, 11]) {
   it(`loses nothing in a random sequence of faults and restarts: ${seed}`, async () => {
      let state = seed;
      const random = (n: number) => {
         state = (state * 1103515245 + 12345) & 0x7fffffff;
         return (state >> 8) % n;
      };
      await publish("t", "away", {
         "mid.malloy": over("mid"),
         "never.malloy": over("never"),
      });
      const unread = new Set<string>();
      typesUnreadOf(unread);
      const flipTypes = (name: string) =>
         unread.delete(name) || unread.add(name);
      let [orders, mid, away] = [true, false, false];
      const setAway = (isOpen: boolean) => {
         away = isOpen;
         return isOpen ? opens() : closes();
      };
      const setOrders = async (isThere: boolean) => {
         if (isThere === orders) return;
         orders = isThere;
         await run(
            isThere
               ? "ALTER TABLE moved RENAME TO orders"
               : "ALTER TABLE orders RENAME TO moved",
         );
      };
      const setMid = async (isThere: boolean) => {
         mid = isThere;
         await run(
            mid
               ? "CREATE OR REPLACE TABLE mid AS SELECT 1 AS id"
               : "DROP TABLE mid",
         );
      };
      const steps: Record<string, () => unknown> = {
         orders: () => setOrders(!orders),
         mid: () => setMid(!mid),
         away: () => setAway(!away),
         "types of orders": () => flipTypes("orders"),
         "types of mid": () => flipTypes("mid"),
         restart: () => stand.restart({ captures: false }),
         nothing: () => undefined,
      };
      const said: string[] = [];
      for (let i = 0; i < 25; i++) {
         const before = savedFiles();
         const name = Object.keys(steps)[random(7)];
         said.push(name);
         await steps[name]();
         if (name !== "restart") await captured();
         const now = savedFiles();
         const expected = new Set(before);
         // Else a new capture would lose it.
         if (name !== "restart" && (away || !before.includes("other.malloy"))) {
            if (mid) expected.add("mid.malloy");
            if (away) expected.add("other.malloy");
         }
         expect([said, now, await stored()]).toEqual([
            said,
            [...expected].sort(),
            STORED,
         ]);
      }
      unread.clear();
      await setOrders(true);
      await setMid(true);
      await setAway(true);
      await run("CREATE TABLE never AS SELECT 1 AS id");
      await captured();
      expect(isWhole()).toBe(true);
      expect(await stored()).toEqual(STORED);
   }, 170_000);
}
