// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package that is served with no version, whose connection becomes another kind of
 * database: what reads it is refused until the connection is set back or a reload
 * succeeds (docs/inputs.md, §2). `far` can lead to another Publisher, whose dialect only
 * an open connection tells.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as net from "net";
import * as path from "path";
import type { components } from "../../api";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { installSettings } from "../../test_helpers/settings_env";
import { pollUntil } from "../../test_helpers/poll";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { parsePackageName } from "../core/identity";
import { withModel } from "../package/load_package";
import { packageLoadProblems } from "../server_root/environment_store";

type Connection = components["schemas"]["Connection"];

const PKG = "dev";
const MODEL = `source: orders is far.table('orders') extend { measure: n is count() }
#(authorize) true
source: ruled is far.table('orders') extend { measure: n is count() }
source: over_ruled is ruled -> { group_by: id } extend { measure: n is count() }
source: by_sql is far.sql("SELECT id FROM orders") extend { measure: n is count() }
source: joins is far.table('orders') extend { join_one: r is orders on r.id = id; measure: n is count() }
source: here is warehouse.sql("SELECT 1 AS id") extend { measure: n is count() }
#(materialize) name="stored"
source: stored is orders -> { group_by: id; aggregate: total is n } extend { measure: n is count() }
`;
const FILES = {
   "shop.malloy": MODEL,
   "report.malloy": `## artifact { layout=grid tiles=["tile"] }
import "shop.malloy"
query: tile is orders -> { aggregate: n }
`,
};
const READ_FAR = ["orders", "ruled", "over_ruled", "by_sql", "joins", "stored"];
const ANSWERS = { rows: ['{"n":1}'] };
const REFUSED = {
   refused: {
      name: "SourceRefusedError",
      message: expect.stringMatching(
         /a connection that .* reads? through is now another kind of database\. Set the connection back to the kind of database that the package was loaded on, and the package answers again with no reload\./,
      ),
   },
};
/** What `/status` says of the package while something of it is refused. */
const CHANGED = {
   package: PKG,
   stale: true,
   message:
      'Connection "far" changed since the package was loaded, so sources that read through it are refused. Set the connection back, and they answer again with no reload. Or change the package\'s files where they do not fit, and reload the package.',
};
const told = () => packageLoadProblems("e", environment());

const SETTINGS = {
   PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true",
   PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
   PUBLISHER_PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0",
};

let stand: HeldServer;
let folder: string;
let restore: () => void;
/** Where a changed `far` leads: it counts who connects, and answers nobody. */
let nobody: net.Server;
let connected: number;
/** Another Publisher, over a connection of `remoteDialect`. */
let remote: ReturnType<typeof Bun.serve>;
let remoteDialect: string;
/** How often it was asked to run SQL. */
let ranRemotely: number;
/** How often a load read a table of it. */
let readRemotely: number;
/** What it waits for before it says of its connection what it is. */
let mayAnswer: Promise<void>;
/** How often it was asked that: one opening can reach it as two requests. */
let askedKind: number;

beforeEach(async () => {
   connected = 0;
   ranRemotely = 0;
   readRemotely = 0;
   remoteDialect = "postgres";
   mayAnswer = Promise.resolve();
   askedKind = 0;
   nobody = net.createServer((socket) => {
      connected++;
      socket.destroy();
   });
   await new Promise<void>((done) => nobody.listen(0, "127.0.0.1", done));
   remote = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: answer });
   stand = await heldServer();
   ({ restore } = installSettings({ env: SETTINGS }));
   folder = path.join(fs.realpathSync(stand.directory), "source");
}, 60_000);
afterEach(async () => {
   restore();
   await stand.close();
   await remote.stop(true);
   await new Promise((done) => nobody.close(done));
}, 60_000);

async function answer(request: Request): Promise<Response> {
   const { pathname } = new URL(request.url);
   const table = {
      connection: "far",
      dialect: remoteDialect,
      fields: [{ name: "id", type: "number", numberType: "integer" }],
   };
   if (pathname.endsWith("/connections/far")) {
      const dialectName = remoteDialect;
      askedKind++;
      await mayAnswer;
      const attributes = {
         dialectName,
         isPool: false,
         canPersist: false,
         canStream: false,
      };
      return Response.json({ name: "far", type: dialectName, attributes });
   }
   if (pathname.endsWith("/sqlSource")) {
      const { sqlStatement } = (await request.json()) as {
         sqlStatement: string;
      };
      const source = {
         ...table,
         type: "sql_select",
         name: "x",
         selectStr: sqlStatement,
      };
      return Response.json({ source: JSON.stringify(source) });
   }
   if (pathname.includes("/tables/")) {
      readRemotely++;
      const source = {
         ...table,
         type: "table",
         name: "orders",
         tablePath: "orders",
      };
      return Response.json({
         resource: "orders",
         source: JSON.stringify(source),
      });
   }
   if (pathname.endsWith("/connections/test")) return Response.json({});
   ranRemotely++;
   const data = JSON.stringify({ rows: [{ n: 1 }], totalRows: 1 });
   return Response.json({ data });
}

const duckdb = (): Partial<Connection> => ({
   type: "duckdb",
   duckdbConnection: {
      setupSQL: "CREATE TABLE IF NOT EXISTS orders AS SELECT 1 AS id",
   },
});
const mysql = (): Partial<Connection> => ({
   type: "mysql",
   mysqlConnection: {
      host: "127.0.0.1",
      port: (nobody.address() as net.AddressInfo).port,
      database: "d",
      user: "u",
      password: "p",
   },
});
const proxy = (): Partial<Connection> => ({
   type: "publisher",
   publisherConnection: {
      connectionUri: `http://127.0.0.1:${remote.port}/api/v0/environments/o/connections/far`,
      accessToken: "t",
   },
});

const environment = () => stand.server.environment;
/** Edits `far`, as a PATCH of it does. */
const connect = (far: Partial<Connection>) =>
   environment().updateConnections(
      buildEnvironmentMalloyConfig(
         [
            { name: "warehouse", ...duckdb() },
            { name: "far", ...far },
         ] as Connection[],
         stand.directory,
      ),
   );
/** Served where it is, as a watched environment's is, or from the environment's own folder. */
async function open(isWatched = true) {
   if (!isWatched) folder = path.join(environment().getEnvironmentPath(), PKG);
   writePackageFiles(folder, FILES, { manifest: { name: PKG } });
   if (isWatched) await environment().setLiveRoot(PKG, folder);
   await environment().addPackage(PKG);
}
const reload = () =>
   environment()
      .getPackage(parsePackageName(PKG), true, { refreshSchemas: true })
      .then(
         () => "loaded",
         () => "failed",
      );
const ask = async (query: string, file = "shop.malloy") =>
   withModel(
      await environment().getPackage(parsePackageName(PKG)),
      file,
      (model) => answerTo(model!, query),
   );
const count = (source: string) => ask(`run: ${source} -> { aggregate: n }`);
const tile = () => ask("run: tile", "report.malloy");
/** Undefined too where the file does not compile over the connection as it is. */
const shownSql = () =>
   environment()
      .compileSource(PKG, "shop.malloy", "run: orders -> { select: id }", true)
      .then(
         ({ sql }) => sql,
         () => undefined,
      );

async function expectAnswers() {
   for (const source of [...READ_FAR, "here"]) {
      expect([source, await count(source)]).toMatchObject([source, ANSWERS]);
   }
   expect(await tile()).toMatchObject(ANSWERS);
   expect(await shownSql()).toContain("SELECT");
}
async function expectRefused() {
   for (const source of READ_FAR) {
      expect([source, await count(source)]).toMatchObject([source, REFUSED]);
   }
   expect(await tile()).toMatchObject(REFUSED);
   expect(await count("here")).toMatchObject(ANSWERS);
}

describe.each([
   ["watched", true],
   ["in the environment's folder", false],
])("a package that is %s", (_, isWatched) => {
   it("is refused on a connection of another kind, also after a reload that fails, until it is set back", async () => {
      connect(duckdb());
      await open(isWatched);
      await expectAnswers();
      expect(told()).toEqual([]);
      connect(mysql());
      expect(told()).toMatchObject([CHANGED]);
      await expectRefused();
      expect(connected).toBe(0);
      expect(await shownSql()).toBeUndefined();
      expect(await reload()).toBe("failed");
      connected = 0;
      await expectRefused();
      expect(connected).toBe(0);
      connect(duckdb());
      expect(told()).toMatchObject([
         { message: expect.not.stringContaining("changed since") },
      ]);
      await expectAnswers();
   }, 90_000);
});

/** Why a run that began before may not build `stored` now, asked before each table. */
const midRun = async () => {
   const pkg = await environment().getPackage(parsePackageName(PKG));
   return withModel(pkg, "shop.malloy", async (model) => {
      const modelDef = model!.getModelDef()!;
      const { stored } = modelDef.contents;
      return pkg.buildRefusal("stored", stored, modelDef);
   });
};

it("answers from no table that was stored on it before, and builds none", async () => {
   connect(duckdb());
   await open();
   expect(await stand.server.build(PKG)).toMatchObject({ failures: [] });
   expect(await count("stored")).toMatchObject({
      ...ANSWERS,
      servedFrom: "database",
   });
   expect(await midRun()).toBeUndefined();
   connect(mysql());
   expect(await midRun()).toMatchObject(REFUSED.refused);
   expect(await count("stored")).toMatchObject(REFUSED);
   expect(await stand.server.build(PKG)).toMatchObject({ built: [] });
}, 90_000);

it("answers on the new kind once a reload of it succeeds", async () => {
   connect(proxy());
   await open();
   expect(await count("orders")).toMatchObject(ANSWERS);
   connect(duckdb());
   await expectRefused();
   expect(await reload()).toBe("loaded");
   expect(told()).toEqual([]);
   await expectAnswers();
}, 90_000);

it("refuses for a proxy by the kind of its remote", async () => {
   connect(duckdb());
   await open();
   connect(proxy());
   const opens = spyOn(environment(), "getMalloyConnection");
   const first = [count("orders"), count("orders"), tile()];
   for (const answer of await Promise.all(first)) {
      expect(answer).toMatchObject(REFUSED);
   }
   expect(opens.mock.calls).toEqual([["far"]]);
   await expectRefused();
   expect(told()).toMatchObject([CHANGED]);
   expect(ranRemotely).toBe(0);

   // Its remote is the same kind.
   remoteDialect = "duckdb";
   connect(proxy());
   expect(await count("orders")).toMatchObject(ANSWERS);
   expect(told()).toEqual([]);
}, 90_000);

it("is not loaded again for a run over a proxy of another kind, which opens to tell", async () => {
   connect(duckdb());
   await open();
   const loaded = await environment().getPackage(parsePackageName(PKG));
   connect(proxy());
   await expect(loaded.loadAgainForRun!()).rejects.toThrow(
      "A connection changed since it was loaded",
   );
   expect(readRemotely).toBe(0);
   expect(await environment().getPackage(parsePackageName(PKG))).toBe(loaded);
}, 90_000);

it("is judged by the settings of now, where an edit comes while a proxy opens", async () => {
   connect(duckdb());
   await open();
   const gate = Promise.withResolvers<void>();
   mayAnswer = gate.promise;
   remoteDialect = "duckdb";
   connect(proxy());
   const inFlight = count("orders");
   expect(await pollUntil(async () => askedKind > 0, 10_000)).toBe(true);
   connect(mysql());
   gate.resolve();
   expect(await inFlight).toMatchObject(REFUSED);
   expect(ranRemotely + connected).toBe(0);
}, 90_000);

it("builds no table of a version on a connection of another kind, where breaks are only reported", async () => {
   const { restore } = installSettings({
      env: { ...SETTINGS, PUBLISHER_REFUSE_ON_DRIFT: "false" },
   });
   try {
      connect(duckdb());
      await stand.server.publish({ "shop.malloy": MODEL });
      expect(await stand.server.build()).toMatchObject({ failures: [] });
      connect(mysql());
      expect(await stand.server.build()).toMatchObject({
         built: [],
         failures: [expect.stringContaining("Set the connection back")],
      });
   } finally {
      restore();
   }
}, 90_000);

describe("a version", () => {
   const ask = async () =>
      withModel(await stand.server.loaded(), "shop.malloy", (model) =>
         answerTo(model!, "run: orders -> { aggregate: n }"),
      );
   const REFUSED = {
      refused: {
         name: "SourceRefusedError",
         message: expect.stringContaining(
            "a connection that it reads through is now another kind of database. Set the connection back to the kind of database that the version was published on",
         ),
      },
   };

   beforeEach(async () => {
      connect(duckdb());
      await stand.server.publish({ "shop.malloy": MODEL });
      expect(await ask()).toMatchObject(ANSWERS);
   }, 60_000);

   it("is refused on a proxy of another kind, and answers once it is set back", async () => {
      connect(proxy());
      const opens = spyOn(environment(), "getMalloyConnection");
      for (const answer of await Promise.all([ask(), ask(), ask()])) {
         expect(answer).toMatchObject(REFUSED);
      }
      expect(opens.mock.calls).toEqual([["far"]]);
      connect(duckdb());
      expect(await ask()).toMatchObject(ANSWERS);
      connect(proxy());
      expect(await ask()).toMatchObject(REFUSED);
      expect(ranRemotely).toBe(0);
   }, 90_000);

   it("answers no query by what a proxy was before an edit", async () => {
      const gate = Promise.withResolvers<void>();
      mayAnswer = gate.promise;
      remoteDialect = "duckdb";
      connect(proxy());
      const inFlight = ask();
      expect(await pollUntil(async () => askedKind > 0, 10_000)).toBe(true);
      mayAnswer = Promise.resolve();
      remoteDialect = "postgres";
      connect(proxy());
      gate.resolve();
      expect(await inFlight).not.toMatchObject(ANSWERS);
      expect(await ask()).toMatchObject(REFUSED);
      expect(ranRemotely).toBe(0);
   }, 90_000);
});
