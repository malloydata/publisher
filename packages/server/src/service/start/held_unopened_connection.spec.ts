// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package that is served with no version, over a connection that no longer opens:
 * a load that finds it so leaves the package as it answers, and says why. `far` leads
 * to another Publisher, so only an open connection tells its dialect.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { InputCheckPendingError, internalErrorToHttpError } from "../../errors";
import { PackageController } from "../../controller/package.controller";
import { logger } from "../../logger";
import { registerExecuteQueryTool } from "../../mcp/tools/execute_query_tool";
import { registerReloadPackageTool } from "../../mcp/tools/reload_package_tool";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { testRetrieval } from "../../test_helpers/test_retrieval";
import { QueryUseCase } from "../../usecases/query";
import { parsePackageName } from "../core/identity";
import { unrecordedAudit } from "../governance/access_record";
import { withModel } from "../package/load_package";
import { QuerySlots } from "../query/query_concurrency";
import {
   type EnvironmentStore,
   packageLoadProblems,
} from "../server_root/environment_store";

const PKG = "dev";
const HERE = "source: here is warehouse.sql('SELECT 1 AS id')";
const THERE = "source: there is far.sql('SELECT 2 AS id')";
const FILES = { "here.malloy": HERE, "there.malloy": THERE };
const EDITED = { "here.malloy": `${HERE}\nsource: more is here` };
/** The other Publisher refuses its text. */
const WRONG = "source: wrong is far.sql('SELECT nope AS id')";
const ANSWERS = { rows: ['{"id":2}'] };
/** What a query of a file hears when the load could not read for it. */
const FILE_REFUSED = {
   refused: { message: expect.stringContaining("cannot answer") },
};

let stand: HeldServer;
let folder: string;
/** The other Publisher. It takes the token `good`. */
let remote: ReturnType<typeof Bun.serve>;
let restore: () => void;
/** The requests that `remote` had. */
let asked: string[];
let refusesSql: boolean;

beforeEach(async () => {
   asked = [];
   refusesSql = false;
   remote = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: answer });
   stand = await heldServer();
   ({ restore } = installSettings({
      env: {
         PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true",
         PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         PUBLISHER_PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0",
      },
   }));
   folder = path.join(fs.realpathSync(stand.directory), "source");
   connect("good");
}, 60_000);
afterEach(async () => {
   restore();
   await stand.close();
   await remote.stop(true);
}, 60_000);

async function answer(request: Request): Promise<Response> {
   const what = new URL(request.url).pathname.split("/").at(-1)!;
   asked.push(what);
   const refuse = (status: number, message: string) =>
      Response.json({ code: status, message }, { status });
   const token = request.headers.get("authorization");
   if (token !== "Bearer good") return refuse(401, "unauthorized");
   if (what === "far") {
      const attributes = {
         dialectName: "duckdb",
         isPool: false,
         canPersist: false,
         canStream: false,
      };
      return Response.json({ name: "far", type: "duckdb", attributes });
   }
   if (refusesSql) return refuse(400, "no such thing");
   if (what === "sqlSource") {
      const { sqlStatement } = (await request.json()) as {
         sqlStatement: string;
      };
      if (sqlStatement.includes("nope")) return refuse(400, "no such thing");
      const source = {
         type: "sql_select",
         name: "x",
         dialect: "duckdb",
         connection: "far",
         selectStr: sqlStatement,
         fields: [{ name: "id", type: "number", numberType: "integer" }],
      };
      return Response.json({ source: JSON.stringify(source) });
   }
   const data = JSON.stringify({ rows: [{ id: 2 }], totalRows: 1 });
   return Response.json({ data });
}

const environment = () => stand.server.environment;
/** Edits the connections: `far` has `accessToken`, or there is no `far`. */
const connect = (accessToken: string | undefined, port = remote.port) =>
   environment().updateConnections(configOf(accessToken, port));
const configOf = (accessToken: string | undefined, port = remote.port) =>
   buildEnvironmentMalloyConfig(
      [
         {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         },
         ...(accessToken === undefined
            ? []
            : [
                 {
                    name: "far",
                    type: "publisher" as const,
                    publisherConnection: {
                       connectionUri: `http://127.0.0.1:${port}/api/v0/environments/o/connections/far`,
                       accessToken,
                    },
                 },
              ]),
      ],
      stand.directory,
   );
const write = (files: Record<string, string>) =>
   writePackageFiles(folder, files, { manifest: { name: PKG } });
async function open(files: Record<string, string> = FILES) {
   write(files);
   await environment().setLiveRoot(PKG, folder);
   await environment().addPackage(PKG);
}
const now = () => environment().getPackage(parsePackageName(PKG));
/** What watch mode does on a save. */
const save = () => environment().getPackage(parsePackageName(PKG), true);
/** What `?reload=true` and `reload_package` do. */
const reload = () =>
   environment().getPackage(parsePackageName(PKG), true, {
      refreshSchemas: true,
   });
const ask = async (source: string, file = source) =>
   withModel(await now(), `${file}.malloy`, (model) =>
      answerTo(model!, `run: ${source} -> { select: id }`),
   );
const refusalOf = (load: Promise<unknown>) =>
   load.then(
      () => undefined,
      (error: Error) => internalErrorToHttpError(error),
   );
const problems = () => packageLoadProblems("e1", environment());

const PATHS = [
   ["a reload", reload],
   ["a save", save],
] as const;

it.each(PATHS)(
   "leaves the package as it answers at %s whose connection is refused, until one that opens",
   async (_, load) => {
      await open();
      const before = await now();
      expect(await ask("there")).toMatchObject(ANSWERS);
      connect("");
      write(EDITED);

      const refusal = await refusalOf(load());
      expect(refusal).toMatchObject({
         status: 424,
         json: {
            reason: "INPUTS_REFUSED",
            inputFindings: [
               { code: "load-check-incomplete", detail: { connection: "far" } },
            ],
         },
      });
      const { message } = refusal!.json as { message: string };
      expect(message).toContain("is not loaded again, and answers as before");
      expect(message).toContain("Connection far could not be opened.");
      expect(message).toContain("HTTP 401");
      expect(problems()).toMatchObject([
         { package: PKG, stale: true, message },
      ]);
      expect(await now()).toBe(before);
      expect(await ask("here")).toMatchObject({ rows: ['{"id":1}'] });
      // The edit is not served either.
      expect(await ask("more", "here")).toHaveProperty("refused");
      // Its connection refuses the query, and not the load its file.
      expect(await ask("there")).toMatchObject({
         refused: { message: expect.stringContaining("HTTP 401") },
      });

      connect("good");
      expect(await ask("there")).toMatchObject(ANSWERS);
      await load();
      expect(problems()).toEqual([]);
      expect(await ask("there")).toMatchObject(ANSWERS);
      expect(await ask("more", "here")).toMatchObject({ rows: ['{"id":1}'] });
   },
   60_000,
);

it("tells an agent whole why reload_package did not load, and answers its queries as before", async () => {
   type Answer = {
      isError?: boolean;
      content: { resource: { text: string } }[];
   };
   const tools = new Map<string, (params: object) => Promise<Answer>>();
   const server = {
      registerTool: (
         name: string,
         _: unknown,
         run: (params: object) => Promise<Answer>,
      ) => tools.set(name, run),
   } as never;
   const store = {
      getEnvironment: async () => environment(),
   } as unknown as EnvironmentStore;
   const packages = new PackageController(store, testRetrieval(store));
   registerReloadPackageTool(server, packages);
   const queries = new QueryUseCase(store, new QuerySlots());
   registerExecuteQueryTool(server, store, queries);
   const where = { environmentName: "e1", packageName: PKG };
   const query = (source: string) =>
      tools.get("execute_query")!({
         ...where,
         modelPath: `${source}.malloy`,
         query: `run: ${source} -> { select: id }`,
      });

   await open();
   connect("");
   const refused = await refusalOf(reload());
   const { message } = refused!.json as { message: string };
   expect(message).toContain("Connection far could not be opened.");
   expect(message).toContain("HTTP 401");
   const answer = await tools.get("reload_package")!(where);
   expect(answer.isError).toBe(true);
   // As REST has it, to its last word.
   expect(JSON.stringify(answer)).toContain(
      JSON.stringify(JSON.stringify(message)).slice(3, -3),
   );
   const rowsOf = ({ content }: Answer) =>
      JSON.parse(content[0].resource.text).rows;
   expect(rowsOf(await query("here"))).toEqual([{ id: 1 }]);
   connect("good");
   expect(rowsOf(await query("there"))).toEqual([{ id: 2 }]);
}, 60_000);

it("says why a connection does not open with no credential", async () => {
   await open();
   const config = configOf("good");
   const { connections } = config.malloyConfig;
   const lookup = connections.lookupConnection.bind(connections);
   connections.lookupConnection = async (name) => {
      if (name !== "far") return lookup(name);
      throw new Error("no login for postgres://ann:hunter2@db/sales");
   };
   environment().updateConnections(config);
   const warned = spyOn(logger, "warn");
   let logged: string;
   let refusal: string;
   try {
      refusal = JSON.stringify(await refusalOf(reload()));
      logged = JSON.stringify(warned.mock.calls);
   } finally {
      warned.mockRestore();
   }
   expect(logged).toContain(
      "A connection that a package reads cannot be opened",
   );
   expect(logged).toContain("no login for");
   expect(logged).not.toContain("hunter2");
   expect(refusal).toContain("Connection far could not be opened.");
   expect(refusal).toContain("no login for");
   expect(refusal + JSON.stringify(problems())).not.toContain("hunter2");
}, 60_000);

it.each(PATHS)(
   "is to be tried again at %s whose connection is not reached",
   async (_, load) => {
      await open();
      const before = await now();
      connect("good", 1);
      expect(await refusalOf(load())).toMatchObject({ status: 503 });
      expect(problems()).toMatchObject([{ package: PKG, stale: true }]);
      expect(await now()).toBe(before);
      connect("good");
      await load();
      expect(problems()).toEqual([]);
      expect(await ask("there")).toMatchObject(ANSWERS);
   },
   60_000,
);

it("refuses only the file that reads such a connection at a first load, and takes edits of the others", async () => {
   connect("");
   await open();
   expect(await ask("here")).toMatchObject({ rows: ['{"id":1}'] });
   expect(await ask("there")).toMatchObject(FILE_REFUSED);

   write(EDITED);
   for (const load of [save, reload]) {
      await load();
      expect(await ask("more", "here")).toMatchObject({ rows: ['{"id":1}'] });
      expect(await ask("there")).toMatchObject(FILE_REFUSED);
   }
   connect("good");
   await reload();
   expect(await ask("there")).toMatchObject(ANSWERS);
}, 60_000);

it("opens nothing at a save after no edit of a connection", async () => {
   await open();
   asked = [];
   write(EDITED);
   await save();
   expect(asked).toEqual([]);
   expect(await ask("more", "here")).toMatchObject({ rows: ['{"id":1}'] });
   expect(await ask("there")).toMatchObject(ANSWERS);
}, 60_000);

it("says of a connection that is not configured any more what the compiler says", async () => {
   await open();
   const before = await now();
   connect(undefined);
   const refusal = await refusalOf(reload());
   expect(refusal).toMatchObject({ status: 424 });
   expect(JSON.stringify(refusal)).toContain("No connection named");
   expect(JSON.stringify(refusal)).not.toContain("could not be opened");
   expect(await now()).toBe(before);
}, 60_000);

it("tells a query why its connection did not open, and quotes no address and no token", async () => {
   await open();
   const answered = async () =>
      refusalOf(
         withModel(await now(), "there.malloy", (model) =>
            model!.runQuery(unrecordedAudit(), {
               query: "run: there -> { select: id }",
               givens: {},
            }),
         ),
      );
   connect("not-this-one");
   // The second is told by what the first found.
   for (const answer of [await answered(), await answered()]) {
      expect(answer).toMatchObject({
         status: 400,
         json: {
            message: expect.stringMatching(
               /^Query execution failed: Connection "far": .*\(HTTP 401\).*Fix: run `cred login`/,
            ),
         },
      });
      expect(JSON.stringify(answer)).not.toMatch(/127\.0\.0\.1|not-this-one/);
   }
   // Nobody listens there.
   connect("good", 9);
   const unreachable = await answered();
   expect(unreachable).toMatchObject({
      status: 502,
      json: { reason: "CONNECTION_FAILED" },
   });
   expect(JSON.stringify(unreachable)).not.toContain("127.0.0.1");
}, 60_000);

it("has the build of what reads it wait, and no other, and throws nothing at a run", async () => {
   await open();
   const pkg = await now();
   const build = (source: string) =>
      withModel(pkg, `${source}.malloy`, async (model) => {
         const modelDef = model!.getModelDef()!;
         return pkg.buildRefusal(source, modelDef.contents[source], modelDef);
      });
   connect("");
   // The second is told by what the first found.
   for (const refusal of [await build("there"), await build("there")]) {
      expect(refusal).toBeInstanceOf(InputCheckPendingError);
   }
   expect(await build("here")).toBeUndefined();
   connect("good");
   expect(await build("there")).toBeUndefined();
}, 60_000);

/** What a load can find refused: the first is as it was before the second was told of. */
const REFUSALS = [
   ["SQL text", () => (refusesSql = true)],
   ["connection", () => connect("")],
] as const;

it.each(REFUSALS)(
   "goes on for a run that loads it again over a refused %s, and /status says nothing of it",
   async (_, refuse) => {
      await open();
      const before = await now();
      refuse();
      expect(await refusalOf(before.loadAgainForRun!())).toMatchObject({
         status: 424,
      });
      expect(await now()).toBe(before);
      expect(problems()).toEqual([]);
   },
   60_000,
);

it.each(REFUSALS)(
   "goes on with its publisher.json as it was after a change of that over a refused %s",
   async (_, refuse) => {
      await open();
      const before = await now();
      const file = path.join(folder, "publisher.json");
      const text = fs.readFileSync(file, "utf8");
      // After an edit of a connection, a change reads everything again.
      connect("good");
      refuse();
      const patched = environment().updatePackage(PKG, {
         name: PKG,
         queryableSources: "all",
      });
      expect(await refusalOf(patched)).toMatchObject({ status: 424 });
      expect(await now()).toBe(before);
      expect(fs.readFileSync(file, "utf8")).toBe(text);
      expect(problems()).toEqual([]);
   },
   60_000,
);

it("says of a new file whose SQL text is refused that, and not that its connection does not open", async () => {
   await open();
   write({ "wrong.malloy": WRONG });
   for (const load of [save, reload]) {
      expect(await refusalOf(load())).toMatchObject({
         status: 424,
         json: { inputFindings: [{ code: "load-sql-refused" }] },
      });
      const [{ message }] = problems();
      expect(message).toContain("(1 error)");
      expect(message).not.toContain("could not be opened");
   }
}, 60_000);

it.each(PATHS)(
   "keeps a file that answers at %s whose connection is refused, beside one whose SQL text was refused before",
   async (_, load) => {
      await open({ ...FILES, "wrong.malloy": WRONG });
      const before = await now();
      expect(await ask("there")).toMatchObject(ANSWERS);
      connect("");
      expect(await refusalOf(load())).toMatchObject({ status: 424 });
      expect(await now()).toBe(before);
      connect("good");
      expect(await ask("there")).toMatchObject(ANSWERS);
   },
   60_000,
);

it("of a published version, compiles nothing at a reload", async () => {
   await stand.server.publish(FILES);
   connect("");
   asked = [];
   const name = parsePackageName("pkg");
   const before = await environment().getPackage(name);
   const again = await environment().getPackage(name, true, {
      refreshSchemas: true,
   });
   expect(again).toBe(before);
   expect(asked).toEqual([]);
   expect(packageLoadProblems("e1", environment())).toEqual([]);
}, 60_000);
