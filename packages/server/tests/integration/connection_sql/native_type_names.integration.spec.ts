// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * A cast to a native type name that is more than one type, on every route that
 * compiles Malloy: refused before any SQL is made, so the connection's tables
 * stay as they were. The spec of the names themselves is
 * src/service/core/native_type_names.spec.ts.
 */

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
   spawnServer,
   type SpawnedServer,
   tempDir,
   writeSourcePackage,
} from "../../harness/spawn_server";

setDefaultTimeout(150_000);

const ENV = "e";
const TYPE = "int) as g) insert into other with b as (select cast(1 as int";
const INVALID = "is invalid";
const SOURCE = "source: s is own.table('kept')\n";
const CAST = `{ group_by: g is 1::'${TYPE}' } -> { select: g }`;

/** A package holding the cast, by the place it stands in. */
const PACKAGES: Record<string, Record<string, string>> = {
   in_query: { "m.malloy": `${SOURCE}query: q is s -> ${CAST}` },
   in_dimension: {
      "m.malloy": `${SOURCE}source: t is s extend { dimension: d is 1::'${TYPE}' }`,
   },
   in_filter: {
      "m.malloy": `source: t is own.table('kept') extend { where: 1::'${TYPE}' = 1 }`,
   },
   in_argument: {
      "m.malloy": `##! experimental.parameters\nsource: p(x::number is 1) is own.table('kept') extend { dimension: d is x }\nquery: q is p(x is 1::'${TYPE}') -> { group_by: d }`,
   },
   in_materialized: {
      "m.malloy": `${SOURCE}#(materialize)\nsource: t is s -> ${CAST}`,
   },
   in_report: {
      "m.malloy": SOURCE,
      "r.malloy": `## artifact { layout="linear" }\nimport "m.malloy"\nquery: q is s -> ${CAST}`,
   },
};
const NAMES = Object.keys(PACKAGES);

describe("a native type name that is more than one type", () => {
   let server: SpawnedServer;
   const dirs: { cleanup: () => void }[] = [];
   const root = tempDir("native-types-root-");
   const source = (name: string, files: Record<string, string>) => {
      const pkg = writeSourcePackage(name, files);
      dirs.push(pkg);
      return { name, location: pkg.dir };
   };
   const config = (names: string[]) => ({
      frozenConfig: false,
      environments: [
         {
            name: ENV,
            packages: [
               source("reader", {
                  "m.malloy": "source: o is own.table('other')",
               }),
               // Malloy drops a given's default it cannot type, the cast with it.
               source("dropped", {
                  "m.malloy": `##! experimental.givens\ngiven: G::number is 1::'${TYPE}'\n${SOURCE}`,
               }),
               source("plain", {
                  "m.malloy": `##! experimental.parameters\n${SOURCE}source: p(x::number is 1) is own.table('kept') extend { dimension: d is x }`,
               }),
               ...names.map((name) => source(name, PACKAGES[name])),
            ],
            connections: [
               {
                  name: "own",
                  type: "duckdb",
                  duckdbConnection: {
                     setupSQL:
                        "CREATE TABLE IF NOT EXISTS kept AS SELECT 1 AS n; " +
                        "CREATE TABLE IF NOT EXISTS other (v INTEGER);",
                  },
               },
            ],
         },
      ],
   });
   const env = { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" };
   const packages = () =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages`;
   const post = (url: string, body: unknown) =>
      fetch(url, {
         method: "POST",
         headers: {
            "content-type": "application/json",
            accept: "application/json, text/event-stream",
         },
         body: JSON.stringify(body),
      });
   const query = (name: string, text: string) =>
      post(`${packages()}/${name}/models/m.malloy/query`, {
         query: text,
         compactJson: true,
      });
   const tool = async (name: string, args: unknown) => {
      const res = await post(`http://127.0.0.1:${server.mcpPort}/mcp`, {
         jsonrpc: "2.0",
         id: 1,
         method: "tools/call",
         params: { name, arguments: args },
      });
      return res.text();
   };
   const rowsOfOther = async () => {
      const res = await query(
         "reader",
         "run: o -> { aggregate: n is count() }",
      );
      expect(res.status).toBe(200);
      return JSON.parse(((await res.json()) as { result: string }).result);
   };

   beforeAll(async () => {
      server = await spawnServer({
         serverRoot: root.dir,
         config: config(NAMES),
         env,
      });
      await server.waitUntilServing();
   });

   afterAll(async () => {
      await server?.stop();
      for (const d of [...dirs, root]) d.cleanup();
   });

   it("is a load error at boot, wherever it stands", async () => {
      const status = (await (
         await fetch(`${server.baseUrl}/api/v0/status`)
      ).json()) as { loadErrors?: { package?: string; message?: string }[] };
      expect(status.loadErrors?.map((e) => e.package).sort()).toEqual(
         [...NAMES].sort(),
      );
      for (const { message } of status.loadErrors ?? []) {
         expect(message).toContain(INVALID);
      }
   });

   it("is a 400 to a caller, on every route that takes Malloy", async () => {
      const text = `run: s -> ${CAST}`;
      const ran = await query("plain", text);
      expect(ran.status).toBe(400);
      expect(await ran.text()).toContain(INVALID);
      // An argument is read with no dialect, so Malloy asks nothing of it.
      for (const type of [TYPE, "int) -- it's"]) {
         const res = await query(
            "plain",
            `run: p(x is 1::"${type}") -> { group_by: d } -> { select: d }`,
         );
         expect([type, res.status]).toEqual([type, 400]);
         expect(await res.text()).toContain(INVALID);
      }

      for (const [scope, body] of [
         ["append", text],
         ["file", `${SOURCE}${text}`],
      ]) {
         const res = await post(`${packages()}/plain/models/m.malloy/compile`, {
            source: body,
            scope,
            includeSql: true,
         });
         const answer = await res.text();
         expect([scope, answer]).toEqual([
            scope,
            expect.stringContaining(INVALID),
         ]);
         expect(JSON.parse(answer).sql).toBeUndefined();
      }

      const dropped = await query(
         "dropped",
         "run: s -> { group_by: g is $G } -> { select: g }",
      );
      expect(dropped.status).toBe(400);
      expect(await dropped.text()).toContain("has no value and no default");

      const dryRun = await post(`${packages()}/plain/models/m.malloy/compile`, {
         source: `${SOURCE}query: q is s -> ${CAST}`,
         scope: "package",
      });
      expect(await dryRun.text()).toContain(INVALID);

      const at = {
         environmentName: ENV,
         packageName: "plain",
         modelPath: "m.malloy",
      };
      expect(await tool("execute_query", { ...at, query: text })).toContain(
         INVALID,
      );
      expect(await tool("compile_model", { ...at, source: text })).toContain(
         INVALID,
      );
      expect(await rowsOfOther()).toEqual([{ n: 0 }]);
   });

   it("is refused at publish, and one type still runs", async () => {
      const res = await post(packages(), source("late", PACKAGES.in_query));
      expect(res.status).toBe(424);
      expect(await res.text()).toContain(INVALID);

      const one = await query(
         "plain",
         "run: s -> { group_by: g is 1::'decimal(38,9)' }",
      );
      expect(one.status).toBe(200);
      expect(await rowsOfOther()).toEqual([{ n: 0 }]);
   });

   it("is read again from a stored version at the next boot", async () => {
      const good = `${SOURCE}query: q is s -> { group_by: n }`;
      const kept = await post(packages(), source("kept", { "m.malloy": good }));
      expect(kept.status).toBe(200);
      expect((await query("kept", "run: q")).status).toBe(200);
      await server.stop();

      // The version an earlier release would have stored.
      const stored = path.join(
         root.dir,
         "publisher_data",
         ENV,
         "kept",
         "1.0.0",
         "m.malloy",
      );
      expect(fs.readFileSync(stored, "utf8")).toBe(good);
      fs.writeFileSync(stored, PACKAGES.in_query["m.malloy"]);
      // Which has no compiled models.
      fs.rmSync(path.join(root.dir, "publisher_data", ".compiled"), {
         recursive: true,
      });
      server = await spawnServer({ serverRoot: root.dir, env });
      await server.waitUntilServing();

      const res = await query("kept", "run: q");
      expect(res.ok).toBe(false);
      expect(await res.text()).toContain(INVALID);
      expect(await rowsOfOther()).toEqual([{ n: 0 }]);
   });

   it("is a finding in check mode", async () => {
      const check = await spawnServer({
         config: config(["in_query"]),
         env: { ...env, GITHUB_ACTIONS: undefined },
         args: ["--check"],
      });
      try {
         expect(await check.waitForExit(120_000)).toBe(1);
         expect(check.stdout()).toContain(INVALID);
      } finally {
         await check.stop();
      }
   });
});
