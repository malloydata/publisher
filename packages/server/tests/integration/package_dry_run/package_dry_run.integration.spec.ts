// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * `POST …/packages?dryRun=true` over HTTP: the tree is loaded and checked as a
 * publish would, the answer is what a publish would answer, and nothing is
 * installed, listed or swapped in for the package already served.
 */

import {
   MAX_CONCURRENT_DRY_RUNS,
   PUBLISHER_DATA_DIR,
} from "../../../src/constants";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { createHash, randomUUID } from "crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { MalloyConfig } from "@malloydata/malloy";
import { logger } from "../../../src/logger";
import { Package } from "../../../src/service/package/package";
import { startRestE2E } from "../../harness/rest_e2e";
import { bootMainServer } from "../../harness/main_server";
import { parseEnvironmentName } from "../../../src/service/core/identity";

const ENV_NAME = "package-dry-run-env";
const ROWS = `duckdb.sql("select * from (values (1, 'web'), (2, 'store')) as t(id, channel)")`;

describe("a dry-run publish", () => {
   let server: Awaited<ReturnType<typeof startRestE2E>>;
   let api: string;
   let tempDir: string;

   const writePackage = (
      name: string,
      files: Record<string, string>,
      version = "1.0.0",
   ) => {
      const dir = fs.mkdtempSync(path.join(tempDir, `${name}-`));
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({ name, version }),
      );
      for (const [file, text] of Object.entries(files)) {
         fs.writeFileSync(path.join(dir, file), text);
      }
      return dir;
   };
   const post = async (name: string, location: string, dryRun: boolean) => {
      const res = await fetch(
         `${api}/environments/${ENV_NAME}/packages${dryRun ? "?dryRun=true" : ""}`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name, location }),
         },
      );
      return {
         status: res.status,
         json: (await res.json()) as Record<string, unknown>,
      };
   };
   const get = async (rel: string) => {
      const res = await fetch(`${api}${rel}`);
      return {
         status: res.status,
         json: (await res.json()) as Record<string, unknown>,
      };
   };
   const listed = async () =>
      (
         (await get(`/environments/${ENV_NAME}/packages`)).json as unknown as {
            name: string;
         }[]
      ).map((p) => p.name);

   beforeAll(async () => {
      tempDir = fs.mkdtempSync(path.join(os.tmpdir(), `${ENV_NAME}-`));
      server = await startRestE2E();
      api = `${server.baseUrl}/api/v0`;
      const created = await fetch(`${api}/environments`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({
            name: ENV_NAME,
            packages: [],
            connections: [],
         }),
      });
      expect(created.status).toBeLessThan(300);
   }, 120_000);

   afterAll(async () => {
      await fetch(`${api}/environments/${ENV_NAME}`, {
         method: "DELETE",
      }).catch(() => undefined);
      await server.stop();
      fs.rmSync(tempDir, { recursive: true, force: true });
   });

   it("answers a loadable tree with the package as it would load, and installs nothing", async () => {
      const location = writePackage("fresh", {
         "orders.malloy": `source: orders is ${ROWS}\n`,
      });
      const { status, json } = await post("fresh", location, true);
      expect(status).toBe(200);
      expect(json.name).toBe("fresh");
      expect(json.location).toBe(location);
      expect(json.latestVersion).toBeUndefined();
      expect(await listed()).not.toContain("fresh");
      expect(
         (await get(`/environments/${ENV_NAME}/packages/fresh`)).status,
      ).toBe(404);
   }, 60_000);

   // ms2data/service#7090: what a publish would build and serve, before it.
   it("previews what the package would build and serve, and the status of a published one agrees", async () => {
      const files = {
         "orders.malloy": `##! experimental.persistence
#(materialize) name="orders_t"
source: orders is ${ROWS} -> { select: * }

#(materialize) name="staging_t"
source: staging is ${ROWS} -> { group_by: channel }

source: orders_public is orders extend { measure: n is count() }
`,
         "index.malloy": `import "orders.malloy"\nexport { orders, orders_public }\n`,
      };
      const { status, json } = await post(
         "preview",
         writePackage("preview", files),
         true,
      );
      expect(status).toBe(200);
      const verdicts = json.serveVerdicts as {
         sourceName: string;
         verdict: string;
         reason?: string;
      }[];
      const staging = verdicts.find((v) => v.sourceName === "staging");
      expect(staging).toMatchObject({ verdict: "live", reason: "unreachable" });
      expect(verdicts.find((v) => v.sourceName === "orders")?.verdict).toBe(
         "awaiting_build",
      );
      const plan = json.buildPlan as {
         sources: Record<string, unknown>;
         omittedSources?: unknown[];
         omittedFiles?: unknown[];
      };
      expect(Object.keys(plan.sources).length).toBe(verdicts.length);
      // Every source planned: a complete plan says so.
      expect(plan.omittedSources).toEqual([]);
      expect(plan.omittedFiles).toEqual([]);
      expect(await listed()).not.toContain("preview");

      // Published, its serving state carries the same verdicts.
      expect(
         (await post("preview", writePackage("preview", files), false)).status,
      ).toBe(200);
      const served = (
         await get(`/environments/${ENV_NAME}/packages/preview/status`)
      ).json;
      expect(
         (
            served.serveVerdicts as { sourceName: string; reason?: string }[]
         ).map((v) => [v.sourceName, v.reason]),
      ).toEqual(verdicts.map((v) => [v.sourceName, v.reason]));
      // And each item its summary names reads as the dry run's line for it.
      type Line = { sourceID: string; state: string; serves: string };
      const line = (item: Line) => [item.sourceID, item.state, item.serves];
      const dryItems = (json.materializationSummary as { items: Line[] }).items;
      const servedItems = (served.materializationSummary as { items: Line[] })
         .items;
      expect(servedItems.length).toBeGreaterThan(0);
      for (const item of servedItems) {
         expect(
            line(dryItems.find((d) => d.sourceID === item.sourceID)!),
         ).toEqual(line(item));
      }
   }, 60_000);

   /**
    * Every file a dry run could write, with its content hash, and every row
    * of every table publisher.db holds: what a write by the dry run would
    * change. A dry run stages, loads and discards the tree inside its
    * environment's folder under `publisher_data/`, and reads the location it
    * is given, so those two trees are walked rather than the whole server
    * root: in tests the server root is `packages/server` itself, where other
    * suites, in this process and in others running at the same time, add and
    * remove files of their own.
    */
   const snapshot = async () => {
      const { environmentStore } = await bootMainServer();
      const storage = path.join(
         environmentStore.serverRootPath,
         PUBLISHER_DATA_DIR,
         ENV_NAME,
      );
      const files: Record<string, string> = {};
      const walk = (root: string, label: string, dir = root) => {
         // A folder the server retires in the background can vanish
         // mid-walk; its absence is read by the next snapshot.
         let entries: fs.Dirent[];
         try {
            entries = fs.readdirSync(dir, { withFileTypes: true });
         } catch (err) {
            if ((err as NodeJS.ErrnoException).code === "ENOENT") return;
            throw err;
         }
         for (const entry of entries) {
            const full = path.join(dir, entry.name);
            const rel = path.join(label, path.relative(root, full));
            if (entry.isDirectory()) walk(root, label, full);
            else {
               try {
                  if (entry.isSymbolicLink())
                     files[rel] = fs.readlinkSync(full);
                  else if (entry.isFile()) {
                     files[rel] = createHash("sha256")
                        .update(fs.readFileSync(full))
                        .digest("hex");
                  }
               } catch (err) {
                  if ((err as NodeJS.ErrnoException).code !== "ENOENT")
                     throw err;
               }
            }
         }
      };
      walk(storage, "storage");
      walk(tempDir, "locations");
      const db = environmentStore.storageManager.getDuckDbConnection();
      const tables = await db.all<{ name: string }>(
         "SELECT schema_name || '.' || table_name AS name FROM duckdb_tables() ORDER BY 1",
      );
      const rows: Record<string, string> = {};
      for (const { name } of tables) {
         const all = await db.all(`SELECT * FROM ${name}`);
         rows[name] = JSON.stringify(all, (_k, v) =>
            typeof v === "bigint" ? v.toString() : v,
         );
      }
      return { files, rows };
   };
   /**
    * Every path under the whole server root, file, folder or link, whose
    * relative path names `name`: the "nowhere else" check the scoped
    * snapshot cannot make. Other suites add and remove files there too, so
    * the caller compares only paths that name its own package.
    */
   const entriesNaming = async (name: string) => {
      const { environmentStore } = await bootMainServer();
      const root = environmentStore.serverRootPath;
      const found = new Set<string>();
      const walk = (dir: string) => {
         let entries: fs.Dirent[];
         try {
            entries = fs.readdirSync(dir, { withFileTypes: true });
         } catch (err) {
            if ((err as NodeJS.ErrnoException).code === "ENOENT") return;
            throw err;
         }
         for (const entry of entries) {
            const full = path.join(dir, entry.name);
            const rel = path.relative(root, full);
            if (rel.includes(name)) found.add(rel);
            if (entry.isDirectory()) walk(full);
         }
      };
      walk(root);
      return found;
   };
   /**
    * A snapshot once nothing else is writing: an earlier publish indexes its
    * catalog in the background, so wait for two equal reads in a row.
    */
   const settledSnapshot = async () => {
      let last = await snapshot();
      for (let i = 0; i < 50; i++) {
         await Bun.sleep(200);
         const next = await snapshot();
         if (JSON.stringify(next) === JSON.stringify(last)) return next;
         last = next;
      }
      throw new Error("the environment's storage never stopped changing");
   };

   it("summarizes each materialized item as the publish would leave it, writing nothing", async () => {
      const MZ_ROWS = `duckdb.sql("""SELECT * FROM (VALUES (1, 'A', 10), (2, 'B', 20), (3, 'A', 5)) AS t(id, category, amount)""")`;
      // Unique, so the walk of the whole server root matches no path another
      // suite owns (several write a summary.malloy under publisher_data).
      const name = `dry-run-summary-${randomUUID().slice(0, 8)}`;
      const location = writePackage(name, {
         "model.malloy": `##! experimental { persistence composite_sources }
source: raw is ${MZ_ROWS}

#(materialize)
source: whole is raw extend { dimension: small is amount < 6 }

#(materialize) refresh="incremental" watermark="id"
source: inc is raw -> { group_by: id, category; calculate: prev is lag(id) }

source: totals is raw extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`,
      });
      const before = await settledSnapshot();
      const namedBefore = await entriesNaming(name);
      const { status, json } = await post(name, location, true);
      // Time for any write the dry run left in the background to land.
      await Bun.sleep(1_000);
      const after = await snapshot();
      const namedAfter = await entriesNaming(name);
      expect(status).toBe(200);
      // Nothing written: no file in the environment's storage or the
      // location, no publisher.db row, and nothing naming the package
      // anywhere else under the server root.
      expect(after).toEqual(before);
      expect([...namedAfter].filter((p) => !namedBefore.has(p))).toEqual([]);
      expect(await listed()).not.toContain(name);

      type Item = {
         name: string;
         kind: string;
         state: string;
         serves: string;
         reason?: string;
         sourceEntityId?: string;
         facts?: unknown[];
      };
      const summary = json.materializationSummary as {
         mode: string;
         counts: Record<string, number>;
         items: Item[];
      };
      expect(summary).toBeDefined();
      const byName = Object.fromEntries(
         summary.items.map((item) => [item.name, item]),
      );
      const wholeId = byName.whole.sourceEntityId;
      const rollupId = summary.items.find(
         (item) => item.kind === "rollup",
      )?.sourceEntityId;
      expect(byName.whole).toMatchObject({
         kind: "materialize",
         state: "awaiting_build",
         serves: "after_build",
      });
      expect(byName.inc).toMatchObject({
         kind: "materialize", // `#(materialize)` on a source is `#(materialize)`'s synonym.
         state: "refused",
         serves: "not_judged",
      });
      expect(byName.inc.reason).toBeDefined();
      const rollup = summary.items.find((item) => item.kind === "rollup");
      expect(rollup).toMatchObject({ state: "awaiting_build" });
      // A dry run builds and binds nothing: no item claims a table.
      for (const item of summary.items) {
         expect(item.state).not.toBe("bound");
         expect(item.serves).not.toBe("serves");
         expect(item.facts).toBeUndefined();
      }
      expect(summary.counts.bound).toBe(0);
      expect(summary.counts.refused).toBe(1);
      // The planned items' content addresses are the plan's.
      const planned = Object.values(
         (
            json.buildPlan as {
               sources: Record<string, { sourceEntityId: string }>;
            }
         ).sources,
      ).map((source) => source.sourceEntityId);
      expect(planned).toContain(wholeId!);
      expect(planned).toContain(rollupId!);
   }, 60_000);

   it("carries no summary for a package that materializes nothing", async () => {
      const location = writePackage("nosummary", {
         "orders.malloy": `source: orders is ${ROWS}\n`,
      });
      const { status, json } = await post("nosummary", location, true);
      expect(status).toBe(200);
      expect(json.materializationSummary).toBeUndefined();
   }, 60_000);

   it("answers a tree that does not compile with the refusal a publish would give", async () => {
      const location = writePackage("broken", {
         "orders.malloy": `source: orders is ${ROWS} extend { dimension: x is nope }\n`,
      });
      const dry = await post("broken", location, true);
      expect(await listed()).not.toContain("broken");
      const real = await post(
         "broken",
         writePackage("broken", {
            "orders.malloy": `source: orders is ${ROWS} extend { dimension: x is nope }\n`,
         }),
         false,
      );
      expect(dry.status).toBeGreaterThanOrEqual(400);
      expect(dry.status).toBeLessThan(500);
      expect(dry.status).toBe(real.status);
      // Only the publish is recorded: listed, with how its compile ended.
      const { json } = await get(`/environments/${ENV_NAME}/packages`);
      expect(json).toContainEqual(
         expect.objectContaining({
            name: "broken",
            lastCompile: expect.objectContaining({ result: "failed" }),
         }),
      );
   }, 60_000);

   it("leaves the package already served under the name untouched", async () => {
      const served = writePackage("live", {
         "orders.malloy": `source: orders is ${ROWS}\n`,
      });
      expect((await post("live", served, false)).status).toBe(200);
      const before = (
         await get(`/environments/${ENV_NAME}/packages/live/models`)
      ).json;

      const next = writePackage(
         "live",
         {
            "orders.malloy": `source: orders is ${ROWS}\n`,
            "extra.malloy": `source: extra is ${ROWS}\n`,
         },
         "1.1.0",
      );
      expect((await post("live", next, true)).status).toBe(200);
      const after = (
         await get(`/environments/${ENV_NAME}/packages/live/models`)
      ).json;
      expect(after).toEqual(before);
   }, 60_000);

   it("refuses a dry run without a location", async () => {
      const res = await fetch(
         `${api}/environments/${ENV_NAME}/packages?dryRun=true`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name: "nowhere" }),
         },
      );
      expect(res.status).toBe(400);
   }, 30_000);

   /**
    * Counts `releaseConnections()` on every package while `run` runs: a dry
    * run's package is never served, so it must close its own connections.
    */
   const closesDuring = async (run: () => Promise<unknown>) => {
      let closed = 0;
      const original = Package.prototype.releaseConnections;
      const spy = spyOn(
         Package.prototype,
         "releaseConnections",
      ).mockImplementation(function (this: Package) {
         closed++;
         return original.call(this);
      });
      try {
         await run();
      } finally {
         spy.mockRestore();
      }
      return closed;
   };

   it("closes the connections of the package it loaded", async () => {
      const location = writePackage("closes", {
         "orders.malloy": `source: orders is ${ROWS}\n`,
      });
      const closed = await closesDuring(async () =>
         expect((await post("closes", location, true)).status).toBe(200),
      );
      expect(closed).toBeGreaterThanOrEqual(1);
   }, 60_000);

   it("closes the connections of a load the publish checks refuse", async () => {
      const dir = writePackage("refused", {
         "orders.malloy": `source: orders is ${ROWS}\n`,
      });
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({
            name: "refused",
            version: "1.0.0",
            explores: ["missing.malloy"],
         }),
      );
      const closed = await closesDuring(async () =>
         expect((await post("refused", dir, true)).status).toBe(400),
      );
      expect(closed).toBeGreaterThanOrEqual(1);
   }, 60_000);

   it("closes the connections of a load that fails to compile", async () => {
      const shutdown = spyOn(MalloyConfig.prototype, "shutdown");
      try {
         const broken = writePackage("brokenclose", {
            "orders.malloy": `source: orders is ${ROWS} extend { dimension: x is nope }\n`,
         });
         const status = (await post("brokenclose", broken, true)).status;
         expect(status).toBeGreaterThanOrEqual(400);
         expect(status).toBeLessThan(500);
         expect(
            shutdown.mock.calls.filter((call) => call[0] === "close").length,
         ).toBeGreaterThanOrEqual(1);
      } finally {
         shutdown.mockRestore();
      }
   }, 60_000);

   it("is not counted or logged as a load of the package it names", async () => {
      const histogram = (
         Package as unknown as {
            packageLoadHistogram: { record: (...args: unknown[]) => void };
         }
      ).packageLoadHistogram;
      const recorded = spyOn(histogram, "record");
      const errorLog = spyOn(logger, "error");
      try {
         const ok = writePackage("quiet", {
            "orders.malloy": `source: orders is ${ROWS}\n`,
         });
         expect((await post("quiet", ok, true)).status).toBe(200);
         const broken = writePackage("quiet", {
            "orders.malloy": `source: orders is ${ROWS} extend { dimension: x is nope }\n`,
         });
         const refused = (await post("quiet", broken, true)).status;
         expect(refused).toBeGreaterThanOrEqual(400);
         expect(refused).toBeLessThan(500);
         const named = recorded.mock.calls.filter(
            (call) =>
               (call[1] as { "malloy.package"?: string })?.[
                  "malloy.package"
               ] === "quiet",
         );
         expect(named).toEqual([]);
         const loadErrors = errorLog.mock.calls.filter((call) =>
            String(call[0]).includes("Error loading package quiet"),
         );
         expect(loadErrors).toEqual([]);
      } finally {
         recorded.mockRestore();
         errorLog.mockRestore();
      }
   }, 60_000);

   it("refuses a dry run past the server's concurrent dry runs with 503, and admits one once a slot frees", async () => {
      const { environmentStore } = await bootMainServer();
      const environment = await environmentStore.getEnvironment(
         parseEnvironmentName(ENV_NAME),
         false,
      );
      const source = writePackage("held", {
         "orders.malloy": `source: orders is ${ROWS}\n`,
      });
      let release!: () => void;
      const downloaded = new Promise<void>((resolve) => {
         release = resolve;
      });
      // Every slot is held while its download waits.
      const held = Array.from({ length: MAX_CONCURRENT_DRY_RUNS }, (_, i) =>
         environment.dryRunInstall(
            `held${i}`,
            async (stagingPath) => {
               await downloaded;
               fs.cpSync(source, stagingPath, { recursive: true });
            },
            { readVersion: false, describe: (pkg) => pkg.getPackageName() },
         ),
      );
      const refused = await post("other", source, true);
      expect(refused.status).toBe(503);
      expect(String(refused.json.message)).toContain(
         "as many as it runs at once",
      );
      release();
      await Promise.all(held);
      expect((await post("other", source, true)).status).toBe(200);
   }, 60_000);

   describe("of a versioned publish", () => {
      it("refuses a tree whose publisher.json declares no version, as a versioned publish does", async () => {
         const location = writePackage("unversioned", {
            "orders.malloy": `source: orders is ${ROWS}\n`,
         });
         fs.writeFileSync(
            path.join(location, "publisher.json"),
            JSON.stringify({ name: "unversioned" }),
         );
         const dry = await post("unversioned", location, true);
         expect(dry.status).toBe(400);
         expect(dry.json.reason).toBe("PACKAGE_VERSION_MISSING");
         const real = await post("unversioned", location, false);
         expect(real.status).toBe(dry.status);
         expect(real.json.reason).toBe(dry.json.reason);
      }, 60_000);

      it("names the version the tree would publish as, and publishes nothing", async () => {
         const dir = writePackage("versioned", {
            "orders.malloy": `source: orders is ${ROWS}\n`,
         });
         fs.writeFileSync(
            path.join(dir, "publisher.json"),
            JSON.stringify({ name: "versioned", version: "1.2.0" }),
         );
         const { status, json } = await post("versioned", dir, true);
         expect(status).toBe(200);
         expect(json.versionId).toBe("1.2.0");
         expect(await listed()).not.toContain("versioned");
      }, 60_000);
   });
});
