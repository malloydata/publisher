// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBInstance } from "@duckdb/node-api";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import { createRequire } from "node:module";
import * as os from "os";
import * as path from "path";
import { Worker } from "node:worker_threads";
import { EXTERNALS } from "../../../externals";

const HELPER = path.resolve(
   import.meta.dir,
   "../../test_helpers/list_on_worker.ts",
);

let root: string;
beforeAll(() => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "listing-on-worker-"));
});
afterAll(() => {
   try {
      // The link goes first, so that nothing is ever deleted through it.
      const linked = path.join(root, "node_modules");
      if (fs.lstatSync(linked, { throwIfNoEntry: false }))
         fs.unlinkSync(linked);
      fs.rmSync(root, { recursive: true, force: true });
   } catch (error) {
      // Windows can refuse to remove the folder: leave it.
      if (process.platform !== "win32") throw error;
   }
});

describe("listing a version on a load worker", () => {
   it("goes on with the next listing after one is stopped", async () => {
      const run = Bun.spawn([process.execPath, HELPER, root, "15"], {
         stdout: "pipe",
         stderr: "pipe",
      });
      const [out, err] = await Promise.all([
         new Response(run.stdout).text(),
         new Response(run.stderr).text(),
      ]);
      const code = await run.exited;
      const result = /^RESULT (.*)$/m.exec(out)?.[1];
      expect({ code, ended: run.signalCode, err: result ? "" : err }).toEqual({
         code: 0,
         ended: null,
         err: "",
      });
      const { stopped, whileJudged, refusals } = JSON.parse(result!);
      expect(stopped, "listings stopped").toBe(15);
      // Else the stops came too early or too late to say anything.
      expect(whileJudged, "stopped while judged").toBeGreaterThanOrEqual(10);
      expect(refusals).toEqual([]);
   }, 120_000);

   it("is on a thread that opens no DuckDB instance, as built", async () => {
      // The guard holds only if the bundle and its externals share one copy of DuckDB's API.
      const server = path.resolve(import.meta.dir, "../../..");
      const built = await Bun.build({
         entrypoints: [path.join(server, "src/boot/package_load_worker.ts")],
         outdir: root,
         naming: { entry: "worker.mjs" },
         target: "node",
         format: "esm",
         external: [...EXTERNALS],
      });
      expect(built.success).toBe(true);
      const api = createRequire(path.join(server, "package.json")).resolve(
         "@duckdb/node-api",
      );
      fs.symlinkSync(
         api.slice(0, api.lastIndexOf("@duckdb")),
         path.join(root, "node_modules"),
         "junction",
      );
      const probe = path.join(root, "probe.mjs");
      fs.writeFileSync(
         probe,
         `import { parentPort } from "node:worker_threads";
import "./worker.mjs";
import { DuckDBInstance } from "@duckdb/node-api";
import { DuckDBConnection } from "@malloydata/db-duckdb";
const said = (opened) => opened.then(() => "opened", (e) => e.message);
parentPort.postMessage({ type: "said", said: await Promise.all([
   said(DuckDBInstance.create(":memory:")),
   said(DuckDBInstance.fromCache(":memory:")),
   said(new DuckDBConnection("d", ":memory:").runSQL("SELECT 1")),
]) });
`,
      );
      const worker = new Worker(probe, {
         workerData: { schemaCacheBytes: 1_000_000 },
      });
      try {
         const said = await new Promise<string[]>((resolve, reject) => {
            worker.on("message", (m) => m.type === "said" && resolve(m.said));
            worker.once("error", reject);
            worker.once("exit", () => reject(new Error("the worker ended")));
         });
         for (const one of said) {
            expect(one).toContain("A package-load worker opens no DuckDB");
         }
         expect(said).toHaveLength(3);
      } finally {
         await worker.terminate();
      }
      // This thread still does.
      (await DuckDBInstance.create(":memory:")).closeSync();
   }, 120_000);
});
