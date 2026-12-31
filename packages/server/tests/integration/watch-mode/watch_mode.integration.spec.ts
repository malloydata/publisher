// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DuckDBInstance } from "@duckdb/node-api";
import fs from "fs";
import path from "path";
import {
   getFreePort,
   pollUntil,
   singlePackageConfig,
   spawnServer,
   writeSourcePackage,
} from "../../harness/spawn_server";

/**
 * End-to-end coverage for watch mode's source-edit live reload, plus the
 * copy-mode gate it depends on.
 *
 * Watch mode only recompiles source edits when the server is started with
 * `--watch-env` (i.e. `PUBLISHER_WATCH=<env>`): that flag serves local-dir
 * packages from their source directories, where they are, instead of copies
 * (nothing is linked or copied under `publisher_data/`), so an edit to the
 * source directory is visible to the chokidar watcher, which recompiles just
 * that package via `Environment.getPackage(name, reload=true)`. Without the flag
 * packages stay copies and source edits do not propagate, even if a watcher is
 * started over REST: production keeps the decoupled copy semantics.
 *
 * That decision is made in the `EnvironmentStore` constructor, before any
 * package loads, and the admin API's `PUT /watch-mode` resolves the env from the on-disk
 * `publisher.config.json`. Neither can be driven through the shared in-process
 * REST harness (one cached server + store for the whole file), so this suite
 * boots dedicated server subprocesses from source, each with its own
 * `SERVER_ROOT`, optional `PUBLISHER_WATCH`, and a seeded config pointing at a
 * writable temp source package that the tests then edit.
 */

const ENV_NAME = "watch-it-env";
const PKG_NAME = "watch-it-pkg";
const LONE_SCRIPTS = "sets/lone/lone/scripts";
const LONE_SKILL = "sets/lone/lone/SKILL.md";
const LONE_SCRIPT = `${LONE_SCRIPTS}/check.py`;

interface TestServer {
   baseUrl: string;
   /** The admin listener, where watch mode is one resource. */
   adminUrl: string;
   /** publisher_data/<env>/<pkg>: absent under watch mode, the published package otherwise. */
   mountedPkgPath: string;
   /** Writable source package dir the tests mutate to simulate source edits. */
   srcDir: string;
   stop(): Promise<void>;
}

const apiUrl = (baseUrl: string, sub: string) =>
   `${baseUrl}/api/v0/environments/${ENV_NAME}/packages/${PKG_NAME}${sub}`;

/** How long a write may go unserved before {@link writeUntilServed} writes it again. */
const RESAVE_MS = 3_000;

/**
 * How long a removed file stays gone before {@link writeUntilServed} creates
 * it again: chokidar (`atomic`, on by default) reports a file created within
 * 100 ms of its removal as a change, not a new file.
 */
const RECREATE_MS = 500;

/**
 * Writes each of `files` (path to text) until `served()` holds, or false once
 * `timeoutMs` passes. On macOS the watcher can drop a write outright: under
 * load a file's first write raises no event at all, and only a later one is
 * reported. Writing the same bytes again only asks for one more recompile of
 * the same text, so a spec that waited on the one write would wait out its
 * timeout for nothing.
 *
 * A file that did not exist (or that `created` names: the spec created it
 * just before) is removed before each later write and stays gone for
 * {@link RECREATE_MS}, so every attempt creates it: rewritten in place, a
 * retry would be a change, and a watcher that never handles a new file would
 * pass.
 */
async function writeUntilServed(
   files: Record<string, string | Buffer>,
   served: () => Promise<boolean>,
   { created = [] as string[], timeoutMs = 25_000 } = {},
): Promise<boolean> {
   const fresh = new Set(
      Object.keys(files).filter(
         (file) => created.includes(file) || !fs.existsSync(file),
      ),
   );
   const deadline = Date.now() + timeoutMs;
   for (let attempt = 0; ; attempt++) {
      for (const file of fresh) {
         // A file the spec created is created again by every attempt, this one included.
         if (attempt > 0 || created.includes(file)) {
            fs.rmSync(file, { force: true });
         }
      }
      // Gone long enough that the write below is a new file to the watcher (see RECREATE_MS).
      if (attempt > 0 || created.length > 0) {
         await new Promise((resolve) => setTimeout(resolve, RECREATE_MS));
      }
      for (const [file, text] of Object.entries(files)) {
         fs.writeFileSync(file, text);
      }
      const wait = Math.max(0, Math.min(RESAVE_MS, deadline - Date.now()));
      if (await pollUntil(served, wait)) return true;
      if (Date.now() >= deadline) return false;
   }
}

const modelsText = async (baseUrl: string): Promise<string> => {
   const res = await fetch(apiUrl(baseUrl, "/models"));
   return res.ok ? await res.text() : "";
};

/**
 * Boot a dedicated Publisher server subprocess from source against a seeded
 * config. With `watch: true` the env is passed via `PUBLISHER_WATCH`, serving
 * the package from its source and auto-starting the watcher after env load.
 */
async function startServer(opts: { watch: boolean }): Promise<TestServer> {
   const src = writeSourcePackage(PKG_NAME);
   // A skill set no workflow lists, with a file only the set's own declaration makes the watcher notice.
   fs.mkdirSync(path.join(src.dir, LONE_SCRIPTS), { recursive: true });
   fs.writeFileSync(
      path.join(src.dir, LONE_SKILL),
      "---\nname: lone\ndescription: d\n---\n\nbody\n",
   );
   fs.writeFileSync(path.join(src.dir, LONE_SCRIPT), 'print("first")\n');
   fs.writeFileSync(
      path.join(src.dir, "publisher.json"),
      JSON.stringify({
         name: PKG_NAME,
         version: "1.0.0",
         skillSets: { stash: { path: "sets/lone" } },
      }),
   );
   const adminPort = await getFreePort();
   const server = await spawnServer({
      config: singlePackageConfig(ENV_NAME, {
         name: PKG_NAME,
         location: src.dir,
      }),
      env: {
         PUBLISHER_WATCH: opts.watch ? ENV_NAME : undefined,
         PUBLISHER_ADMIN_PORT: String(adminPort),
      },
   });
   const stop = async () => {
      await server.stop();
      src.cleanup();
   };
   try {
      await server.waitUntilServing();
   } catch (err) {
      await stop();
      throw err;
   }
   return {
      baseUrl: server.baseUrl,
      adminUrl: `http://127.0.0.1:${adminPort}`,
      mountedPkgPath: path.join(
         server.serverRoot,
         "publisher_data",
         ENV_NAME,
         PKG_NAME,
      ),
      srcDir: src.dir,
      stop,
   };
}

describe("Watch-mode source-edit live reload via --watch-env (E2E)", () => {
   let server: TestServer | null = null;
   let baseUrl = "";

   beforeAll(async () => {
      server = await startServer({ watch: true });
      baseUrl = server.baseUrl;
   });

   afterAll(async () => {
      await server?.stop();
      server = null;
   });

   // ── served by location ────────────────────────────────────────────

   it("serves a local-dir package from its source, placing nothing under publisher_data", () => {
      // No copy, no symlink and no junction: the package is read where it is.
      let linked = false;
      try {
         fs.lstatSync(server!.mountedPkgPath);
         linked = true;
      } catch {
         // Nothing there, not even a dangling link.
      }
      expect(linked).toBe(false);
   });

   it("answers no contentHash for a package served from its source, which has no version", async () => {
      const read = async (url: string) => {
         const res = await fetch(url);
         expect(res.status).toBe(200);
         return (await res.json()) as Record<string, unknown>;
      };
      const pkg = await read(apiUrl(baseUrl, ""));
      expect(pkg.name).toBe(PKG_NAME);
      expect("contentHash" in pkg).toBe(false);
      const state = await read(apiUrl(baseUrl, "/status"));
      expect(state.sourceContentSha).toBeString();
      expect("contentHash" in state).toBe(false);
      const status = (await read(`${baseUrl}/api/v0/status`)) as {
         environments: { name: string; packages: { name: string }[] }[];
      };
      const entries = status.environments
         .find((e) => e.name === ENV_NAME)!
         .packages.filter((p) => p.name === PKG_NAME);
      expect(entries).toHaveLength(1);
      expect("contentHash" in entries[0]!).toBe(false);
   });

   // ── status lifecycle / validation ─────────────────────────────────

   it("auto-starts watching the configured env and reports enabled", async () => {
      const res = await fetch(`${server!.adminUrl}/api/v0/watch-mode`);
      expect(res.status).toBe(200);
      const status = (await res.json()) as {
         enabled: boolean;
         environmentName: string;
         watchingPath: string;
      };
      expect(status.enabled).toBe(true);
      expect(status.environmentName).toBe(ENV_NAME);
      expect(status.watchingPath).toBe(path.dirname(server!.mountedPkgPath));
      // The main API names it on /status, where the Console reads it.
      const main = (await (await fetch(`${baseUrl}/api/v0/status`)).json()) as {
         watchedEnvironment?: string;
      };
      expect(main.watchedEnvironment).toBe(ENV_NAME);
   });

   it("no longer serves the main API's watch-mode routes", async () => {
      expect((await fetch(`${baseUrl}/api/v0/watch-mode/status`)).status).toBe(
         404,
      );
      for (const sub of ["start", "stop"]) {
         const res = await fetch(`${baseUrl}/api/v0/watch-mode/${sub}`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ environmentName: ENV_NAME }),
         });
         expect(res.status).toBe(404);
      }
   });

   it("accepts an explicit set for the already-watched env and stays enabled", async () => {
      const res = await fetch(`${server!.adminUrl}/api/v0/watch-mode`, {
         method: "PUT",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({ environmentName: ENV_NAME }),
      });
      expect(res.status).toBe(200);
      // ensureWatching is idempotent; confirm the watcher is still live for our env.
      const status = (await (
         await fetch(`${server!.adminUrl}/api/v0/watch-mode`)
      ).json()) as { enabled: boolean; environmentName: string };
      expect(status.enabled).toBe(true);
      expect(status.environmentName).toBe(ENV_NAME);
   });

   it("rejects a set for an unknown environment with 404", async () => {
      const res = await fetch(`${server!.adminUrl}/api/v0/watch-mode`, {
         method: "PUT",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({ environmentName: "does-not-exist" }),
      });
      expect(res.status).toBe(404);
   });

   it("rejects a set for an unsafe environment name with 400", async () => {
      const res = await fetch(`${server!.adminUrl}/api/v0/watch-mode`, {
         method: "PUT",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({ environmentName: "../etc" }),
      });
      expect(res.status).toBe(400);
   });

   // ── recompile propagation (the actual fix) ────────────────────────

   it("serves a newly added model after a source edit (reload)", async () => {
      const before = await modelsText(baseUrl);
      expect(before).toContain("first.malloy");
      expect(before).not.toContain("second.malloy");

      const appeared = await writeUntilServed(
         {
            [path.join(server!.srcDir, "second.malloy")]:
               'source: second_source is duckdb.sql("SELECT 2 as n")\n',
         },
         async () => (await modelsText(baseUrl)).includes("second.malloy"),
      );
      expect(appeared).toBe(true);
   });

   it("compiles an import that climbs between the mounted package's own directories", async () => {
      // The package root is the source directory: a ../ that stays inside it
      // still reads.
      fs.mkdirSync(path.join(server!.srcDir, "lib", "sub"), {
         recursive: true,
      });
      const compiled = await writeUntilServed(
         {
            [path.join(server!.srcDir, "lib", "base.malloy")]:
               'source: lib_base is duckdb.sql("SELECT 3 as n")\n',
            [path.join(server!.srcDir, "lib", "sub", "importer.malloy")]:
               'import "../base.malloy"\nsource: climbed is lib_base\n',
         },
         async () => {
            const res = await fetch(
               apiUrl(baseUrl, "/models/lib/sub/importer.malloy"),
            );
            if (!res.ok) return false;
            const model = (await res.json()) as {
               sources?: Array<{ name?: string }>;
            };
            return (model.sources ?? []).some((s) => s.name === "climbed");
         },
      );
      expect(compiled).toBe(true);
   });

   it("reflects an edit to an existing model's contents (recompile)", async () => {
      // Rename the source inside first.malloy; the compiled model detail must
      // pick up the new name, proving the package recompiled (not just a
      // directory re-scan).
      const recompiled = await writeUntilServed(
         {
            [path.join(server!.srcDir, "first.malloy")]:
               'source: renamed_source is duckdb.sql("SELECT 1 as n")\n',
         },
         async () => {
            const res = await fetch(apiUrl(baseUrl, "/models/first.malloy"));
            if (!res.ok) return false;
            // `sources` is the parsed source list ({ name, views }); `sourceInfos`
            // is a sibling array of JSON-encoded strings, the wrong shape to read
            // `.name` off of.
            const model = (await res.json()) as {
               sources?: Array<{ name?: string }>;
            };
            return (model.sources ?? []).some(
               (s) => s.name === "renamed_source",
            );
         },
      );
      expect(recompiled).toBe(true);
   });

   it.each([
      ["csv", "FORMAT csv, HEADER"],
      ["json", "FORMAT json"],
      ["parquet", "FORMAT parquet"],
      ["xlsx", "FORMAT xlsx, HEADER true"],
   ])(
      "answers the rows of a .%s file that is saved with a column of another type, and no other file",
      async (type, how) => {
         const file = path.join(server!.srcDir, "data", `read.${type}`);
         const bytesOf = async (values: string) => {
            const at = path.join(server!.srcDir, "..", `made-${type}`);
            const writer = await DuckDBInstance.create(":memory:");
            const connection = await writer.connect();
            if (type === "xlsx") {
               await connection.run("INSTALL excel; LOAD excel");
            }
            await connection.run(
               `COPY (SELECT * FROM (VALUES ${values}) t(v)) TO '${at}' (${how})`,
            );
            connection.closeSync();
            writer.closeSync();
            const bytes = fs.readFileSync(at);
            fs.rmSync(at);
            return bytes;
         };
         const answer = async () => {
            const res = await fetch(
               apiUrl(baseUrl, `/models/reads_${type}.malloy/query`),
               {
                  method: "POST",
                  headers: { "content-type": "application/json" },
                  body: JSON.stringify({
                     query: "run: read_file -> { select: v }",
                     compactJson: true,
                  }),
               },
            );
            const { result } = (await res.json()) as { result?: string };
            return (JSON.parse(result ?? "[]") as { v: unknown }[])
               .map(({ v }) => String(v))
               .sort();
         };
         fs.mkdirSync(path.dirname(file), { recursive: true });
         fs.writeFileSync(file, await bytesOf("(5), (7)"));
         const isRead = await writeUntilServed(
            {
               [path.join(server!.srcDir, `reads_${type}.malloy`)]:
                  `source: read_file is duckdb.table('data/read.${type}')\n`,
            },
            async () => (await answer()).join() === "5,7",
         );
         expect(isRead).toBe(true);

         const isReadAgain = await writeUntilServed(
            { [file]: await bytesOf("('five'), ('7')") },
            async () => (await answer()).join() === "7,five",
         );
         expect(isReadAgain).toBe(true);
      },
      60_000,
   );

   it("reloads on an edit to a file under a skill set no workflow lists", async () => {
      // A .py is let through the watcher only because the package watches the declared set; a model or .md edit reloads regardless.
      const shaOf = async () =>
         (
            (await (await fetch(apiUrl(baseUrl, "/status"))).json()) as {
               sourceContentSha: string;
            }
         ).sourceContentSha;
      const before = await shaOf();
      expect(
         await writeUntilServed(
            { [path.join(server!.srcDir, LONE_SCRIPT)]: 'print("edited")\n' },
            async () => (await shaOf()) !== before,
         ),
      ).toBe(true);
   });

   it("survives a transient compile error during reload and recovers", async () => {
      // The most common watch action is saving a model mid-edit with a
      // transient syntax error. That must not touch the source directory: a
      // failed-load cleanup that removed it would destroy the author's work.
      // Write an invalid model, confirm the source survives, then fix it and
      // confirm the package recompiles and serves the new source.
      const badPath = path.join(server!.srcDir, "broken.malloy");
      const broken = { [badPath]: "source: broken is duckdb.sql(\n" }; // parse error
      fs.writeFileSync(badPath, broken[badPath]);

      // Over a window long enough for the watcher to fire and fail the reload,
      // the source must never disappear.
      const sourceGone = await pollUntil(
         async () =>
            !fs.existsSync(path.join(server!.srcDir, "publisher.json")),
         8_000,
      );
      expect(sourceGone).toBe(false);

      // The failed recompile must be visible off-box, not just on stderr:
      // /status reports the package as a loadErrors entry with stale: true
      // (still serving the last good compile) while the file is broken, and
      // the package stays listed under environments because it IS serving.
      // The broken bytes are written again should the watcher have dropped the first save.
      const staleStatus = await writeUntilServed(
         broken,
         async () => {
            const res = await fetch(`${baseUrl}/api/v0/status`);
            if (!res.ok) return false;
            const status = (await res.json()) as {
               environments: Array<{ name: string }>;
               loadErrors?: Array<{
                  package?: string;
                  stale?: boolean;
                  failedAt?: string;
                  message?: string;
               }>;
            };
            const entry = (status.loadErrors ?? []).find(
               (e) => e.package === PKG_NAME && e.stale === true,
            );
            return (
               entry !== undefined &&
               typeof entry.failedAt === "string" &&
               Boolean(entry.message) &&
               status.environments.some((e) => e.name === ENV_NAME)
            );
         },
         // Created just above, so a retry creates it again.
         { created: [badPath] },
      );
      expect(staleStatus).toBe(true);

      // Fix the model; the package must recompile (proving the live source is
      // still served) and serve the recovered source.
      const recovered = await writeUntilServed(
         {
            [badPath]:
               'source: recovered_source is duckdb.sql("SELECT 1 as n")\n',
         },
         async () => {
            const res = await fetch(apiUrl(baseUrl, "/models/broken.malloy"));
            if (!res.ok) return false;
            const model = (await res.json()) as {
               sources?: Array<{ name?: string }>;
            };
            return (model.sources ?? []).some(
               (s) => s.name === "recovered_source",
            );
         },
      );
      expect(recovered).toBe(true);

      // Recovery clears the stale entry: a healthy status omits loadErrors
      // entirely (the byte-for-byte-healthy contract).
      const staleCleared = await pollUntil(async () => {
         const res = await fetch(`${baseUrl}/api/v0/status`);
         if (!res.ok) return false;
         const status = (await res.json()) as {
            loadErrors?: Array<unknown>;
         };
         return status.loadErrors === undefined;
      }, 25_000);
      expect(staleCleared).toBe(true);
   });

   // ── stop ──────────────────────────────────────────────────────────

   it("is one resource on the admin API: read, set, turn off, set again", async () => {
      const admin = `${server!.adminUrl}/api/v0/watch-mode`;
      const read = async () =>
         (await (await fetch(admin)).json()) as {
            enabled: boolean;
            environmentName: string;
         };
      expect(await read()).toMatchObject({
         enabled: true,
         environmentName: ENV_NAME,
      });
      const missing = await fetch(admin, {
         method: "PUT",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({ environmentName: "no-such-env" }),
      });
      expect(missing.status).toBe(404);
      expect((await fetch(admin, { method: "DELETE" })).status).toBe(204);
      expect((await read()).enabled).toBe(false);
      const set = await fetch(admin, {
         method: "PUT",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({ environmentName: ENV_NAME }),
      });
      expect(set.status).toBe(200);
      expect(await set.json()).toMatchObject({
         enabled: true,
         environmentName: ENV_NAME,
      });
   });

   it("stops watching and reports disabled", async () => {
      const stop = await fetch(`${server!.adminUrl}/api/v0/watch-mode`, {
         method: "DELETE",
      });
      expect(stop.status).toBe(204);

      const status = (await (
         await fetch(`${server!.adminUrl}/api/v0/watch-mode`)
      ).json()) as { enabled: boolean; watchingPath: string };
      expect(status.enabled).toBe(false);
      expect(status.watchingPath).toBe("");
      const main = (await (await fetch(`${baseUrl}/api/v0/status`)).json()) as {
         watchedEnvironment?: string;
      };
      expect(main).not.toHaveProperty("watchedEnvironment");
   });
});

describe("Watch-mode copy semantics without --watch-env (E2E)", () => {
   let server: TestServer | null = null;
   let baseUrl = "";

   beforeAll(async () => {
      server = await startServer({ watch: false });
      baseUrl = server.baseUrl;
   });

   afterAll(async () => {
      await server?.stop();
      server = null;
   });

   it("mounts a local-dir package as a copy (decoupled from the source)", () => {
      // No --watch-env: the package is published into publisher_data as the
      // version its publisher.json declares, so it is a real directory and
      // does not resolve back to the source.
      expect(fs.lstatSync(server!.mountedPkgPath).isSymbolicLink()).toBe(false);
      expect(fs.realpathSync(server!.mountedPkgPath)).not.toBe(
         fs.realpathSync(server!.srcDir),
      );
   });

   it("does not propagate a source edit even with a watcher started", async () => {
      // Starting the watcher succeeds (the env is in the config), but it watches
      // the copy, so editing the source never reaches what the server serves.
      const start = await fetch(`${server!.adminUrl}/api/v0/watch-mode`, {
         method: "PUT",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({ environmentName: ENV_NAME }),
      });
      expect(start.status).toBe(200);

      fs.writeFileSync(
         path.join(server!.srcDir, "second.malloy"),
         'source: second_source is duckdb.sql("SELECT 2 as n")\n',
      );

      // Copy mode never propagates, so this should time out without appearing.
      const appeared = await pollUntil(
         async () => (await modelsText(baseUrl)).includes("second.malloy"),
         6_000,
      );
      expect(appeared).toBe(false);
      expect(await modelsText(baseUrl)).toContain("first.malloy");
   });
});
