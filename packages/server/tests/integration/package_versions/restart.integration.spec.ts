// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import { type ChildProcess, spawn } from "child_process";
import fs from "fs";
import os from "os";
import path from "path";
import { fileURLToPath } from "url";
import { getFreePort } from "../../harness/spawn_server";
import { testFileURL } from "../../../src/test_helpers/test_file_url";

/**
 * Published versions across a real restart: a server process publishes,
 * builds, moves `latest`, archives and binds; it is stopped; a second process
 * on the same server root must serve exactly what the first left behind, and
 * go on publishing from there.
 *
 * Each version's model answers a different number, so which version served a
 * request can be read off the answer.
 *
 * Not covered here: a version reading materialized tables after the restart.
 * A package's own `duckdb` is in-memory and does not outlive the process; the
 * restored bindings are pinned, with a DuckDB file every version reaches, by
 * materialization_versions.spec.ts.
 *
 * The manifest a version is bound to is a `gs://` URI that cannot be fetched
 * here, named by its publish (a manifest PUT refuses it): what a restart must
 * keep is the binding itself, on that version only, and the version tries it
 * (`bind_failed`) where the others have none.
 */

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const SERVER_DIR = path.resolve(__dirname, "../../..");
const ENV_NAME = "restart-env";
const json = { "Content-Type": "application/json" };

setDefaultTimeout(300_000);

async function poll(
   predicate: () => Promise<boolean>,
   timeoutMs: number,
   intervalMs = 250,
): Promise<boolean> {
   const deadline = Date.now() + timeoutMs;
   while (Date.now() < deadline) {
      if (await predicate()) return true;
      await new Promise((r) => setTimeout(r, intervalMs));
   }
   return false;
}

/**
 * This process's environment, minus what would change how the child starts:
 * a sibling spec in the same run that failed before its cleanup can leave
 * `INITIALIZE_STORAGE` (which would drop the store this test restarts on), a
 * config path, or a shutdown setting behind.
 */
function inheritedEnv(): NodeJS.ProcessEnv {
   const env = { ...process.env };
   for (const key of Object.keys(env)) {
      if (
         key === "INITIALIZE_STORAGE" ||
         key === "PUBLISHER_INITIALIZE_STORAGE" ||
         key === "PUBLISHER_CONFIG" ||
         key === "PUBLISHER_CONFIG_PATH" ||
         key.startsWith("SHUTDOWN_") ||
         key.startsWith("PUBLISHER_SHUTDOWN_")
      ) {
         delete env[key];
      }
   }
   return env;
}

/** One server process on `serverRoot`. */
class Server {
   private proc: ChildProcess | undefined;
   private exited = false;
   log = "";
   baseUrl = "";

   private closed = false;

   constructor(private serverRoot: string) {}

   async start(): Promise<void> {
      // A hook that timed out keeps running after teardown; it must not
      // spawn a server nothing will stop.
      if (this.closed) throw new Error("server closed");
      const port = await getFreePort();
      const mcpPort = await getFreePort();
      this.baseUrl = `http://127.0.0.1:${port}`;
      this.exited = false;
      // Again here: teardown can land during the port lookups above.
      if (this.closed) throw new Error("server closed");
      this.proc = spawn("bun", ["src/boot/server.ts"], {
         cwd: SERVER_DIR,
         env: {
            ...inheritedEnv(),
            PUBLISHER_ROOT: this.serverRoot,
            PUBLISHER_HOST: "127.0.0.1",
            PUBLISHER_PORT: String(port),
            PUBLISHER_MCP_PORT: String(mcpPort),
            PUBLISHER_VERSION_PROMOTION: "on-publish",
            PUBLISHER_MCP_CONFIG_FILE_ENABLED: "false",
         },
         stdio: ["ignore", "pipe", "pipe"],
      });
      const keep = (d: Buffer) => {
         this.log = (this.log + d.toString()).slice(-12000);
      };
      this.proc.stdout?.on("data", keep);
      this.proc.stderr?.on("data", keep);
      this.proc.on("exit", () => {
         this.exited = true;
      });
      const serving = await poll(async () => {
         if (this.exited) throw new Error(`server exited:\n${this.log}`);
         try {
            const res = await fetch(`${this.baseUrl}/api/v0/status`);
            if (!res.ok) return false;
            const body = (await res.json()) as {
               operationalState?: string;
               loadErrors?: unknown[];
            };
            if (body.loadErrors?.length) {
               throw new Error(
                  `server reported load errors: ${JSON.stringify(body.loadErrors)}`,
               );
            }
            return body.operationalState === "serving";
         } catch (error) {
            if (String(error).includes("load errors")) throw error;
            return false;
         }
      }, 150_000);
      if (!serving) throw new Error(`server did not serve:\n${this.log}`);
   }

   /** Stop, and refuse any later start. */
   async close(): Promise<void> {
      this.closed = true;
      await this.stop();
   }

   async stop(): Promise<void> {
      const proc = this.proc;
      if (!proc || this.exited) return;
      await new Promise<void>((resolve) => {
         const backstop = setTimeout(() => proc.kill("SIGKILL"), 10_000);
         proc.on("exit", () => {
            clearTimeout(backstop);
            resolve();
         });
         proc.kill("SIGTERM");
      });
   }
}

describe("published versions across a restart", () => {
   let server: Server;
   let serverRoot: string;
   let srcRoot: string;
   // A local file that does not exist, so a fetch of it answers "not found"
   // on every machine (a bucket answers by network and credentials).
   const manifestUri = testFileURL(
      "versions-restart-unreachable",
      "manifest.json",
   );
   const runs: Record<string, string> = {};

   const pkgApi = (name: string) =>
      `${server.baseUrl}/api/v0/environments/${ENV_NAME}/packages/${name}`;

   function packageDir(
      name: string,
      version: string,
      n: number,
      scope?: "version" | "package",
   ): string {
      const dir = fs.mkdtempSync(path.join(srcRoot, `${name}-`));
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({
            name,
            version,
            ...(scope ? { materialization: { scope } } : {}),
         }),
      );
      fs.writeFileSync(
         path.join(dir, "model.malloy"),
         [
            "##! experimental.persistence",
            `source: base is duckdb.sql("SELECT ${n} as n")`,
            `#(materialize) name="summary"`,
            "source: summary is base -> { group_by: n }",
            "",
         ].join("\n"),
      );
      return dir;
   }

   async function publish(
      name: string,
      version: string,
      n: number,
      scope?: "version" | "package",
      manifestLocation?: string,
   ): Promise<{ status: number; reason?: string }> {
      const res = await fetch(
         `${server.baseUrl}/api/v0/environments/${ENV_NAME}/packages`,
         {
            method: "POST",
            headers: json,
            body: JSON.stringify({
               name,
               location: packageDir(name, version, n, scope),
               ...(manifestLocation ? { manifestLocation } : {}),
            }),
         },
      );
      const body = (await res.json()) as { reason?: string };
      return { status: res.status, reason: body.reason };
   }

   async function n(name: string, versionId?: string): Promise<number> {
      const res = await fetch(`${pkgApi(name)}/models/model.malloy/query`, {
         method: "POST",
         headers: json,
         body: JSON.stringify({
            query: "run: base -> { select: n }",
            compactJson: true,
            ...(versionId ? { versionId } : {}),
         }),
      });
      expect(res.status).toBe(200);
      return JSON.parse(((await res.json()) as { result: string }).result)[0].n;
   }

   async function build(name: string, versionId?: string): Promise<string> {
      const res = await fetch(`${pkgApi(name)}/materializations`, {
         method: "POST",
         headers: json,
         body: JSON.stringify(versionId ? { versionId } : {}),
      });
      expect(res.status).toBe(201);
      const { id } = (await res.json()) as { id: string };
      let status = "PENDING";
      await poll(async () => {
         const r = await fetch(`${pkgApi(name)}/materializations/${id}`);
         status = ((await r.json()) as { status: string }).status;
         return ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(status);
      }, 120_000);
      expect(status).toBe("MANIFEST_FILE_READY");
      return id;
   }

   async function versions(
      name: string,
   ): Promise<[string, boolean, boolean][]> {
      const res = await fetch(`${pkgApi(name)}/versions`);
      expect(res.status).toBe(200);
      return (
         (await res.json()) as {
            id: string;
            latest: boolean;
            archived: boolean;
         }[]
      ).map((v) => [v.id, v.latest, v.archived]);
   }

   beforeAll(async () => {
      serverRoot = fs.mkdtempSync(path.join(os.tmpdir(), "versions-restart-"));
      srcRoot = fs.mkdtempSync(path.join(os.tmpdir(), "versions-restart-src-"));
      // A configured environment needs a package to load at all, so it gets
      // one, published as a version at boot as any configured package is with
      // versioning on; everything under test is published at runtime.
      const anchor = fs.mkdtempSync(path.join(srcRoot, "anchor-"));
      fs.writeFileSync(
         path.join(anchor, "publisher.json"),
         JSON.stringify({ name: "anchor", version: "1.0.0" }),
      );
      fs.writeFileSync(
         path.join(anchor, "anchor.malloy"),
         'source: anchor is duckdb.sql("SELECT 1 as n")\n',
      );
      fs.writeFileSync(
         path.join(serverRoot, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: ENV_NAME,
                  packages: [{ name: "anchor", location: anchor }],
                  connections: [],
               },
            ],
         }),
      );

      // ---- First process: publish, build, move latest, archive, bind. ----
      server = new Server(serverRoot);
      await server.start();

      // A publish binds the manifest it names, reporting a failed bind as
      // `bind_failed` rather than refusing the version.
      expect(await publish("kept", "1.0.0", 7, undefined, manifestUri)).toEqual(
         { status: 200 },
      );
      expect(await publish("kept", "1.1.0", 8)).toEqual({ status: 200 });
      expect(await publish("kept", "1.2.0", 9)).toEqual({ status: 200 });
      const rollback = await fetch(`${pkgApi("kept")}/latest`, {
         method: "PUT",
         headers: json,
         body: JSON.stringify({ version: "1.1.0" }),
      });
      expect(rollback.status).toBe(200);
      const archived = await fetch(`${pkgApi("kept")}/versions/1.2.0`, {
         method: "PATCH",
         headers: json,
         body: JSON.stringify({ archived: true }),
      });
      expect(archived.status).toBe(200);
      // The PUT refuses a manifest location with nothing at it as the
      // caller's input, and keeps the row.
      const bound = await fetch(`${pkgApi("kept")}/versions/1.0.0/manifest`, {
         method: "PUT",
         headers: json,
         body: JSON.stringify({ manifestLocation: manifestUri }),
      });
      expect(bound.status).toBe(400);
      expect(((await bound.json()) as { reason?: string }).reason).toBe(
         "MANIFEST_UNAVAILABLE",
      );

      expect(await publish("owned", "1.0.0", 1, "version")).toEqual({
         status: 200,
      });
      expect(await publish("owned", "1.1.0", 2, "version")).toEqual({
         status: 200,
      });
      runs.owned100 = await build("owned", "1.0.0");
      runs.owned110 = await build("owned");

      await server.stop();

      // ---- Second process, same server root. ----
      await server.start();
      // No contract is kept of a version whose manifest cannot be read, so each start
      // reads what it reads once more, after it is ready.
      await poll(async () => {
         const res = await fetch(`${pkgApi("kept")}?versionId=1.0.0`);
         return res.ok;
      }, 60_000);
      // Two server starts (150s each, worst case), two builds (120s each) and
      // a stop backstop: past the file's 300s default for a single test.
   }, 600_000);

   afterAll(async () => {
      await server?.close();
      for (const dir of [serverRoot, srcRoot]) {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("keeps every version, latest where it was moved, and an archived version archived", async () => {
      expect(await versions("kept")).toEqual([
         ["1.2.0", false, true],
         ["1.1.0", true, false],
         ["1.0.0", false, false],
      ]);
      expect(await n("kept")).toBe(8);
      expect(await n("kept", "1.0.0")).toBe(7);
      const archived = await fetch(
         `${pkgApi("kept")}/models/model.malloy/query`,
         {
            method: "POST",
            headers: json,
            body: JSON.stringify({
               query: "run: base -> { select: n }",
               versionId: "1.2.0",
            }),
         },
      );
      expect(archived.status).toBe(410);
   });

   it("keeps a version's manifest binding, and only that version's", async () => {
      const row = (await (
         await fetch(`${pkgApi("kept")}/versions/1.0.0`)
      ).json()) as { manifestLocation?: string };
      expect(row.manifestLocation).toBe(manifestUri);
      const bound = (await (
         await fetch(`${pkgApi("kept")}?versionId=1.0.0`)
      ).json()) as { manifestLocation?: string };
      expect(bound.manifestLocation).toBe(manifestUri);
      const bindingOf = async (versionId: string) => {
         const res = await fetch(
            `${pkgApi("kept")}/status?versionId=${versionId}`,
         );
         expect(res.status).toBe(200);
         return ((await res.json()) as { manifestBindingStatus?: string })
            .manifestBindingStatus;
      };
      // It tried its own manifest, which cannot be fetched here.
      expect(await bindingOf("1.0.0")).toBe("bind_failed");
      const res = await fetch(`${pkgApi("kept")}?versionId=1.1.0`);
      expect(res.status).toBe(200);
      const other = (await res.json()) as {
         versionId?: string;
         manifestLocation?: string | null;
      };
      expect(other.versionId).toBe("1.1.0");
      expect(other.manifestLocation ?? null).toBeNull();
      // The binding in memory, not only the row: a restart that bound the
      // manifest onto every loaded version would leave the row right.
      expect(await bindingOf("1.1.0")).toBe("unbound");
   });

   it("lists each version's materialization runs, which kept their version", async () => {
      const list = async (versionId?: string) =>
         (
            (await (
               await fetch(
                  `${pkgApi("owned")}/materializations${
                     versionId ? `?versionId=${versionId}` : ""
                  }`,
               )
            ).json()) as { id: string; metadata?: { versionId?: string } }[]
         ).map((r) => [r.id, r.metadata?.versionId]);
      expect(await list("1.0.0")).toEqual([[runs.owned100, "1.0.0"]]);
      expect(await list()).toEqual([[runs.owned110, "1.1.0"]]);
   });

   it("still knows what was published: the same content again is placement, different content a conflict", async () => {
      expect(await publish("kept", "1.0.0", 7)).toEqual({ status: 200 });
      expect(await publish("kept", "1.0.0", 70)).toEqual({
         status: 409,
         reason: "VERSION_CONFLICT",
      });
      // Placement moved nothing.
      expect(await n("kept")).toBe(8);
   });

   it("publishes on from where it left off: promotion compares with latest, not the highest version", async () => {
      // 1.1.1 is above latest (1.1.0) and below the archived 1.2.0, so it
      // becomes latest only because promotion compares with latest.
      expect(await publish("kept", "1.1.1", 9)).toEqual({ status: 200 });
      expect(await n("kept")).toBe(9);
      expect(await publish("kept", "1.3.0", 10)).toEqual({ status: 200 });
      expect(await n("kept")).toBe(10);
      expect((await versions("kept")).map(([id]) => id)).toEqual([
         "1.3.0",
         "1.2.0",
         "1.1.1",
         "1.1.0",
         "1.0.0",
      ]);
   });
});
