// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Helpers for the store checks in hammer/store: each boots REAL server
// processes (this checkout's sources or build, or a released npm package) on a
// scratch server root and reads what they serve and what publisher.db holds.
// Nothing here touches a shared environment: every root lives under
// HAMMER_STORE_WORK_DIR, and a released package is installed under
// HAMMER_STORE_RELEASES_DIR.

import { DuckDBInstance } from "@duckdb/node-api";
import type { Subprocess } from "bun";
import crypto from "crypto";
import fs from "fs";
import path from "path";
import { PortAllocator } from "../lib/ports";
import { startPostgres, type PostgresHandle } from "../lib/postgres";

export const REPO = path.resolve(import.meta.dir, "../..");
export const SERVER_DIR = path.join(REPO, "packages", "server");
/** Where `npm install @malloy-publisher/server@<v>` landed, one dir per version. */
export const RELEASES =
   process.env.HAMMER_STORE_RELEASES_DIR ??
   path.join(REPO, ".hammer-store", "releases");
export const WORK_ROOT =
   process.env.HAMMER_STORE_WORK_DIR ??
   path.join(REPO, ".hammer-store", "work");

/** Install a released server under RELEASES/<version>, once. */
export function ensureRelease(version: string): void {
   if (!/^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$/.test(version)) {
      throw new Error(`Not a release version: ${JSON.stringify(version)}`);
   }
   const dir = path.join(RELEASES, version);
   if (
      fs.existsSync(
         path.join(dir, "node_modules", "@malloy-publisher", "server"),
      )
   ) {
      return;
   }
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(path.join(dir, "package.json"), '{"private":true}\n');
   const r = Bun.spawnSync(
      [
         "npm",
         "install",
         "--no-audit",
         "--no-fund",
         "--loglevel=error",
         `@malloy-publisher/server@${version}`,
      ],
      { cwd: dir, stdout: "inherit", stderr: "inherit" },
   );
   if (r.exitCode !== 0) throw new Error(`npm install of ${version} failed`);
}

/** npm's `latest` release of the server. */
export function latestRelease(): string {
   const r = Bun.spawnSync([
      "npm",
      "view",
      "@malloy-publisher/server",
      "version",
   ]);
   const v = r.stdout.toString().trim();
   if (r.exitCode !== 0 || !v) throw new Error("npm view failed");
   return v;
}

/** Every released version npm has, prereleases left out. */
export function publishedReleases(): string[] {
   const r = Bun.spawnSync([
      "npm",
      "view",
      "@malloy-publisher/server",
      "versions",
      "--json",
   ]);
   if (r.exitCode !== 0) throw new Error("npm view failed");
   return (JSON.parse(r.stdout.toString()) as string[]).filter((v) =>
      /^\d+\.\d+\.\d+$/.test(v),
   );
}

export function workDir(name: string): string {
   const dir = path.join(WORK_ROOT, `${name}-${Date.now().toString(36)}`);
   fs.mkdirSync(dir, { recursive: true });
   return fs.realpathSync(dir);
}

export function gitHead(): string {
   const r = Bun.spawnSync(["git", "rev-parse", "--short=9", "HEAD"], {
      cwd: REPO,
   });
   return r.stdout.toString().trim();
}

/** The commit the server code under test came from (the branch's base). */
export function serverCommit(): string {
   const r = Bun.spawnSync(
      ["git", "log", "-1", "--format=%h", "--", "packages/server/src"],
      { cwd: REPO },
   );
   return r.stdout.toString().trim();
}

// ---------------------------------------------------------------------------
// Servers

export type Build =
   /** This checkout's bundled build, `dist/server.mjs`. */
   | { kind: "main" }
   /** This checkout's sources, so a `--preload` can hook into the modules. */
   | { kind: "main-src"; preload?: string }
   /** A released npm package installed under RELEASES/<version>. */
   | { kind: "release"; version: string };

export function buildLabel(b: Build): string {
   return b.kind === "release" ? `v${b.version} (npm)` : `main (${b.kind})`;
}

export interface ServerOpts {
   build: Build;
   root: string;
   /** A config path; omitted means the server looks in its root. */
   config?: string;
   init?: boolean;
   env?: Record<string, string>;
   label: string;
   logDir: string;
}

export interface Srv {
   label: string;
   base: string;
   port: number;
   proc: Subprocess;
   logFile: string;
   output(): string;
   /** Resolves with the matching line, or null on exit or timeout. */
   waitFor(re: RegExp, ms?: number): Promise<string | null>;
   /** The first of: ready line or readiness 200, init-failed line, exit, timeout. */
   settle(ms?: number): Promise<Settle>;
   exited(): number | null;
   kill(signal: "SIGKILL" | "SIGTERM"): Promise<number>;
   stop(): Promise<void>;
}

export interface Settle {
   state: "ready" | "init-failed" | "exited" | "timeout";
   ms: number;
   line?: string;
   exitCode?: number | null;
}

const ports = new PortAllocator();

function releaseEntry(version: string): string {
   return path.join(
      RELEASES,
      version,
      "node_modules",
      "@malloy-publisher",
      "server",
      "dist",
      "server.mjs",
   );
}

/** Releases before 0.15.0 read --server_root / --mcp_port / --init. */
function legacyFlags(b: Build): boolean {
   if (b.kind !== "release") return false;
   const [maj, min] = b.version.split(".").map(Number);
   return maj === 0 && min < 15;
}

export async function startServer(o: ServerOpts): Promise<Srv> {
   const [port, mcpPort] = await ports.allocate(2);
   const legacy = legacyFlags(o.build);
   let cmd: string[];
   let cwd: string;
   if (o.build.kind === "main") {
      cmd = ["bun", "run", path.join(SERVER_DIR, "dist", "server.mjs")];
      cwd = SERVER_DIR;
   } else if (o.build.kind === "main-src") {
      cmd = ["bun"];
      if (o.build.preload) cmd.push("--preload", o.build.preload);
      cmd.push(path.join(SERVER_DIR, "src", "boot", "server.ts"));
      cwd = SERVER_DIR;
   } else {
      cmd = ["node", releaseEntry(o.build.version)];
      // A release writes .mcp.json into its cwd; keep it in the run's dir.
      cwd = o.logDir;
   }
   cmd.push(legacy ? "--server_root" : "--root", o.root);
   // 0.0.195 has no --config: it reads <root>/publisher.config.json.
   if (o.config) cmd.push("--config", o.config);
   cmd.push("--port", String(port));
   cmd.push(legacy ? "--mcp_port" : "--mcp-port", String(mcpPort));
   if (o.init) cmd.push(legacy ? "--init" : "--initialize-storage");

   const env: Record<string, string> = {};
   for (const [k, v] of Object.entries(process.env)) {
      if (v === undefined) continue;
      if (/^(PUBLISHER_|MCP_|PERSIST_)/.test(k)) continue;
      env[k] = v;
   }
   Object.assign(env, {
      NODE_ENV: "production",
      PUBLISHER_HOST: "127.0.0.1",
      MCP_HOST: "127.0.0.1",
      PUBLISHER_MCP_HOST: "127.0.0.1",
      PUBLISHER_MCP_CONFIG_FILE_ENABLED: "false",
      ...o.env,
   });
   if (legacy) delete env.PUBLISHER_MCP_HOST;
   else delete env.MCP_HOST;

   const logFile = path.join(o.logDir, `${o.label}.log`);
   const sink = fs.createWriteStream(logFile);
   sink.write(`$ ${cmd.join(" ")}\n`);
   const proc = Bun.spawn(cmd, {
      cwd,
      env,
      stdout: "pipe",
      stderr: "pipe",
   });
   let out = "";
   const watchers: { re: RegExp; done: (l: string | null) => void }[] = [];
   const check = () => {
      for (const w of [...watchers]) {
         const m = out.match(new RegExp(`^.*${w.re.source}.*$`, "m"));
         if (m) {
            watchers.splice(watchers.indexOf(w), 1);
            w.done(m[0]);
         }
      }
   };
   const pump = async (s: ReadableStream<Uint8Array>) => {
      const dec = new TextDecoder();
      for await (const chunk of s as unknown as AsyncIterable<Uint8Array>) {
         const text = dec.decode(chunk);
         sink.write(text);
         out += text;
         check();
      }
   };
   void pump(proc.stdout as ReadableStream<Uint8Array>);
   void pump(proc.stderr as ReadableStream<Uint8Array>);
   let exitCode: number | null = null;
   const exitedP = proc.exited.then((c) => {
      exitCode = c;
      for (const w of watchers.splice(0)) w.done(null);
      return c;
   });
   const base = `http://127.0.0.1:${port}`;

   const waitFor = (re: RegExp, ms = 120_000) =>
      new Promise<string | null>((resolve) => {
         const t = setTimeout(() => {
            watchers.splice(
               watchers.findIndex((w) => w.done === done),
               1,
            );
            resolve(null);
         }, ms);
         const done = (l: string | null) => {
            clearTimeout(t);
            resolve(l);
         };
         if (exitCode !== null) return done(null);
         watchers.push({ re, done });
         check();
      });

   const settle = async (ms = 180_000): Promise<Settle> => {
      const t0 = performance.now();
      const elapsed = () => Math.round(performance.now() - t0);
      let stop = false;
      const poll = (async (): Promise<Settle | null> => {
         while (!stop) {
            try {
               const r = await fetch(`${base}/health/readiness`);
               if (r.status === 200)
                  return {
                     state: "ready",
                     ms: elapsed(),
                     line: "readiness 200",
                  };
            } catch {
               /* not listening yet */
            }
            await Bun.sleep(200);
         }
         return null;
      })();
      const ready = waitFor(/PUBLISHER_READY/, ms).then((l) =>
         l ? ({ state: "ready", ms: elapsed(), line: l } as Settle) : null,
      );
      const failed = waitFor(/PUBLISHER_INIT_FAILED/, ms).then((l) =>
         l
            ? ({ state: "init-failed", ms: elapsed(), line: l } as Settle)
            : null,
      );
      const exit = exitedP.then(
         (c) => ({ state: "exited", ms: elapsed(), exitCode: c }) as Settle,
      );
      const timeout = Bun.sleep(ms).then(
         () => ({ state: "timeout", ms: elapsed() }) as Settle,
      );
      const firstNonNull = (ps: Promise<Settle | null>[]) =>
         new Promise<Settle>((resolve) => {
            for (const p of ps) void p.then((v) => v && resolve(v));
         });
      const r = await Promise.race([
         firstNonNull([poll, ready, failed]),
         exit,
         timeout,
      ]);
      stop = true;
      return r;
   };

   const kill = async (signal: "SIGKILL" | "SIGTERM") => {
      if (exitCode === null) proc.kill(signal);
      return exitedP;
   };
   const stop = async () => {
      if (exitCode === null) {
         proc.kill("SIGTERM");
         const done = await Promise.race([
            exitedP.then(() => true),
            Bun.sleep(15_000).then(() => false),
         ]);
         if (!done) proc.kill("SIGKILL");
         await exitedP;
      }
      sink.end();
   };

   return {
      label: o.label,
      base,
      port,
      proc,
      logFile,
      output: () => out,
      waitFor,
      settle,
      exited: () => exitCode,
      kill,
      stop,
   };
}

// ---------------------------------------------------------------------------
// HTTP

export interface Reply {
   status: number;
   body: unknown;
}

export async function http(
   base: string,
   method: string,
   p: string,
   body?: unknown,
): Promise<Reply> {
   try {
      const r = await fetch(`${base}${p}`, {
         method,
         headers: body ? { "content-type": "application/json" } : undefined,
         body: body ? JSON.stringify(body) : undefined,
      });
      const text = await r.text();
      let parsed: unknown = text;
      try {
         parsed = JSON.parse(text);
      } catch {
         /* keep text */
      }
      return { status: r.status, body: parsed };
   } catch (e) {
      return { status: 0, body: String(e) };
   }
}

/** Run a query and return its status, and rows or the error body. */
export async function query(
   base: string,
   env: string,
   pkg: string,
   model: string,
   malloy: string,
   apiPrefix = "environments",
): Promise<Reply> {
   const r = await http(
      base,
      "POST",
      `/api/v0/${apiPrefix}/${env}/packages/${pkg}/models/${model}/query`,
      { query: malloy, compactJson: true },
   );
   if (r.status === 200) {
      const b = r.body as { result?: string };
      try {
         return { status: 200, body: JSON.parse(String(b.result)) };
      } catch {
         return r;
      }
   }
   return r;
}

// ---------------------------------------------------------------------------
// The store, read from a copy so reading never replays the original's WAL

export type StoreDump = Record<string, Record<string, unknown>[]>;

const SKIP_TABLES = new Set([
   "catalog_embeddings",
   "value_embeddings",
   "workload_log",
]);

export async function dumpStore(dbPath: string): Promise<StoreDump | string> {
   if (!fs.existsSync(dbPath)) return "missing";
   const tmp = fs.mkdtempSync(path.join(WORK_ROOT, "dump-"));
   const copy = path.join(tmp, "copy.db");
   fs.copyFileSync(dbPath, copy);
   if (fs.existsSync(`${dbPath}.wal`))
      fs.copyFileSync(`${dbPath}.wal`, `${copy}.wal`);
   try {
      const inst = await DuckDBInstance.create(copy);
      const conn = await inst.connect();
      const tables = (
         await conn.runAndReadAll(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='main' ORDER BY 1",
         )
      )
         .getRowObjectsJS()
         .map((r) => String(r.table_name));
      const dump: StoreDump = {};
      for (const t of tables) {
         if (SKIP_TABLES.has(t)) {
            const n = (
               await conn.runAndReadAll(`SELECT count(*) AS n FROM "${t}"`)
            ).getRowObjectsJS()[0].n;
            dump[t] = [{ rowCount: Number(n) }];
            continue;
         }
         dump[t] = (
            await conn.runAndReadAll(`SELECT * FROM "${t}"`)
         ).getRowObjectsJS() as Record<string, unknown>[];
      }
      conn.closeSync();
      inst.closeSync();
      return JSON.parse(
         JSON.stringify(dump, (_k, v) =>
            typeof v === "bigint" ? Number(v) : v,
         ),
      );
   } catch (e) {
      return `unreadable: ${e instanceof Error ? e.message : String(e)}`;
   } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
   }
}

export function counts(d: StoreDump | string): Record<string, number> | string {
   if (typeof d === "string") return d;
   return Object.fromEntries(Object.entries(d).map(([k, v]) => [k, v.length]));
}

/** Every file under `dir`, relative, with directories marked by a trailing /. */
export function tree(dir: string, maxDepth = 6): string[] {
   const out: string[] = [];
   const walk = (d: string, depth: number) => {
      if (depth > maxDepth || !fs.existsSync(d)) return;
      for (const e of fs.readdirSync(d, { withFileTypes: true })) {
         const full = path.join(d, e.name);
         const rel = path.relative(dir, full);
         if (e.isSymbolicLink()) out.push(`${rel} -> ${fs.readlinkSync(full)}`);
         else if (e.isDirectory()) {
            out.push(`${rel}/`);
            walk(full, depth + 1);
         } else out.push(rel);
      }
   };
   walk(dir, 0);
   return out.sort();
}

export function sha256(file: string): string {
   if (!fs.existsSync(file)) return "missing";
   return crypto
      .createHash("sha256")
      .update(fs.readFileSync(file))
      .digest("hex")
      .slice(0, 16);
}

// ---------------------------------------------------------------------------
// Postgres: a throwaway local container owned by this run

export type { PostgresHandle };

export async function postgres(): Promise<PostgresHandle> {
   return startPostgres({ containerName: `hammer-store-pg-${process.pid}` });
}

export function pgConn(pg: PostgresHandle, db: string) {
   return {
      host: pg.host,
      port: pg.hostPort,
      databaseName: db,
      userName: pg.user,
      password: pg.password,
   };
}

// ---------------------------------------------------------------------------
// Fixtures and results

export function writeFiles(dir: string, files: Record<string, string>): string {
   for (const [rel, text] of Object.entries(files)) {
      const p = path.join(dir, rel);
      fs.mkdirSync(path.dirname(p), { recursive: true });
      fs.writeFileSync(p, text);
   }
   return dir;
}

/** Write a check's JSON report to HAMMER_LOG_DIR (CI) or WORK_ROOT. */
export function writeResult(row: string, result: unknown): string {
   const dir = process.env.HAMMER_LOG_DIR ?? WORK_ROOT;
   fs.mkdirSync(dir, { recursive: true });
   const file = path.join(dir, `${row}.json`);
   fs.writeFileSync(
      file,
      JSON.stringify(
         {
            row,
            measuredAt: new Date().toISOString(),
            commit: gitHead(),
            serverCommit: serverCommit(),
            result,
         },
         null,
         2,
      ),
   );
   return file;
}

export function brief(r: Reply, n = 400): Reply {
   const s = typeof r.body === "string" ? r.body : JSON.stringify(r.body);
   return {
      status: r.status,
      body: s.length > n ? `${s.slice(0, n)}…` : r.body,
   };
}

// ---------------------------------------------------------------------------
// A DuckDB-only package: no warehouse, so store checks need no Postgres.

export function duckPackage(
   dir: string,
   name: string,
   version: string | null,
   n = 1,
   persist = false,
): string {
   const manifest: Record<string, string> = {
      name,
      description: `${name} probe`,
   };
   if (version) manifest.version = version;
   return writeFiles(dir, {
      "publisher.json": JSON.stringify(manifest),
      "data.csv": `answer,grp\n${n},a\n${n + 1},b\n`,
      "model.malloy":
         (persist ? "##! experimental.persistence\n\n" : "") +
         "source: numbers is duckdb.table('data.csv') extend {\n" +
         "  view: which is { group_by: answer; order_by: answer }\n}\n" +
         (persist
            ? `\n#(materialize) name="${name.replace(/-/g, "_")}_sums"\n` +
              "source: sums is duckdb.table('data.csv') -> {\n" +
              "  group_by: grp\n  aggregate: total is answer.sum()\n}\n"
            : ""),
   });
}

export function writeConfig(
   file: string,
   environments: unknown[],
   key: "environments" | "projects" = "environments",
): string {
   fs.writeFileSync(
      file,
      JSON.stringify({ frozenConfig: false, [key]: environments }, null, 2),
   );
   return file;
}

/** Create an environment over the API (a config env with no packages is skipped). */
export async function createEnv(
   base: string,
   name: string,
   connections: unknown[] = [],
): Promise<Reply> {
   return brief(
      await http(base, "POST", "/api/v0/environments", {
         name,
         packages: [],
         connections,
      }),
      200,
   );
}
