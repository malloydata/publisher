// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Shared pieces of the durability specs (behaviour matrix rows cor-*, op-*,
 * drift-*): boot a real server on a root the test owns, find out how the boot
 * ended from its output, and read the files the store keeps.
 */

import crypto from "crypto";
import fs from "fs";
import path from "path";
import {
   pollUntil,
   spawnServer,
   type SpawnedServer,
} from "../../harness/spawn_server";

/**
 * A response: the status and the parsed body. The body is `any` on purpose:
 * each spec reads the few fields it asserts on and expects a failure, not a
 * type error, when one is missing.
 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type Reply = { status: number; body: any };

export const json = { "Content-Type": "application/json" };

/**
 * Settings that would change what a boot or a stop does, taken out of the
 * inherited environment so a developer's shell cannot change a spec's outcome:
 * these names, and every name with one of the prefixes (the shutdown drain and
 * close timeouts, as the crash matrix's harness strips them).
 */
const UNSET_SETTINGS = [
   "INITIALIZE_STORAGE",
   "PUBLISHER_INITIALIZE_STORAGE",
   "PUBLISHER_CONFIG",
   "PUBLISHER_CONFIG_PATH",
   // A refusal case must not inherit the shell's choice of recreate.
   "PUBLISHER_STORE_ON_UNUSABLE",
];
const UNSET_PREFIXES = ["SHUTDOWN_", "PUBLISHER_SHUTDOWN_"];

export interface BootOptions {
   /** Pass `--initialize-storage`. */
   init?: boolean;
   /** Extra environment for this boot. */
   env?: Record<string, string>;
}

/** How a boot ended: the first of the ready line, the init-failed line, or an exit. */
export type Settled =
   | { state: "ready"; line: string }
   | { state: "init-failed"; line: string }
   | { state: "exited"; code: number | null };

/**
 * Start `bun src/boot/server.ts` on `root` (a root the caller owns and removes).
 * `--initialize-storage` is passed only when asked, so a restart is a
 * restart, never a rebuild.
 */
export async function boot(
   root: string,
   options: BootOptions = {},
): Promise<SpawnedServer> {
   const env: Record<string, string | undefined> = {
      PUBLISHER_VERSION_PROMOTION: "on-publish",
      // A DuckDB connection that attaches a file needs a `setupSQL`.
      PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
      ...options.env,
   };
   for (const key of UNSET_SETTINGS) env[key] ??= undefined;
   for (const key of Object.keys(process.env)) {
      if (UNSET_PREFIXES.some((prefix) => key.startsWith(prefix))) {
         env[key] ??= undefined;
      }
   }
   return spawnServer({
      serverRoot: root,
      env,
      args: options.init ? ["--initialize-storage"] : [],
   });
}

const lineWith = (log: string, token: string): string | undefined =>
   log.split("\n").find((l) => l.startsWith(token));

/** Waits for the boot to end, one way or another; throws with the log on a timeout. */
export async function settle(
   server: SpawnedServer,
   timeoutMs = 90_000,
): Promise<Settled> {
   const done = () =>
      lineWith(server.output(), "PUBLISHER_READY") !== undefined ||
      lineWith(server.output(), "PUBLISHER_INIT_FAILED") !== undefined ||
      server.exited();
   if (!(await pollUntil(done, timeoutMs, 50))) {
      throw new Error(
         `boot neither became ready nor failed within ${timeoutMs}ms\n--- server log tail ---\n${server.output().slice(-4000)}`,
      );
   }
   const ready = lineWith(server.output(), "PUBLISHER_READY");
   if (ready) return { state: "ready", line: ready };
   const failed = lineWith(server.output(), "PUBLISHER_INIT_FAILED");
   if (failed) return { state: "init-failed", line: failed };
   return { state: "exited", code: await server.waitForExit(5_000) };
}

/** The boot's `load_errors=` count from its ready line. */
export function loadErrors(ready: string): number {
   const match = /load_errors=(\d+)/.exec(ready);
   if (!match) throw new Error(`no load_errors in: ${ready}`);
   return Number(match[1]);
}

/** SIGKILL and wait for the exit; the root is left as the process left it. */
/**
 * Stop the server cleanly: SIGTERM, then wait for it to exit after its drain
 * and close. The harness's own `stop()` is a SIGKILL, which runs no shutdown.
 */
export async function stopCleanly(server: SpawnedServer): Promise<void> {
   server.proc.kill("SIGTERM");
   if (!(await pollUntil(() => server.exited(), 30_000, 50))) {
      throw new Error("the server did not exit on SIGTERM");
   }
}

export async function crash(server: SpawnedServer): Promise<void> {
   if (server.exited()) throw new Error("the server was already gone");
   server.proc.kill("SIGKILL");
   if (!(await pollUntil(() => server.exited(), 15_000, 20))) {
      throw new Error("the server survived SIGKILL");
   }
}

export async function get(
   server: SpawnedServer,
   route: string,
): Promise<Reply> {
   const res = await fetch(`${server.baseUrl}${route}`, {
      signal: AbortSignal.timeout(30_000),
   });
   const text = await res.text();
   let body: unknown = text;
   try {
      body = JSON.parse(text);
   } catch {
      // not JSON: the text is the body
   }
   return { status: res.status, body };
}

export async function post(
   server: SpawnedServer,
   route: string,
   payload: unknown,
): Promise<Reply> {
   const res = await fetch(`${server.baseUrl}${route}`, {
      method: "POST",
      headers: json,
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(60_000),
   });
   const text = await res.text();
   let body: unknown = text;
   try {
      body = JSON.parse(text);
   } catch {
      // not JSON: the text is the body
   }
   return { status: res.status, body };
}

/** Runs a Malloy query on a model; `body` is the parsed rows on a 200. */
export async function query(
   server: SpawnedServer,
   environment: string,
   pkg: string,
   model: string,
   malloy: string,
): Promise<Reply> {
   const res = await post(
      server,
      `/api/v0/environments/${environment}/packages/${pkg}/models/${model}/query`,
      { query: malloy, compactJson: true },
   );
   if (res.status === 200) {
      return { status: 200, body: JSON.parse(res.body.result) };
   }
   return res;
}

/** Writes `files` (relative path to text) under `dir`, which is created. */
export function writeFiles(dir: string, files: Record<string, string>): string {
   for (const [rel, text] of Object.entries(files)) {
      const file = path.join(dir, rel);
      fs.mkdirSync(path.dirname(file), { recursive: true });
      fs.writeFileSync(file, text);
   }
   return dir;
}

/** The SHA-256 of a file, or "missing". */
export function sha(file: string): string {
   if (!fs.existsSync(file)) return "missing";
   return crypto
      .createHash("sha256")
      .update(fs.readFileSync(file))
      .digest("hex");
}

/** Every file under `dir` with its size and hash, to compare two states of a root. */
export function snapshot(dir: string): Record<string, string> {
   const out: Record<string, string> = {};
   const walk = (d: string) => {
      for (const entry of fs.readdirSync(d, { withFileTypes: true })) {
         const full = path.join(d, entry.name);
         if (entry.isDirectory()) walk(full);
         else if (entry.isFile()) out[path.relative(dir, full)] = sha(full);
      }
   };
   if (fs.existsSync(dir)) walk(dir);
   return out;
}

/** Fold the WAL into the main file of a DuckDB database, with no server on it. */
export async function checkpoint(file: string): Promise<void> {
   const { DuckDBInstance } = await import("@duckdb/node-api");
   const instance = await DuckDBInstance.create(file);
   const connection = await instance.connect();
   try {
      await connection.run("CHECKPOINT");
   } finally {
      connection.closeSync();
      instance.closeSync();
   }
}

/** Run `sql` on a DuckDB file with no server on it. */
export async function runOnDuckDbFile(
   file: string,
   sql: string,
): Promise<void> {
   const { DuckDBInstance } = await import("@duckdb/node-api");
   const instance = await DuckDBInstance.create(file);
   const connection = await instance.connect();
   try {
      await connection.run(sql);
      await connection.run("CHECKPOINT");
   } finally {
      connection.closeSync();
      instance.closeSync();
   }
}

/** The column names of `table` in a DuckDB file with no server on it. */
export async function columnsOf(
   file: string,
   table: string,
): Promise<string[]> {
   const { DuckDBInstance } = await import("@duckdb/node-api");
   const instance = await DuckDBInstance.create(file);
   const connection = await instance.connect();
   try {
      const result = await connection.runAndReadAll(
         `SELECT column_name FROM information_schema.columns WHERE table_name = '${table}' ORDER BY ordinal_position`,
      );
      return result.getRowObjects().map((r) => String(r.column_name));
   } finally {
      connection.closeSync();
      instance.closeSync();
   }
}
