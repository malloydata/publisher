// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Starting and stopping the Publisher a perf run measures, under Bun (never
// under k6). Two kinds of server:
//
//   local         this checkout's production build, packages/server/dist/server.mjs
//   <version>     a released @malloy-publisher/server, for an old-versus-new
//                 comparison on the same data. By default it is installed once
//                 under results/releases/<version> and run under Bun, like the
//                 local build and the Docker image, so the comparison is not
//                 also a Node-versus-Bun comparison; `npx` runs it the way
//                 `npx @malloy-publisher/server@<v>` users do, under Node.
//
// The caller passes the environment. A local server takes settings by their
// registry names (PUBLISHER_ + the key); a release takes the names it shipped
// with, which every later release still reads as aliases (see CLAUDE.md).

import { spawnSync, type Subprocess } from "bun";
import { existsSync, mkdirSync, writeFileSync } from "fs";
import path from "path";
import type { MemoryLimit } from "./memory-limit.ts";

const K6_DIR = path.resolve(import.meta.dir, "..", "..");
const SERVER_DIR = path.resolve(K6_DIR, "..");
export const SERVER_ENTRY = path.join(SERVER_DIR, "dist", "server.mjs");
/** Where released versions are installed for the `bun` release runtime (git-ignored). */
export const RELEASES_DIR = path.join(K6_DIR, "results", "releases");

/** Ports other runs on this machine own; the harness never binds or hits them. */
export const RESERVED_PORTS = new Set([4000, 4040, 4100, 4140]);

export type ReleaseRuntime = "bun" | "npx";
export type ServerKind =
   | { kind: "local" }
   | { kind: "npm"; version: string; runtime: ReleaseRuntime };

export function parseServerKind(
   raw: string,
   runtime: ReleaseRuntime = "bun",
): ServerKind {
   if (raw === "local") return { kind: "local" };
   const m = /^(?:npm:)?(\d+\.\d+\.\d+(?:-[\w.]+)?)$/.exec(raw);
   if (!m) {
      throw new Error(
         `--server must be "local" or a released version, got ${raw}`,
      );
   }
   return { kind: "npm", version: m[1]!, runtime };
}

/** The installed entry point of a released version, installing it on first use. */
export function releaseEntry(version: string): string {
   const prefix = path.join(RELEASES_DIR, version);
   const entry = path.join(
      prefix,
      "node_modules",
      "@malloy-publisher",
      "server",
      "dist",
      "server.mjs",
   );
   // The marker is written only after an install succeeds, so an interrupted
   // one is never reused.
   const done = path.join(prefix, ".installed");
   if (existsSync(entry) && existsSync(done)) return entry;
   mkdirSync(prefix, { recursive: true });
   console.log(
      `[server] installing @malloy-publisher/server@${version} into ${prefix}`,
   );
   const r = spawnSync(
      [
         "npm",
         "install",
         "--no-save",
         "--no-package-lock",
         "--no-audit",
         "--no-fund",
         "--prefix",
         prefix,
         `@malloy-publisher/server@${version}`,
      ],
      { stdout: "inherit", stderr: "inherit" },
   );
   if (r.exitCode !== 0 || !existsSync(entry)) {
      throw new Error(
         `npm install of @malloy-publisher/server@${version} failed`,
      );
   }
   writeFileSync(done, `${version}\n`);
   return entry;
}

/** The server.mjs a server of this kind runs, installing the release first if it must. */
export const serverEntry = (s: ServerKind): string =>
   s.kind === "local" ? SERVER_ENTRY : releaseEntry(s.version);

export const serverLabel = (s: ServerKind): string =>
   s.kind === "local" ? "local" : `${s.version}-${s.runtime}`;

export interface StartOptions {
   server: ServerKind;
   serverRoot: string;
   configPath: string;
   port: number;
   mcpPort: number;
   logFile: string;
   /** Pass `--init` (a fresh server root publishes the config's packages). */
   init: boolean;
   env: Record<string, string>;
   /** What runs the local build's server.mjs (default `bun run`). */
   runtime?: string[];
   /** Runs it inside a memory limit (lib/memory-limit.ts). */
   limit?: MemoryLimit;
   /** Give up on PUBLISHER_READY after this long. */
   readyTimeoutMs?: number;
}

export interface Server {
   baseUrl: string;
   mcpUrl: string;
   proc: Subprocess;
   /** Set when `proc` is not the server itself but what runs it in a container. */
   limit?: MemoryLimit;
   /** Milliseconds from spawn to PUBLISHER_READY. */
   bootMs: number;
   stop(): Promise<void>;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export async function portInUse(port: number): Promise<boolean> {
   try {
      const server = Bun.listen({
         hostname: "127.0.0.1",
         port,
         socket: { data() {} },
      });
      server.stop(true);
      return false;
   } catch {
      return true;
   }
}

export function checkPorts(...ports: number[]): void {
   for (const p of ports) {
      if (RESERVED_PORTS.has(p)) {
         throw new Error(
            `port ${p} is reserved for other servers on this machine; pick another`,
         );
      }
   }
}

function command(o: StartOptions): string[] {
   // Flag names from the settings registry; every release the comparison
   // targets (0.25.0 on) reads them.
   const args = [
      "--root",
      o.serverRoot,
      "--config",
      o.configPath,
      "--port",
      String(o.port),
      "--mcp-port",
      String(o.mcpPort),
      "--host",
      "127.0.0.1",
      // Its own flag: a PUBLISHER_MCP_HOST in the caller's environment would
      // otherwise open MCP to the network.
      "--mcp-host",
      "127.0.0.1",
      "--no-mcp-config-file-enabled",
      ...(o.init ? ["--init"] : []),
   ];
   if (o.server.kind === "local") {
      return [...(o.runtime ?? ["bun", "run"]), SERVER_ENTRY, ...args];
   }
   if (o.server.runtime === "bun") {
      return ["bun", "run", releaseEntry(o.server.version), ...args];
   }
   // Under Node through npx, as npx users run it (Node 24 or newer for recent
   // releases). The first start of a version downloads it; run `npx --yes
   // @malloy-publisher/server@<v> --help` beforehand so the download is not
   // counted as boot.
   return [
      "npx",
      "--yes",
      `@malloy-publisher/server@${o.server.version}`,
      ...args,
   ];
}

export async function startServer(o: StartOptions): Promise<Server> {
   const probePort = Number(o.env.M0_PROBE_PORT ?? 0);
   for (const p of [o.port, o.mcpPort, ...(probePort ? [probePort] : [])]) {
      if (await portInUse(p)) {
         throw new Error(
            `port ${p} is already in use — is a previous perf server still running?`,
         );
      }
   }
   const baseUrl = `http://127.0.0.1:${o.port}`;
   const log = Bun.file(o.logFile).writer();
   const started = Date.now();
   const env = { NODE_ENV: "production", ...o.env };
   const wrap = o.limit?.wrap(o.serverRoot, env) ?? [];
   const proc = Bun.spawn([...wrap, ...command(o)], {
      cwd: o.serverRoot,
      env: { ...process.env, ...env },
      stdout: "pipe",
      stderr: "pipe",
   });

   let exited = false;
   void proc.exited.then(() => {
      exited = true;
   });
   let ready: "ready" | "failed" | undefined;
   let readyAt = 0;
   const pump = async (stream: ReadableStream<Uint8Array>): Promise<void> => {
      let tail = "";
      for await (const chunk of stream) {
         log.write(chunk);
         tail = (tail + new TextDecoder().decode(chunk)).slice(-4096);
         if (ready === undefined && tail.includes("PUBLISHER_READY")) {
            ready = "ready";
            readyAt = Date.now();
         }
         if (tail.includes("PUBLISHER_INIT_FAILED")) ready ??= "failed";
      }
      await log.flush();
   };
   const pumps = Promise.all([pump(proc.stdout), pump(proc.stderr)]);

   const stop = async (): Promise<void> => {
      if (!exited) {
         // Snapshot the tree first: npx can exit before the server under it
         // has, and the next start must not find the port still bound.
         const tree = [proc.pid, ...descendants(proc.pid)];
         for (const pid of tree) signal(pid, "SIGTERM");
         const deadline = Date.now() + 15_000;
         while (tree.some(alive) && Date.now() < deadline) await sleep(100);
         for (const pid of tree.filter(alive)) signal(pid, "SIGKILL");
         await proc.exited;
      }
      await pumps;
      await log.flush();
      await log.end();
   };

   const deadline = started + (o.readyTimeoutMs ?? 300_000);
   while (ready === undefined) {
      if (exited) {
         await stop();
         throw new Error(`server exited during startup; see ${o.logFile}`);
      }
      if (Date.now() > deadline) {
         await stop();
         throw new Error(
            `server not ready after ${Math.round((deadline - started) / 1000)}s; see ${o.logFile}`,
         );
      }
      await sleep(100);
   }
   if (ready === "failed") {
      await stop();
      throw new Error(`server printed PUBLISHER_INIT_FAILED; see ${o.logFile}`);
   }
   o.limit?.watch();
   return {
      baseUrl,
      mcpUrl: `http://127.0.0.1:${o.mcpPort}/mcp`,
      proc,
      limit: o.limit,
      bootMs: readyAt - started,
      stop,
   };
}

function signal(pid: number, sig: NodeJS.Signals): void {
   try {
      process.kill(pid, sig);
   } catch {
      // already gone
   }
}

function alive(pid: number): boolean {
   try {
      process.kill(pid, 0);
      return true;
   } catch {
      return false;
   }
}

/** Every descendant pid of `pid` (npx → sh → node), deepest last. */
export function descendants(pid: number): number[] {
   // The Docker image has no ps; there the server is the spawned process itself.
   if (!Bun.which("ps")) return [];
   const r = spawnSync(["ps", "-A", "-o", "pid=,ppid="], { stdout: "pipe" });
   const children = new Map<number, number[]>();
   for (const line of r.stdout.toString().split("\n")) {
      const [c, p] = line.trim().split(/\s+/).map(Number);
      if (!c || p === undefined) continue;
      children.set(p, [...(children.get(p) ?? []), c]);
   }
   const out: number[] = [];
   const walk = (p: number): void => {
      for (const c of children.get(p) ?? []) {
         out.push(c);
         walk(c);
      }
   };
   walk(pid);
   return out;
}

/**
 * Resident set size of the server, in bytes: the largest process in the
 * spawned tree. Under npx that is the server, not the npm wrapper above it,
 * so a release and the local build are measured alike.
 */
export function serverRssBytes(pid: number): number {
   const pids = [pid, ...descendants(pid)];
   const r = spawnSync(["ps", "-o", "rss=", "-p", pids.join(",")], {
      stdout: "pipe",
   });
   return r.stdout
      .toString()
      .split("\n")
      .map((s) => Number(s.trim()))
      .filter((n) => Number.isFinite(n) && n > 0)
      .reduce((a, b) => Math.max(a, b * 1024), 0);
}
