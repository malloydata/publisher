// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Starting and stopping the Publisher a perf run measures, under Bun (never
// under k6). Two kinds of server:
//
//   local         this checkout's production build, packages/server/dist/server.mjs
//   npm:<version> a released @malloy-publisher/server, run with `npx --yes`,
//                 for an old-versus-new comparison on the same data
//
// The caller passes the environment. A local server takes settings by their
// registry names (PUBLISHER_ + the key); a release takes the names it shipped
// with, which every later release still reads as aliases (see CLAUDE.md).

import { spawnSync, type Subprocess } from "bun";
import path from "path";

const SERVER_DIR = path.resolve(import.meta.dir, "..", "..", "..");
export const SERVER_ENTRY = path.join(SERVER_DIR, "dist", "server.mjs");

/** Ports other runs on this machine own; the harness never binds or hits them. */
export const RESERVED_PORTS = new Set([4000, 4040, 4100, 4140]);

export type ServerKind = { kind: "local" } | { kind: "npm"; version: string };

export function parseServerKind(raw: string): ServerKind {
   if (raw === "local") return { kind: "local" };
   const m = /^(?:npm:)?(\d+\.\d+\.\d+(?:-[\w.]+)?)$/.exec(raw);
   if (!m) {
      throw new Error(
         `--server must be "local" or a released version, got ${raw}`,
      );
   }
   return { kind: "npm", version: m[1]! };
}

export const serverLabel = (s: ServerKind): string =>
   s.kind === "local" ? "local" : s.version;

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
   /** Give up on PUBLISHER_READY after this long. */
   readyTimeoutMs?: number;
}

export interface Server {
   baseUrl: string;
   mcpUrl: string;
   proc: Subprocess;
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
      "--no-mcp-config-file-enabled",
      ...(o.init ? ["--init"] : []),
   ];
   if (o.server.kind === "local") {
      return ["bun", "run", SERVER_ENTRY, ...args];
   }
   // A release runs under Node through npx, as users run it. The first start
   // of a version downloads it; run `npx --yes @malloy-publisher/server@<v>
   // --help` beforehand so the download is not counted as boot.
   return [
      "npx",
      "--yes",
      `@malloy-publisher/server@${o.server.version}`,
      ...args,
   ];
}

export async function startServer(o: StartOptions): Promise<Server> {
   for (const p of [o.port, o.mcpPort]) {
      if (await portInUse(p)) {
         throw new Error(
            `port ${p} is already in use — is a previous perf server still running?`,
         );
      }
   }
   const baseUrl = `http://127.0.0.1:${o.port}`;
   const log = Bun.file(o.logFile).writer();
   const started = Date.now();
   const proc = Bun.spawn(command(o), {
      cwd: o.serverRoot,
      env: { ...process.env, NODE_ENV: "production", ...o.env },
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
         // npx forwards SIGTERM to the server it started.
         proc.kill("SIGTERM");
         const done = await Promise.race([
            proc.exited.then(() => true),
            sleep(15_000).then(() => false),
         ]);
         if (!done) {
            for (const pid of descendants(proc.pid)) {
               try {
                  process.kill(pid, "SIGKILL");
               } catch {
                  // already gone
               }
            }
            proc.kill("SIGKILL");
         }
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
   return {
      baseUrl,
      mcpUrl: `http://127.0.0.1:${o.mcpPort}/mcp`,
      proc,
      bootMs: readyAt - started,
      stop,
   };
}

/** Every descendant pid of `pid` (npx → sh → node), deepest last. */
export function descendants(pid: number): number[] {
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
 * Resident set size of the server, in bytes: the spawned process and every
 * descendant, so an npx wrapper and the Node server under it count as one.
 */
export function treeRssBytes(pid: number): number {
   const pids = [pid, ...descendants(pid)];
   const r = spawnSync(["ps", "-o", "rss=", "-p", pids.join(",")], {
      stdout: "pipe",
   });
   return r.stdout
      .toString()
      .split("\n")
      .map((s) => Number(s.trim()))
      .filter((n) => Number.isFinite(n) && n > 0)
      .reduce((a, b) => a + b * 1024, 0);
}
