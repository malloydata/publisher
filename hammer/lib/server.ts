// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Spawns the REAL Publisher server from source (`bun src/server.ts`) on isolated
// ports and an isolated server root, pointed at a generated config. Waits for
// operationalState === "serving".

import path from "path";
import { existsSync, readdirSync, statSync } from "fs";
import type { Subprocess } from "bun";
import { log, runOrThrow, sleep, waitFor } from "./util";
import { HOST, PortInUseError, portsTakenAtExit } from "./ports";

/** Newest mtime under `dir`, or 0 if it does not exist. Skips build output. */
function newestMtimeMs(dir: string): number {
   let newest = 0;
   const walk = (current: string): void => {
      for (const entry of readdirSync(current, { withFileTypes: true })) {
         if (entry.name === "node_modules" || entry.name === "dist") continue;
         const full = path.join(current, entry.name);
         if (entry.isDirectory()) walk(full);
         else newest = Math.max(newest, statSync(full).mtimeMs);
      }
   };
   if (!existsSync(dir)) return 0;
   walk(dir);
   return newest;
}

/**
 * Build the server (server-only: API + baked DuckDB extensions, no SPA) so the
 * spawned `dist/server.mjs` has the ducklake/postgres_scanner extensions baked in
 * rather than autoinstalling them at first attach.
 *
 * An existing dist is reused only when it is NEWER than every server source file
 * and the API spec. Reusing on mere existence meant that editing the server and
 * running the suite silently exercised the previous binary — a green run that
 * proved nothing about the change under test, which is the worst failure a test
 * harness can have.
 */
export async function buildServerIfNeeded(
   repoRoot: string,
   force = false,
): Promise<void> {
   const serverDir = path.join(repoRoot, "packages", "server");
   const distEntry = path.join(serverDir, "dist", "server.mjs");
   if (!force && existsSync(distEntry)) {
      const builtAt = statSync(distEntry).mtimeMs;
      const sourceAt = Math.max(
         newestMtimeMs(path.join(serverDir, "src")),
         existsSync(path.join(repoRoot, "api-doc.yaml"))
            ? statSync(path.join(repoRoot, "api-doc.yaml")).mtimeMs
            : 0,
      );
      if (builtAt >= sourceAt) {
         log.ok(`reusing existing server build (${distEntry})`);
         return;
      }
      log.step("server build is older than the sources — rebuilding");
   }
   log.step("building server (bun run build:server-only) — one-time, ~1-2 min");
   await runOrThrow(["bun", "run", "build:server-only"], { cwd: serverDir });
   if (!existsSync(distEntry)) {
      throw new Error(`build did not produce ${distEntry}`);
   }
   log.ok("server build complete");
}

export interface ServerOptions {
   repoRoot: string;
   serverRoot: string;
   configPath: string;
   port: number;
   mcpPort: number;
   /**
    * Extra environment variables for the spawned server. Lets a scenario boot
    * a publisher with a deployment flag fixed at process start, such as
    * `PUBLISHER_VERSION_PROMOTION=explicit`.
    */
   extraEnv?: Record<string, string>;
   /** Wipe + re-sync storage from config on boot (default true). */
   init?: boolean;
   /** Pipe server stdout/stderr through (default false — captured to a log file). */
   inheritStdio?: boolean;
   logFile?: string;
   /**
    * The command that starts the server, before its flags. Default: this
    * repo's build, `bun run ./dist/server.mjs` in packages/server. The upgrade
    * test passes a released package's entry point instead.
    */
   command?: string[];
   /** Working directory for `command` (default packages/server). */
   cwd?: string;
   /**
    * Spell the flags as releases before 0.15.0 read them (`--server_root`,
    * `--mcp_port`, `--init`), for the upgrade test's released server.
    */
   legacyFlags?: boolean;
   /**
    * Return a server that reports PUBLISHER_INIT_FAILED instead of throwing:
    * the handle's `refused` carries the line and `exitCode` its exit. A store
    * the boot cannot use fails startup and the process exits. For
    * `## Restart (refused)`, which asserts on a store the server refuses.
    */
   allowRefusal?: boolean;
}

/** Rejects with `error()` after `ms`, unless `signal` aborts first. */
function deadline(
   ms: number,
   signal: AbortSignal,
   error: () => Error,
): Promise<never> {
   return new Promise<never>((_resolve, reject) => {
      const timer = setTimeout(() => reject(error()), ms);
      signal.addEventListener("abort", () => clearTimeout(timer));
   });
}

export interface ServerHandle {
   baseUrl: string;
   mcpUrl: string;
   /** With `allowRefusal`: the PUBLISHER_INIT_FAILED line the server printed. */
   refused?: string;
   /** With `refused`: the process's exit code, once it exits. */
   exitCode?: Promise<number | null>;
   stop(): Promise<void>;
}

export async function startServer(opts: ServerOptions): Promise<ServerHandle> {
   const serverDir = path.join(opts.repoRoot, "packages", "server");
   const baseUrl = `http://${HOST}:${opts.port}`;
   const mcpUrl = `http://${HOST}:${opts.mcpPort}/mcp`;

   const args = [
      ...(opts.command ?? ["bun", "run", "./dist/server.mjs"]),
      // The settings' derived names (docs/configuration.md), so every
      // scenario starts a publisher the way the reference documents.
      opts.legacyFlags ? "--server_root" : "--root",
      opts.serverRoot,
      "--config",
      opts.configPath,
      "--port",
      String(opts.port),
      opts.legacyFlags ? "--mcp_port" : "--mcp-port",
      String(opts.mcpPort),
   ];
   if (opts.init !== false)
      args.push(opts.legacyFlags ? "--init" : "--initialize-storage");

   log.step(`starting Publisher server on ${baseUrl} [mcp ${opts.mcpPort}]`);

   const logSink = opts.logFile ? Bun.file(opts.logFile).writer() : null;
   // Every listener goes on HOST, the interface the port allocator probes; an
   // inherited MCP host would move MCP elsewhere. An inherited admin port would
   // be the same fixed port for every publisher, the collision this harness
   // allocates ports to avoid, so only a scenario's own env can turn it on.
   // The storage mode's names go too: this tree no longer reads them, and a
   // released server is handed the one it reads by its caller.
   const inherited: Record<string, string | undefined> = { ...process.env };
   delete inherited.PUBLISHER_ADMIN_PORT;
   delete inherited.MCP_HOST;
   delete inherited.PERSIST_STORAGE_MODE;
   delete inherited.PUBLISHER_PERSIST_STORAGE_MODE;
   const proc: Subprocess = Bun.spawn(args, {
      cwd: opts.cwd ?? serverDir,
      env: {
         ...inherited,
         NODE_ENV: "production",
         PUBLISHER_HOST: HOST,
         PUBLISHER_MCP_HOST: HOST,
         ...opts.extraEnv,
      },
      stdout: opts.inheritStdio ? "inherit" : "pipe",
      stderr: opts.inheritStdio ? "inherit" : "pipe",
   });

   // The server prints one PUBLISHER_READY line the moment it reaches `serving`
   // (PUBLISHER_INIT_FAILED instead if initialization failed). Watching for it is
   // exact, where polling /status can only resolve to its own interval — and since
   // every restart costs a boot, that interval was a real share of a run.
   //
   // It is also the only signal that names THIS process. A port is free when it
   // is allocated, but another process (another hammer run, say) can bind it
   // before this server does; that process's Publisher then answers /status
   // `serving` while ours is still starting and about to exit "in use". Taken for
   // ours, it sent a scenario's requests to a server that had never heard of its
   // environment (`Environment '<scenario>__default' not found`). So whenever the
   // output is captured, only the line decides; /status is polled only when
   // there is no output to watch (`inheritStdio`).
   const watched = !opts.inheritStdio;
   let signalReady: (() => void) | undefined;
   let signalFailed: ((why: string) => void) | undefined;
   const readySignal = new Promise<void>((resolve, reject) => {
      signalReady = resolve;
      signalFailed = (why): void => reject(new Error(why));
   });

   // Drain captured output to the log file so a hang/crash is diagnosable.
   let tail = "";
   let refusedLine: string | undefined;
   const pumps: Promise<void>[] = [];
   if (watched) {
      const pump = async (stream: ReadableStream): Promise<void> => {
         for await (const chunk of stream as unknown as AsyncIterable<Uint8Array>) {
            logSink?.write(chunk);
            logSink?.flush();
            // The marker can straddle a chunk boundary, so keep a short tail.
            tail = (tail + new TextDecoder().decode(chunk)).slice(-4096);
            if (tail.includes("PUBLISHER_READY")) signalReady?.();
            else if (
               tail.includes("PUBLISHER_INIT_FAILED") &&
               opts.allowRefusal
            ) {
               refusedLine ??= (/PUBLISHER_INIT_FAILED[^\n]*/.exec(tail) ?? [
                  "PUBLISHER_INIT_FAILED",
               ])[0];
               signalReady?.();
            } else if (tail.includes("PUBLISHER_INIT_FAILED")) {
               signalFailed?.(
                  `server reported PUBLISHER_INIT_FAILED (see ${opts.logFile ?? "stdio"})`,
               );
            }
         }
      };
      if (proc.stdout instanceof ReadableStream) pumps.push(pump(proc.stdout));
      if (proc.stderr instanceof ReadableStream) pumps.push(pump(proc.stderr));
   }

   let exited = false;
   void proc.exited.then(() => {
      exited = true;
   });

   const stop = async (): Promise<void> => {
      if (!exited) {
         proc.kill("SIGTERM");
         const killed = await Promise.race([
            proc.exited.then(() => true),
            sleep(8000).then(() => false),
         ]);
         if (!killed) {
            proc.kill("SIGKILL");
            // Wait for the process to be gone: until then it still holds its
            // files (publisher.db's lock), and a step that opens the store
            // right after a stop would find it locked.
            await proc.exited;
         }
      }
      await logSink?.end();
   };

   // Ends the poll once the wait is decided either way, so a server that never
   // came up does not leave a poll running against its dead port.
   const pollDone = new AbortController();
   // Only with nothing to watch: any process holding the port can answer it.
   // Watching, the same deadline bounds a server that never says it is ready.
   const poll = watched
      ? deadline(
           180_000,
           pollDone.signal,
           () =>
              new Error(
                 `server never printed PUBLISHER_READY within 180s (see ${opts.logFile ?? "stdio"})`,
              ),
        )
      : waitFor(
           "server operationalState=serving",
           async () => {
              if (exited)
                 throw new Error(
                    `server process exited early (see ${opts.logFile ?? "stdio"})`,
                 );
              const res = await fetch(`${baseUrl}/api/v0/status`, {
                 signal: pollDone.signal,
              });
              if (!res.ok) return false;
              const body = (await res.json()) as { operationalState?: string };
              return body.operationalState === "serving";
           },
           { timeoutMs: 180_000, intervalMs: 750, signal: pollDone.signal },
        );
   // An exit before `serving` ends the wait at once. When it was a port taken
   // between allocation and bind (another run, or any process, got there first),
   // say so with a PortInUseError, so the caller can retry on fresh ports.
   let ready = false;
   const exitedEarly = proc.exited.then(async () => {
      if (ready) return;
      await Promise.race([Promise.allSettled(pumps), sleep(2000)]);
      // A refused store fails startup and exits: the line, not the exit, decides.
      if (ready || refusedLine) return;
      const taken = await portsTakenAtExit(tail, [opts.port, opts.mcpPort]);
      const where = opts.logFile ?? "stdio";
      if (taken.length > 0) {
         throw new PortInUseError(
            `server could not bind port(s) ${taken.join(", ")}: in use (see ${where})`,
            taken,
         );
      }
      throw new Error(`server process exited early (see ${where})`);
   });
   try {
      await Promise.race([readySignal, poll, exitedEarly]);
      ready = true;
   } catch (e) {
      await stop();
      throw e;
   } finally {
      pollDone.abort();
   }
   // The race subscribed to every loser, so a later rejection is handled.

   if (refusedLine) {
      log.ok("server refused its store");
      return {
         baseUrl,
         mcpUrl,
         refused: refusedLine,
         exitCode: proc.exited,
         stop,
      };
   }
   log.ok("server serving");
   return { baseUrl, mcpUrl, stop };
}
