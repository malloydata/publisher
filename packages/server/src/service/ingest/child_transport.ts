// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The host's transport to a sync's dlt child (child_protocol.ts): sync.command starts a process, which gets one request on stdin, then EOF, and answers in NDJSON on stdout.

import { spawn } from "child_process";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { externalEnv, settings, type ExternalVariable } from "../../settings";
import {
   CHILD_PROTOCOL,
   ChildProtocolViolation,
   FramingViolation,
   MAX_LINE_BYTES,
   PlanViolation,
   parseRunEvent,
   secretVariables,
   type MappedChildCode,
   type RunEvent,
   type RunInput,
   type RunRequest,
} from "./child_protocol";

/** How long a cancelled child may take to leave before it is killed. */
export const CANCEL_GRACE_MS = 10_000;

const CHILD_ENVIRONMENT = [
   "PATH",
   "HOME",
   "LANG",
   "LC_ALL",
   "TMPDIR",
   "UV_CACHE_DIR",
   "XDG_CACHE_HOME",
   "HTTP_PROXY",
   "HTTPS_PROXY",
   "NO_PROXY",
   "SSL_CERT_FILE",
   "REQUESTS_CA_BUNDLE",
] as const satisfies readonly ExternalVariable[];

/** `unavailable`: no `started` line arrived; `failed` with `ingest-child-protocol-mismatch`: the `started` line named another version, with `ingest-child-not-configured`: no `sync.command` is set (both a fault of the process); `lost`: the child went without a `finished` line, or broke the protocol; `failed` with `ingest-plan-rejected`: its `planned` broke it, with `pipeline-protocol-error`: a line was not one JSON object with a known `type`; `cancelled`: the child reported it left on a cancel. */
export type ChildOutcome =
   | { kind: "done" }
   | {
        kind: "failed";
        code:
           | MappedChildCode
           | "ingest-plan-rejected"
           | "pipeline-protocol-error"
           | "ingest-child-protocol-mismatch"
           | "ingest-child-not-configured";
        /** With `ingest-plan-rejected`: the declared stream whose `planned` broke the protocol; absent when it named none, which fails every stream the child ran. */
        stream?: string;
     }
   | { kind: "unavailable" }
   | { kind: "lost" }
   | { kind: "cancelled" };

export interface RunChildOptions {
   /** Cancels the run: the child is sent SIGTERM, then killed after the grace. */
   signal: AbortSignal;
   /** Called in order for each event after the protocol line; the next line is not read until it resolves. */
   onEvent(event: RunEvent): Promise<void>;
   /** The grace before a cancelled or finished child is killed; tests shorten it. */
   graceMs?: number;
   /** Called once the run is over, with whether the child is confirmed gone: a process that exited on its own, never one that needed `terminate()`. */
   onGone?(confirmed: boolean): void;
   /** Awaited in the gate, before the child starts; one that throws refuses the run with no child: a cleanup that failed closed the work directory, and a run already waiting here is held to it too. */
   enter?(): void | Promise<void>;
   /** Awaited once the child is gone and its last event is handled, before the gate frees: the run's staging is emptied here, so the next child (any sync's, the same uid) reaches none of it. */
   leave?(): Promise<void>;
}

class LineTooLong extends Error {}

/** Splits a byte stream into lines, refusing one over MAX_LINE_BYTES. */
class LineReader {
   private pending: Buffer[] = [];
   private size = 0;

   push(chunk: Buffer): string[] {
      const lines: string[] = [];
      let start = 0;
      for (;;) {
         const newline = chunk.indexOf(0x0a, start);
         const end = newline < 0 ? chunk.length : newline;
         this.size += end - start;
         if (this.size > MAX_LINE_BYTES) throw new LineTooLong();
         this.pending.push(chunk.subarray(start, end));
         if (newline < 0) return lines;
         lines.push(Buffer.concat(this.pending).toString("utf8"));
         this.pending = [];
         this.size = 0;
         start = newline + 1;
      }
   }
}

/** The process-wide one-at-a-time gate: a child, the handling of its events (a staged object is claimed in `onEvent`) and `leave` all finish before the next starts, whichever run or package asks. A source that never returns holds it until the run is cancelled; no run has a time limit. It also holds the children that are alive. */
class ChildRuns {
   private readonly waiting: Array<() => void> = [];
   private busy = false;
   readonly live = new Set<Child>();

   /** The gate's release, or undefined when `signal` aborts first. */
   acquire(signal: AbortSignal): Promise<(() => void) | undefined> {
      if (signal.aborted) return Promise.resolve(undefined);
      let released = false;
      const release = () => {
         if (released) return;
         released = true;
         const next = this.waiting.shift();
         if (next) next();
         else this.busy = false;
      };
      if (!this.busy) {
         this.busy = true;
         return Promise.resolve(release);
      }
      return new Promise((resolve) => {
         const grant = () => {
            signal.removeEventListener("abort", onAbort);
            resolve(release);
         };
         const onAbort = () => {
            this.waiting.splice(this.waiting.indexOf(grant), 1);
            resolve(undefined);
         };
         this.waiting.push(grant);
         signal.addEventListener("abort", onAbort, { once: true });
      });
   }
}

const runs = new ChildRuns();

/** No child may outlive the server. */
export function killChildren(): void {
   for (const child of runs.live) child.terminate();
}

/** Reads a stream to its end; a read error ends it too, since `closed` reports the rest. */
async function* quietly(stream: AsyncIterable<Buffer>): AsyncGenerator<Buffer> {
   try {
      for await (const chunk of stream) {
         yield typeof chunk === "string" ? Buffer.from(chunk) : chunk;
      }
   } catch {
      // A reset or an early close: the child's `closed` settles the run.
   }
}

/** One child process: its input is the request and EOF, and `terminate()` is the forced stop. */
type Child = ReturnType<typeof startChild>;

/** `secrets` are the run's secret variables, set beside the allowlisted environment: the only place a value reaches the child. `request` is written to its stdin, which is then closed. */
function startChild(
   argv: readonly string[],
   secrets: Record<string, string>,
   request: string,
) {
   const env: Record<string, string> = {};
   for (const name of CHILD_ENVIRONMENT) {
      const value = externalEnv(name);
      if (value !== undefined) env[name] = value;
   }
   Object.assign(env, secrets);
   const child = spawn(argv[0], argv.slice(1), {
      detached: true,
      env,
      stdio: ["pipe", "pipe", "ignore"],
   });
   // A child that exits before reading its input breaks the pipe.
   child.stdin.on("error", () => undefined);
   child.stdin.end(request);
   let exited = false;
   let terminated = false;
   const exitListeners: Array<() => void> = [];
   const killGroup = () => {
      if (exited || child.pid === undefined) return;
      try {
         process.kill(-child.pid, "SIGKILL");
      } catch {
         // The group is already gone.
      }
   };
   // A helper that left the group (setsid) still holds the pipes, and only closing them frees the run.
   const terminate = () => {
      terminated = true;
      killGroup();
      child.stdout.destroy();
      child.stdin.destroy();
   };
   const closed = new Promise<void>((resolve) => {
      child.once("close", () => resolve());
      // A spawn that failed has no pid and never closes.
      child.once("error", () => {
         if (child.pid === undefined) resolve();
      });
      child.once("exit", (code, signal) => {
         // For operators: the outcome is the child's `finished` event, never this, and nothing of what the child printed goes in it.
         if (code !== 0)
            logger.warn("A sync's child did not exit cleanly", {
               ...(code !== null ? { code } : { signal }),
            });
         killGroup();
         exited = true;
         for (const listener of exitListeners) listener();
      });
   });
   return {
      output: quietly(child.stdout),
      /** The cooperative stop: SIGTERM to the child's own pid, which a child reports as `cancelled` and leaves on. */
      interrupt: () => {
         if (exited || child.pid === undefined) return;
         try {
            process.kill(child.pid, "SIGTERM");
         } catch {
            // It left between the check and the signal.
         }
      },
      terminate,
      closed,
      onExit: (listener: () => void) => {
         if (exited) listener();
         else exitListeners.push(listener);
      },
      gone: () => exited && !terminated,
   };
}

/** Runs one child per docs/dlt-child-protocol.yaml; the caller checks its own signal before acting, even on `done`. */
export async function runChild(
   input: RunRequest,
   options: RunChildOptions,
): Promise<ChildOutcome> {
   const release = await runs.acquire(options.signal);
   if (!release) return { kind: "unavailable" };
   try {
      await options.enter?.();
      return await converse(input, options);
   } finally {
      release();
   }
}

async function converse(
   { secrets, ...request }: RunRequest,
   {
      signal,
      onEvent,
      graceMs = CANCEL_GRACE_MS,
      onGone,
      leave,
   }: RunChildOptions,
): Promise<ChildOutcome> {
   const { env, names } = secretVariables(secrets);
   const secretValues = Object.values(secrets).filter((v) => v !== "");
   const input: RunInput = { ...request, secrets: names };
   const command = settings.get("sync.command") ?? [];
   if (command.length === 0) {
      logger.warn("A sync ran with no sync.command set");
      return { kind: "failed", code: "ingest-child-not-configured" };
   }
   let link: Child;
   try {
      link = startChild(command, env, `${JSON.stringify(input)}\n`);
   } catch (error) {
      logger.warn("A sync's child could not be started", {
         code: errorCodeOf(error),
      });
      return { kind: "unavailable" };
   }
   runs.live.add(link);

   let grace: ReturnType<typeof setTimeout> | undefined;
   // One timer, set once, kills a child that has not left by the grace.
   const settle = () => {
      grace ??= setTimeout(link.terminate, graceMs);
   };
   // Cancel: ask the child to leave, then settle.
   const stop = () => {
      link.interrupt();
      settle();
   };
   signal.addEventListener("abort", stop, { once: true });
   if (signal.aborted) stop();

   let handshaken = false;
   let outcome: ChildOutcome | undefined;
   let thrown: { error: unknown } | undefined;
   const lines = new LineReader();
   const finish = (result: ChildOutcome) => {
      outcome ??= result;
   };
   const breach = (error?: unknown) => {
      logger.warn("A sync's child broke the protocol", { handshaken });
      finish(
         !handshaken
            ? { kind: "unavailable" }
            : error instanceof FramingViolation
              ? { kind: "failed", code: "pipeline-protocol-error" }
              : error instanceof PlanViolation
                ? {
                     kind: "failed",
                     code: "ingest-plan-rejected",
                     ...(error.stream !== undefined
                        ? { stream: error.stream }
                        : {}),
                  }
                : { kind: "lost" },
      );
      link.terminate();
   };

   // Once the child has exited, only a read that waits `graceMs` for more is cut off: time spent in `onEvent` is not, and buffered lines are read.
   let exited = false;
   let waiting = false;
   let idle: ReturnType<typeof setTimeout> | undefined;
   const armIdle = () => {
      if (exited && waiting) idle ??= setTimeout(link.terminate, graceMs);
   };
   link.onExit(() => {
      exited = true;
      armIdle();
   });

   const chunks = link.output[Symbol.asyncIterator]();
   try {
      read: for (;;) {
         waiting = true;
         armIdle();
         const next = await chunks.next();
         waiting = false;
         clearTimeout(idle);
         idle = undefined;
         if (next.done) break;
         let batch: string[];
         try {
            batch = lines.push(next.value);
         } catch (error) {
            if (!(error instanceof LineTooLong)) throw error;
            breach();
            break;
         }
         for (const line of batch) {
            if (outcome) continue;
            if (line.length === 0) continue;
            let event: RunEvent;
            try {
               event = parseRunEvent(
                  line,
                  input.streams,
                  secretValues,
                  (detail) =>
                     logger.debug("A sync's child reported", { detail }),
               );
            } catch (error) {
               if (!(error instanceof ChildProtocolViolation)) throw error;
               breach(error);
               break read;
            }
            if (!handshaken) {
               if (
                  event.type === "started" &&
                  event.version !== CHILD_PROTOCOL
               ) {
                  logger.warn(
                     "A sync's child speaks another protocol version",
                     {
                        version: event.version,
                     },
                  );
                  finish({
                     kind: "failed",
                     code: "ingest-child-protocol-mismatch",
                  });
                  link.terminate();
                  break read;
               }
               if (event.type !== "started") {
                  breach();
                  break read;
               }
               handshaken = true;
               continue;
            }
            if (event.type === "started") {
               breach();
               break read;
            }
            await onEvent(event);
            if (event.type === "finished") {
               finish(
                  event.outcome === "done"
                     ? { kind: "done" }
                     : event.outcome === "cancelled"
                       ? { kind: "cancelled" }
                       : { kind: "failed", code: event.code },
               );
            }
            if (outcome) settle();
         }
      }
   } catch (error) {
      thrown = { error };
      stop();
   } finally {
      clearTimeout(idle);
      await chunks.return?.(undefined);
   }
   await link.closed;
   onGone?.(link.gone());
   clearTimeout(grace);
   signal.removeEventListener("abort", stop);
   runs.live.delete(link);
   if (thrown) {
      await leave?.().catch(() => undefined);
      throw thrown.error;
   }
   await leave?.();
   return outcome ?? { kind: handshaken ? "lost" : "unavailable" };
}

/** Refuses `sync.command` at startup where a child cannot run: win32 has no process groups. */
export function assertSyncConfig(
   platform: NodeJS.Platform = process.platform,
): void {
   if (
      (settings.get("sync.command") ?? []).length > 0 &&
      platform === "win32"
   ) {
      throw new Error(
         "sync.command (PUBLISHER_SYNC_COMMAND) is set, but a sync's child needs process groups, which win32 does not offer. Unset it, or run Publisher on Linux or macOS.",
      );
   }
}
