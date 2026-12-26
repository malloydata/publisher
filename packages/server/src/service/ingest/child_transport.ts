// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The host's transport to a sync's dlt child (child_protocol.ts): dlt.command starts a process, which gets one request on stdin, then EOF, and answers in NDJSON on stdout.

import { spawn } from "child_process";
import type { Readable, Writable } from "stream";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { externalEnv, settings, type ExternalVariable } from "../../settings";
import { assertTestSeam } from "../../test_seam";
import { yieldToEventLoop } from "../core/event_loop_yield";
import { Lock, releaseUnlessAborted, type Release } from "../locks";
import {
   CHILD_PROTOCOL,
   ChildProtocolViolation,
   FramingViolation,
   MAX_LINE_BYTES,
   PlanViolation,
   RunProgress,
   parseRunEvent,
   secretValues,
   secretVariables,
   type MappedChildCode,
   type RunEvent,
   type RunInput,
   type RunRequest,
} from "./child_protocol";
import {
   emptyStaging,
   reopenWorkDir,
   WorkDirUnsafeError,
   type RunDirs,
} from "./work_dir";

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

/**
 * How a run ended.
 * `done`: the child reported it, and every stream the run asked for either failed on its own (a `stream_failed` event) or completed exactly the ranges it planned.
 * `failed`: the child's own code; `ingest-staging-unreadable`, no child ran while what an earlier one left cannot be removed; `ingest-child-protocol-mismatch`, its `started` line named another version; `ingest-plan-rejected`, its `planned` broke the protocol: a field, its ranges, or a second plan for a stream; `pipeline-protocol-error`, a line was not one JSON object with a known `type`.
 * `lost`: it left without a `finished` line, with no line at all and an abort or a shutdown that killed it included, or could not start for lack of resources, or the server shut down while the run waited, or it broke the protocol any other way: a line over MAX_LINE_BYTES, a bad field, completed ranges that are not the ones it planned, or a `done` with some left. The ranges `onEvent` was already given are valid: a merge may commit them as a partial, a replace or a reseed only if its stream completed every range it planned.
 * `cancelled`: it reported that it left on a cancel, or the run was aborted before the child sent its `started` line.
 * `unavailable`: the setup is bad, which no retry changes: no `dlt.command` is set, it names no program, the first line of the one it names is not `started`, or the work directory is not safe to run a child in.
 */
export type ChildOutcome =
   | { kind: "done" }
   | {
        kind: "failed";
        code:
           | MappedChildCode
           | "ingest-plan-rejected"
           | "ingest-staging-unreadable"
           | "pipeline-protocol-error"
           | "ingest-child-protocol-mismatch";
        /** With `ingest-plan-rejected`: the declared stream whose `planned` broke the protocol; absent when it named none, which fails every stream the child ran. */
        stream?: string;
     }
   | { kind: "unavailable" }
   | { kind: "lost" }
   | { kind: "cancelled" };

/** What a caller sets for one run. A run has no time limit; one, when it is added, is a field here whose clock starts once the gate is held, so waiting for another run does not spend it. */
export interface RunChildOptions {
   /** Cancels the run: the child is sent SIGTERM, then killed after the grace. */
   signal: AbortSignal;
   /** Called in order for each event after the protocol line; the next line is not read until it resolves. */
   onEvent(event: RunEvent): Promise<void>;
   /** The grace before a cancelled or finished child is killed; tests shorten it. */
   graceMs?: number;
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

/** The process-wide one-at-a-time gate: a child, the handling of its events (a staged object is claimed in `onEvent`) and the emptying of its run's staging all finish before the next starts, whichever run or package asks. A source that never returns holds it until the run is cancelled; no run has a time limit. It also holds the children that are alive, and once closed (shutdown) admits no run. */
export class ChildRuns {
   readonly live = new Set<Child>();
   readonly #lock = new Lock("dltChild");
   readonly #waiters = new Set<AbortController>();
   #closed = false;

   /** Whether a run may start a child: neither cancelled nor shut out. */
   admits(signal: AbortSignal): boolean {
      return !signal.aborted && !this.#closed;
   }

   /** The gate's release, or undefined when `signal` aborts or the gate closes first. */
   async acquire(signal: AbortSignal): Promise<Release | undefined> {
      if (!this.admits(signal)) return undefined;
      const closing = new AbortController();
      this.#waiters.add(closing);
      try {
         const release = await releaseUnlessAborted(
            this.#lock.acquire(),
            AbortSignal.any([signal, closing.signal]),
         );
         if (release && this.#closed) {
            release();
            return undefined;
         }
         return release;
      } finally {
         this.#waiters.delete(closing);
      }
   }

   /** No child may outlive the server: kills the live ones and admits no run from now on. */
   close(): void {
      this.#closed = true;
      for (const closing of this.#waiters) closing.abort();
      for (const child of this.live) child.terminate();
   }

   /** Runs `fn` counted as holding the gate (the test-only held set), so a lock `fn` takes is order-checked against it. */
   holding<T>(fn: () => Promise<T>): Promise<T> {
      return this.#lock.holding(fn);
   }

   reopen(): void {
      this.#closed = false;
   }
}

const runs = new ChildRuns();

/** Kills every live child and refuses every run, waiting or later: the server is going down. */
export function killChildren(): void {
   runs.close();
}

/** Lets runs in again after `killChildren`. */
export function reopenChildRunsForTests(): void {
   assertTestSeam("reopenChildRunsForTests");
   runs.reopen();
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
   let exited = false;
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
      killGroup();
      child.stdout.destroy();
      child.stdin.destroy();
   };
   const closed = new Promise<{ spawnError?: unknown }>((resolve) => {
      child.once("close", () => resolve({}));
      // A spawn that failed has no pid and never closes.
      child.once("error", (error) => {
         if (child.pid === undefined) resolve({ spawnError: error });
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
   // Out of descriptors, spawn returns with no pipes and reports it only through `error`, so that listener comes first.
   if (
      !(child.stdin as Writable | null) ||
      !(child.stdout as Readable | null)
   ) {
      killGroup();
      throw new Error("The child has no pipes");
   }
   // A child that exits before reading its input breaks the pipe.
   child.stdin.on("error", () => undefined);
   child.stdin.end(request);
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
      /** Resolves once the child and its pipes are gone, with the error of a spawn that failed. */
      closed,
      onExit: (listener: () => void) => {
         if (exited) listener();
         else exitListeners.push(listener);
      },
   };
}

/** The errors of a spawn whose command names no program this system runs; any other is a lack of resources. */
const NO_PROGRAM: ReadonlySet<unknown> = new Set([
   "ENOENT",
   "EACCES",
   "ENOEXEC",
   "ENOTDIR",
]);

/** How a run that got no `started` line ends, with nothing to say its setup is bad. */
const neverStarted = (signal: AbortSignal): ChildOutcome => ({
   kind: signal.aborted ? "cancelled" : "lost",
});

/** How a run whose child could not be spawned ends. */
function notSpawned(error: unknown, signal: AbortSignal): ChildOutcome {
   logger.warn("A sync's child could not be started", {
      code: errorCodeOf(error),
   });
   return NO_PROGRAM.has((error as NodeJS.ErrnoException).code)
      ? { kind: "unavailable" }
      : neverStarted(signal);
}

/** Why the work directory cannot take a child now, once what failed cleanups left has been tried again; undefined when it can. */
async function workDirRefusal(): Promise<ChildOutcome | undefined> {
   try {
      await reopenWorkDir();
      return undefined;
   } catch (error) {
      if (!(error instanceof WorkDirUnsafeError)) throw error;
      logger.warn("A sync's work directory cannot take a child", {
         code: error.code,
      });
      return error.code === "ingest-child-unavailable"
         ? { kind: "unavailable" }
         : { kind: "failed", code: error.code };
   }
}

/** Runs one child per docs/dlt-child-protocol.yaml; the caller checks its own signal before acting, even on `done`. In the gate it refuses the run (no child) while the work directory is not safe or what a failed cleanup left cannot be removed, and once the child is gone and its last event handled it empties the run's staging, so the next child (any sync's, the same uid) reaches none of it. Every refusal is an outcome; it rejects only with what `onEvent` threw, or on a bug. */
export async function runChild(
   input: RunRequest,
   dirs: RunDirs,
   options: RunChildOptions,
): Promise<ChildOutcome> {
   const release = await runs.acquire(options.signal);
   if (!release) return neverStarted(options.signal);
   try {
      const refusal = await workDirRefusal();
      if (refusal) return refusal;
      // A cancel or a shutdown during the retry found no child to stop.
      if (!runs.admits(options.signal)) return neverStarted(options.signal);
      return await runs.holding(() => converse(input, dirs, options));
   } finally {
      release();
   }
}

async function converse(
   { secrets, ...request }: RunRequest,
   dirs: RunDirs,
   { signal, onEvent, graceMs = CANCEL_GRACE_MS }: RunChildOptions,
): Promise<ChildOutcome> {
   const { env, names } = secretVariables(secrets);
   const hidden = secretValues({ ...request, secrets });
   const input: RunInput = {
      ...request,
      secrets: names,
      staging: { ...request.staging, dir: dirs.staging },
   };
   // A failure closes the work directory to the next run; this one has ended as it ended.
   const empty = () => emptyStaging(dirs).catch(() => undefined);
   const command = settings.get("dlt.command") ?? [];
   if (command.length === 0) {
      logger.warn("A sync ran with no dlt.command set");
      await empty();
      return { kind: "unavailable" };
   }
   let link: Child;
   try {
      link = startChild(command, env, `${JSON.stringify(input)}\n`);
   } catch (error) {
      await empty();
      return notSpawned(error, signal);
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
   const progress = new RunProgress(input);
   const finish = (result: ChildOutcome) => {
      outcome ??= result;
   };
   const breach = (error: ChildProtocolViolation) => {
      // The message is the host's own and never quotes the child.
      logger.warn("A sync's child broke the protocol", {
         handshaken,
         reason: error.message,
      });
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
         // Reads that are always ready settle as microtasks, which would hold off every timer, request and signal of the server.
         await yieldToEventLoop();
         let batch: string[];
         try {
            batch = lines.push(next.value);
         } catch (error) {
            if (!(error instanceof LineTooLong)) throw error;
            breach(new ChildProtocolViolation("The child's line is too long"));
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
                  { secrets: hidden, out: dirs.out },
                  (detail) =>
                     logger.debug("A sync's child reported", { detail }),
               );
               if (handshaken) progress.take(event);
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
                  breach(
                     new ChildProtocolViolation(
                        "The child's first event is not `started`",
                     ),
                  );
                  break read;
               }
               handshaken = true;
               continue;
            }
            if (event.type === "started") {
               breach(
                  new ChildProtocolViolation("The child sent `started` twice"),
               );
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
   // Its output is over, so whatever it still says is lost: a child that closed stdout and stays alive must not hold the gate.
   settle();
   const { spawnError } = await link.closed;
   clearTimeout(grace);
   signal.removeEventListener("abort", stop);
   runs.live.delete(link);
   await empty();
   if (thrown) throw thrown.error;
   if (spawnError !== undefined) return notSpawned(spawnError, signal);
   return outcome ?? (handshaken ? { kind: "lost" } : neverStarted(signal));
}

/** Refuses `dlt.command` at startup where a child cannot run: win32 has no process groups. */
export function assertDltConfig(
   platform: NodeJS.Platform = process.platform,
): void {
   if ((settings.get("dlt.command") ?? []).length > 0 && platform === "win32") {
      throw new Error(
         "dlt.command (PUBLISHER_DLT_COMMAND) is set, but a sync's child needs process groups, which win32 does not offer. Unset it, or run Publisher on Linux or macOS.",
      );
   }
}
