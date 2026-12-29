// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The host's transport to the dlt child (child_protocol.ts): dlt.command starts a process, which gets one request on stdin, then EOF, and answers in NDJSON on stdout.

import { spawn } from "child_process";
import path from "path";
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
   type IngestFailure,
   type RunEvent,
   type RunInput,
   type RunRequest,
} from "./child_protocol";
import {
   claimStagedObjects,
   emptyStaging,
   reopenWorkDir,
   StagedObjectError,
   WorkDirUnsafeError,
   type RunDirs,
} from "./work_dir";

/** How long a cancelled child may take to leave before it is killed. */
export const CANCEL_GRACE_MS = 10_000;

/** All a child is passed of the host's environment, {@link PROXY_VARIABLES} only where it may reach any network. */
const CHILD_ENVIRONMENT = [
   "PATH",
   "HOME",
   "LANG",
   "LC_ALL",
   "UV_CACHE_DIR",
   "XDG_CACHE_HOME",
   "SSL_CERT_FILE",
   "REQUESTS_CA_BUNDLE",
] as const satisfies readonly ExternalVariable[];

const PROXY_VARIABLES = [
   "HTTP_PROXY",
   "HTTPS_PROXY",
   "NO_PROXY",
] as const satisfies readonly ExternalVariable[];

/**
 * How a run ended.
 * `done`: the child reported it, and every stream the run asked for either failed on its own (a `stream_failed` event) or completed exactly the ranges it planned.
 * `failed`: the child's own code, or the host's verdict on the child ({@link INGEST_FAILURES}). `ingest-child-unavailable`: the setup is bad, which no retry changes: no `dlt.command` is set, it names no program, the first line of the one it names is not `started`, or the work directory is not safe to run a child in. `ingest-child-protocol-mismatch`: that line named another version. `ingest-plan-rejected`: its `planned` broke the protocol, a field, its ranges, or a second plan for a stream. `ingest-path-outside-staging` and `ingest-staging-full`: what a range staged could not be taken ({@link claimStagedObjects}). `ingest-staging-unreadable`: the same, or no child ran while what an earlier one left cannot be removed. `pipeline-protocol-error`: a line was not one JSON object with a known `type`. `ingest-child-lost`: it left without a `finished` line, with no line at all included, or could not start for lack of resources, or broke the protocol any other way: a line over MAX_LINE_BYTES, a bad field, completed ranges that are not the ones it planned, a `done` with some left, or a `cancelled` nobody here asked for.
 * `cancelled`: the caller's signal or a shutdown ended it, or kept it from starting, whatever the child failed with after; a child that reports a valid `done` even so is `done`.
 * However it ended, the ranges `onEvent` was given are valid: a merge may commit them as a partial, a replace or a reseed only if its stream completed every range it planned.
 */
export type ChildOutcome =
   | { kind: "done" }
   | {
        kind: "failed";
        code: IngestFailure;
        /** The HTTP status of the answer that failed the run, where the child named one. */
        status?: number;
        /** The declared stream whose plan or staged files failed the run; absent for a plan that named none, which fails every stream the child ran. */
        stream?: string;
     }
   | { kind: "cancelled" };

/** What a caller sets for one run. A run has no time limit; one, when it is added, is a field here whose clock starts once the gate is held, so waiting for another run does not spend it. */
export interface RunChildOptions {
   /** Cancels the run: the child's process group is sent SIGTERM, then killed after the grace. */
   signal: AbortSignal;
   /** Called in order for each event after the protocol line, a range's once its files are the host's; the next line is not read until it resolves. */
   onEvent(event: RunEvent): Promise<void>;
   /** The grace before a child that was asked to leave, or has finished, is killed; tests shorten it. */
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

/** The process-wide one-at-a-time gate: a child, the handling of its events and the emptying of its run's staging all finish before the next starts, whichever run or package asks. A source that never returns holds it until the run is cancelled; no run has a time limit. It also holds the child that is alive, and once closed (shutdown) admits no run. */
export class ChildRuns {
   /** The last child started; one that is gone is safe to terminate. */
   live: Child | undefined;
   readonly #lock = new Lock("dltChild");
   #closed = false;

   /** Whether the server is going down, so a run still ending ends as cancelled. */
   get closed(): boolean {
      return this.#closed;
   }

   /** Whether a run may start a child: neither cancelled nor shut out. */
   admits(signal: AbortSignal): boolean {
      return !signal.aborted && !this.#closed;
   }

   /** The gate's release; undefined when `signal` aborts first, or the gate has closed by its turn. */
   async acquire(signal: AbortSignal): Promise<Release | undefined> {
      if (!this.admits(signal)) return undefined;
      const release = await releaseUnlessAborted(this.#lock.acquire(), signal);
      if (this.admits(signal)) return release;
      release?.();
      return undefined;
   }

   /** No child may outlive the server: kills the live one and admits no run from now on. */
   close(): void {
      this.#closed = true;
      this.live?.terminate();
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

/** Kills the live child and refuses every run, waiting or later: the server is going down. */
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

/** The errors of a spawn whose command names no program this system runs; any other is a lack of resources. */
const NO_PROGRAM: ReadonlySet<unknown> = new Set([
   "ENOENT",
   "EACCES",
   "ENOEXEC",
   "ENOTDIR",
]);

/** What a run fails with when its child could not be spawned. Logged by its error code alone: the message quotes the command line. */
function notStarted(error: unknown): IngestFailure {
   logger.warn("The dlt child could not be started", {
      code: errorCodeOf(error),
   });
   return NO_PROGRAM.has((error as NodeJS.ErrnoException).code)
      ? "ingest-child-unavailable"
      : "ingest-child-lost";
}

/** One child process: its input is the request and EOF, and `terminate()` is the forced stop. */
type Child = ReturnType<typeof startChild>;

/** `cwd` is a directory of the run's own, so the child reads no file (a `.env`, a `bunfig.toml`) of the one Publisher runs in. `env` is its whole environment, the only place a secret's value reaches it. `request` is written to its stdin, which is then closed. */
function startChild(
   argv: readonly string[],
   { cwd, env }: { cwd: string; env: Record<string, string> },
   request: string,
) {
   const child = spawn(argv[0], argv.slice(1), {
      cwd,
      detached: true,
      env,
      // Its stderr can hold a secret, so nothing reads it.
      stdio: ["pipe", "pipe", "ignore"],
   });
   let exited = false;
   const exitListeners: Array<() => void> = [];
   const signalGroup = (signal: "SIGTERM" | "SIGKILL") => {
      if (exited || child.pid === undefined) return;
      try {
         process.kill(-child.pid, signal);
      } catch (error) {
         const code = errorCodeOf(error);
         // ESRCH: the group is already gone. Any other leaves a child that may be alive, and the run waits for it.
         if (code !== "ESRCH")
            logger.warn("The dlt child's process group took no signal", {
               code,
               pid: child.pid,
            });
      }
   };
   const killGroup = () => signalGroup("SIGKILL");
   // A helper that left the group (setsid) survives the kill: it still holds the pipes, so only closing them frees the run, and it keeps the run's secrets and can write to its staging. The container is the boundary, not this kill.
   const terminate = () => {
      killGroup();
      child.stdout.destroy();
      child.stdin.destroy();
   };
   // This process may end with the run unfinished (Ctrl-C, a crash); before the exit's other listeners, which remove what the child writes to.
   process.prependListener("exit", killGroup);
   const closed = new Promise<{ spawnError?: unknown }>((resolve) => {
      child.once("close", () => resolve({}));
      // A spawn that failed has no pid and never closes.
      child.once("error", (error) => {
         if (child.pid === undefined) resolve({ spawnError: error });
      });
      child.once("exit", (code, signal) => {
         // For operators: the outcome is the child's `finished` event, never this, and nothing of what the child printed goes in it.
         if (code !== 0)
            logger.warn("The dlt child did not exit cleanly", {
               ...(code !== null ? { code } : { signal }),
            });
         killGroup();
         exited = true;
         for (const listener of exitListeners) listener();
      });
   }).finally(() => process.off("exit", killGroup));
   // Out of descriptors, spawn returns with no pipes and reports it only through `error`, so that listener comes first.
   if (
      !(child.stdin as Writable | null) ||
      !(child.stdout as Readable | null)
   ) {
      throw new Error("The child has no pipes");
   }
   // A child that exits before reading its input breaks the pipe.
   child.stdin.on("error", () => undefined);
   child.stdin.end(request);
   return {
      output: quietly(child.stdout),
      /** The cooperative stop, to the whole group: a child reports it as `cancelled` and leaves, and so does what a source started. */
      interrupt: () => signalGroup("SIGTERM"),
      terminate,
      /** Resolves once the child and its pipes are gone, with the error of a spawn that failed. */
      closed,
      onExit: (listener: () => void) => {
         if (exited) listener();
         else exitListeners.push(listener);
      },
   };
}

function childEnvironment(
   network: RunInput["network"],
): Record<string, string> {
   const env: Record<string, string> = {};
   for (const name of [
      ...CHILD_ENVIRONMENT,
      ...(network === "any" ? PROXY_VARIABLES : []),
   ]) {
      const value = externalEnv(name);
      if (value !== undefined) env[name] = value;
   }
   return env;
}

/** Why the work directory cannot take a child now, once what failed cleanups left has been tried again; undefined when it can. */
async function workDirRefusal(): Promise<ChildOutcome | undefined> {
   try {
      await reopenWorkDir();
      return undefined;
   } catch (error) {
      if (!(error instanceof WorkDirUnsafeError)) throw error;
      logger.warn("The dlt work directory cannot take a child", {
         code: error.code,
      });
      return { kind: "failed", code: error.code };
   }
}

/** Runs one child per docs/dlt-child-protocol.yaml; the caller checks its own signal before acting, even on `done`. In the gate it refuses the run (no child) while the work directory is not safe or what a failed cleanup left cannot be removed, and once the child is gone and its last event handled it empties the run's staging, so the next child (any run's, the same uid) finds none of it; only a helper that left the group could still write there.
 * Every refusal is an outcome; it rejects only with what `onEvent` threw, or on a bug. Commit on the returned outcome, never on a `finished` event. An `onEvent` that never settles holds the gate. An object's `rows` and `bytes` are the child's word. */
export async function runChild(
   input: RunRequest,
   dirs: RunDirs,
   options: RunChildOptions,
): Promise<ChildOutcome> {
   const release = await runs.acquire(options.signal);
   if (!release) return { kind: "cancelled" };
   try {
      const refusal = await workDirRefusal();
      if (refusal) return refusal;
      // A cancel or a shutdown during the retry found no child to stop.
      if (!runs.admits(options.signal)) return { kind: "cancelled" };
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
   const hidden = secretValues(secrets);
   const input: RunInput = {
      ...request,
      protocol: CHILD_PROTOCOL,
      secrets: names,
      staging: { ...request.staging, dir: dirs.staging },
   };
   // What a run fails with once it is being ended is the ending's doing, not the source's.
   const failed = (
      code: IngestFailure,
      stream?: string,
      status?: number,
   ): ChildOutcome =>
      signal.aborted || runs.closed
         ? { kind: "cancelled" }
         : {
              kind: "failed",
              code,
              ...(stream !== undefined ? { stream } : {}),
              ...(status !== undefined ? { status } : {}),
           };
   // A failure closes the work directory to the next run; this one has ended as it ended.
   const empty = () => emptyStaging(dirs).catch(() => undefined);
   const command = settings.get("dlt.command") ?? [];
   if (command.length === 0) {
      logger.warn("A pipeline ran with no dlt.command set");
      await empty();
      return failed("ingest-child-unavailable");
   }
   // Emptied with the staging, so a killed child leaves nothing behind.
   const own = path.join(dirs.staging, "dlt");
   let link: Child;
   try {
      link = startChild(
         command,
         {
            cwd: own,
            env: { ...childEnvironment(input.network), TMPDIR: own, ...env },
         },
         `${JSON.stringify(input)}\n`,
      );
   } catch (error) {
      await empty();
      return failed(notStarted(error));
   }
   runs.live = link;

   let grace: ReturnType<typeof setTimeout> | undefined;
   // One timer, set once, kills a child that has not left by the grace.
   const settle = () => {
      grace ??= setTimeout(link.terminate, graceMs);
   };
   // Every early end of a run asks the child to leave, then settles. A kill would end a relay and not the writer behind it, which would go on into a staging being emptied.
   const stop = () => {
      link.interrupt();
      settle();
   };
   signal.addEventListener("abort", stop, { once: true });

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
      logger.warn("The dlt child broke the protocol", {
         handshaken,
         reason: error.message,
      });
      finish(
         !handshaken
            ? failed("ingest-child-unavailable")
            : error instanceof FramingViolation
              ? failed("pipeline-protocol-error")
              : error instanceof PlanViolation
                ? failed("ingest-plan-rejected", error.stream)
                : failed("ingest-child-lost"),
      );
      stop();
   };

   // Once the child has exited, what is left of its output has one `graceMs` in all, so a helper it left cannot hold the run by sending more. Time spent claiming a range's files and in `onEvent` does not count, or a slow caller would lose events the child had already sent; so a helper whose events are slow to handle can hold it until a cancel.
   let exited = false;
   let handling = false;
   let left = graceMs;
   let since = 0;
   let drain: ReturnType<typeof setTimeout> | undefined;
   const pause = () => {
      if (drain === undefined) return;
      clearTimeout(drain);
      drain = undefined;
      left -= performance.now() - since;
   };
   const resume = () => {
      if (!exited || handling) return;
      // Not a timer of no time: a flood would pause it again before it fired.
      if (left <= 0) return link.terminate();
      since = performance.now();
      drain = setTimeout(link.terminate, left);
   };
   link.onExit(() => {
      exited = true;
      resume();
   });

   const chunks = link.output[Symbol.asyncIterator]();
   read: for (;;) {
      try {
         const next = await chunks.next();
         if (next.done) break;
         // Reads that are always ready settle as microtasks, which would hold off every timer, request and signal of the server.
         await yieldToEventLoop();
         // Read to its end even so, or a child that is still writing could not leave.
         if (outcome || thrown) continue;
         let batch: string[];
         try {
            batch = lines.push(next.value);
         } catch (error) {
            if (!(error instanceof LineTooLong)) throw error;
            breach(new ChildProtocolViolation("The child's line is too long"));
            continue;
         }
         for (const line of batch) {
            if (line.length === 0) continue;
            let event: RunEvent;
            try {
               event = parseRunEvent(
                  line,
                  input,
                  { secrets: hidden, out: dirs.out },
                  (detail) =>
                     logger.debug("The dlt child reported", { detail }),
               );
               if (handshaken && !progress.take(event)) continue;
            } catch (error) {
               if (!(error instanceof ChildProtocolViolation)) throw error;
               breach(error);
               continue read;
            }
            if (!handshaken) {
               if (
                  event.type === "started" &&
                  event.version !== CHILD_PROTOCOL
               ) {
                  logger.warn("The dlt child speaks another protocol version", {
                     version: event.version,
                  });
                  finish(failed("ingest-child-protocol-mismatch"));
                  stop();
                  continue read;
               }
               if (event.type !== "started") {
                  breach(
                     new ChildProtocolViolation(
                        "The child's first event is not `started`",
                     ),
                  );
                  continue read;
               }
               handshaken = true;
               continue;
            }
            if (event.type === "started") {
               breach(
                  new ChildProtocolViolation("The child sent `started` twice"),
               );
               continue read;
            }
            handling = true;
            pause();
            if (event.type === "range_complete") {
               try {
                  const claimed = await claimStagedObjects(
                     event.objects.map((object) => object.path),
                     dirs,
                     input.staging.maxBytes,
                  );
                  event.objects.forEach((object, i) => {
                     object.path = claimed[i];
                  });
               } catch (error) {
                  if (
                     !(error instanceof StagedObjectError) &&
                     !(error instanceof WorkDirUnsafeError)
                  ) {
                     throw error;
                  }
                  finish(failed(error.code, event.stream));
                  stop();
                  continue read;
               }
            }
            await onEvent(event);
            if (event.type === "finished") {
               finish(
                  event.outcome === "failed"
                     ? failed(event.code, undefined, event.status)
                     : event.outcome === "done"
                       ? { kind: "done" }
                       : // Nobody here asked for it, or `failed` says cancelled.
                         failed("ingest-child-lost"),
               );
               settle();
               continue read;
            }
            // Every way out above has armed the grace instead.
            handling = false;
            resume();
         }
      } catch (error) {
         thrown ??= { error };
         stop();
      }
   }
   // Its output is over, so whatever it still says is lost: a child that closed stdout and stays alive must not hold the gate.
   settle();
   const { spawnError } = await link.closed;
   clearTimeout(grace);
   // Not before: the exit can come after the output ended, and starts this clock.
   pause();
   signal.removeEventListener("abort", stop);
   const ended =
      outcome ??
      failed(
         spawnError === undefined
            ? "ingest-child-lost"
            : notStarted(spawnError),
      );
   await empty();
   if (thrown) throw thrown.error;
   return ended;
}
