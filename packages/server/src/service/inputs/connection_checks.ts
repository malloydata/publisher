// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The checks of one connection's inputs, one at a time.
 *
 * Callers share a check. Each names the inputs it needs and the earliest start
 * it accepts: a query takes a check that is running, a build only one that
 * began after it did. What the running check does not cover goes into the one
 * after it, which everybody else waiting shares too. A check covers an input
 * for a caller only when it looks for the columns that the caller needs, and
 * may start a warehouse where the caller's may.
 *
 * A check carries the connection's identity from its start. If an edit changed
 * that meanwhile, what it read is of another place or login, and is dropped.
 *
 * A table that a read finds gone, or without a column it had, may be mid-swap,
 * so it is read again a few seconds later before that is recorded. The time between holds up nobody
 * else: what the first read found of the other inputs is recorded at once, and
 * other checks may run.
 *
 * Nothing here decides that a check is needed (check_ages.ts), and but for
 * that second read no timer starts one.
 */

import { trackBackgroundWork } from "../core/background_work";
import { AsyncLocalStorage } from "node:async_hooks";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { redactSecrets } from "../../redaction";
import { errMessage } from "../../utils";
import { inputOf, joined, roundInputs, serves } from "./check_round";
import {
   recordInputCheckDuration,
   recordInputCheckIncomplete,
} from "./inputs_metrics";
import type { NeededColumn } from "./judge";
import type { InputName, Reading } from "./read_inputs";

/** The time, and a timer that can be called off. */
export interface CheckClock {
   now(): Date;
   /** Calls `then` after `ms`, unless the function returned is called first. */
   after(ms: number, then: () => void): () => void;
}

interface Identity {
   value: string;
   /** Whether it holds past a restart. */
   lasting: boolean;
}

/** When a read began, and of which place. */
interface ReadFrom {
   startedAt: Date;
   identity: Identity;
}

interface Found {
   input: InputName;
   reading: Reading;
}

/** What the checks of one connection work on. */
interface ConnectionInputs {
   /** As the settings say it now; undefined once the connection is removed. */
   identity(): Identity | undefined;
   read(inputs: readonly InputName[]): Promise<Reading[]>;
   record(check: ReadFrom, readings: Found[]): Promise<void>;
   /** The broken inputs of the versions that are loaded. */
   broken(): Iterable<InputName>;
   checkedAt(input: InputName): Date | undefined;
   /** The columns that the loaded versions read of it, as each has them. */
   columns(input: InputName): readonly NeededColumn[];
   /** Whether `reading` lacks it, or a column of it, for the first time (second_read.ts). */
   lacksMore(input: InputName, reading: Reading): boolean;
}

interface Check {
   startedAt: Date;
   covers: ReadonlyMap<string, InputName>;
   ended: Promise<void>;
}

/** A check that starts when the running one ends. */
interface NextCheck {
   waitedFor: InputName[];
   ended: PromiseWithResolvers<void>;
}

/** An input that one read found gone, or without a column, until another settles it. */
interface Doubt {
   /** What the second read asks for. */
   input: InputName;
   /** The connection's, which that read was of. */
   identity: string;
   /** Whether the time has passed: a read that starts now settles it. */
   due: boolean;
   settled: PromiseWithResolvers<void>;
}

/** How long after such a read it is read again. */
const SECOND_READ_MS = 3_000;

/**
 * How long a check may read. Each statement has a shorter limit of its own,
 * so this is only for what those do not see: the checks of a connection never
 * stop for good.
 */
const READ_MS = 60_000;

/** How often the queries on a broken input may start a warehouse to see it repaired. */
const WAKE_FOR_BROKEN_MS = 60 * 60_000;

/** How often the queries that a database rejects have one input checked. */
const REJECTED_MS = 60 * 60_000;

/** The last check that might start a warehouse for an input. */
interface LastWake {
   /** When it began. */
   last: Date;
   /** It is running, or did not read all that it looked for. */
   failed: boolean;
}

/**
 * Runs `fn` in no caller's async context, as it was when this module loaded. A
 * check is everybody's: the signal that stops the query or build that started
 * it, its deadline and its session must not reach the reads.
 */
export const outsideCallers = AsyncLocalStorage.snapshot();

export class ConnectionChecks {
   private running?: Check;
   private next?: NextCheck;
   private inUse = new Map<string, InputName>();
   private doubts = new Map<string, Doubt>();
   /** What the last check of each input looked for, and when it began. */
   private lastAsked = new Map<string, { input: InputName; startedAt: Date }>();
   /** When a check that may start a warehouse last read each input. */
   private lastWake = new Map<string, LastWake>();
   /** When a query that the database rejected last had each input checked. */
   private lastRejection = new Map<string, number>();
   private lastUse?: Date;
   private quiet = false;

   constructor(
      private readonly inputs: ConnectionInputs,
      private readonly clock: CheckClock,
   ) {}

   /** A live read asks for `input`: the next check covers it. */
   noteRead(input: InputName): void {
      const key = inputOf(input);
      const same = this.inUse.get(key);
      this.inUse.set(key, same ? joined(same, input) : input);
   }

   /**
    * Whether the last check of `input`, begun at `lastAttempt`, looked for all
    * that `input` names. False where that was a capture's reading, or a check
    * from before a restart: what those looked for is not known.
    */
   lookedFor(input: InputName, lastAttempt: Date | undefined): boolean {
      const last = this.lastAsked.get(inputOf(input));
      return (
         last !== undefined &&
         (lastAttempt === undefined || last.startedAt >= lastAttempt) &&
         serves(last.input, input)
      );
   }

   /** When a check that may start a warehouse last read `input`, by this server. */
   lastWakeOf(input: InputName): Partial<LastWake> {
      return this.lastWake.get(inputOf(input)) ?? {};
   }

   /** Whether a query that the database rejected may have `input` checked now; if so, that counts. */
   mayDoubt(input: InputName): boolean {
      const key = inputOf(input);
      const now = this.clock.now().getTime();
      const last = this.lastRejection.get(key);
      if (last !== undefined && now - last < REJECTED_MS) return false;
      this.lastRejection.set(key, now);
      return true;
   }

   /** Whether a query on `input`, found broken, may start a warehouse again. */
   mayWakeForBroken(input: InputName): boolean {
      const { last } = this.lastWakeOf(input);
      return (
         last === undefined ||
         this.clock.now().getTime() - last.getTime() >= WAKE_FOR_BROKEN_MS
      );
   }

   /**
    * Records what a capture read as a check of the same start would. An input
    * found gone is read again first, as after a check. One that lacks a column
    * is too, but only where a loaded version reads the input: the version just
    * captured was made without it. It never rejects.
    */
   async take(from: ReadFrom, found: Found[]): Promise<void> {
      try {
         const { value } = from.identity;
         if (this.inputs.identity()?.value !== value) return;
         const doubtable = found.filter(
            ({ input, reading }) =>
               "gone" in reading || this.inputs.columns(input).length > 0,
         );
         const doubted = this.doubtNew(doubtable, value, new Set());
         await this.inputs.record(
            from,
            found.filter(({ input }) => !doubted.has(input)),
         );
      } catch (error) {
         logFailure(error);
      }
   }

   /** A query or a build runs on the connection now. */
   noteUse(): void {
      this.lastUse = this.clock.now();
   }

   /**
    * Whether nothing but checks uses the connection: no query or build ran on
    * it within `ms`. A read asks before it notes its own use. The first read
    * after a quiet time may start a check, and until that ends the time still
    * counts as quiet, so the reads that follow it do not wait where it did not.
    */
   isQuiet(ms: number): boolean {
      this.quiet = this.looksQuiet(ms);
      return this.quiet;
   }

   /** {@link isQuiet}, for one who reads nothing: the next read is told the same. */
   looksQuiet(ms: number): boolean {
      const idle =
         this.lastUse === undefined ||
         this.clock.now().getTime() - this.lastUse.getTime() > ms;
      return idle || (this.running !== undefined && this.quiet);
   }

   /**
    * Ends when a check that began at `notBefore` or later has settled
    * `inputs`: the running one, or one that starts now or after it. It never
    * rejects; what the check found, or that it could not finish, is recorded.
    */
   check(inputs: readonly InputName[], notBefore?: Date): Promise<void> {
      // One in doubt is read again anyway, and no sooner for being asked for.
      const asked = notBefore
         ? inputs
         : inputs.filter((input) => {
              const doubt = this.doubts.get(inputOf(input));
              if (!doubt || doubt.due) return true;
              doubt.input = joined(doubt.input, input);
              return false;
           });
      const ended =
         inputs.length > 0 && asked.length === 0
            ? Promise.resolve()
            : this.covering(asked, notBefore);
      return ended.then(async () => {
         await Promise.all(
            inputs.map(
               (input) => this.doubts.get(inputOf(input))?.settled.promise,
            ),
         );
      });
   }

   /** The end of the check that covers `inputs`; some may still be in doubt then. */
   private covering(
      inputs: readonly InputName[],
      notBefore: Date | undefined,
   ): Promise<void> {
      const { running } = this;
      if (!running) return this.start(inputs);
      if (
         (notBefore === undefined || running.startedAt >= notBefore) &&
         inputs.every((input) => {
            const read = running.covers.get(inputOf(input));
            return read !== undefined && serves(read, input);
         })
      ) {
         return running.ended;
      }
      return this.nextCheck(inputs);
   }

   /** The end of a check that starts now, or after the running one. */
   private nextCheck(inputs: readonly InputName[]): Promise<void> {
      if (!this.running) return this.start(inputs);
      this.next ??= { waitedFor: [], ended: Promise.withResolvers() };
      this.next.waitedFor.push(...inputs);
      return this.next.ended.promise;
   }

   private start(waitedFor: readonly InputName[]): Promise<void> {
      const startedAt = this.clock.now();
      const inputs = this.round(waitedFor);
      this.inUse.clear();
      for (const input of inputs) {
         if (input.mayWakeCompute) {
            this.lastWake.set(inputOf(input), {
               last: startedAt,
               failed: true,
            });
         }
      }
      const ended = outsideCallers(() =>
         trackBackgroundWork(() => this.run(startedAt, inputs)),
      ).then(() => {
         this.running = undefined;
         const { next } = this;
         this.next = undefined;
         if (next) void this.start(next.waitedFor).then(next.ended.resolve);
      });
      this.running = {
         startedAt,
         covers: new Map(inputs.map((input) => [inputOf(input), input])),
         ended,
      };
      return ended;
   }

   private round(waitedFor: readonly InputName[]): readonly InputName[] {
      try {
         return roundInputs(
            {
               waitedFor,
               broken: this.inputs.broken(),
               inUse: this.inUse.values(),
            },
            (input) => this.inputs.checkedAt(input),
         ).map((input) =>
            joined(input, { ...input, columns: this.inputs.columns(input) }),
         );
      } catch (error) {
         logFailure(error);
         return waitedFor;
      }
   }

   private async run(
      startedAt: Date,
      inputs: readonly InputName[],
   ): Promise<void> {
      let doubted: ReadonlySet<InputName> = new Set();
      try {
         const identity = this.inputs.identity();
         if (!identity) return;
         const believed = new Set(
            inputs.filter((input) => {
               const doubt = this.doubts.get(inputOf(input));
               return doubt?.due && doubt.identity === identity.value;
            }),
         );
         const readings = await this.readAll(inputs);
         if (this.inputs.identity()?.value !== identity.value) return;
         const found = inputs.map((input, i) => ({
            input,
            reading: readings[i],
         }));
         for (const { input, reading } of found) {
            const wake = this.lastWake.get(inputOf(input));
            if (!wake || !input.mayWakeCompute) continue;
            wake.failed = "notFinished" in reading;
         }
         doubted = this.doubtNew(found, identity.value, believed);
         await this.inputs.record(
            { startedAt, identity },
            found.filter(({ input }) => !doubted.has(input)),
         );
         recordInputCheckIncomplete(
            readings.filter((reading) => "notFinished" in reading).length,
         );
         recordInputCheckDuration(
            (this.clock.now().getTime() - startedAt.getTime()) / 1000,
         );
      } catch (error) {
         logFailure(error);
      } finally {
         for (const input of inputs) {
            this.lastAsked.set(inputOf(input), { input, startedAt });
            if (!doubted.has(input)) this.settle(input);
         }
      }
   }

   /** Has each of `found` that newly lacks something read again, and says which. */
   private doubtNew(
      found: readonly Found[],
      identity: string,
      believed: ReadonlySet<InputName>,
   ): Set<InputName> {
      const doubted = new Set<InputName>();
      for (const { input, reading } of found) {
         if (believed.has(input)) continue;
         if (!this.inputs.lacksMore(input, reading)) continue;
         doubted.add(input);
         this.doubt(input, identity);
      }
      return doubted;
   }

   /** Has `input` read again in a while; one already in doubt, no later for it. */
   private doubt(input: InputName, identity: string): void {
      const key = inputOf(input);
      const before = this.doubts.get(key);
      if (before?.identity === identity) {
         before.input = joined(before.input, input);
         return;
      }
      const doubt: Doubt = {
         input,
         identity,
         due: false,
         settled: before?.settled ?? Promise.withResolvers(),
      };
      this.doubts.set(key, doubt);
      this.clock.after(SECOND_READ_MS, () => {
         if (this.doubts.get(key) !== doubt) return;
         doubt.due = true;
         void this.nextCheck([doubt.input]);
      });
   }

   private settle(input: InputName): void {
      const key = inputOf(input);
      this.doubts.get(key)?.settled.resolve();
      this.doubts.delete(key);
   }

   private async readAll(inputs: readonly InputName[]): Promise<Reading[]> {
      const { promise: limit, reject } = Promise.withResolvers<never>();
      const callOff = this.clock.after(READ_MS, () =>
         reject(new Error(`no answer within ${READ_MS / 1000} seconds`)),
      );
      try {
         return await Promise.race([this.inputs.read(inputs), limit]);
      } catch (error) {
         const notFinished = redactSecrets(errMessage(error));
         return inputs.map(() => ({ notFinished }));
      } finally {
         callOff();
      }
   }
}

const logFailure = (error: unknown): void => {
   logger.error("Could not record a check of inputs", {
      code: errorCodeOf(error),
   });
};

export const systemClock: CheckClock = {
   now: () => new Date(),
   after: (ms, then) => {
      const timer = setTimeout(then, ms);
      return () => clearTimeout(timer);
   },
};

/** The one wait of a read for a check, or for a connection to open. */
export const WAIT_MS = 5_000;

/** Whether `check` ended within `waitMs`, by default the time a read waits for one. The check goes on either way. */
export function endedInTime(
   check: Promise<void>,
   clock: CheckClock,
   waitMs: number = WAIT_MS,
): Promise<boolean> {
   return new Promise((resolve) => {
      const callOff = clock.after(waitMs, () => resolve(false));
      void check.then(() => {
         callOff();
         resolve(true);
      });
   });
}
