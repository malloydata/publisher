// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Connection, TestableConnection } from "@malloydata/malloy";
import { sessionBrokerRefusal } from "../../errors";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import { unlessAborted } from "../core/unless_aborted";

const ANSWER_TIMEOUT_MS = 15_000;

/**
 * Whether each connection answers, asked once for all captures of a start, and once
 * for each round of the tries after it. One that did not is not waited for again: what
 * reads it is not read. So too one that opened and then answered no read at all: one
 * slow read among others that are answered says nothing of the connection.
 */
export class OpenedOnce {
   /** By environment and name. */
   readonly #answered = new Map<string, Promise<void>>();
   /** Those that ever gave no answer in time: when asked, or to a read. */
   readonly #late = new Map<string, "asked" | "read">();
   /** When each last answered a read. */
   readonly #lastRead = new Map<string, number>();

   constructor(private readonly timeoutMs = ANSWER_TIMEOUT_MS) {}

   /** `open`: some databases are reached only with the first statement. */
   async open(
      environmentName: string,
      name: string | undefined,
      open: () => Promise<Connection>,
   ): Promise<Connection> {
      // With no name it is the package's own, which is in this process.
      if (name === undefined || name === PACKAGE_SANDBOX_CONNECTION) {
         return open();
      }
      const key = keyOf(environmentName, name);
      let answered = this.#answered.get(key);
      if (!answered) {
         answered = unlessAborted(
            open().then((connection) =>
               (connection as Partial<TestableConnection>).test?.(),
            ),
            AbortSignal.timeout(this.timeoutMs),
         );
         this.#answered.set(key, answered);
         answered.catch((error: unknown) => {
            // Out of this server's own sessions says nothing of the database.
            if (sessionBrokerRefusal(error)) this.#answered.delete(key);
            else if (isTimeout(error) && !this.#late.has(key))
               this.#late.set(key, "asked");
         });
      }
      await answered;
      return open();
   }

   /** The connection answered a read, one that was given up too. */
   answeredRead(environmentName: string, name: string): void {
      const key = keyOf(environmentName, name);
      this.#lastRead.set(key, Date.now());
      if (this.#late.get(key) !== "read") return;
      this.#late.delete(key);
      this.#answered.delete(key);
   }

   /**
    * A read on the connection was given up. That counts against the connection only
    * where the read had time enough, and no read was answered since `since`.
    */
   leftUnanswered(
      environmentName: string,
      name: string,
      { since, hadMs, ofMs }: GivenUp,
   ): void {
      if (name === PACKAGE_SANDBOX_CONNECTION) return;
      const key = keyOf(environmentName, name);
      if (hadMs < Math.min(this.timeoutMs, ofMs / 2)) return;
      if ((this.#lastRead.get(key) ?? -Infinity) >= since) return;
      const refused = Promise.reject(
         new Error(`Connection "${name}" did not answer a read in time.`),
      );
      refused.catch(() => {});
      this.#answered.set(key, refused);
      this.#late.set(key, "read");
   }

   /** How long a read may take: one that left a read unanswered gets less time. */
   readMs(environmentName: string, name: string): number {
      return this.#late.get(keyOf(environmentName, name)) === "read"
         ? this.timeoutMs
         : Infinity;
   }

   /** Whether it ever gave no answer in time. */
   isLate(environmentName: string, name: string): boolean {
      return this.#late.has(keyOf(environmentName, name));
   }

   /** The next round begins: each connection is asked again. */
   askAgain(): void {
      this.#answered.clear();
   }
}

/** A read that was given up. */
interface GivenUp {
   /** When its capture began to read. */
   since: number;
   hadMs: number;
   /** How long all reads of its capture had. */
   ofMs: number;
}

const keyOf = (environmentName: string, name: string) =>
   JSON.stringify([environmentName, name]);

/** Of the signal of `AbortSignal.timeout`. */
const isTimeout = (error: unknown) =>
   error instanceof Error && error.name === "TimeoutError";
