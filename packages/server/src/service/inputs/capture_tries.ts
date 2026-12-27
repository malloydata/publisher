// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The tries to capture one version that has no whole contract yet: when a
 * query may start the next one, and what its refused files answer until one
 * succeeds. No timer starts a try.
 *
 * In memory only, so a restart begins again: the first load after it tries,
 * and until that ends a refused file answers fixed words.
 */

import { redactSecrets } from "../../redaction";
import type { FindingDraft } from "./binding_check";
import type { MissingInput } from "./capture";

const FIRST_WAIT_MS = 60_000;
const LONGEST_WAIT_MS = 24 * 60 * 60_000;

/** An input as a compile asks for it. */
type Asked = Pick<MissingInput, "connectionName" | "kind" | "asked">;

export class CaptureTries {
   #begun = 0;
   /** From when a query may start a try, in epoch milliseconds. */
   #next = 0;
   #missing: readonly MissingInput[] = [];

   /**
    * A try begins, whoever asked for it. The wait before a query may start
    * another is one minute, then twice the last, up to a day.
    */
   begin(now: Date): void {
      const wait = Math.min(FIRST_WAIT_MS * 2 ** this.#begun, LONGEST_WAIT_MS);
      this.#begun++;
      this.#next = now.getTime() + wait;
   }

   /** Whether a query at `now` starts a try. It then has begun: of many queries at once, one starts it. */
   beginForQuery(now: Date): boolean {
      if (now.getTime() < this.#next) return false;
      this.begin(now);
      return true;
   }

   /** A try ended with no whole capture, for want of `missing`. */
   ended(missing: readonly MissingInput[]): void {
      this.#missing = missing;
   }

   /** What the last try could not read. Empty after a restart, until one ends. */
   get missing(): readonly MissingInput[] {
      return this.#missing;
   }

   /**
    * Why the file `modelPath` is refused, which reads `input`. The message
    * is for any caller, so it names no table; the operator's detail does, with
    * no credential that the path holds. The
    * database's own words are in neither.
    */
   refusedFile(modelPath: string, input: Asked): FindingDraft {
      const { connectionName, kind, asked } = input;
      const last = this.#missing.find(
         (m) =>
            m.connectionName === connectionName &&
            m.kind === kind &&
            m.asked === asked,
      );
      return {
         scope: "model",
         severity: "error",
         cause: "connection",
         code: "load-model-refused",
         location: { sourceName: modelPath },
         message: `Model file ${modelPath} is refused: ${SAID[last?.reason ?? "not_finished"]}. Publisher will try again.`,
         why: "The version has no whole contract yet. Once everything it reads can be read, it answers, with no new publish. To try now, reload the package.",
         detail: {
            connection: connectionName,
            ...(kind === "table"
               ? { table: redactSecrets(asked, "operator") }
               : {}),
         },
      };
   }
}

const SAID: Record<MissingInput["reason"], string> = {
   table_unreadable: "a table that it reads is gone or could not be read",
   sql_refused: "the database refused a SQL text that it reads",
   not_finished: "something that it reads could not be read",
};
