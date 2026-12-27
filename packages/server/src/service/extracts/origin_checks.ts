// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When a served version's extracts are described at their origins again
 * (docs/extracts.md, "When the origin is asked"): on a request, and beside a query
 * once the last time is long ago. No timer starts one.
 */

import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { outsideAnyLoad } from "../sessions/package_load_deadline";
import type { ExtractBinder } from "./extract_binding";
import { outsideQueryPin } from "./extract_pin";

/** How soon an origin that could not be read is asked again. */
const UNREAD_AGAIN_MS = 60_000;

interface OriginChecksParts {
   packageName: string;
   versionId: string | undefined;
   binder: Pick<
      ExtractBinder,
      | "describeOrigins"
      | "holdOriginFindings"
      | "originFindingsByAddress"
      | "originsUnread"
   >;
   /** `inputs.checkIntervalSeconds`, in milliseconds; 0 starts none beside a query. */
   intervalMs(): number;
   /** Rises with each edit of the environment's connections. */
   edits(): number;
   /** What is served by the findings follows them; `changed`: they are others. */
   found(changed: boolean): Promise<void>;
   now?(): number;
}

export class OriginChecks {
   /** The last check that ended, whatever it read. */
   private last?: { startedAt: number; edits: number; unread: boolean };
   private running?: Promise<void>;

   constructor(private readonly parts: OriginChecksParts) {}

   /** Describes each extract now, after the check that runs, if any. Never rejects. */
   check(): Promise<void> {
      const before = this.running ?? Promise.resolve();
      return this.track(before.then(() => this.describe(false)));
   }

   /** A query is asked of the version: describes them beside it, if it is time. */
   noteQuery(): void {
      if (this.running || !this.isDue()) return;
      void this.track(
         outsideQueryPin(() => outsideAnyLoad(() => this.describe(true))),
      );
   }

   private track(run: Promise<void>): Promise<void> {
      this.running = run;
      void run.then(() => {
         if (this.running === run) this.running = undefined;
      });
      return run;
   }

   private now(): number {
      return this.parts.now?.() ?? Date.now();
   }

   private isDue(): boolean {
      const interval = this.parts.intervalMs();
      if (interval <= 0) return false;
      if (!this.last || this.last.edits !== this.parts.edits()) return true;
      const age = this.now() - this.last.startedAt;
      return (
         age >
         (this.last.unread ? Math.min(interval, UNREAD_AGAIN_MS) : interval)
      );
   }

   private async describe(besideQuery: boolean): Promise<void> {
      const { binder, packageName, versionId } = this.parts;
      const startedAt = this.now();
      const describe = () =>
         binder.describeOrigins(undefined, { startsNoWarehouse: besideQuery });
      let edits = this.parts.edits();
      let unread = true;
      try {
         let found = await describe();
         // What was read over connections that are gone says nothing.
         while (this.parts.edits() !== edits) {
            edits = this.parts.edits();
            found = await describe();
         }
         const before = JSON.stringify(binder.originFindingsByAddress());
         if (found) binder.holdOriginFindings(found);
         unread = binder.originsUnread();
         await this.parts.found(
            JSON.stringify(binder.originFindingsByAddress()) !== before,
         );
      } catch (error) {
         logger.warn("A version's extracts were not described", {
            packageName,
            versionId,
            code: errorCodeOf(error),
         });
      } finally {
         this.last = { startedAt, edits, unread };
      }
   }
}
