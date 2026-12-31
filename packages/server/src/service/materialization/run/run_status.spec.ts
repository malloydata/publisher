// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   ACTIVE_RUN_STATUSES,
   isActiveRun,
   TERMINAL_RUN_STATUSES,
   type MaterializationStatus,
} from "../domain/types";
import {
   outcomeFor,
   ShutdownInterruptError,
   VALID_TRANSITIONS,
} from "./run_status";

const ALL = Object.keys(VALID_TRANSITIONS) as MaterializationStatus[];

describe("one run-status definition", () => {
   it("splits every status into active or terminal, once", () => {
      const active = new Set<string>(ACTIVE_RUN_STATUSES);
      const terminal = new Set<string>(TERMINAL_RUN_STATUSES);
      expect([...active].filter((s) => terminal.has(s))).toEqual([]);
      expect([...active, ...terminal].sort()).toEqual([...ALL].sort());
   });

   it("lets a terminal status move nowhere, and every active one settle", () => {
      for (const status of ALL) {
         expect(isActiveRun(status)).toBe(
            (ACTIVE_RUN_STATUSES as readonly string[]).includes(status),
         );
         if (isActiveRun(status)) {
            expect(VALID_TRANSITIONS[status]).toContain("FAILED");
            expect(VALID_TRANSITIONS[status]).toContain("CANCELLED");
         } else {
            expect(VALID_TRANSITIONS[status]).toEqual([]);
         }
      }
   });
});

describe("outcomeFor", () => {
   const aborted = (reason?: unknown) => {
      const controller = new AbortController();
      controller.abort(reason);
      return controller.signal;
   };

   it("is cancelled for a stop, failed for a throw nothing aborted", () => {
      expect(outcomeFor(aborted())).toBe("cancelled");
      expect(outcomeFor(new AbortController().signal)).toBe("failed");
      expect(outcomeFor(undefined)).toBe("failed");
   });

   it("is failed, never cancelled, for a run the shutdown interrupted", () => {
      expect(outcomeFor(aborted(new ShutdownInterruptError()))).toBe("failed");
   });
});
