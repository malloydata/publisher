// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { MATERIALIZE_SINCE, materializeNote } from "./fixtures";

describe("the fixtures' materialization annotation, per server version", () => {
   it("writes #@ persist for a release before #(materialize) was on by default", () => {
      for (const v of ["0.12.6", "v0.12.6", "0.13.1", "0.13.99-rc.1"]) {
         expect([v, materializeNote(v)]).toEqual([v, "#@ persist"]);
      }
   });

   it("writes #(materialize) from that release on, and for this tree", () => {
      for (const v of [
         MATERIALIZE_SINCE,
         "0.14.1",
         "0.27.3",
         "0.28.0",
         "1.0.0",
      ]) {
         expect([v, materializeNote(v)]).toEqual([v, "#(materialize)"]);
      }
      expect(materializeNote()).toBe("#(materialize)");
      // A build of a source tree, by git ref or path, is unstamped.
      expect(materializeNote("0.0.0-dev")).toBe("#(materialize)");
   });

   it("refuses a version it cannot read rather than guessing", () => {
      expect(() => materializeNote("main")).toThrow("not a server version");
   });
});
