// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { expectRefused } from "./expect_refused";

describe("expectRefused", () => {
   it("passes on a rejection whose message matches", async () => {
      await expectRefused(Promise.reject(new Error("refused: x")), /refused/);
   });

   it("fails when the promise resolves", async () => {
      const failure = await expectRefused(Promise.resolve(1), /refused/).then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(String(failure)).toContain("but it resolved");
   });

   it("fails on a rejection whose message does not match", async () => {
      const failure = await expectRefused(
         Promise.reject(new Error("something else")),
         /refused/,
      ).then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(failure).toBeDefined();
   });
});
