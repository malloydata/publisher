// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { within } from "./deadline";

const never = new Promise<never>(() => undefined);

describe("within", () => {
   it("answers the work when it settles first", async () => {
      expect(await within(Promise.resolve(1), 1_000, () => "late")).toBe(1);
      await expect(
         within(Promise.reject(new Error("failed")), 1_000, () => "late"),
      ).rejects.toThrow("failed");
   });

   it("answers what late returns, or rejects with what it throws", async () => {
      expect(await within(never, 1, () => "late")).toBe("late");
      await expect(
         within(never, 1, () => {
            throw new Error("timed out");
         }),
      ).rejects.toThrow("timed out");
   });

   it("ignores the work's late rejection", async () => {
      let fail!: (e: Error) => void;
      const work = new Promise<never>((_, reject) => (fail = reject));
      expect(await within(work, 1, () => "late")).toBe("late");
      fail(new Error("after the deadline"));
      await new Promise((r) => setTimeout(r, 5));
   });
});
