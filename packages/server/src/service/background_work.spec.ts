// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";

import { backgroundWorkInFlight, trackBackgroundWork } from "./background_work";

describe("trackBackgroundWork", () => {
   it("counts work from its start until it settles, resolved or rejected", async () => {
      const before = backgroundWorkInFlight();
      let finish!: () => void;
      let fail!: (err: Error) => void;
      const ok = trackBackgroundWork(
         () => new Promise<void>((resolve) => (finish = resolve)),
      );
      const bad = trackBackgroundWork(
         () => new Promise<void>((_, reject) => (fail = reject)),
      );
      expect(backgroundWorkInFlight()).toBe(before + 2);
      finish();
      await ok;
      expect(backgroundWorkInFlight()).toBe(before + 1);
      fail(new Error("boom"));
      await expect(bad).rejects.toThrow("boom");
      expect(backgroundWorkInFlight()).toBe(before);
   });
});
