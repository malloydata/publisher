// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { inFrame } from "./inFrame";

describe("inFrame", () => {
   it("is false in a tab of its own", () => {
      const win = {} as Window;
      expect(inFrame({ self: win, top: win })).toBe(false);
   });

   it("is true inside a frame", () => {
      expect(inFrame({ self: {} as Window, top: {} as Window })).toBe(true);
   });

   it("is true when the top window cannot be read", () => {
      const win = {
         self: {} as Window,
         get top(): Window {
            throw new Error("cross-origin");
         },
      };
      expect(inFrame(win)).toBe(true);
   });
});
