// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { ModelDef } from "@malloydata/malloy";
import { afterAll, afterEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import { warmUpTranslator } from "./translator_warm_up";

describe("the warm-up of the translator", () => {
   const warn = spyOn(logger, "warn");
   afterEach(() => void warn.mockClear());
   afterAll(() => warn.mockRestore());

   it("translates its query with no connection", async () => {
      await warmUpTranslator();
      expect(warn).not.toHaveBeenCalled();
   });

   it("logs one line when it fails, and does not throw", async () => {
      await warmUpTranslator({ contents: null } as unknown as ModelDef);
      expect(warn).toHaveBeenCalledTimes(1);
   });
});
