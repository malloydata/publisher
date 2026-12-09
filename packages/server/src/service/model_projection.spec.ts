// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { scrubHiddenIds } from "./model_projection";
import { testSourceID } from "../test_helpers/test_file_url";

const AT_NAME = testSourceID("a@b", "p", "m.malloy");

describe("scrubHiddenIds", () => {
   it("reads a source's name from its sourceID even when the name holds @", () => {
      // `a@b` is hidden; a published `a` must not let its identity through.
      const scrubbed = scrubHiddenIds(
         { name: "pub", extends: AT_NAME },
         new Set(["a", "pub"]),
      );
      expect(scrubbed as object).toEqual({ name: "pub" });
   });

   it("keeps a published source's identity", () => {
      const def = { name: "pub", extends: AT_NAME };
      expect(scrubHiddenIds(def, new Set(["a@b", "pub"]))).toEqual(def);
   });
});
