// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { scrubHiddenIds } from "./model_projection";
import { testSourceID } from "../../test_helpers/test_file_url";

const AT_NAME = testSourceID("a@b", "p", "m.malloy");

describe("scrubHiddenIds", () => {
   it("compares a source's whole identity, even when its name holds @", () => {
      // `a@b` is hidden; a published `a` in the same file must not let it through.
      const scrubbed = scrubHiddenIds(
         { name: "pub", extends: AT_NAME },
         new Set([testSourceID("a", "p", "m.malloy")]),
      );
      expect(scrubbed as object).toEqual({ name: "pub" });
   });

   it("keeps a published source's identity", () => {
      const def = { name: "pub", extends: AT_NAME };
      expect(scrubHiddenIds(def, new Set([AT_NAME]))).toEqual(def);
   });

   it("compares by declared name, not by the name an import gives it", () => {
      // `orders` is published as `internal_orders`; the file's own `orders` is hidden.
      const hiddenOrders = testSourceID("orders", "p", "m.malloy");
      const scrubbed = scrubHiddenIds(
         { name: "orders", extends: hiddenOrders },
         new Set([testSourceID("internal_orders", "p", "m.malloy")]),
      );
      expect(scrubbed as object).toEqual({ name: "orders" });
   });
});
