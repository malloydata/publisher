// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { QueryMaterializer } from "@malloydata/malloy";
import { expect, it } from "bun:test";
import { mayBeRecollated } from "./admission_lookup";

it("counts a query whose author compile cannot be read as one that its source may compare in another way", async () => {
   const unreadable = {
      getPreparedQuery: async () => {
         throw new Error("not compiled");
      },
   } as unknown as QueryMaterializer;
   expect(await mayBeRecollated(unreadable, undefined)).toBe(true);
   const noModel = {
      getPreparedQuery: async () => ({ _query: { structRef: "s" } }),
   } as unknown as QueryMaterializer;
   expect(await mayBeRecollated(noModel, undefined)).toBe(true);
});
