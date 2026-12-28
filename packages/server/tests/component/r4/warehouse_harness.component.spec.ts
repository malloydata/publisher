// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The warehouse conformance harness, checked with no credentials: a slow
// catalog read must not decide which tier answers a case.

import { expect, it } from "bun:test";
import {
   refreshStringCapabilities,
   stringCapabilitiesOf,
} from "../../../src/service/materialization/serve/source_capability";
import { ModelFacts } from "../../../src/service/model/version_facts";
import type { WarehouseTarget } from "./conformance/warehouse/targets";
import { WarehouseHarness } from "./conformance/warehouse/warehouse_runner";

it("the harness waits for a string capability read slower than a server's query does", async () => {
   const harness = new WarehouseHarness({} as WarehouseTarget);
   await harness.open();
   try {
      const kept = new ModelFacts();
      // Slower than the 3 s a query waits before it answers live.
      void refreshStringCapabilities(kept, {
         modelDef: {
            contents: {
               s: {
                  type: "table",
                  dialect: "standardsql",
                  connection: "wh",
                  fields: [],
               },
            },
         },
         connection: async () => {
            await new Promise((resolve) => setTimeout(resolve, 3_500));
            throw new Error("read");
         },
      } as never);
      expect(await stringCapabilitiesOf(kept)).toBeDefined();
   } finally {
      await harness.close();
   }
}, 20_000);
