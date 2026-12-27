// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The delta guard's verdict (incremental_build.ts): the table's build stamp
// against the build the recorded boundary describes. A newer stamp, and a
// stamp that cannot be read, both refuse the delta; a boundary from before
// stamps, or a table with no stamp, leaves it as before.

import { describe, expect, it } from "bun:test";
import type {
   DeltaTarget,
   IncrementalLineage,
   RecordedBoundary,
} from "./incremental_apply";
import {
   LEDGER_BUILT_GENERATION_KEY,
   stampAgainstLedger,
} from "./incremental_build";

const ADDRESS = "7e489f685eb7638f1e68b1dedb919b61";
const lineage = { sourceEntityId: ADDRESS } as IncrementalLineage;
const recorded = (generation?: number) =>
   ({
      extensions:
         generation === undefined
            ? {}
            : { [LEDGER_BUILT_GENERATION_KEY]: generation },
   }) as unknown as RecordedBoundary;
const target = (
   stamp: Awaited<ReturnType<NonNullable<DeltaTarget["readStamp"]>>>,
) => ({ readStamp: async () => stamp }) as unknown as DeltaTarget;
const stamped = (generation: number, address = ADDRESS.slice(0, 12)) => ({
   address,
   generation,
   reseed: false,
});

describe("the delta guard", () => {
   it("refuses a delta when the table's stamp names a newer build at its address", async () => {
      expect(
         await stampAgainstLedger(target(stamped(5)), lineage, recorded(2)),
      ).toBe("newer");
   });

   it("fails closed when the stamp cannot be read", async () => {
      expect(
         await stampAgainstLedger(target("unread"), lineage, recorded(2)),
      ).toBe("unread");
   });

   it("lets the delta run for the same build, another address's stamp, no stamp, or a boundary from before stamps", async () => {
      expect(
         await stampAgainstLedger(target(stamped(2)), lineage, recorded(2)),
      ).toBeUndefined();
      expect(
         await stampAgainstLedger(
            target(stamped(9, "ffffffffffff")),
            lineage,
            recorded(2),
         ),
      ).toBeUndefined();
      expect(
         await stampAgainstLedger(target(undefined), lineage, recorded(2)),
      ).toBeUndefined();
      // A boundary written before 0.28.0 names no build: never read for a
      // 0.28.0 table, which the address flip rebuilds once on upgrade.
      expect(
         await stampAgainstLedger(target("unread"), lineage, recorded()),
      ).toBeUndefined();
   });
});
