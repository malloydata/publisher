// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of where a table lives (its tier), as each site that
 * decides it answers for the same inputs: the instruction's destination and
 * the source's declared `storage=`. A `storage=` destination is always
 * written and served from, so the tier is decided by those two alone.
 *
 * Sites read through their exported functions:
 * - plan: `addressDestination` (the destination folded into an address, with
 *   PUBLISHER_PERSIST_ADDRESS_INCLUDES_DESTINATION on);
 * - auto-run: `resolveStorageDestination` (the destination it instructs);
 * - run: `buildTierOf` (the tier the build and its telemetry take, the same
 *   expression as source_build's and instructed_build's private checks);
 * - run: `assertInstructedDestinationWritable` (the per-source refusal).
 */

import { afterEach, describe, expect, it } from "bun:test";
import { installSettings } from "../../test_helpers/settings_env";
import {
   fakeSource,
   makeInstruction,
} from "../../test_helpers/materialization_test_fixtures";
import { addressDestination } from "./plan/addressing";
import { assertInstructedDestinationWritable } from "./run/materialization_instructed_run";
import { resolveStorageDestination } from "./run/build_upstreams";
import { buildTierOf } from "./run/run_telemetry";

let restore: (() => void) | undefined;
afterEach(() => {
   restore?.();
   restore = undefined;
});

/** Every site's answer for one instructed destination and declaration. */
function decisions(
   instructed: string | undefined,
   declared: string | undefined,
): string {
   restore?.();
   restore = installSettings({
      env: { PUBLISHER_PERSIST_ADDRESS_INCLUDES_DESTINATION: "true" },
   }).restore;
   const source = fakeSource({
      name: "s",
      sourceEntityId: "addr-s",
      ...(declared ? { annotationFields: { storage: declared } } : {}),
   });
   const instruction = makeInstruction(
      instructed ? { destination: instructed } : {},
   );
   let guard: string;
   try {
      assertInstructedDestinationWritable(source, instruction, {
         tables: {},
      } as never);
      guard = "ok";
   } catch (err) {
      guard = /instructed with no storage destination/.test(
         (err as Error).message,
      )
         ? "refused: no destination"
         : `refused: ${(err as Error).message}`;
   }
   return [
      `address ${addressDestination(source) ?? "-"}`,
      `auto-run ${resolveStorageDestination(source) ?? "-"}`,
      `build ${buildTierOf(instruction)}`,
      `guard ${guard}`,
   ].join(", ");
}

/** instructed destination | declared storage= -> each site's answer. */
const TIERS: Record<string, string> = {
   "- | -": "address -, auto-run -, build database, guard ok",
   "- | lake":
      "address lake, auto-run lake, build database, guard refused: no destination",
   "lake | -": "address -, auto-run -, build storage, guard ok",
   "lake | lake": "address lake, auto-run lake, build storage, guard ok",
};

describe("the tier decision at each site", () => {
   for (const instructed of [undefined, "lake"]) {
      for (const declared of [undefined, "lake"]) {
         const label = `${instructed ?? "-"} | ${declared ?? "-"}`;
         it(label, () => {
            expect(decisions(instructed, declared)).toBe(TIERS[label]);
         });
      }
   }

   it("folds no destination into an address with the switch off", () => {
      restore = installSettings({
         env: {
            PUBLISHER_PERSIST_ADDRESS_INCLUDES_DESTINATION: "false",
         },
      }).restore;
      const source = fakeSource({
         name: "s",
         sourceEntityId: "addr-s",
         annotationFields: { storage: "lake" },
      });
      expect(addressDestination(source)).toBeUndefined();
      expect(resolveStorageDestination(source)).toBe("lake");
   });
});

describe("the no-destination refusal names the annotation that declared storage=", () => {
   /** The refusal for source `name`, planned as `table`, instructed with no destination. */
   function refusal(name: string, table: Record<string, unknown>): string {
      restore?.();
      restore = installSettings({
         env: {},
      }).restore;
      const source = fakeSource({
         name,
         sourceEntityId: `addr-${name}`,
         annotationFields: { storage: "lake" },
      });
      try {
         assertInstructedDestinationWritable(source, makeInstruction({}), {
            tables: { [name]: { source, ...table } },
         } as never);
      } catch (err) {
         return (err as Error).message;
      }
      throw new Error("not refused");
   }

   it("a #@ persist source names #@ persist", () => {
      expect(refusal("daily", { kind: "persist" })).toStartWith(
         "Source 'daily' declares `#@ persist storage=lake`, but the build was instructed with no storage destination",
      );
   });

   it("a #(materialize) source names #(materialize) and the author's source, not its build source", () => {
      const message = refusal("orders__build", {
         kind: "materialize",
         materialize: { sourceName: "orders" },
      });
      expect(message).toStartWith(
         "Source 'orders' declares `#(materialize) storage=lake`, but the build was instructed",
      );
      expect(message).not.toContain("#@ persist");
   });

   it("a rollup names #(rollup), by its base and grain", () => {
      const message = refusal("orders__preagg__category", {
         kind: "rollup",
         rollup: {
            baseSourceName: "orders",
            grainDimensions: ["category"],
            measures: [],
         },
      });
      expect(message).toStartWith(
         "Measures of `orders` pre-aggregated at grain (category) declare `storage=lake` on `#(rollup)` (or v1's `#@ preaggregate`), but the build",
      );
      expect(message).not.toContain("#@ persist");
   });
});
