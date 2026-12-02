// SPIKE: the shipped same-catalog move re-points an extract reader at `main`.
// A served copy of a file that declares an extract would read `main.orders`
// (the decoy) unless extract targets are bound before the move.
//   bun test spike/extracts/same_catalog_move.spec.ts
import { expect, it } from "bun:test";
import { readThroughDestination } from "../../src/service/materialization/serve/same_catalog_reads";

it("moves credible.table('orders') to the destination's main.orders", () => {
   const moved = readThroughDestination(
      "source: orders is credible.table('orders') extend { measure: c is count() }",
      {
         connection: "credible",
         alias: "__alias",
         destination: "credible_dest",
         schemas: new Set(["main"]),
      },
   );
   expect(moved?.text).toBe(
      "source: orders is __alias.table('credible_dest.main.orders') extend { measure: c is count() }",
   );
});
