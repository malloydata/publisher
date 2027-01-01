// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * While no plan of a package's extracts has landed, why one is withheld is
 * read from a plan that the package's texts alone give. Making it costs as
 * much as the package has extracts, so a read of every extract's state makes
 * it once for each list it asks of, never once for each extract.
 */
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { logger } from "../../logger";
import { type HeldLake, heldLake } from "../../test_helpers/held_lake";
import { parsePackageName, VersionRef } from "../core/identity";
import {
   extractBinderOf,
   type ExtractBinder,
   type ExtractBoundConnection,
} from "../extracts/extract_binding";
import type { PlannedExtract } from "../materialization/domain/extract_generation";
import type { Package } from "./package";

const model = (count: number) => `source: raw is warehouse.table('main.orders')
${Array.from(
   { length: count },
   (_, i) => `#(extract) into="lake.x${i}"
query: q${i} is raw -> { select: id, k is id + ${i} }`,
).join("\n")}
`;

let stand: HeldLake;
let few: Package;
let many: Package;
let restores: (() => void)[] = [];

beforeAll(async () => {
   stand = await heldLake();
   few = await stand.server.publish({ "m.malloy": model(2) });
   await stand.server.publish({ "m.malloy": model(9) }, { version: "2.0.0" });
   many = await stand.server.environment.getPackage(
      parsePackageName("pkg"),
      false,
      { versionId: VersionRef.parse("2.0.0") },
   );
}, 120_000);
afterEach(() => {
   for (const restore of restores) restore();
   restores = [];
});
afterAll(() => stand.close());

const REFUSED = { code: "extract-invalid", message: "the finding" };

/** `pkg` before a first plan landed, its plan by text given `refusals`; counts how often that is made. */
function unplanned(
   pkg: Package,
   refusals: Record<string, PlannedExtract["refusal"]> = {},
) {
   const binder = extractBinderOf(pkg.getMalloyConfig()) as ExtractBinder;
   const planByText = binder.planByText.bind(binder);
   const made = spyOn(binder, "planByText").mockImplementation(() =>
      planByText()?.map((p) =>
         refusals[p.target] ? { ...p, refusal: refusals[p.target] } : p,
      ),
   );
   const { plan } = pkg["mz"];
   Object.defineProperty(plan, "lastExtractPlan", {
      configurable: true,
      value: undefined,
   });
   restores.push(
      () => made.mockRestore(),
      () => Reflect.deleteProperty(plan, "lastExtractPlan"),
   );
   return { binder, made };
}

/** Each extract's state, and why it is refused, read now. */
async function statesOf(pkg: Package) {
   await pkg.refreshExtractStatuses();
   return Object.fromEntries(
      pkg
         .extractStatusesNow()!
         .map((s) => [s.target, [s.state, s.finding?.message]]),
   );
}

/** What a query on `target` fails with; none is built here. */
async function readOf(binder: ExtractBinder, target: string): Promise<string> {
   const bound = (await binder.lookup("lake")) as ExtractBoundConnection;
   const { address } = bound.targetNames.find((t) => t.declared === target)!;
   return bound.runSQL(`SELECT id FROM lake.extracts.${address}`).then(
      () => "read",
      (error: unknown) => (error as Error).message,
   );
}

describe("the states of extracts that no plan has landed for", () => {
   it("are read over as many plans, however many extracts the package has", async () => {
      const made: number[] = [];
      for (const pkg of [few, many]) {
         const plans = unplanned(pkg);
         await statesOf(pkg);
         made.push(plans.made.mock.calls.length);
      }
      // One where the catalog's state is resolved, one where it is told.
      expect(made).toEqual([2, 2]);
   });

   it("tell each extract's own reason, and leave the others", async () => {
      unplanned(many, {
         "lake.x1": REFUSED,
         "lake.x3": { ...REFUSED, undecided: "read" },
         // Not built, and its copy still read.
         "lake.x5": { ...REFUSED, undecided: "build" },
      });
      expect(await statesOf(many)).toEqual({
         ...Object.fromEntries(
            [0, 2, 4, 5, 6, 7, 8].map((i) => [
               `lake.x${i}`,
               ["awaiting_build", undefined],
            ]),
         ),
         "lake.x1": ["refused", "the finding"],
         "lake.x3": ["refused", "its package's extracts are not planned yet"],
      });
   });

   it("stay as last read where the plan throws, and a query on an extract fails", async () => {
      const before = await statesOf(many);
      const { binder, made } = unplanned(many);
      made.mockImplementation(() => {
         throw new Error("one extract's text cannot be planned");
      });
      const warn = spyOn(logger, "warn");
      restores.push(() => warn.mockRestore());
      expect(await statesOf(many)).toEqual(before);
      expect(warn.mock.calls.map(([message]) => String(message))).toContain(
         "Could not read the package's extract states",
      );
      expect(await readOf(binder, "lake.x0")).toContain("cannot be planned");
   });
});

it("a query on one extract makes the plan once, and is told that extract's reason", async () => {
   const { binder, made } = unplanned(many, { "lake.x1": REFUSED });
   // Binds the connection, which the count leaves out.
   await binder.lookup("lake");
   made.mockClear();
   expect(await readOf(binder, "lake.x1")).toContain("the finding");
   expect(made).toHaveBeenCalledTimes(1);
   made.mockClear();
   expect(await readOf(binder, "lake.x2")).toContain("EXTRACT_AWAITING_BUILD");
   expect(made).toHaveBeenCalledTimes(1);
});
