// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The flip: a stored table's address (`sourceEntityId`, what serving,
 * binding, the manifest, reclaim and the access record key it by) is its
 * text address, `publisher-stored/1`. A table with no text address fails
 * closed: refused, never built, bound or served under a guessed one; and a
 * table whose upstream catalog read failed is refused before any address is
 * computed for it.
 */

import { afterAll, describe, expect, it } from "bun:test";
import {
   ROWS,
   textAddressPackages,
} from "../../../test_helpers/text_address_packages";
import { STORED_ADDRESS_SCHEME } from "../../address/stored_address";
import { compilerBuildId } from "./addressing";
import { deriveBuildPlan, derivePackagePlan } from "./build_plan";
import { compilePackageBuildPlan } from "./build_plan_compile";

const packages = textAddressPackages();
afterAll(() => packages.cleanup());

const MODEL = `##! experimental { persistence access_modifiers }
source: base is ${ROWS} extend {
  measure: total is amount.sum()
  view: by_cat is { group_by: category; aggregate: total }
}

#(materialize)
source: stored is base extend { dimension: doubled is amount * 2 }

#(materialize)
source: summary is base -> { group_by: category; aggregate: total }

source: viewed is base extend {
  #(materialize)
  view: by_cat2 is { group_by: category; aggregate: total }
}
`;

describe("a stored table's address is its text address", () => {
   it("on the plan, the wire plan and every planned table alike", async () => {
      const compiled = await compilePackageBuildPlan(
         await packages.create({ "m.malloy": MODEL }),
      );
      const wire = deriveBuildPlan(compiled);
      const planned = Object.entries(wire.sources);
      expect(planned.length).toBe(3);
      for (const [id, source] of planned) {
         const text = compiled.textAddresses?.[id];
         expect(text).toMatch(/^[0-9a-f]{64}$/);
         expect(source.sourceEntityId).toBe(text as string);
         expect(compiled.addresses?.[id]).toBe(text as string);
         expect(source.addressScheme).toBe(STORED_ADDRESS_SCHEME);
      }
   });

   it("is not the key the compiler files the table under", async () => {
      const compiled = await compilePackageBuildPlan(
         await packages.create({ "m.malloy": MODEL }),
      );
      for (const [id, { source, target }] of Object.entries(compiled.tables)) {
         expect(compilerBuildId(source, target)).not.toBe(
            compiled.addresses?.[id],
         );
      }
   });
});

describe("a table with no text address fails closed", () => {
   it("is refused as address_unresolved, and has no address", async () => {
      // An include that re-annotates its base's view: the view's text is
      // its declaring source's, which no definition of `b` holds.
      const compiled = await compilePackageBuildPlan(
         await packages.create({
            "m.malloy": `##! experimental { persistence access_modifiers }
source: a is ${ROWS} extend {
  measure: n is count()
  view: v is { group_by: category; aggregate: n }
}
source: b is a include {
  #@ persist
  public: v
  public: *
}
`,
         }),
      );
      const wire = derivePackagePlan(compiled, null).plan!;
      expect(Object.keys(wire.sources)).toEqual([]);
      const [refused] = Object.values(wire.refusedSources ?? {});
      expect(refused).toMatchObject({
         name: "b__v__view",
         reason: "address_unresolved",
      });
      expect(refused.message).toContain("its declaration's text was not read");
      const [id] = Object.keys(wire.refusedSources ?? {});
      expect(compiled.textAddresses?.[id]).toEqual({
         untextable: "its declaration's text was not read",
      });
      expect(compiled.addresses?.[id]).toMatchObject({ code: "untextable" });
   });
});

describe("a table whose upstream catalog read failed", () => {
   it("is refused as upstream_unread before any address is computed", async () => {
      const pkg = await packages.create({
         "m.malloy": `##! experimental { persistence }
#(materialize)
source: s is duckdb.table('t.csv') -> { group_by: a }
`,
         "t.csv": "a\n1\n",
      });
      const compiled = await compilePackageBuildPlan({
         ...pkg,
         readUpstreamSchemas: async (tables) =>
            Object.fromEntries(
               tables.map((t) => [
                  JSON.stringify([t.connectionName, t.table]),
                  { unread: "connection_failed" as const },
               ]),
            ),
      });
      const wire = deriveBuildPlan(compiled);
      expect(Object.keys(wire.sources)).toEqual([]);
      const [id] = Object.keys(compiled.textAddresses ?? {});
      expect(compiled.textAddresses?.[id]).toEqual({
         untextable:
            'the columns of "t.csv" on connection duckdb, which its build reads, could not be read',
      });
      expect(typeof compiled.addresses?.[id]).toBe("object");
      expect(compiled.annotationFindings).toContainEqual(
         expect.objectContaining({
            refused: expect.objectContaining({ reason: "upstream_unread" }),
         }),
      );
   });
});
