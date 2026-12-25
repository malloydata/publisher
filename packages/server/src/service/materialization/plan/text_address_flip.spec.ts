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

describe("what a plan asks of the text-address port", () => {
   const askedBy = async (files: Record<string, string>) => {
      const pkg = await packages.create(files);
      const asked: (readonly string[] | undefined)[] = [];
      await compilePackageBuildPlan({
         ...pkg,
         storedAddressPort: (models) => {
            asked.push(models);
            return pkg.storedAddressPort!(models);
         },
      });
      return asked;
   };

   it("nothing, when it stores nothing", async () => {
      expect(
         await askedBy({ "m.malloy": `source: base is ${ROWS}\n` }),
      ).toEqual([]);
   });

   it("the models that declare its tables", async () => {
      expect(
         await askedBy({
            "m.malloy": MODEL,
            "plain.malloy": `source: plain is ${ROWS}\n`,
         }),
      ).toEqual([["m.malloy"]]);
   });
});

describe("a table with no text address fails closed", () => {
   it("is refused as address_unresolved, and has no address", async () => {
      // A package whose port reads no definition's text: nothing to hash.
      const pkg = await packages.create({
         "m.malloy": `##! experimental { persistence }
#(materialize)
source: s is ${ROWS} -> { group_by: category }
`,
      });
      const compiled = await compilePackageBuildPlan({
         ...pkg,
         storedAddressPort: async () => ({
            ...(await pkg.storedAddressPort!())!,
            texts: new Map(),
         }),
      });
      const wire = derivePackagePlan(compiled, null).plan!;
      expect(Object.keys(wire.sources)).toEqual([]);
      const [refused] = Object.values(wire.refusedSources ?? {});
      expect(refused).toMatchObject({
         name: "s",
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

describe("a refuse-declared table with no text address", () => {
   const refusedOf = async (fallback: "refuse" | "live") => {
      const pkg = await packages.create({
         "m.malloy": `##! experimental { persistence }
#(materialize) freshness.window="1d" freshness.fallback="${fallback}"
source: s is ${ROWS} -> { group_by: category }
`,
      });
      const compiled = await compilePackageBuildPlan({
         ...pkg,
         storedAddressPort: async () => ({
            ...(await pkg.storedAddressPort!())!,
            texts: new Map(),
         }),
      });
      const [refused] = Object.values(
         derivePackagePlan(compiled, null).plan!.refusedSources ?? {},
      );
      return refused;
   };

   it("keeps its declared freshness on the refusal, and is never live", async () => {
      const refused = await refusedOf("refuse");
      expect(refused).toMatchObject({
         reason: "address_unresolved",
         freshness: { fallback: "refuse" },
         neverLive: true,
      });
   });

   it("answers live when declared live", async () => {
      const refused = await refusedOf("live");
      expect(refused.reason).toBe("address_unresolved");
      expect(refused.neverLive).toBeUndefined();
   });
});

describe("a view an include: re-annotates, which an ancestor declares", () => {
   const view = (
      base: string,
      reannotate: string,
   ) => `##! experimental { persistence access_modifiers }
source: s is ${ROWS} extend {
  measure: n is count()
${base}  view: vv is { group_by: category; aggregate: n }
  view: ww is { group_by: id; aggregate: n }
}
source: s2 is s include {
${reannotate}
  public: *
}
`;
   const addressesOf = async (model: string) => {
      const compiled = await compilePackageBuildPlan(
         await packages.create({ "m.malloy": model }),
      );
      const wire = derivePackagePlan(compiled, null).plan!;
      return {
         refused: Object.values(wire.refusedSources ?? {}).map((r) => r.reason),
         planned: Object.fromEntries(
            Object.values(wire.sources).map((s) => [s.name, s.sourceEntityId]),
         ),
      };
   };

   for (const [label, base] of [
      ["undeclared on its ancestor", ""],
      ["declared on its ancestor too", "  #(materialize)\n"],
   ] as const) {
      it(`is addressed from the re-annotating source's text, ${label}`, async () => {
         const one = await addressesOf(
            view(base, "  #(materialize)\n  public: vv"),
         );
         expect(one.refused).toEqual([]);
         expect(one.planned["s2__vv__view"]).toMatch(/^[0-9a-f]{64}$/);
         // Each view its own address, and the body edited in the ancestor
         // moves it.
         const two = await addressesOf(
            view(
               base,
               "  #(materialize)\n  public: vv\n  #(materialize)\n  public: ww",
            ),
         );
         expect(two.planned["s2__ww__view"]).toMatch(/^[0-9a-f]{64}$/);
         expect(two.planned["s2__ww__view"]).not.toBe(
            two.planned["s2__vv__view"],
         );
         const edited = await addressesOf(
            view(base, "  #(materialize)\n  public: vv").replace(
               "group_by: category; aggregate: n",
               "group_by: category; aggregate: n2 is count()",
            ),
         );
         expect(edited.planned["s2__vv__view"]).toMatch(/^[0-9a-f]{64}$/);
         expect(edited.planned["s2__vv__view"]).not.toBe(
            one.planned["s2__vv__view"],
         );
      });
   }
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
