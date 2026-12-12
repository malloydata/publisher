// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Unit-level coverage for `./filter_binding_guard`'s own exported helpers —
 * cases cheaper and more precise to prove directly against synthetic
 * `SourceDef`-shaped test doubles than by compiling a real Malloy model
 * (join-depth exhaustion) or that a single alias mismatch would otherwise
 * bury in a large integration fixture. Every other shape this
 * module covers (grafted gates, plain inherited `where:`, `#(filter)`
 * injection) is exercised end to end in `tests/component/filter_binding_guard.component.spec.ts`.
 */
import { describe, expect, it } from "bun:test";
import type {
   FieldDef,
   FilterCondition,
   ModelDef,
   SourceDef,
} from "@malloydata/malloy";
import {
   assertFilterConditionBindsToDeclaringSource,
   assertGraftedGateBindsToDeclaringSource,
   assertInheritedSourceFiltersBind,
   fieldPathIdentical,
   MAX_JOIN_RECURSION_DEPTH,
} from "./filter_binding_guard";
import { materializationFixture } from "../test_helpers/materialization_fixture";

/** A joined `SourceDef`-shaped test double one level deep — `join` is what
 *  `isJoined` duck-types on, `type: "table"` is what `isSourceDef` does. */
function joinedLeaf(name: string, inner?: SourceDef): SourceDef {
   const fields: FieldDef[] = inner
      ? [
           {
              ...(inner as unknown as Record<string, unknown>),
              join: "one",
           } as unknown as FieldDef,
        ]
      : [];
   return {
      type: "table",
      name,
      dialect: "duckdb",
      connection: "duckdb",
      tablePath: name,
      fields,
      filterList: [],
      structRelationship: { type: "basetable", connectionName: "duckdb" },
   } as unknown as SourceDef;
}

/** A chain of `depth` nested `join_one:` hops, innermost first. */
function buildJoinChain(depth: number): SourceDef {
   let current = joinedLeaf("leaf");
   for (let i = 0; i < depth; i++) {
      current = joinedLeaf(`s${i}`, current);
   }
   return current;
}

describe("filter_binding_guard — assertInheritedSourceFiltersBind join-depth bound", () => {
   it("throws when the join chain exceeds MAX_JOIN_RECURSION_DEPTH (deny, not a silent stop)", () => {
      const chain = buildJoinChain(MAX_JOIN_RECURSION_DEPTH + 4);
      expect(() => assertInheritedSourceFiltersBind(chain, undefined)).toThrow(
         /join-depth resolution bound/,
      );
   });

   it("does not throw for a chain within the bound (negative control)", () => {
      const chain = buildJoinChain(MAX_JOIN_RECURSION_DEPTH - 2);
      expect(() =>
         assertInheritedSourceFiltersBind(chain, undefined),
      ).not.toThrow();
   });

   it("a genuine cycle (a struct reachable from itself) stops silently, not by throwing", () => {
      // `visited` is keyed by object identity, so a hand-built self-loop
      // (the same object nested as its own join target) is the cheapest way
      // to construct one without a real recursive Malloy model.
      const self: SourceDef = joinedLeaf("cyclic");
      (self.fields as unknown as FieldDef[]).push({
         ...(self as unknown as Record<string, unknown>),
         join: "one",
      } as unknown as FieldDef);
      expect(() =>
         assertInheritedSourceFiltersBind(self, undefined),
      ).not.toThrow();
   });
});

describe("filter_binding_guard — composite nesting bound", () => {
   /** `depth` composites, each the sole member of the next, over one leaf. */
   function nestedComposite(depth: number): SourceDef {
      let current = joinedLeaf("leaf");
      for (let i = 0; i < depth; i++) {
         current = {
            type: "composite",
            name: `c${i}`,
            fields: [],
            sources: [current],
         } as unknown as SourceDef;
      }
      return current;
   }
   const condition = {
      code: "true",
      refSummary: { fieldUsage: [] },
   } as unknown as FilterCondition;
   const check = (composite: SourceDef) => () =>
      assertFilterConditionBindsToDeclaringSource(
         composite,
         joinedLeaf("executed"),
         condition,
         composite,
      );

   it("throws when composites nest past MAX_JOIN_RECURSION_DEPTH (deny, not a truncated member list)", () => {
      expect(check(nestedComposite(MAX_JOIN_RECURSION_DEPTH + 4))).toThrow(
         /composite nesting exceeded the resolution bound/,
      );
   });

   it("does not throw within the bound (negative control)", () => {
      expect(
         check(nestedComposite(MAX_JOIN_RECURSION_DEPTH - 2)),
      ).not.toThrow();
   });
});

describe("filter_binding_guard — assertGraftedGateBindsToDeclaringSource entry-point resolution", () => {
   it("throws when the entry point struct could not be resolved (deny, not a silent no-op)", () => {
      const executed = joinedLeaf("executed");
      const condition = {
         code: "true",
         refSummary: { fieldUsage: [] },
      } as unknown as FilterCondition;
      const modelDef = { contents: {} } as unknown as ModelDef;
      expect(() =>
         assertGraftedGateBindsToDeclaringSource(
            undefined,
            executed,
            condition,
            modelDef,
         ),
      ).toThrow(/entry point could not be resolved/);
   });
});

describe("filter_binding_guard — activeName alias resolution", () => {
   /** A field with a real `.name` but a different DISPLAYED `.as` — the
    *  shape an aliased join member (`join_one: alias is real_join on ...`)
    *  takes. */
   function aliasedField(name: string, as: string): FieldDef {
      return {
         type: "number",
         name,
         as,
         e: { node: "field", path: [name] },
      } as unknown as FieldDef;
   }

   it("resolves a field by its ACTIVE (aliased) name, not its underlying .name", () => {
      const declaring: SourceDef = {
         ...joinedLeaf("declaring"),
         fields: [aliasedField("org_id", "tenant")],
      } as SourceDef;
      const executed: SourceDef = {
         ...joinedLeaf("executed"),
         fields: [aliasedField("org_id", "tenant")],
      } as SourceDef;
      // Looked up by the ALIAS ("tenant"), not the underlying physical name
      // ("org_id") — a lookup keyed on `.name` alone would fail to resolve
      // this path at all and read as "different field" (false deny) rather
      // than the legitimately-identical field it is.
      expect(fieldPathIdentical(declaring, executed, ["tenant"])).toBe(true);
   });

   it("still detects a genuine mismatch through an alias (negative control)", () => {
      const declaring: SourceDef = {
         ...joinedLeaf("declaring"),
         fields: [aliasedField("org_id", "tenant")],
      } as SourceDef;
      const executed: SourceDef = {
         ...joinedLeaf("executed"),
         fields: [aliasedField("owner", "tenant")],
      } as SourceDef;
      expect(fieldPathIdentical(declaring, executed, ["tenant"])).toBe(false);
   });
});

describe("filter_binding_guard — a condition the executed compile declares (P2-22)", () => {
   const url = "file:///pkg/other.malloy";
   const span = {
      url,
      range: {
         start: { line: 2, character: 0 },
         end: { line: 2, character: 60 },
      },
   };
   const condition = {
      code: "dur > 3600",
      expressionType: "scalar",
      e: { node: ">", kids: { left: { node: "field", path: ["dur"] } } },
      refSummary: {
         fieldUsage: [
            {
               path: ["dur"],
               at: {
                  url,
                  range: {
                     start: { line: 2, character: 40 },
                     end: { line: 2, character: 43 },
                  },
               },
            },
         ],
      },
   };
   const source = (dur: unknown): SourceDef =>
      ({
         type: "table",
         name: "duckdb:trips.csv",
         as: "long_other",
         sourceID: `long_other@${url}`,
         dialect: "duckdb",
         connection: "duckdb",
         tablePath: "trips.csv",
         location: span,
         fields: [dur],
         filterList: [condition],
      }) as unknown as SourceDef;
   // The served copy reads the stored BIGINT through its native type: a
   // redefinition of `dur`, unlike the author's warehouse column.
   const nativeRead = {
      name: "dur",
      type: "number",
      numberType: "bigint",
      e: { node: "field", path: ["dur__stored"] },
   };
   const warehouseColumn = {
      name: "dur",
      type: "number",
      numberType: "bigint",
   };
   const served = source(nativeRead);
   const servedModel = { contents: { long_other: served } } as never;
   // The author's compile of the same file, which the sibling resolver reads.
   const authorModel = {
      contents: { long_other: source(warehouseColumn) },
   } as never;
   const resolveSibling = () => authorModel;

   it("admits the served source's own where:, checked against the served compile", () => {
      expect(() =>
         assertInheritedSourceFiltersBind(
            served,
            servedModel,
            {},
            resolveSibling,
         ),
      ).not.toThrow();
   });

   it("still denies a struct derived from it that rebinds the column", () => {
      const rebound = {
         ...(served as unknown as Record<string, unknown>),
         fields: [
            {
               name: "dur",
               type: "number",
               e: { node: "field", path: ["amt"] },
            },
         ],
      } as unknown as SourceDef;
      expect(() =>
         assertInheritedSourceFiltersBind(
            rebound,
            servedModel,
            {},
            resolveSibling,
         ),
      ).toThrow(/resolves to a different field/);
   });
});

describe("filter_binding_guard — a row filter's writer in another file's compile", () => {
   const file = "file:///pkg/base.malloy";
   const at = (line: number) => ({
      url: file,
      range: {
         start: { line, character: 0 },
         end: { line, character: 30 },
      },
   });
   const source = (
      name: string,
      line: number,
      notes: { text: string; at: ReturnType<typeof at> }[],
   ): SourceDef =>
      ({
         type: "table",
         name,
         as: name,
         dialect: "duckdb",
         tablePath: name,
         connection: "duckdb",
         fields: [],
         sourceID: `${name}@${file}`,
         location: at(line),
         annotations: { blockNotes: notes },
      }) as unknown as SourceDef;
   const condition = {
      code: "true",
      refSummary: { fieldUsage: [] },
   } as unknown as FilterCondition;

   it("never takes an unrelated note at the same position in that compile for the filter", () => {
      // The importer holds `entry`, carrying a row filter written at line 4.
      const entry = source("entry", 10, [
         { text: "#(access_filter) org_id in $GROUPS\n", at: at(4) },
      ]);
      const importer = {
         modelID: "file:///pkg/importer.malloy",
         contents: { entry },
         sourceRegistry: {},
      } as unknown as ModelDef;
      // That file's own compile, of another layout: an unrelated note sits at
      // the same position, and nothing there declares `entry`.
      const unrelated = source("unrelated", 5, [
         { text: "#(doc) not a filter\n", at: at(4) },
      ]);
      const fileCompile = {
         modelID: file,
         contents: { unrelated },
         sourceRegistry: {},
      } as unknown as ModelDef;
      expect(() =>
         assertGraftedGateBindsToDeclaringSource(
            entry,
            entry,
            condition,
            importer,
            (url) => (url === file ? fileCompile : undefined),
         ),
      ).toThrow(/declaring source could not be resolved/);
   });
});

describe("an inherited where: on a base read through an inline include", () => {
   // A rollup's build source lifts its base's internal fields as
   // `base include { public: * } -> { ... }`. That inline refinement carries
   // no sourceID, so the `where:` it inherits is proven against the base's
   // own declaration, which the compile must hold.
   const mz = materializationFixture();
   const files = (queryModel: string) => ({
      "m.malloy": queryModel,
      "c.malloy": `##! experimental { access_modifiers }
import { xb is x } from "b.malloy"
source: q is xb include { public: * } -> { group_by: a; aggregate: n is count() }
`,
      "b.malloy": `##! experimental { access_modifiers }
source: x is duckdb.sql("select 1 as a") include { internal: * } extend { where: a > 0 }
`,
   });
   const q = async (queryModel: string) => {
      const def = await mz.compile(files(queryModel));
      return { def, q: def.contents["q"] as SourceDef };
   };

   it("refuses when the compile does not hold the base's declaration", async () => {
      const { def, q: struct } = await q(`import { q } from "c.malloy"\n`);
      expect(() => assertInheritedSourceFiltersBind(struct, def)).toThrow(
         "could not be resolved",
      );
   });

   it("proves it when the compile holds the base's declaration", async () => {
      const { def, q: struct } = await q(
         `import { q } from "c.malloy"\nimport { x_author is x } from "b.malloy"\n`,
      );
      expect(() => assertInheritedSourceFiltersBind(struct, def)).not.toThrow();
   });
});

describe("a query source read as a stored table", () => {
   // A rollup's answer reads its build source's table, which the build
   // manifest substitutes for the build query: the run never executes that
   // query, so the guard does not descend into it (the plan proved the base's
   // inherited `where:` once, in the base's own file). Only that query, named
   // by where it was written: any other query source, the same build text
   // compiled inline included, is still walked and still refused.
   const mz = materializationFixture();
   const files = {
      "m.malloy": `import { q, q_inline } from "c.malloy"\n`,
      "c.malloy": `##! experimental { access_modifiers }
import { xb is x } from "b.malloy"
source: q is xb include { public: * } -> { group_by: a; aggregate: n is count() }
source: q_inline is xb include { public: * } -> { group_by: a; aggregate: n is count() }
`,
      "b.malloy": `##! experimental { access_modifiers }
source: x is duckdb.sql("select 1 as a") include { internal: * } extend { where: a > 0 }
`,
   };
   const queryAt = (struct: SourceDef) =>
      (struct as unknown as { query: { location: { url: string } } }).query
         .location as never;

   it("does not descend into the query the answer reads as a table", async () => {
      const def = await mz.compile(files);
      const q = def.contents["q"] as SourceDef;
      expect(() =>
         assertInheritedSourceFiltersBind(q, def, {
            storedTableReads: [queryAt(q)],
         }),
      ).not.toThrow();
   });

   it("still walks, and refuses, a query source not read as a table", async () => {
      const def = await mz.compile(files);
      const q = def.contents["q"] as SourceDef;
      const inline = def.contents["q_inline"] as SourceDef;
      expect(() =>
         assertInheritedSourceFiltersBind(inline, def, {
            storedTableReads: [queryAt(q)],
         }),
      ).toThrow("could not be resolved");
      expect(() => assertInheritedSourceFiltersBind(q, def)).toThrow(
         "could not be resolved",
      );
   });
});
