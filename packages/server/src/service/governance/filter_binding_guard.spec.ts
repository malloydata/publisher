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

describe("filter_binding_guard — where a definition starts", () => {
   const url = "file:///pkg/base.malloy";
   const at = (from: number, to: number) => ({
      url,
      range: {
         start: { line: 4, character: from },
         end: { line: 4, character: to },
      },
   });
   const source = (fields: unknown[]): SourceDef =>
      ({
         type: "table",
         name: "base",
         dialect: "duckdb",
         connection: "duckdb",
         tablePath: "base",
         location: at(0, 90),
         fields,
         filterList: [],
      }) as unknown as SourceDef;
   const condition = {
      code: "tag > 1",
      refSummary: { fieldUsage: [{ path: ["tag"], at: at(40, 43) }] },
   } as unknown as FilterCondition;
   /** The check, `tag` being defined by the chain at `location`. */
   const check = (location: ReturnType<typeof at>) => () =>
      assertFilterConditionBindsToDeclaringSource(
         source([]),
         source([{ name: "tag", type: "number", location }]),
         condition,
         undefined,
         true,
      );

   it("admits a definition that starts before the use", () => {
      expect(check(at(10, 30))).not.toThrow();
   });

   it("reads the start alone, whatever the end says", () => {
      expect(check(at(60, 80))).toThrow(/resolves to a different field/);
      expect(check(at(60, 38))).toThrow(/resolves to a different field/);
      expect(check(at(10, 90))).not.toThrow();
      expect(check(at(10, 5))).not.toThrow();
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

   describe("for a plain rename, which keeps the location of what it renames", () => {
      const renamer = "file:///pkg/renamer.malloy";
      const note = { text: "#(access_filter) org_id in $GROUPS\n", at: at(4) };
      /** `here is writer`, declared in `renamer` and located where `line` says. */
      const here = (line: number, notes: (typeof note)[]) =>
         ({
            ...source("here", line, notes),
            sourceID: `here@${renamer}`,
         }) as SourceDef;
      const compileOf = (modelID: string, ...sources: SourceDef[]) =>
         ({
            modelID,
            contents: Object.fromEntries(
               sources.map((s) => [(s as { as?: string }).as, s]),
            ),
            sourceRegistry: {},
         }) as unknown as ModelDef;
      // A rewritten text of the writer's file: every position in it is later.
      const rewritten = here(20, [{ ...note, at: at(19) }]);
      const served = compileOf("file:///pkg/rewritten.malloy", rewritten);
      const prove = (...files: ModelDef[]) =>
         assertGraftedGateBindsToDeclaringSource(
            rewritten,
            rewritten,
            condition,
            served,
            (url) =>
               files.find((f) => (f as { modelID?: string }).modelID === url),
         );
      const writerFile = compileOf(file, source("writer", 5, [note]));

      it("finds the writer through the compile of the file that declares the rename", () => {
         expect(() =>
            prove(writerFile, compileOf(renamer, here(5, [note]))),
         ).not.toThrow();
      });

      it("still refuses where that file's compile is not held, or has no such source or note", () => {
         const other = { ...note, text: "#(access_filter) org_id = $ORG\n" };
         for (const files of [
            [writerFile],
            [writerFile, compileOf(renamer)],
            [writerFile, compileOf(renamer, here(5, []))],
            [writerFile, compileOf(renamer, here(5, [other]))],
            [writerFile, compileOf(renamer, here(5, [note, note]))],
            // The file the note was written in declares no source that holds it.
            [compileOf(file), compileOf(renamer, here(5, [note]))],
         ]) {
            expect(() => prove(...files)).toThrow(
               /declaring source could not be resolved/,
            );
         }
      });
   });
});

describe("filter_binding_guard — an inherited where: in a generated copy of the author's file", () => {
   const base = "file:///pkg/base.malloy";
   const stores = "file:///pkg/stores.malloy";
   const at = (url: string, line: number, character = 0) => ({
      url,
      range: {
         start: { line, character },
         end: { line, character: character + 5 },
      },
   });
   /** A new object each time, as each compile makes its own. */
   const term = () =>
      ({
         node: "filterCondition",
         code: "region != 'west'",
         e: { node: "field", path: ["region"] },
         refSummary: {
            fieldUsage: [{ path: ["region"], at: at(base, 2, 10) }],
         },
      }) as unknown as FilterCondition;
   const source = (
      name: string,
      url: string,
      filter: FilterCondition,
      region: Record<string, unknown> = { type: "string" },
   ) =>
      ({
         type: "table",
         name: "t",
         as: name,
         dialect: "duckdb",
         tablePath: "t",
         connection: "duckdb",
         fields: [{ name: "region", ...region }],
         filterList: [filter],
         sourceID: `${name}@${url}`,
         location: at(url, 1),
      }) as unknown as SourceDef;
   const compileOf = (modelID: string, ...sources: SourceDef[]) =>
      ({
         modelID,
         contents: Object.fromEntries(
            sources.map((s) => [(s as { as?: string }).as, s]),
         ),
         sourceRegistry: {},
      }) as unknown as ModelDef;
   const written = term();
   const author = compileOf(
      stores,
      source("plain", base, written),
      source("orders", stores, written),
   );
   /** Proves `orders` of a file that no compile is held of, beside `files`. */
   const prove =
      (url: string, files: ModelDef[], region?: Record<string, unknown>) =>
      () =>
         assertInheritedSourceFiltersBind(
            source("orders", url, term(), region),
            compileOf("file:///pkg/top.malloy"),
            {},
            (asked) =>
               files.find((f) => (f as { modelID?: string }).modelID === asked),
         );
   const copies = [
      `${stores}.rollup-author.malloy`,
      `${stores}.view-author.malloy`,
      `${stores}.orders.rollup-build.malloy`,
      `${stores}.rollup-author.malloy.orders.rollup-build.malloy`,
   ];

   for (const copy of copies) {
      it(`is proven through the author's file: ${copy.slice(stores.length)}`, () => {
         expect(prove(copy, [author])).not.toThrow();
      });
   }

   it("is refused where the copy reads another field than the author's file", () => {
      for (const copy of copies) {
         expect(
            prove(copy, [author], {
               type: "string",
               e: { node: "field", path: ["city"] },
            }),
         ).toThrow(/resolves to a different field/);
      }
   });

   it("is refused where the author's file is not held, or has no such source or where:", () => {
      const other = { ...term(), code: "region = 'x'" } as FilterCondition;
      for (const files of [
         [],
         [compileOf(stores, source("plain", base, written))],
         [compileOf(stores, source("orders", stores, other))],
      ]) {
         expect(prove(copies[0], files)).toThrow(
            /declaring source could not be resolved/,
         );
      }
   });

   it("is refused in a generated file that holds a stored source in place of the author's", () => {
      const stored = `${stores}.orders.rollup-stored-base.malloy`;
      expect(prove(stored, [author])).toThrow(
         /declaring source could not be resolved/,
      );
   });
});
