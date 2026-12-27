// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { isStrictName } from "../../utils/malloyText";
import {
   acceptsField,
   kindForFieldType,
   typeLabel,
   applyMapping,
   canBind,
   controlsOf,
   declareControl,
   defaultOperator,
   givenNameFor,
   mappingOf,
   newLocalGiven,
   removeControl,
} from "./controls";
import type { DashboardDocument } from "./document";
import { queryTile } from "./testing/fixtures";

const doc = (): DashboardDocument => ({
   layout: "grid",
   title: "T",
   imports: [{ kind: "names", names: ["order_items"], from: "../m.malloy" }],
   sources: [{ name: "a", base: "order_items" }],
   localGivens: [
      {
         name: "CATEGORY",
         type: "filter<string>",
         default: "f''",
         label: "Category",
         control: "select",
         suggest: { source: "products", dimension: "category" },
      },
   ],
   tiles: [
      {
         name: "by_cat",
         source: "a",
         declaration: { kind: "reference", from: "by_category" },
         filters: [{ field: "category", given: "CATEGORY" }],
      },
      {
         name: "by_brand",
         source: "a",
         declaration: { kind: "reference", from: "top_brands" },
      },
      { name: "kpis", source: "a", declaration: { kind: "inline" } },
   ],
});

describe("controlsOf", () => {
   it("lists the dashboard's own controls first, then the model's", () => {
      const out = controlsOf(doc(), [
         { name: "SINCE", type: "date", label: "Since" },
         // Same name as a local one: the local declaration is the one that
         // binds, so the model's copy is not a second control.
         { name: "CATEGORY", type: "filter<string>" },
      ]);
      expect(out.map((c) => [c.name, c.origin, c.boundTiles])).toEqual([
         ["CATEGORY", "dashboard", 1],
         ["SINCE", "model", 0],
      ]);
      expect(out[0].field).toBe("category");
   });

   // A dashboard over a bare `import '../givens.malloy'` binds names nobody
   // handed the builder. They are still controls, and can still be unbound.
   it("shows a binding to a given nobody declared", () => {
      const d = doc();
      delete d.localGivens;
      expect(controlsOf(d).map((c) => [c.name, c.origin])).toEqual([
         ["CATEGORY", "model"],
      ]);
   });
});

describe("defaultOperator", () => {
   it("leaves a filter implicit and compares a value", () => {
      expect(defaultOperator("filter<string>")).toBeUndefined();
      expect(defaultOperator("filter<number>")).toBeUndefined();
      expect(defaultOperator("date")).toBe(">=");
      expect(defaultOperator("number")).toBe(">=");
      expect(defaultOperator("string")).toBe("=");
      expect(defaultOperator(undefined)).toBeUndefined();
   });
});

describe("givenNameFor", () => {
   it("names a given from a field and keeps it distinct", () => {
      expect(givenNameFor("products.category", [])).toBe("CATEGORY");
      expect(givenNameFor("created_at", [])).toBe("CREATED_AT");
      expect(givenNameFor("category", ["CATEGORY"])).toBe("CATEGORY_2");
      expect(givenNameFor("2nd-tier", [])).toBe("F_2ND_TIER");
   });

   it("never generates a reserved word, which Malloy refuses in any case", () => {
      for (const field of ["date", "type", "source", "year", "orders.filter"]) {
         const name = givenNameFor(field, []);
         expect(isStrictName(name)).toBe(true);
         expect(name).toBe(`${field.split(".").at(-1)!.toUpperCase()}_FILTER`);
      }
      expect(givenNameFor("date", ["DATE_FILTER"])).toBe("DATE_FILTER_2");
   });
});

describe("newLocalGiven", () => {
   it("declares a picker that suggests over the field's own source, keeping a joined path whole", () => {
      expect(
         newLocalGiven({
            name: "REGION",
            label: "Region",
            kind: "select",
            field: "regions.region",
            source: "order_items",
         }),
      ).toEqual({
         name: "REGION",
         type: "filter<string>",
         default: "f''",
         label: "Region",
         control: "select",
         suggest: { source: "order_items", dimension: "regions.region" },
      });
   });

   it("declares a date with the default it was given", () => {
      expect(
         newLocalGiven({
            name: "SINCE",
            label: "",
            kind: "date",
            field: "created_at",
            dateDefault: "2023-01-01",
         }),
      ).toEqual({
         name: "SINCE",
         type: "date",
         default: "@2023-01-01",
         label: "SINCE",
      });
   });
});

describe("mappings", () => {
   it("opens on what is true, with the comparison the type implies", () => {
      const rows = mappingOf(doc(), { name: "CATEGORY", field: "category" });
      expect(rows.map((r) => r.include)).toEqual([true, false, false]);
      const since = mappingOf(doc(), {
         name: "SINCE",
         field: "created_at",
         type: "date",
      });
      expect(since[1]).toEqual({
         include: false,
         field: "created_at",
         op: ">=",
      });
   });

   it("applies a mapping as a diff, including an inline tile's own first stage", () => {
      const d = doc();
      applyMapping(d, "SINCE", [
         { include: true, field: "created_at", op: ">=" },
         { include: true, field: "created_at", op: ">=" },
         // Inline: a depth-1 `where:` in its own first stage, same as a
         // reference tile's refinement as far as applyMapping is concerned.
         { include: true, field: "created_at", op: ">=" },
      ]);
      expect(queryTile(d, 0).filters).toEqual([
         { field: "category", given: "CATEGORY" },
         { field: "created_at", given: "SINCE", op: ">=" },
      ]);
      expect(queryTile(d, 1).filters).toEqual([
         { field: "created_at", given: "SINCE", op: ">=" },
      ]);
      expect(queryTile(d, 2).filters).toEqual([
         { field: "created_at", given: "SINCE", op: ">=" },
      ]);

      // Unticking removes, and a `~` is left implicit.
      applyMapping(d, "SINCE", [
         { include: false, field: "created_at" },
         { include: true, field: "created_at", op: "~" },
         { include: false, field: "created_at" },
      ]);
      expect(queryTile(d, 0).filters).toEqual([
         { field: "category", given: "CATEGORY" },
      ]);
      expect(queryTile(d, 1).filters).toEqual([
         { field: "created_at", given: "SINCE" },
      ]);
      expect(queryTile(d, 2).filters).toBeUndefined();
   });

   it("still skips a tile the writer cannot locate at all: inherited", () => {
      const d = doc();
      d.tiles.push({
         name: "by_region",
         source: "orders",
         declaration: { kind: "inherited" },
      });
      applyMapping(d, "SINCE", [
         { include: false, field: "created_at" },
         { include: false, field: "created_at" },
         { include: false, field: "created_at" },
         { include: true, field: "created_at", op: ">=" },
      ]);
      expect(queryTile(d, 3).filters).toBeUndefined();
   });
});

describe("canBind", () => {
   // The doc comment on canBind used to say an inline tile's body "is a
   // query, not a reference", which stopped a filter from being addable on
   // the majority of real dashboards: an inline body is how most tiles are
   // actually written. What is excluded is the two kinds with nowhere to put
   // a binding: a view declared on the model, and one declared here whose
   // body the builder does not rewrite.
   it("excludes inherited and opaque, and nothing else", () => {
      const d = doc();
      d.tiles.push({
         name: "by_region",
         source: "orders",
         declaration: { kind: "inherited" },
      });
      d.tiles.push({
         name: "chained",
         source: "orders",
         declaration: { kind: "opaque", why: "a chained refinement" },
      });
      expect(d.tiles.map((t) => canBind(t))).toEqual([
         true,
         true,
         true,
         false,
         false,
      ]);
   });
});

describe("declareControl and removeControl", () => {
   it("declares in place, and removes the declaration with every binding", () => {
      const d = doc();
      declareControl(d, {
         name: "CATEGORY",
         type: "filter<string>",
         default: "f''",
         label: "Cat",
      });
      expect(d.localGivens?.map((g) => g.label)).toEqual(["Cat"]);
      declareControl(d, {
         name: "SINCE",
         type: "date",
         default: "@2023-01-01",
      });
      expect(d.localGivens?.map((g) => g.name)).toEqual(["CATEGORY", "SINCE"]);

      removeControl(d, "CATEGORY");
      expect(queryTile(d, 0).filters).toBeUndefined();
      expect(d.localGivens?.map((g) => g.name)).toEqual(["SINCE"]);
      removeControl(d, "SINCE");
      expect(d.localGivens).toBeUndefined();
   });
});

describe("declareControl: a retag keeps the notes the builder does not write", () => {
   it("carries a given's #(doc) and #(secure) across a retag", () => {
      const d = doc();
      d.localGivens = [
         {
            name: "CATEGORY",
            type: "filter<string>",
            default: "f''",
            annotations: ["#(doc) Narrow to one category", "#(secure)"],
         },
      ];
      declareControl(d, {
         name: "CATEGORY",
         type: "filter<string>",
         default: "f''",
         label: "Category",
      });
      expect(d.localGivens).toEqual([
         {
            name: "CATEGORY",
            type: "filter<string>",
            default: "f''",
            label: "Category",
            annotations: ["#(doc) Narrow to one category", "#(secure)"],
         },
      ]);
   });
});

describe("declareControl: a retag keeps helper text in a deprecated tag", () => {
   it("carries the description unless the retag sets one", () => {
      const given = {
         name: "CATEGORY",
         type: "filter<string>",
         default: "f''",
      };
      const d = doc();
      d.localGivens = [{ ...given, description: "Narrow to one category" }];
      declareControl(d, { ...given, label: "Category" });
      expect(d.localGivens[0].description).toBe("Narrow to one category");
      declareControl(d, { ...given, description: "Pick one" });
      expect(d.localGivens[0].description).toBe("Pick one");
   });
});

describe("acceptsField", () => {
   it("matches the given's scalar to the field's type, filter or value alike", () => {
      expect(acceptsField("filter<string>", "string_type")).toBe(true);
      expect(acceptsField("string", "string_type")).toBe(true);
      expect(acceptsField("filter<string>", "number_type")).toBe(false);
      expect(acceptsField("filter<number>", "number_type")).toBe(true);
      expect(acceptsField("number", "string_type")).toBe(false);
   });

   it("lets dates and timestamps compare with each other, and nothing else", () => {
      expect(acceptsField("date", "timestamp_type")).toBe(true);
      expect(acceptsField("filter<timestamp>", "date_type")).toBe(true);
      expect(acceptsField("date", "string_type")).toBe(false);
      expect(acceptsField("filter<string>", "date_type")).toBe(false);
   });

   it("accepts what it cannot judge", () => {
      // A catalog with no type, or a given of a type this does not know.
      expect(acceptsField("filter<string>", undefined)).toBe(true);
      expect(acceptsField(undefined, "number_type")).toBe(true);
   });
});

describe("kindForFieldType and typeLabel", () => {
   it("gives a field the control its type wants", () => {
      expect(kindForFieldType("number_type")).toBe("number");
      expect(kindForFieldType("date_type")).toBe("date");
      expect(kindForFieldType("timestamp_type")).toBe("date");
      expect(kindForFieldType("string_type")).toBe("select");
      expect(kindForFieldType(undefined)).toBe("select");
   });

   it("says a type the way a message would", () => {
      expect(typeLabel("number_type")).toBe("a number");
      expect(typeLabel("string_type")).toBe("text");
   });
});
