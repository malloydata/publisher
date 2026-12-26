// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// DEPRECATED FEATURE COVERAGE — delete together with `#(filter)`,
// `filterParams` and `bypassFilters` (see RELEASE_NOTES deprecations).
// Every test in this file is about that deprecated feature.

import { describe, expect, it } from "bun:test";
import {
   buildFilterClause,
   injectFilterRefinement,
   parseFilterAnnotation,
   parseFilterNotes,
   servedFilters,
   FilterValidationError,
   type FilterDefinition,
   type FilterParams,
} from "./filter";

/** The well-formed definitions among a source's notes. */
const wellFormed = (annotations: string[]) =>
   parseFilterNotes(annotations).filters;

describe("service/governance/filter", () => {
   // -----------------------------------------------------------------------
   // parseFilterAnnotation
   // -----------------------------------------------------------------------
   describe("parseFilterAnnotation", () => {
      it("returns null for non-filter annotations", () => {
         expect(parseFilterAnnotation("#(doc) Some docs")).toBeNull();
         expect(parseFilterAnnotation("# bar_chart")).toBeNull();
         expect(parseFilterAnnotation("")).toBeNull();
      });

      it("parses a minimal annotation (dimension + type)", () => {
         const result = parseFilterAnnotation(
            "#(filter) dimension=status type=equal",
         );
         expect(result).toEqual({
            name: "status",
            dimension: "status",
            type: "equal",
            implicit: false,
            required: false,
         });
      });

      it("parses all fields including name, implicit, required", () => {
         const result = parseFilterAnnotation(
            '#(filter) name="Customer ID" dimension=customer_id type=equal implicit required',
         );
         expect(result).toEqual({
            name: "Customer ID",
            dimension: "customer_id",
            type: "equal",
            implicit: true,
            required: true,
         });
      });

      it("parses type=in", () => {
         const result = parseFilterAnnotation(
            "#(filter) dimension=region type=in",
         );
         expect(result).toEqual({
            name: "region",
            dimension: "region",
            type: "in",
            implicit: false,
            required: false,
         });
      });

      it("parses type=like", () => {
         const result = parseFilterAnnotation(
            "#(filter) dimension=name type=like",
         );
         expect(result!.type).toBe("like");
      });

      it("parses type=greater_than", () => {
         const result = parseFilterAnnotation(
            "#(filter) dimension=created_at type=greater_than",
         );
         expect(result!.type).toBe("greater_than");
      });

      it("parses type=less_than", () => {
         const result = parseFilterAnnotation(
            "#(filter) dimension=created_at type=less_than",
         );
         expect(result!.type).toBe("less_than");
      });

      it("parses required without implicit", () => {
         const result = parseFilterAnnotation(
            "#(filter) dimension=tenant_id type=equal required",
         );
         expect(result).toEqual({
            name: "tenant_id",
            dimension: "tenant_id",
            type: "equal",
            implicit: false,
            required: true,
         });
      });

      it("handles single-quoted name values", () => {
         const result = parseFilterAnnotation(
            "#(filter) name='My Filter' dimension=col type=equal",
         );
         expect(result!.name).toBe("My Filter");
      });

      it("handles extra whitespace", () => {
         const result = parseFilterAnnotation(
            "  #(filter)   dimension=status   type=equal   required  ",
         );
         expect(result).toEqual({
            name: "status",
            dimension: "status",
            type: "equal",
            implicit: false,
            required: true,
         });
      });

      it("throws on missing dimension", () => {
         expect(() => parseFilterAnnotation("#(filter) type=equal")).toThrow(
            "missing required 'dimension'",
         );
      });

      it("throws on missing type", () => {
         expect(() =>
            parseFilterAnnotation("#(filter) dimension=status"),
         ).toThrow("missing required 'type'");
      });

      it("throws on invalid type", () => {
         expect(() =>
            parseFilterAnnotation("#(filter) dimension=status type=banana"),
         ).toThrow('Invalid filter type "banana"');
      });

      it("throws on unknown parameter", () => {
         expect(() =>
            parseFilterAnnotation(
               "#(filter) dimension=status type=equal foo=bar",
            ),
         ).toThrow('Unknown filter parameter "foo"');
      });

      it("throws on unknown flag", () => {
         expect(() =>
            parseFilterAnnotation(
               "#(filter) dimension=status type=equal banana",
            ),
         ).toThrow('Unknown filter flag "banana"');
      });
   });

   // -----------------------------------------------------------------------
   // parseFilterNotes: the well-formed definitions
   // -----------------------------------------------------------------------
   describe("parseFilterNotes, well-formed definitions", () => {
      it("extracts filter annotations from a mixed list", () => {
         const annotations = [
            "#(doc) This is a source for orders",
            "#(filter) dimension=status type=equal",
            "# bar_chart",
            "#(filter) dimension=region type=in required",
         ];
         const filters = wellFormed(annotations);
         expect(filters).toHaveLength(2);
         expect(filters[0].dimension).toBe("status");
         expect(filters[1].dimension).toBe("region");
         expect(filters[1].required).toBe(true);
      });

      it("drops a malformed note alone, keeping the well-formed notes beside it", () => {
         const filters = wellFormed([
            "#(filter) dimension=region type=in required",
            "#(filter) name=bad dimension=status type=between",
            "#(filter) dimension=status type=equal",
         ]);
         expect(filters.map((f) => f.name)).toEqual(["region", "status"]);
         expect(filters[0].required).toBe(true);
      });

      it("returns empty array when no filter annotations", () => {
         const filters = wellFormed(["#(doc) some docs", "# hidden"]);
         expect(filters).toHaveLength(0);
      });

      it("deduplicates by name, later annotations win (extend pattern)", () => {
         const annotations = [
            // Base source annotations (come first in blockNotes via inherits chain)
            "#(filter) name=Manufacturer dimension=Manufacturer type=in",
            "#(filter) name=Subject dimension=Subject type=like",
            '#(filter) name="Major Recall" dimension="Major Recall" type=equal',
            // Extending source annotations (come later, should win)
            "#(filter) name=Manufacturer dimension=Manufacturer type=equal required",
            "#(filter) name=Subject dimension=Subject type=like",
         ];
         const filters = wellFormed(annotations);
         // 3 unique names: Manufacturer, Subject, Major Recall
         expect(filters).toHaveLength(3);

         // Manufacturer: child overrides base (in → equal, gains required)
         const mfr = filters.find((f) => f.name === "Manufacturer");
         expect(mfr).toBeDefined();
         expect(mfr!.type).toBe("equal");
         expect(mfr!.required).toBe(true);

         // Subject: child re-declares identically, no visible change
         const subj = filters.find((f) => f.name === "Subject");
         expect(subj).toBeDefined();
         expect(subj!.type).toBe("like");
         expect(subj!.required).toBeFalsy();

         // Major Recall: only on base, preserved in child
         const major = filters.find((f) => f.name === "Major Recall");
         expect(major).toBeDefined();
         expect(major!.type).toBe("equal");
         expect(major!.dimension).toBe("Major Recall");
      });

      it("child can remove required flag by overriding", () => {
         const annotations = [
            "#(filter) name=status dimension=status type=equal required",
            "#(filter) name=status dimension=status type=equal",
         ];
         const filters = wellFormed(annotations);
         expect(filters).toHaveLength(1);
         expect(filters[0].name).toBe("status");
         expect(filters[0].required).toBeFalsy();
      });

      it("child can change filter type by overriding", () => {
         const annotations = [
            "#(filter) name=category dimension=category type=in",
            "#(filter) name=category dimension=category type=equal required",
         ];
         const filters = wellFormed(annotations);
         expect(filters).toHaveLength(1);
         expect(filters[0].type).toBe("equal");
         expect(filters[0].required).toBe(true);
      });
   });

   // -----------------------------------------------------------------------
   // buildFilterClause
   // -----------------------------------------------------------------------
   describe("buildFilterClause", () => {
      it("refuses a source whose required note does not parse, whatever values are given", () => {
         const filters = servedFilters(
            parseFilterNotes([
               "#(filter) dimension=region type=in",
               "#(filter) name=tenant dimension=customer_id type=equl required",
            ]),
         );
         expect(() =>
            buildFilterClause(filters, { region: ["US"], tenant: "cust_a" }),
         ).toThrow(FilterValidationError);
         expect(() => buildFilterClause(filters, {})).toThrow(
            /Required filter "tenant" cannot be applied/,
         );
      });

      it("refuses a source whose implicit note does not parse, so a restricting value is never dropped", () => {
         const filters = servedFilters(
            parseFilterNotes([
               "#(filter) dimension=region type=in",
               "#(filter) name=org dimension=org_id type=equl implicit",
            ]),
         );
         expect(() =>
            buildFilterClause(filters, { region: ["US"], org: "org_a" }),
         ).toThrow(/Implicit filter "org" cannot be applied/);
      });

      it("refuses a source whose note misspells or gives a value to the required or implicit flag", () => {
         for (const note of [
            "#(filter) name=tenant dimension=customer_id type=equal requried",
            "#(filter) name=tenant dimension=customer_id type=equal required=true",
            '#(filter) name=tenant dimension=customer_id type=equal required="yes"',
            "#(filter) name=tenant dimension=customer_id type=equal implict",
            "#(filter) name=tenant dimension=customer_id type=equal implicit=true",
         ]) {
            const filters = servedFilters(parseFilterNotes([note]));
            expect(() =>
               buildFilterClause(filters, { tenant: "cust_a" }),
            ).toThrow(/filter "tenant" cannot be applied/);
         }
      });

      it("drops a malformed note that sets the flag false, and still applies the rest", () => {
         const filters = servedFilters(
            parseFilterNotes([
               "#(filter) dimension=region type=in",
               "#(filter) name=brand dimension=brand type=in required=false",
            ]),
         );
         expect(buildFilterClause(filters, { region: ["US"] })).toContain(
            "region",
         );
      });

      it("tells a note it could not read for want of memory from a malformed one, where asked", () => {
         const outOfStack = {
            trim() {
               throw new RangeError("Maximum call stack size exceeded.");
            },
         } as unknown as string;
         expect(() => parseFilterNotes([outOfStack], true)).toThrow(RangeError);
      });

      it("drops a malformed note that is not required, and still applies the rest", () => {
         const filters = servedFilters(
            parseFilterNotes([
               "#(filter) dimension=region type=in",
               "#(filter) name=bad dimension=status type=between",
            ]),
         );
         expect(buildFilterClause(filters, { region: ["US"] })).toContain(
            "region",
         );
      });

      const equalFilter: FilterDefinition = {
         name: "status",
         dimension: "status",
         type: "equal",
         implicit: false,
         required: false,
      };

      const inFilter: FilterDefinition = {
         name: "region",
         dimension: "region",
         type: "in",
         implicit: false,
         required: false,
      };

      const likeFilter: FilterDefinition = {
         name: "name_search",
         dimension: "customer_name",
         type: "like",
         implicit: false,
         required: false,
      };

      const gtFilter: FilterDefinition = {
         name: "start_date",
         dimension: "created_at",
         type: "greater_than",
         implicit: false,
         required: false,
      };

      const ltFilter: FilterDefinition = {
         name: "end_date",
         dimension: "created_at",
         type: "less_than",
         implicit: false,
         required: false,
      };

      const requiredFilter: FilterDefinition = {
         name: "tenant_id",
         dimension: "tenant_id",
         type: "equal",
         implicit: true,
         required: true,
      };

      it("returns empty string when no params provided", () => {
         const clause = buildFilterClause([equalFilter], {});
         expect(clause).toBe("");
      });

      it("returns empty string when param is empty string", () => {
         const clause = buildFilterClause([equalFilter], { status: "" });
         expect(clause).toBe("");
      });

      it("returns empty string when param is empty array", () => {
         const clause = buildFilterClause([inFilter], { region: [] });
         expect(clause).toBe("");
      });

      it("builds equal predicate", () => {
         const clause = buildFilterClause([equalFilter], {
            status: "active",
         });
         expect(clause).toBe("`status` = 'active'");
      });

      it("equal uses first element if given array", () => {
         const clause = buildFilterClause([equalFilter], {
            status: ["active", "pending"],
         });
         expect(clause).toBe("`status` = 'active'");
      });

      it("builds in predicate with single value", () => {
         const clause = buildFilterClause([inFilter], {
            region: ["US"],
         });
         expect(clause).toBe("`region` = 'US'");
      });

      it("builds in predicate with multiple values", () => {
         const clause = buildFilterClause([inFilter], {
            region: ["US", "EU", "APAC"],
         });
         expect(clause).toBe(
            "(`region` = 'US' or `region` = 'EU' or `region` = 'APAC')",
         );
      });

      it("builds like predicate with auto-wrapping (case-insensitive)", () => {
         const clause = buildFilterClause([likeFilter], {
            name_search: "Smith",
         });
         expect(clause).toBe("lower(`customer_name`) ~ '%smith%'");
      });

      it("builds like predicate preserving existing wildcards", () => {
         const clause = buildFilterClause([likeFilter], {
            name_search: "%Smith%",
         });
         expect(clause).toBe("lower(`customer_name`) ~ '%smith%'");
      });

      it("builds greater_than predicate", () => {
         const clause = buildFilterClause([gtFilter], {
            start_date: "2024-01-01",
         });
         expect(clause).toBe("`created_at` > @2024-01-01");
      });

      it("builds less_than predicate", () => {
         const clause = buildFilterClause([ltFilter], {
            end_date: "2024-12-31",
         });
         expect(clause).toBe("`created_at` < @2024-12-31");
      });

      it("combines multiple filters with AND", () => {
         const params: FilterParams = {
            status: "active",
            region: ["US", "EU"],
         };
         const clause = buildFilterClause([equalFilter, inFilter], params);
         expect(clause).toBe(
            "`status` = 'active' and (`region` = 'US' or `region` = 'EU')",
         );
      });

      it("skips optional filters with no value", () => {
         const params: FilterParams = {
            status: "active",
         };
         const clause = buildFilterClause([equalFilter, inFilter], params);
         expect(clause).toBe("`status` = 'active'");
      });

      it("throws on missing required filter", () => {
         expect(() => buildFilterClause([requiredFilter], {})).toThrow(
            FilterValidationError,
         );
         expect(() => buildFilterClause([requiredFilter], {})).toThrow(
            'Required filter "tenant_id"',
         );
      });

      it("builds clause for required filter when value provided", () => {
         const clause = buildFilterClause([requiredFilter], {
            tenant_id: "abc123",
         });
         expect(clause).toBe("`tenant_id` = 'abc123'");
      });

      it("escapes single quotes in values", () => {
         const clause = buildFilterClause([equalFilter], {
            status: "it's active",
         });
         expect(clause).toBe("`status` = 'it\\'s active'");
      });

      it("escapes backslashes in values", () => {
         const clause = buildFilterClause([likeFilter], {
            name_search: "foo\\bar",
         });
         expect(clause).toBe("lower(`customer_name`) ~ '%foo\\\\bar%'");
      });

      it("ignores params that don't match any filter", () => {
         const clause = buildFilterClause([equalFilter], {
            status: "active",
            unknown_param: "ignored",
         });
         expect(clause).toBe("`status` = 'active'");
      });

      describe("a value that is not a string", () => {
         /** The message `buildFilterClause` refuses `value` with, under `filter`. */
         const refusal = (filter: FilterDefinition, value: unknown) => {
            try {
               buildFilterClause([filter], {
                  [filter.name]: value,
               } as unknown as FilterParams);
            } catch (err) {
               expect(err).toBeInstanceOf(FilterValidationError);
               return (err as Error).message;
            }
            throw new Error("expected a refusal");
         };

         // Every filter type, because each builds its predicate differently
         // (a `like` lower-cases the value, the others type it as a literal).
         const everyType = [
            equalFilter,
            inFilter,
            likeFilter,
            gtFilter,
            ltFilter,
         ];

         it("refuses a number, naming the filter and the type it takes", () => {
            for (const filter of everyType) {
               expect(refusal(filter, 2)).toBe(
                  `Filter "${filter.name}" takes a string or an array of strings, not a number`,
               );
            }
            expect(refusal(equalFilter, 0)).toContain("not a number");
         });

         it("refuses a boolean", () => {
            for (const filter of everyType) {
               expect(refusal(filter, true)).toBe(
                  `Filter "${filter.name}" takes a string or an array of strings, not a boolean`,
               );
            }
            expect(refusal(likeFilter, false)).toContain("not a boolean");
         });

         it("refuses an object", () => {
            expect(refusal(equalFilter, { value: "active" })).toBe(
               'Filter "status" takes a string or an array of strings, not an object',
            );
         });

         it("refuses an array holding anything but strings", () => {
            expect(refusal(inFilter, ["us", 2])).toBe(
               'Filter "region" takes a string or an array of strings, not an array holding a number',
            );
            expect(refusal(likeFilter, [true])).toContain(
               "not an array holding a boolean",
            );
            expect(refusal(inFilter, ["us", null])).toContain(
               "not an array holding null",
            );
            // A single-value filter reads only the first element, and is
            // refused all the same.
            for (const filter of [
               equalFilter,
               likeFilter,
               gtFilter,
               ltFilter,
            ]) {
               expect(refusal(filter, ["us", 2])).toContain(
                  "not an array holding a number",
               );
            }
         });

         it("reads a null value as no value, as an omitted one", () => {
            expect(
               buildFilterClause([equalFilter], {
                  status: null,
               } as unknown as FilterParams),
            ).toBe("");
            expect(() =>
               buildFilterClause([requiredFilter], {
                  tenant_id: null,
               } as unknown as FilterParams),
            ).toThrow('Required filter "tenant_id"');
         });

         it("never answers with a JavaScript type error", () => {
            for (const filter of everyType) {
               for (const value of [2, true, {}, [3]]) {
                  expect(refusal(filter, value)).not.toContain(
                     "is not a function",
                  );
               }
            }
         });
      });
   });

   // -----------------------------------------------------------------------
   // injectFilterRefinement
   // -----------------------------------------------------------------------
   describe("injectFilterRefinement", () => {
      it("returns original query when clause is empty", () => {
         const query = "run: orders -> summary";
         expect(injectFilterRefinement(query, "")).toBe(query);
      });

      it("appends refinement to named view query", () => {
         const query = "run: orders -> summary";
         const clause = "`status` = 'active'";
         expect(injectFilterRefinement(query, clause)).toBe(
            "run: orders -> summary\n+ {where: `status` = 'active'}",
         );
      });

      it("appends refinement to ad-hoc query", () => {
         const query =
            "run: orders -> { group_by: status; aggregate: order_count }";
         const clause = "`region` = 'US'";
         expect(injectFilterRefinement(query, clause)).toBe(
            "run: orders -> { group_by: status; aggregate: order_count }\n+ {where: `region` = 'US'}",
         );
      });

      it("trims trailing whitespace before appending", () => {
         const query = "run: orders -> summary   \n  ";
         const clause = "`status` = 'active'";
         expect(injectFilterRefinement(query, clause)).toBe(
            "run: orders -> summary\n+ {where: `status` = 'active'}",
         );
      });

      it("places refinement on its own line so a trailing comment cannot swallow it", () => {
         const clause = "`org_id` = 'acme'";
         // A trailing line comment must not extend over the injected filter.
         for (const comment of ["//", "-- sneaky"]) {
            const query = `run: orders -> { group_by: status } ${comment}`;
            const refined = injectFilterRefinement(query, clause);
            const lastLine = refined.split("\n").pop() ?? "";
            expect(lastLine).toBe(`+ {where: ${clause}}`);
         }
      });
   });
});

describe("buildFilterClause quoting", () => {
   it("quotes the dimension with the Malloy-text module", () => {
      const clause = buildFilterClause(
         [
            {
               name: "r",
               dimension: "a`b",
               type: "equal",
               required: false,
            } as never,
         ],
         { r: "x" },
      );
      expect(clause).toBe("`a\\`b` = 'x'");
   });

   it("leaves a plain dimension's text unchanged", () => {
      const clause = buildFilterClause(
         [
            {
               name: "r",
               dimension: "region",
               type: "equal",
               required: false,
            } as never,
         ],
         { r: "x" },
      );
      expect(clause).toBe("`region` = 'x'");
   });
});
