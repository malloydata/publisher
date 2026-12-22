// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { testFileURL } from "../../test_helpers/test_file_url";
import {
   TEST_INVALID_CODE,
   TEST_UNKNOWN_KEY_CODE,
   TEST_UNPARSEABLE_CODE,
   type TestPlacement,
} from "../core/annotations/test_keys";
import {
   duplicateNameFindings,
   parseDuration,
   parseInstant,
   readTestNote,
   type TestDeclaration,
} from "./test_note";

function read(text: string, placement: TestPlacement = "query", subject = "q") {
   return readTestNote(text, placement, subject);
}

/** Read a note that must parse cleanly, and return its tests. */
function ok(
   text: string,
   placement: TestPlacement = "query",
   subject = "q",
): TestDeclaration[] {
   const { tests, findings } = read(text, placement, subject);
   expect(findings).toEqual([]);
   expect(tests.length).toBeGreaterThan(0);
   return tests;
}

/** Read a note that must fail with one finding of `code`. */
function bad(
   text: string,
   code: string,
   placement: TestPlacement = "query",
   subject = "q",
) {
   const { tests, findings } = read(text, placement, subject);
   expect(tests).toEqual([]);
   expect(findings.length).toBeGreaterThan(0);
   expect(findings.map((f) => f.code)).toContain(code);
   for (const f of findings) {
      expect(f.route).toBe("test");
      expect(f.outcome).toBe("malformed");
   }
   return findings;
}

describe("readTestNote: every key form parses", () => {
   it("expect.rows with several rows", () => {
      const [t] = ok(
         '#(test) expect.rows=[{ region="emea" revenue=42.5 }, { region="amer" revenue=7 }]',
      );
      expect(t.check).toEqual({
         kind: "query",
         expect: {
            kind: "rows",
            rows: [
               { region: "emea", revenue: 42.5 },
               { region: "amer", revenue: 7 },
            ],
         },
      });
   });

   it("expect.rows flattens a nested row into dotted columns", () => {
      const [t] = ok('#(test) expect.rows=[{ customer { name="Ada" } n=1 }]');
      expect(t.check).toMatchObject({
         expect: { kind: "rows", rows: [{ "customer.name": "Ada", n: 1 }] },
      });
   });

   it("expect.file", () => {
      const [t] = ok('#(test) expect.file="tests/expected/by_region.csv"');
      expect(t.check).toEqual({
         kind: "query",
         expect: { kind: "file", file: "tests/expected/by_region.csv" },
      });
   });

   it("expect.empty", () => {
      const [t] = ok("#(test) expect.empty");
      expect(t.check).toEqual({ kind: "query", expect: { kind: "empty" } });
   });

   it("expect.refused and expect.error", () => {
      const [t] = ok(
         '#(test) expect.refused="denied_lock" expect.error="AUTH"',
      );
      expect(t.check).toEqual({
         kind: "query",
         expect: { kind: "refused", outcome: "denied_lock", error: "AUTH" },
      });
      const [e] = ok('#(test) expect.error="AUTH"');
      expect(e.check).toEqual({
         kind: "query",
         expect: { kind: "refused", error: "AUTH" },
      });
   });

   it("givens.*, scalar and list", () => {
      const [t] = ok(
         '#(test) givens.REGION="emea" givens.N=3 givens.REGIONS=["a", "b"] expect.empty',
      );
      expect(t.setup.givens).toEqual({
         REGION: "emea",
         N: 3,
         REGIONS: ["a", "b"] as never,
      });
   });

   it("a cases list: one test per case, named q[id], each with its own setup", () => {
      const tests = ok(
         '#(test) run_as="caller" givens.ROLE="analyst" cases=[' +
            '{ id="emea" givens.REGIONS=["emea"] expect.rows=[{ r="emea" }] }, ' +
            '{ id="none" givens.ROLE="guest" expect.refused="denied_lock" description="a guest" }' +
            "]",
      );
      expect(tests.map((t) => t.name)).toEqual(["q[emea]", "q[none]"]);
      expect(tests.map((t) => t.caseId)).toEqual(["emea", "none"]);
      expect(tests[0].setup.givens).toEqual({
         ROLE: "analyst",
         REGIONS: ["emea"] as never,
      });
      expect(tests[1].setup.givens).toEqual({ ROLE: "guest" });
      expect(tests[1].check).toMatchObject({
         expect: { kind: "refused", outcome: "denied_lock" },
      });
      expect(tests[1].description).toBe("a guest");
      expect(tests.every((t) => t.runAs === "caller")).toBe(true);
   });

   it("a case takes its test's expectation when it writes none", () => {
      const tests = ok(
         '#(test) expect.empty cases=[{ id="a" givens.X=1 }, { id="b" givens.X=2 }]',
      );
      expect(tests.map((t) => t.check)).toEqual([
         { kind: "query", expect: { kind: "empty" } },
         { kind: "query", expect: { kind: "empty" } },
      ]);
   });

   it("a named case set: name= prefixes the case ids", () => {
      const tests = ok('#(test) name="access" expect.empty cases=[{ id="a" }]');
      expect(tests[0].name).toBe("access[a]");
   });

   it("now and timezone", () => {
      const [t] = ok(
         '#(test) now="2026-03-01T09:00:00Z" timezone="Europe/Berlin" expect.empty',
      );
      expect(t.setup.now).toBe("2026-03-01T09:00:00.000Z");
      expect(t.setup.timezone).toBe("Europe/Berlin");
   });

   it("now as a MOTLY date literal", () => {
      const [t] = ok("#(test) now=@2026-03-01 expect.empty");
      expect(t.setup.now).toBe("2026-03-01T00:00:00.000Z");
   });

   it("tolerance.abs and tolerance.rel", () => {
      const [t] = ok(
         "#(test) tolerance.abs=0.005 tolerance.rel=0.01 expect.rows=[{ v=1.5 }]",
      );
      expect(t.setup.tolerance).toEqual({ abs: 0.005, rel: 0.01 });
   });

   it("skip and xfail, with reasons", () => {
      const [s] = ok('#(test) skip="waiting on #12" expect.empty');
      expect(s.setup.skip).toBe("waiting on #12");
      const [x] = ok('#(test) xfail="refunds not netted" expect.empty');
      expect(x.setup.xfail).toBe("refunds not netted");
   });

   it("fixtures and fixture_rows", () => {
      const [t] = ok(
         '#(test) fixtures="small_shop" fixture_rows=[{ table="shop.orders" rows=[{ order_id=99 order_total=-5 }, { order_id=100 }] }] expect.empty',
      );
      expect(t.setup.fixtures).toBe("small_shop");
      expect(t.setup.fixtureRows).toEqual([
         {
            table: "shop.orders",
            rows: [{ order_id: 99, order_total: -5 }, { order_id: 100 }],
         },
      ]);
   });

   it("a case's empty fixture_rows replaces the test's rows; an omitted one inherits them", () => {
      const tests = ok(
         '#(test) fixture_rows=[{ table="shop.orders" rows=[{ order_id=1 }] }] expect.empty cases=[{ id="none" fixture_rows=[] }, { id="same" }]',
      );
      expect(tests.map((t) => t.setup.fixtureRows)).toEqual([
         [],
         [{ table: "shop.orders", rows: [{ order_id: 1 }] }],
      ]);
   });

   it("severity, max_failures, limit, tags, description, audience", () => {
      const [t] = ok(
         '#(test) severity="warn" max_failures=3 limit=5 tags=["nightly", "finance"] description="d" audience="readers" expect.empty',
      );
      expect(t).toMatchObject({
         severity: "warn",
         maxFailures: 3,
         limit: 5,
         tags: ["nightly", "finance"],
         description: "d",
         audience: "readers",
      });
   });

   it("field checks on a dimension: unique, not_null, accepted_values, relationships, range, where", () => {
      const tests = ok(
         '#(test) unique not_null accepted_values=["a", "b"] relationships="customers.customer_id" range.min=0 range.max=100 where="status = \'complete\'"',
         "dimension",
         "orders.order_id",
      );
      expect(tests.map((t) => t.check)).toEqual([
         { kind: "field", check: { kind: "unique" } },
         { kind: "field", check: { kind: "not_null" } },
         {
            kind: "field",
            check: { kind: "accepted_values", values: ["a", "b"] },
         },
         {
            kind: "field",
            check: { kind: "relationships", to: ["customers.customer_id"] },
         },
         { kind: "field", check: { kind: "range", min: 0, max: 100 } },
      ]);
      expect(tests.map((t) => t.name)).toEqual([
         "orders.order_id.unique",
         "orders.order_id.not_null",
         "orders.order_id.accepted_values",
         "orders.order_id.relationships",
         "orders.order_id.range",
      ]);
      expect(tests.every((t) => t.where === "status = 'complete'")).toBe(true);
   });

   it("measure checks: range and not_null", () => {
      const tests = ok(
         "#(test) range.min=0 not_null",
         "measure",
         "orders.revenue",
      );
      expect(tests.map((t) => t.name).sort()).toEqual([
         "orders.revenue.not_null",
         "orders.revenue.range",
      ]);
   });

   it("source checks: composite unique, relationships, rows, recency", () => {
      const tests = ok(
         '#(test) unique=["snapshot_date", "order_id"] rows.min=1 rows.max=1000 recency.field="loaded_at" recency.max_age="24h" relationships.fields=["a", "b"] relationships.to=["other.a", "other.b"]',
         "source",
         "orders",
      );
      expect(tests.map((t) => t.check)).toEqual([
         {
            kind: "field",
            check: { kind: "unique", fields: ["snapshot_date", "order_id"] },
         },
         { kind: "field", check: { kind: "rows", min: 1, max: 1000 } },
         {
            kind: "field",
            check: {
               kind: "recency",
               field: "loaded_at",
               maxAgeMs: 86_400_000,
               maxAge: "24h",
            },
         },
         {
            kind: "field",
            check: {
               kind: "relationships",
               fields: ["a", "b"],
               to: ["other.a", "other.b"],
            },
         },
      ]);
      expect(tests.map((t) => t.name)).toEqual([
         "orders.unique",
         "orders.rows",
         "orders.recency",
         "orders.relationships",
      ]);
   });

   it("use= on a source, a field and a named query", () => {
      const [s] = ok('#(test) use="negative_totals"', "source", "orders");
      expect(s.check).toEqual({
         kind: "field",
         check: { kind: "use", target: "negative_totals" },
      });
      expect(s.name).toBe("orders.negative_totals");
      expect(s.on).toBe("both");
      const [q] = ok('#(test) use="bad_rows"', "query", "q");
      expect(q.check).toEqual({
         kind: "field",
         check: { kind: "use", target: "bad_rows" },
      });
      expect(q.name).toBe("q.bad_rows");
      expect(q.on).toBe("fixtures");
   });

   it("parseDuration reads s, m, h, d and w", () => {
      expect(parseDuration("90s")).toBe(90_000);
      expect(parseDuration("30m")).toBe(1_800_000);
      expect(parseDuration("24h")).toBe(86_400_000);
      expect(parseDuration("7d")).toBe(604_800_000);
      expect(parseDuration("1w")).toBe(604_800_000);
      // A duration is a whole number and one unit.
      expect(parseDuration("1.5h")).toBeUndefined();
      expect(parseDuration("24")).toBeUndefined();
      expect(parseDuration("1y")).toBeUndefined();
      // Too long for a double: no duration, not Infinity.
      expect(parseDuration(`${"9".repeat(310)}h`)).toBeUndefined();
   });

   it("a fractional recency bound is refused as no whole number", () => {
      const [f] = bad(
         '#(test) recency.field="loaded_at" recency.max_age="1.5h"',
         TEST_INVALID_CODE,
         "source",
         "o",
      );
      expect(f.message).toContain("a whole number and one unit");
   });

   it("parseInstant refuses a day the calendar does not have", () => {
      expect(parseInstant("2026-02-30T09:00:00Z")).toBeUndefined();
      expect(parseInstant("2026-02-28T09:00:00Z")).toBe(
         Date.parse("2026-02-28T09:00:00Z"),
      );
      expect(parseInstant("2028-02-29")).toBe(
         Date.parse("2028-02-29T00:00:00Z"),
      );
   });

   it("refuses an infinite tolerance or range bound, and reads an early year", () => {
      bad(
         "#(test) tolerance.abs=1e309 expect.rows=[{ v=1 }]",
         TEST_INVALID_CODE,
      );
      bad("#(test) range.max=1e309", TEST_INVALID_CODE, "dimension", "o.x");
      expect(parseInstant("0099-01-01")).toBe(Date.parse("0099-01-01"));
   });

   it("accepted_values takes a single value as a one-item list", () => {
      const [t] = ok('#(test) accepted_values="emea"', "dimension", "o.region");
      expect(t.check).toMatchObject({
         check: { kind: "accepted_values", values: ["emea"] },
      });
   });

   it("a single string is a one-item list, never split", () => {
      const [t] = ok('#(test) unique="snapshot_date,order_id"', "source", "o");
      expect(t.check).toMatchObject({
         kind: "field",
         check: { kind: "unique", fields: ["snapshot_date,order_id"] },
      });
   });

   it("an empty column list on a source, or a case's non-string description, is invalid", () => {
      bad("#(test) unique=[] rows.min=1", TEST_INVALID_CODE, "source", "o");
      bad("#(test) not_null=[] rows.min=1", TEST_INVALID_CODE, "source", "o");
      bad(
         '#(test) cases=[{ id="a" description=42 expect.empty }]',
         TEST_INVALID_CODE,
      );
   });
});

describe("readTestNote: defaults", () => {
   it("on: fixtures on a query, both on a field or source; on= wins", () => {
      // A field or source check states a fact about every dataset, so CI
      // runs it on fixtures without on="both" on each line.
      const q = ok("#(test) expect.empty")[0];
      expect([q.on, q.onWritten]).toEqual(["fixtures", false]);
      const f = ok("#(test) unique", "dimension", "o.id")[0];
      expect([f.on, f.onWritten]).toEqual(["both", false]);
      expect(ok("#(test) rows.min=1", "source", "o")[0].on).toBe("both");
      expect(ok('#(test) on="both" expect.empty')[0].on).toBe("both");
      const written = ok('#(test) on="data" unique', "dimension", "o.id")[0];
      expect([written.on, written.onWritten]).toEqual(["data", true]);
      expect(
         ok('#(test) on="fixtures" unique', "dimension", "o.id")[0].on,
      ).toBe("fixtures");
   });

   it("audience: readers for an error, maintainers for a warning; audience= wins", () => {
      expect(ok("#(test) expect.empty")[0].audience).toBe("readers");
      expect(ok('#(test) severity="warn" expect.empty')[0].audience).toBe(
         "maintainers",
      );
      expect(
         ok('#(test) severity="warn" audience="readers" expect.empty')[0]
            .audience,
      ).toBe("readers");
   });

   it("severity error, max_failures 0, limit 10", () => {
      const [t] = ok("#(test) expect.empty");
      expect(t).toMatchObject({
         severity: "error",
         maxFailures: 0,
         limit: 10,
         tags: [],
      });
   });

   it("run_as: caller for a refusal, system otherwise; an explicit run_as wins", () => {
      const refused = ok('#(test) expect.refused="denied_lock"')[0];
      expect(refused.runAs).toBe("caller");
      expect(refused.runAsWritten).toBe(false);
      const rows = ok("#(test) expect.empty")[0];
      expect(rows.runAs).toBe("system");
      expect(rows.runAsWritten).toBe(false);
      const field = ok("#(test) unique", "dimension", "o.id")[0];
      expect(field.runAs).toBe("system");
      const written = ok(
         '#(test) run_as="system" expect.refused="denied_lock"',
      )[0];
      expect(written.runAs).toBe("system");
      expect(written.runAsWritten).toBe(true);
      const caller = ok('#(test) run_as="caller" expect.empty')[0];
      expect(caller.runAs).toBe("caller");
      expect(caller.runAsWritten).toBe(true);
   });

   it("derived names: <subject>.<check>, the query's name, q[case]", () => {
      expect(ok("#(test) unique", "dimension", "orders.order_id")[0].name).toBe(
         "orders.order_id.unique",
      );
      expect(
         ok(
            '#(test) recency.field="t" recency.max_age="1h"',
            "source",
            "orders",
         )[0].name,
      ).toBe("orders.recency");
      expect(ok("#(test) expect.empty", "query", "gross_revenue")[0].name).toBe(
         "gross_revenue",
      );
      expect(
         ok('#(test) expect.empty cases=[{ id="a" }]', "query", "q")[0].name,
      ).toBe("q[a]");
   });

   it("name= names one test", () => {
      expect(
         ok('#(test) name="order_key" unique', "dimension", "o.id")[0].name,
      ).toBe("order_key");
      expect(ok('#(test) name="gross" expect.empty')[0].name).toBe("gross");
   });

   it("keeps the location it is given", () => {
      const at = {
         url: testFileURL("p", "m.malloy"),
         range: {
            start: { line: 3, character: 2 },
            end: { line: 3, character: 20 },
         },
      };
      const { tests } = readTestNote("#(test) expect.empty", "query", "q", at);
      expect(tests[0].at).toEqual(at);
   });
});

describe("readTestNote: errors", () => {
   it("an unknown key is test-unknown-key with a did-you-mean", () => {
      const [f] = bad(
         "#(test) uniq",
         TEST_UNKNOWN_KEY_CODE,
         "dimension",
         "o.id",
      );
      expect(f.message).toContain("did you mean `unique=`?");
      expect(f.subject).toBe("o.id");
   });

   it("an unknown key in a group names the group's keys", () => {
      const [f] = bad("#(test) expect.rowz=[]", TEST_UNKNOWN_KEY_CODE);
      expect(f.message).toContain("did you mean `expect.rows=`?");
      expect(f.rewrite).toContain("`expect.empty`");
   });

   it("a key at the wrong placement is test-invalid naming where it belongs", () => {
      const [onQuery] = bad("#(test) unique", TEST_INVALID_CODE, "query");
      expect(onQuery.message).toContain("belongs on a source or a dimension");
      expect(onQuery.message).toContain("not on a named query");
      const [onField] = bad(
         "#(test) expect.empty",
         TEST_INVALID_CODE,
         "dimension",
         "o.id",
      );
      expect(onField.message).toContain("belongs on a named query");
      const [rowsOnField] = bad(
         "#(test) rows.min=1",
         TEST_INVALID_CODE,
         "dimension",
         "o.id",
      );
      expect(rowsOnField.message).toContain("a source");
      const [notNullOnSource] = bad(
         "#(test) not_null",
         TEST_INVALID_CODE,
         "source",
         "o",
      );
      // On a source, not_null names columns; bare, it is the field's.
      expect(notNullOnSource.message).toContain("names its columns");
   });

   it("an unparseable note is test-unparseable", () => {
      bad("#(test) expect.rows=[{ a=1 ", TEST_UNPARSEABLE_CODE);
   });

   it("rows without commas are unparseable", () => {
      bad("#(test) expect.rows=[{ a=1 } { a=2 }]", TEST_UNPARSEABLE_CODE);
   });

   it("cases without commas: the message says list elements are separated by commas", () => {
      const [f] = bad(
         '#(test) cases=[{ id="a" expect.empty } { id="b" expect.empty }]',
         TEST_UNPARSEABLE_CODE,
      );
      expect(f.message).toContain("separated by commas");
      expect(f.message).toContain("cases=");
   });

   it("bare skip and bare xfail are invalid: they need a reason", () => {
      const [s] = bad("#(test) skip expect.empty", TEST_INVALID_CODE);
      expect(s.message).toContain('skip="<why>"');
      const [x] = bad("#(test) xfail expect.empty", TEST_INVALID_CODE);
      expect(x.message).toContain('xfail="<why>"');
      bad('#(test) skip="" expect.empty', TEST_INVALID_CODE);
   });

   it("skip and xfail together are invalid", () => {
      bad('#(test) skip="a" xfail="b" expect.empty', TEST_INVALID_CODE);
   });

   it("two expectations are invalid", () => {
      const [f] = bad(
         '#(test) expect.empty expect.file="tests/expected/x.csv"',
         TEST_INVALID_CODE,
      );
      expect(f.message).toContain("`expect.file`");
      expect(f.message).toContain("`expect.empty`");
   });

   it("a result and a refusal together are invalid", () => {
      const [f] = bad(
         '#(test) expect.empty expect.refused="denied_lock"',
         TEST_INVALID_CODE,
      );
      expect(f.message).toContain("both a result");
   });

   it("no expectation on a named query is invalid", () => {
      bad('#(test) description="x"', TEST_INVALID_CODE);
   });

   it("an unknown refusal outcome is invalid", () => {
      bad('#(test) expect.refused="nope"', TEST_INVALID_CODE);
   });

   it("expect.file must name a CSV", () => {
      bad('#(test) expect.file="x.json"', TEST_INVALID_CODE);
   });

   it("a repeated case id is invalid", () => {
      const [f] = bad(
         '#(test) expect.empty cases=[{ id="a" }, { id="a" }]',
         TEST_INVALID_CODE,
      );
      expect(f.message).toContain("two cases have the id `a`");
   });

   it("a case's expect and tolerance groups are closed, as the note's are", () => {
      const [f] = bad(
         '#(test) cases=[{ id="a" expect.empty expect.rowz=[] }]',
         TEST_INVALID_CODE,
      );
      expect(f.message).toContain("`expect.rowz=`");
      expect(f.message).toContain("did you mean `expect.rows=`");
      bad(
         '#(test) expect.empty cases=[{ id="a" tolerance.absolute=1 }]',
         TEST_INVALID_CODE,
      );
   });

   it("a fixture cell holds one value, not a list", () => {
      bad(
         '#(test) fixture_rows=[{ table="shop.orders" rows=[{ status=["a", "b"] }] }] expect.empty',
         TEST_INVALID_CODE,
      );
      const [t] = ok(
         '#(test) fixture_rows=[{ table="shop.orders" rows=[{ status="a,b" }] }] expect.empty',
      );
      expect(t.setup.fixtureRows[0].rows).toEqual([{ status: "a,b" }]);
   });

   it("a now= timestamp names its zone", () => {
      bad('#(test) now="2026-03-01T09:00:00" expect.empty', TEST_INVALID_CODE);
      const [t] = ok('#(test) now="2026-03-01T10:00:00+01:00" expect.empty');
      expect(t.setup.now).toBe("2026-03-01T09:00:00.000Z");
   });

   it("a case with no id, or a key a case does not take, is invalid", () => {
      bad("#(test) expect.empty cases=[{ givens.X=1 }]", TEST_INVALID_CODE);
      const [f] = bad(
         '#(test) expect.empty cases=[{ id="a" severity="warn" }]',
         TEST_INVALID_CODE,
      );
      expect(f.message).toContain("which a case does not take");
   });

   it("unique, accepted_values and relationships on a measure are invalid", () => {
      for (const text of [
         "#(test) unique",
         '#(test) accepted_values=["a"]',
         '#(test) relationships="c.id"',
      ]) {
         const [f] = bad(text, TEST_INVALID_CODE, "measure", "o.revenue");
         expect(f.message).toContain("a measure is one value per query");
      }
   });

   it("relationships.fields and relationships.to of different lengths are invalid", () => {
      const [f] = bad(
         '#(test) relationships.fields=["a", "b"] relationships.to=["c.a"]',
         TEST_INVALID_CODE,
         "source",
         "o",
      );
      expect(f.message).toContain("different numbers of fields");
   });

   it("relationships.to naming two sources is invalid", () => {
      bad(
         '#(test) relationships.fields=["a", "b"] relationships.to=["c.a", "d.b"]',
         TEST_INVALID_CODE,
         "source",
         "o",
      );
   });

   it("name= with several checks is invalid", () => {
      const [f] = bad(
         '#(test) name="k" unique not_null',
         TEST_INVALID_CODE,
         "dimension",
         "o.id",
      );
      expect(f.message).toContain("`name=` names one test");
   });

   it("a bare unique on a source is invalid: it names its key", () => {
      bad("#(test) unique", TEST_INVALID_CODE, "source", "o");
   });

   it("a field or source note with no check is invalid", () => {
      bad('#(test) severity="warn"', TEST_INVALID_CODE, "dimension", "o.id");
      bad('#(test) severity="warn"', TEST_INVALID_CODE, "source", "o");
   });

   it("bad values: enum, count, duration, zone, now, bound order", () => {
      bad('#(test) on="sometimes" expect.empty', TEST_INVALID_CODE);
      bad('#(test) severity="fatal" expect.empty', TEST_INVALID_CODE);
      bad("#(test) max_failures=-1 expect.empty", TEST_INVALID_CODE);
      bad("#(test) limit=0 expect.empty", TEST_INVALID_CODE);
      bad('#(test) timezone="Mars/Olympus" expect.empty', TEST_INVALID_CODE);
      bad('#(test) now="not a time" expect.empty', TEST_INVALID_CODE);
      bad(
         '#(test) recency.field="t" recency.max_age="1y"',
         TEST_INVALID_CODE,
         "source",
         "o",
      );
      bad(
         "#(test) range.min=5 range.max=1",
         TEST_INVALID_CODE,
         "dimension",
         "o.x",
      );
      bad("#(test) rows.min=1.5", TEST_INVALID_CODE, "source", "o");
      bad("#(test) tags=1 expect.empty", TEST_INVALID_CODE);
   });

   it("a finding quotes the note and names its subject", () => {
      const [f] = bad(
         "#(test) uniq",
         TEST_UNKNOWN_KEY_CODE,
         "dimension",
         "orders.id",
      );
      expect(f.message.startsWith("`#(test) uniq` on orders.id:")).toBe(true);
   });

   it("a note on another route declares nothing", () => {
      expect(read("#(doc) hello")).toEqual({ tests: [], findings: [] });
   });
});

describe("duplicateNameFindings", () => {
   it("reports each test after the first that reuses a name", () => {
      const a = ok("#(test) unique", "dimension", "o.id")[0];
      const b = ok(
         '#(test) name="o.id.unique" not_null',
         "dimension",
         "o.id",
      )[0];
      const c = ok("#(test) not_null", "dimension", "o.other")[0];
      const findings = duplicateNameFindings([a, b, c, a]);
      expect(findings).toHaveLength(2);
      for (const f of findings) {
         expect(f).toMatchObject({
            route: "test",
            outcome: "malformed",
            code: TEST_INVALID_CODE,
            subject: "o.id",
         });
         expect(f.message).toContain("two tests are named `o.id.unique`");
      }
      expect(duplicateNameFindings([a, c])).toEqual([]);
   });
});

describe("not_null on a source", () => {
   it("names the source's columns, as unique=[…] does", () => {
      const [t] = ok('#(test) not_null=["id", "amt"]', "source", "events");
      expect(t.check).toEqual({
         kind: "field",
         check: { kind: "not_null", fields: ["id", "amt"] },
      });
      expect(t.name).toBe("events.not_null");
   });

   it("is refused bare on a source, naming the list form", () => {
      bad("#(test) not_null", TEST_INVALID_CODE, "source", "events");
   });
});
