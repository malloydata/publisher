// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One `-key` policy on every route, end to end over real package loads.
 *
 * A route's notes are read as the compiler merges them: a later `-key`
 * deletes the key, and the deletion stands against a later `key=` (only
 * `key:=` sets it again). A deletion of a key the route reads, or has
 * retired, declares nothing and is fine; a deletion of any other key is that
 * route's unknown key. A `key=` after a `-key` on the same route warns
 * `annotation-deleted-key-reset`, never failing the load.
 */

import { Annotations } from "@malloydata/malloy";
import { parseAnnotation } from "@malloydata/malloy-tag";
import {
   afterAll,
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { installSettings } from "../../test_helpers/settings_env";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import { routeGroup as sdkRouteGroup } from "../../../../sdk/src/utils/annotationRoute";
import {
   deletedKeyResets,
   readRouteTag,
   routeDeclarations,
   routeGroup,
   unreadRouteKeys,
} from "../core/annotations/annotation_reader";
import { Environment } from "../environment/environment";
import { readReportModelFacts } from "./report_manifest";
import { parsePackageName } from "../core/identity";
import type { Package } from "../package/package";
import { heldModel } from "../../test_helpers/spec_environment";

const ROWS = `duckdb.sql("""SELECT * FROM (VALUES (1, 'A', 10), (2, 'B', 20), (3, 'A', 5)) AS t(id, category, amount)""")`;
const HEADER = `##! experimental { persistence composite_sources }\n`;

/** A model with `notes` on a `#(materialize)` source. */
const materialized = (notes: string) =>
   `${HEADER}source: raw is ${ROWS}\n${notes}\nsource: orders is raw extend { dimension: big is amount > 6 }\n`;

/** A model with `notes` on a measure. */
const onMeasure = (notes: string) =>
   `${HEADER}source: orders is ${ROWS} extend {\n${notes}\n  measure: total is amount.sum()\n}\n`;

/** A model with `notes` on a dimension. */
const onDimension = (notes: string) =>
   `${HEADER}source: orders is ${ROWS} extend {\n${notes}\n  dimension: c is category\n}\n`;

let root: string;

beforeEach(() => {
   root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "key-del-")));
});

afterEach(() => {
   fs.rmSync(root, { recursive: true, force: true });
});

async function load(
   model: string,
   materialization?: Record<string, unknown>,
): Promise<Package> {
   const envPath = path.join(root, "env");
   writePackageFiles(
      path.join(envPath, "pkg"),
      { "model.malloy": model },
      {
         manifest: {
            name: "pkg",
            description: "fixture",
            ...(materialization ? { materialization } : {}),
         } as never,
      },
   );
   const env = await Environment.create("testEnv", envPath, []);
   await env.addPackage("pkg");
   return env.getPackage(parsePackageName("pkg"), false);
}

async function failure(model: string): Promise<string> {
   try {
      await load(model);
   } catch (error) {
      return (error as Error).message;
   }
   throw new Error("expected the load to fail, but the package loaded");
}

function codes(pkg: Package): string[] {
   return (pkg.getPackageMetadata().warnings ?? []).map(
      (w) => `${w.severity} ${w.code}`,
   );
}

function planned(pkg: Package) {
   return Object.values(pkg.getBuildPlan()?.sources ?? {}).map((s) => ({
      name: s.name,
      fields: s.annotationFields,
      grain: s.preaggregate?.grainDimensions,
      ...(s.freshness?.window ? { window: s.freshness.window } : {}),
   }));
}

describe("one -key policy on every route", () => {
   const settings = installSettings({ env: {} });
   usePackageLoadPool();
   afterAll(() => settings.restore());

   it(
      "loads the consistency scan's deletions fixture as the scan reports it, line by line",
      async () => {
         const fixture = fs.readFileSync(
            path.resolve(
               __dirname,
               "../../../../../scripts/consistency-scan/fixtures/org/env/deletions/model.malloy",
            ),
            "utf8",
         );
         // The header is one line above the fixture's own.
         const failed = await failure(`${HEADER}${fixture}`);
         expect(failed).toContain("model.malloy line 3: `#(index) -bogus`");
         expect(failed).toContain("[index-unknown-key]");
         expect(failed).toContain(
            '#(materialize) on source "unknown" is invalid: `bogus=`',
         );
         // The fixture's `#@ persist` source fails the load on its own. Its
         // sources build one SQL with different windows on purpose; that
         // table's freshness check is not about deletions.
         expect(
            failed
               .match(/\[[a-z-]+\]/g)
               ?.filter((c) => c !== "[freshness-shared-table-mismatch]"),
         ).toEqual([
            "[materialize-unknown-key]",
            "[persist-retired]",
            "[index-unknown-key]",
            // D1: `deleted`'s second note, which only deletes, is refused.
            "[materialize-multi-declaration]",
         ]);
         // Under a package default window the regrouped source's 2h agrees
         // with every other source's, so the package loads.
         const loads = await load(
            `${HEADER}${fixture
               .replace("#(index) -bogus", "")
               .replace("#(materialize) -bogus", "")
               .replace("#(materialize) -storage", "")
               .replace(/#@ persist\r?\n/, "")}`,
            { freshness: { window: "2h" } },
         );
         expect(
            (loads.getPackageMetadata().warnings ?? []).map(
               (w) => `${w.severity} ${w.code} ${w.message.split(":")[0]}`,
            ),
         ).toEqual(["warn annotation-deleted-key-reset line 16"]);
      },
      { timeout: 60000 },
   );

   it(
      "#(materialize) -storage deletes the key: the source plans without it",
      async () => {
         // D1: one note is the whole declaration, so a deletion is written in
         // it; a second note that only deletes is refused.
         expect(
            await failure(
               materialized('#(materialize) name="t"\n#(materialize) -storage'),
            ),
         ).toContain("[materialize-multi-declaration]");
         for (const notes of [
            '#(materialize) name="t" -storage',
            '#(materialize) name="t" storage="lake" -storage',
         ]) {
            const pkg = await load(materialized(notes));
            expect([notes, codes(pkg)]).toEqual([notes, []]);
            expect([notes, planned(pkg)]).toEqual([
               notes,
               [{ name: "orders", fields: { name: "t" }, grain: undefined }],
            ]);
         }
         const bare = await load(materialized("#(materialize) -storage"));
         expect(codes(bare)).toEqual([]);
         expect(planned(bare).map((p) => p.name)).toEqual(["orders"]);
      },
      { timeout: 60000 },
   );

   it(
      "a deleted key inside a group, or on a view, is not written",
      async () => {
         expect(
            await failure(
               materialized(
                  '#(materialize) freshness.window="1h"\n#(materialize) -freshness.window',
               ),
            ),
         ).toContain("[materialize-multi-declaration]");
         for (const notes of [
            '#(materialize) freshness.window="1h" freshness.fallback="live" -freshness.window',
            '#(materialize) freshness.window="1h" -freshness.window',
            '#(materialize) query_metadata.team="a" query_metadata.tier="b" -query_metadata.team',
         ]) {
            const pkg = await load(materialized(notes));
            expect([notes, codes(pkg)]).toEqual([notes, []]);
            expect([notes, planned(pkg).map((p) => p.name)]).toEqual([
               notes,
               ["orders"],
            ]);
         }
         const view = await load(
            `${HEADER}source: orders is ${ROWS} extend {\n  measure: total is amount.sum()\n  #(materialize) name="t" -storage\n  view: by_category is { group_by: category; aggregate: total }\n}\n`,
         );
         expect(codes(view)).toEqual([]);
      },
      { timeout: 60000 },
   );

   it(
      "a key written into a deleted group is read by its full path, in either form",
      async () => {
         for (const op of ["=", ":="]) {
            // D1: across notes, or as a key written twice in one, it is
            // refused; a deleted group written into in one note is read.
            for (const refused of [
               `#(materialize) freshness.window="1h"\n#(materialize) -freshness\n#(materialize) freshness.window${op}"2h"`,
               `#(materialize) freshness.window="1h" -freshness freshness.window${op}"2h"`,
            ]) {
               expect([refused, await failure(materialized(refused))]).toEqual([
                  refused,
                  expect.stringContaining("[materialize-multi-declaration]"),
               ]);
            }
            const notes = `#(materialize) freshness.fallback="live" -freshness freshness.window${op}"2h"`;
            const pkg = await load(materialized(notes));
            expect([notes, codes(pkg)]).toEqual([notes, []]);
            expect([notes, planned(pkg)]).toEqual([
               notes,
               [
                  {
                     name: "orders",
                     fields: { name: "orders" },
                     grain: undefined,
                     window: "2h",
                  },
               ],
            ]);
            const metadata = `#(materialize) query_metadata.a="x" -query_metadata query_metadata.b${op}"y"`;
            const tagged = await load(materialized(metadata));
            expect([metadata, codes(tagged)]).toEqual([metadata, []]);
            expect([
               metadata,
               Object.values(tagged.getBuildPlan()?.sources ?? {}).map(
                  (s) => s.queryMetadata,
               ),
            ]).toEqual([metadata, [{ b: "y" }]]);
            const rollup = onMeasure(
               // One line: each `#(rollup)` line is its own grain.
               `  #(rollup) grain=["category"] freshness.window="1h" -freshness freshness.window${op}"2h"`,
            );
            const rolled = await load(rollup);
            expect([rollup, codes(rolled)]).toEqual([rollup, []]);
            expect([rollup, planned(rolled)]).toEqual([
               rollup,
               [
                  expect.objectContaining({
                     grain: ["category"],
                     window: "2h",
                  }),
               ],
            ]);
         }
      },
      { timeout: 60000 },
   );

   it(
      "a # drill deleted, then written into, is read as the compiler reads it",
      async () => {
         for (const op of ["=", ":="]) {
            const pkg = await load(
               `${HEADER}source: orders is ${ROWS} extend {\n  # drill { to="a" }\n  # -drill\n  # drill.to${op}"b"\n  dimension: c is category\n}\n`,
            );
            const def = (await heldModel(pkg, "model.malloy"))!.getModelDef()!;
            expect([
               op,
               readReportModelFacts("model.malloy", def, []).drills.map(
                  (d) => d.to,
               ),
            ]).toEqual([op, [["b"]]]);
         }
      },
      { timeout: 60000 },
   );

   it(
      "never warns on or changes Malloy's render tags",
      async () => {
         const pkg = await load(
            `${HEADER}source: orders is ${ROWS} extend {\n  measure: total is amount.sum()\n  # bar_chart\n  # -bar_chart -viz line_chart\n  # bar_chart\n  view: by_category is { group_by: category; aggregate: total }\n}\n`,
         );
         expect(codes(pkg)).toEqual([]);
      },
      { timeout: 60000 },
   );

   it(
      "#(materialize) with a key set, then deleted, plans without it",
      async () => {
         const pkg = await load(materialized('#(materialize) name="t" -name'));
         expect(codes(pkg)).toEqual([]);
         // Built under its default name, the source's.
         expect(planned(pkg)).toEqual([
            { name: "orders", fields: { name: "orders" }, grain: undefined },
         ]);
      },
      { timeout: 60000 },
   );

   it(
      "#(materialize) set, deleted, then set with key= stays deleted, as the compiler reads it, and warns",
      async () => {
         for (const [notes, fields] of [
            ['#(materialize) -name name="u"', { name: "orders" }],
            ['#(materialize) -storage storage="lake"', { name: "orders" }],
         ] as const) {
            const pkg = await load(materialized(notes));
            expect([notes, codes(pkg)]).toEqual([
               notes,
               ["warn annotation-deleted-key-reset"],
            ]);
            expect([notes, planned(pkg)]).toEqual([
               notes,
               [{ name: "orders", fields, grain: undefined }],
            ]);
         }
         const message = ((
            await load(materialized('#(materialize) -name name="u"'))
         ).getPackageMetadata().warnings ?? [])[0]?.message;
         expect(message).toContain("line 3");
         expect(message).toContain("name:=");
         // D1: set in one note and set again in another is refused.
         expect(
            await failure(
               materialized(
                  '#(materialize) name="t"\n#(materialize) -name\n#(materialize) name="u"',
               ),
            ),
         ).toContain("[materialize-multi-declaration]");
      },
      { timeout: 60000 },
   );

   it(
      "key:= sets a deleted key again, with no warning",
      async () => {
         const pkg = await load(materialized('#(materialize) -name name:="u"'));
         expect(codes(pkg)).toEqual([]);
         expect(planned(pkg)).toEqual([
            { name: "orders", fields: { name: "u" }, grain: undefined },
         ]);
      },
      { timeout: 60000 },
   );

   it(
      "a deletion of a retired key declares nothing; of an unknown key, it is unknown",
      async () => {
         const retired = await load(materialized("#(materialize) -sharing"));
         expect(codes(retired)).toEqual([]);
         expect(await failure(materialized("#(materialize) -bogus"))).toContain(
            "[materialize-unknown-key]",
         );
      },
      { timeout: 60000 },
   );

   it(
      "#(rollup) -storage on a later line keeps the rollup's grain",
      async () => {
         const pkg = await load(
            onMeasure('  #(rollup) grain=["category"]\n  #(rollup) -storage'),
         );
         expect(codes(pkg)).toEqual([]);
         expect(planned(pkg).map((p) => p.grain)).toEqual([["category"]]);
      },
      { timeout: 60000 },
   );

   it(
      "#@ -name on a #@ persist source fails as the bare directive, the deleted key unreported",
      async () => {
         const failed = await failure(
            `${HEADER}source: raw is ${ROWS}\n#@ persist\n#@ -name\nsource: daily is raw -> { group_by: category; aggregate: total is amount.sum() }\n`,
         );
         expect(failed.match(/\[[a-z-]+\]/g)).toEqual(["[persist-retired]"]);
         expect(failed).toContain(
            "write `#(materialize)` in place of the `#@ persist` line",
         );
      },
      { timeout: 60000 },
   );

   it(
      "#(index) -x of an unknown key fails the load; of a key it reads, it is fine",
      async () => {
         expect(await failure(onDimension("  #(index) -bogus"))).toContain(
            "[index-unknown-key]",
         );
         expect(codes(await load(onDimension("  #(index) -refresh")))).toEqual(
            [],
         );
      },
      { timeout: 60000 },
   );

   it(
      "a deletion of an unknown key in an owned # tag warns, as its key does",
      async () => {
         const pkg = await load(
            `${HEADER}source: orders is ${ROWS} extend {\n  # drill { to="other" -bogus }\n  dimension: c is category\n}\n`,
         );
         expect(codes(pkg)).toContain("warn drill-unknown-key");
      },
      { timeout: 60000 },
   );
});

/** Compiled-style notes, one per line of `text`, each at its line. */
function notesOf(text: string) {
   return text.split("\n").map((line, i) => ({
      text: line,
      at: {
         url: "internal://m.malloy",
         range: {
            start: { line: i, character: 0 },
            end: { line: i, character: 0 },
         },
      },
   }));
}

const annotationsOf = (text: string) =>
   new Annotations({ notes: notesOf(text) } as ConstructorParameters<
      typeof Annotations
   >[0]);

describe("the registry reads a route as the compiler merges it", () => {
   it("agrees with the compiler on every set, delete and reset", () => {
      for (const text of [
         '#(materialize) name="t"\n#(materialize) -name',
         '#(materialize) name="t"\n#(materialize) -name\n#(materialize) name="u"',
         '#(materialize) name="t"\n#(materialize) -name\n#(materialize) name:="u"',
         '#(materialize) freshness.window="1h"\n#(materialize) -freshness.window\n#(materialize) freshness.window="2h"',
         "#@ persist\n#@ -persist\n#@ persist",
      ]) {
         const route = text.startsWith("#@") ? "@" : "materialize";
         const ours = readRouteTag(annotationsOf(text), route).tag;
         const compiler = annotationsOf(text).parseAsTag(route).tag;
         for (const path of [["name"], ["persist"], ["freshness", "window"]]) {
            expect([text, path, ours.has(...path)]).toEqual([
               text,
               path,
               compiler.has(...path),
            ]);
         }
      }
   });

   it("reports a deleted key only when the route neither reads nor retired it", () => {
      const unread = (route: string, line: string) =>
         unreadRouteKeys(parseAnnotation([line]).tag, route, {
            countOldForms: true,
         }).map((u) => u.path);
      expect(unread("materialize", "# -storage -name -sharing")).toEqual([]);
      expect(unread("materialize", "# -bogus")).toEqual(["bogus"]);
      expect(unread("rollup", "# -storage -freshness.window")).toEqual([]);
      expect(unread("rollup", "# -freshness.windw")).toEqual([
         "freshness.windw",
      ]);
      expect(unread("extract", "# -into")).toEqual([]);
      expect(unread("extract", "# -bogus")).toEqual(["bogus"]);
      expect(unread("column", "# -compare")).toEqual([]);
      expect(unread("column", "# -bogus")).toEqual(["bogus"]);
      expect(
         readRouteTag(annotationsOf("#(materialize) -sharing"), "materialize")
            .findings,
      ).toEqual([]);
   });
});

describe("a #(rollup) is one declaration per line", () => {
   it("reads a line that only deletes keys with the line beside it", () => {
      const texts = (text: string) =>
         routeDeclarations(notesOf(text), "rollup").map((d) =>
            d.map((n) => n.text),
         );
      expect(
         texts(
            '#(rollup) grain=["a"] storage="x"\n#(rollup) -storage\n#(rollup) grain=["b"]',
         ),
      ).toEqual([
         ['#(rollup) grain=["a"] storage="x"', "#(rollup) -storage"],
         ['#(rollup) grain=["b"]'],
      ]);
      expect(texts('#(rollup) -storage\n#(rollup) grain=["a"]')).toEqual([
         ["#(rollup) -storage", '#(rollup) grain=["a"]'],
      ]);
      expect(
         routeDeclarations(
            notesOf("#(materialize) a=1\n#(materialize) b=2"),
            "materialize",
         ),
      ).toHaveLength(1);
   });
});

describe("annotation-deleted-key-reset", () => {
   const codes = (text: string, route: string) =>
      deletedKeyResets(notesOf(text), route).map((f) => [
         f.code,
         f.outcome,
         f.at?.range.start.line,
      ]);

   it("warns on a key= after a -key, naming the line of each", () => {
      expect(codes("#@ persist\n#@ -persist\n#@ persist", "@")).toEqual([
         ["annotation-deleted-key-reset", "unservable", 2],
      ]);
      expect(
         codes(
            '#(materialize) freshness.window="1h"\n#(materialize) -freshness.window\n#(materialize) freshness.window="2h"',
            "materialize",
         ),
      ).toEqual([["annotation-deleted-key-reset", "unservable", 2]]);
      expect(codes('# drill.to="a"\n# -drill.to\n# drill.to="b"', "")).toEqual([
         ["annotation-deleted-key-reset", "unservable", 2],
      ]);
      const [finding] = deletedKeyResets(
         notesOf('#(materialize) -name\n#(materialize) name="u"'),
         "materialize",
      );
      expect(finding.message).toContain("on line 2");
      expect(finding.message).toContain("on line 1");
      expect(finding.rewrite).toContain("name:=");
   });

   it("is quiet for key:=, a key never deleted, another declaration, and #(filter)", () => {
      expect(
         codes('#(materialize) -name\n#(materialize) name:="u"', "materialize"),
      ).toEqual([]);
      // A key written into a deleted group is set, as the compiler applies
      // it, in either form.
      for (const op of ["=", ":="]) {
         expect(
            codes(
               `#(materialize) freshness.window="1h"\n#(materialize) -freshness\n#(materialize) freshness.window${op}"2h"`,
               "materialize",
            ),
         ).toEqual([]);
         expect(
            codes(
               `#(materialize) -freshness.window\n#(materialize) freshness { window${op === "=" ? ":=" : op}"2h" }`,
               "materialize",
            ),
         ).toEqual([]);
      }
      expect(
         codes(
            '#(materialize) -refresh\n#(materialize) name="u"',
            "materialize",
         ),
      ).toEqual([]);
      expect(
         codes(
            '#(rollup) grain=["a"] storage="x"\n#(rollup) -storage\n#(rollup) grain=["b"] storage="y"',
            "rollup",
         ),
      ).toEqual([]);
      expect(
         codes("#(filter) -required\n#(filter) required", "filter"),
      ).toEqual([]);
   });

   it("never reads a reserved or retired route", () => {
      for (const route of ["pipeline", "test", "contract", "dbt", "ingest"]) {
         const text = `#(${route}) -dbt\n#(${route}) dbt="model.shop.orders"`;
         expect([route, codes(text, route)]).toEqual([route, []]);
      }
      // A route that is read still is.
      expect(
         codes('#(materialize) -name\n#(materialize) name="u"', "materialize"),
      ).toEqual([["annotation-deleted-key-reset", "unservable", 1]]);
   });

   it("never reads Malloy's render tags", () => {
      for (const text of [
         "# bar_chart\n# -bar_chart\n# bar_chart",
         "# bar_chart\n# -bar_chart -viz line_chart\n# viz=bar",
      ]) {
         expect([text, codes(text, "")]).toEqual([text, []]);
      }
   });
});

describe("routeGroup, on the server and in the SDK", () => {
   it("reads a group as the compiler applies it, the two alike", () => {
      for (const lines of [
         ['# drill { to="a" }'],
         ['# drill { to="a" }', "# -drill"],
         ['# drill { to="a" }', "# -drill", '# drill.to="b"'],
         ['# drill { to="a" }', "# -drill", '# drill.to:="b"'],
         ['# drill.to="a"', "# -drill.to", '# drill.to="b"'],
         ["# -drill"],
         ["# drill"],
         ["# artifact { layout=grid } dashboard.columns=4", "# -dashboard"],
         [
            '# query_metadata.a="x"',
            "# -query_metadata",
            '# query_metadata.b="y"',
         ],
      ]) {
         const { tag } = parseAnnotation(lines);
         for (const group of ["drill", "dashboard", "query_metadata"]) {
            const ours = routeGroup(tag, group);
            const sdk = sdkRouteGroup(tag, group);
            const leaves = (t: typeof ours) =>
               t === undefined
                  ? undefined
                  : [...t.entries()]
                       .filter(([k]) => t.has(k))
                       .map(([k]) => [k, t.text(k)]);
            expect([lines, group, leaves(sdk)]).toEqual([
               lines,
               group,
               leaves(ours),
            ]);
            // Each leaf as the compiler applies it, by its full path.
            for (const [key, text] of leaves(ours) ?? []) {
               expect(tag.text(group, key as string)).toBe(text);
            }
         }
      }
   });
});
