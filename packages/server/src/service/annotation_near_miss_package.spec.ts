// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The near-miss scan over real packages: what a load reports in
 * `Package.warnings`, that it never refuses a publish (but a misspelled
 * materialization route fails the load), that a shared import is
 * reported once, and that the findings metric counts it.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { resetMaterializationTelemetryForTesting } from "../materialization_metrics";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../test_helpers/metrics_harness";
import { withSettings } from "../test_helpers/settings_env";
import { writePackageFiles } from "../test_helpers/temp_package";
import {
   ANNOTATION_MALFORMED_ROUTE_CODE,
   ANNOTATION_NEAR_MISS_CODE,
} from "./annotation_near_miss";
import { Environment } from "./environment";
import { parsePackageName } from "./identity";
import type { Package } from "./package";
import { formatPublishRejections } from "./publish_checks";
import { MATERIALIZATION_NEAR_MISS_CODE } from "./annotation_reader";
import { BadRequestError } from "../errors";
import { ANNOTATION_OLD_KEY_FORM_CODE } from "./old_key_forms";

let rootDir: string;
let envPath: string;
let harness: MetricsHarness;

beforeEach(async () => {
   rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-near-miss-"));
   envPath = path.join(rootDir, "env");
   await fs.mkdir(envPath, { recursive: true });
   harness = await startMetricsHarness();
   resetMaterializationTelemetryForTesting();
});

afterEach(async () => {
   resetMaterializationTelemetryForTesting();
   await harness.shutdown();
   await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
});

async function loadPackage(files: Record<string, string>): Promise<Package> {
   writePackageFiles(
      path.join(envPath, "pkg"),
      { ...files, "rows.csv": "a\n1\n" },
      { manifest: { name: "pkg", description: "fixture" } },
   );
   const env = await Environment.create("testEnv", envPath, []);
   await env.addPackage("pkg");
   return env.getPackage(parsePackageName("pkg"), false);
}

function coded(pkg: Package, code: string) {
   return (pkg.getPackageMetadata().warnings ?? []).filter(
      (w) => w.code === code,
   );
}

const BASE = `##! experimental { persistence }
source: raw is duckdb.sql("""SELECT 1 AS amount, 'A' AS category""")
`;

describe("near misses on a loaded package", () => {
   it(
      "warns on an annotation reaching for a Publisher route, names where, and counts it",
      async () => {
         const pkg = await loadPackage({
            "model.malloy": `${BASE}
source: orders is raw extend {
  #(clasification) "phi.x"
  dimension: cat is category
}
`,
         });
         const warnings = coded(pkg, ANNOTATION_NEAR_MISS_CODE);
         expect(warnings.map((w) => [w.subject, w.severity])).toEqual([
            ["orders.cat", "warn"],
         ]);
         expect(warnings[0]?.model).toBe("model.malloy");
         expect(warnings[0]?.message).toContain(
            "did you mean `#(classification)`?",
         );
         expect(warnings[0]?.message).toStartWith("line 5: ");
         // A warning, never a refusal.
         expect(formatPublishRejections(pkg)).toBeFalsy();
         expect(
            await harness.collectCounter(
               "publisher_annotation_findings_total",
               {
                  code: ANNOTATION_NEAR_MISS_CODE,
               },
            ),
         ).toBe(1);
      },
      { timeout: 30000 },
   );

   it(
      "fails the load on a bare tag named for an owned route, with the #(route) rewrite",
      async () => {
         let error: unknown;
         try {
            await loadPackage({
               "model.malloy": `${BASE}
source: orders is raw extend {
  # doc The category
  dimension: cat is category
}
`,
            });
         } catch (e) {
            error = e;
         }
         expect(error).toBeInstanceOf(BadRequestError);
         const message = (error as Error).message;
         expect(message).toContain("write `#(doc) The category`");
         expect(message).toContain("model.malloy line 5: ");
         expect(message).toContain("[doc-invalid]");
      },
      { timeout: 30000 },
   );

   it(
      "fails the load on a misspelled materialization directive, naming where",
      async () => {
         let error: unknown;
         try {
            await loadPackage({
               "model.malloy": `${BASE}
#@persist name="daily"
source: daily is raw -> { group_by: category; aggregate: total is amount.sum() }
`,
            });
         } catch (e) {
            error = e;
         }
         expect(error).toBeInstanceOf(BadRequestError);
         const message = (error as Error).message;
         expect(message).toContain("model.malloy line 4: ");
         expect(message).toContain("did you mean `#@ persist`?");
         expect(message).toContain(`[${MATERIALIZATION_NEAR_MISS_CODE}]`);
      },
      { timeout: 30000 },
   );

   it(
      "fails the load on a note where its route does not attach, and on an owned tag that does not parse",
      async () => {
         let error: unknown;
         try {
            await loadPackage({
               "model.malloy": `${BASE}
#(secure)
source: orders is raw extend {
  #(dbmeta) description="unclosed
  dimension: cat is category
}
`,
            });
         } catch (e) {
            error = e;
         }
         expect(error).toBeInstanceOf(BadRequestError);
         const message = (error as Error).message;
         expect(message).toContain(
            "model.malloy line 4: `#(secure)` is misplaced: it is on a source",
         );
         expect(message).toContain("[secure-invalid]");
         expect(message).toContain("[dbmeta-unparseable]");
      },
      { timeout: 30000 },
   );

   it(
      "fails the load on an old key form, with its rewrite and line",
      async () => {
         let error: unknown;
         try {
            await loadPackage({
               "model.malloy": `${BASE}
source: orders is raw extend {
  dimension: cat is category
  # colspan="6"
  view: by_cat is { group_by: cat }
}
`,
            });
         } catch (e) {
            error = e;
         }
         expect(error).toBeInstanceOf(BadRequestError);
         const message = (error as Error).message;
         expect(message).toContain(
            'model.malloy line 6: `colspan="6"` is an old key form, which no longer loads; write `colspan=6`.',
         );
         expect(message).toContain(`[${ANNOTATION_OLD_KEY_FORM_CODE}]`);
      },
      { timeout: 30000 },
   );

   it(
      "loads the unquoted report, given and drill forms, and a break that means off",
      async () => {
         const pkg = await loadPackage({
            "model.malloy": `${BASE}
source: orders is raw extend {
  # drill { to=self given=CATEGORY }
  dimension: cat is category
  # break=@false
  view: by_cat is { group_by: cat }
  # break=false
  view: by_cat2 is { group_by: cat }
}
`,
         });
         expect(coded(pkg, ANNOTATION_OLD_KEY_FORM_CODE)).toEqual([]);
      },
      { timeout: 30000 },
   );

   it(
      "places a notebook cell's finding at its line in the file",
      async () => {
         let error: unknown;
         try {
            await loadPackage({
               "model.malloy": BASE,
               "book.malloynb": `>>>markdown
# Orders
>>>malloy
import "model.malloy"
>>>malloy
#(secure)
source: orders is raw
`,
            });
         } catch (e) {
            error = e;
         }
         expect(error).toBeInstanceOf(BadRequestError);
         const message = (error as Error).message;
         expect(message).toContain(
            "book.malloynb line 6: `#(secure)` is misplaced: it is on a source",
         );
      },
      { timeout: 30000 },
   );

   it(
      "reads no annotation in a notebook's markdown prose",
      async () => {
         const pkg = await loadPackage({
            "model.malloy": BASE,
            "book.malloynb": `>>>markdown
# Test 4: #(index) + #(filter) Semantic Search Widgets

| Field | Has #(index)? |
| --- | --- |

A given marked #(secure) is never sent back to a caller, and #(dbmeta) description="unclosed is prose.
>>>malloy
import "model.malloy"
`,
         });
         const codes = (pkg.getPackageMetadata().warnings ?? [])
            .map((w) => w.code)
            .filter(
               (c) =>
                  c?.startsWith("annotation-") ||
                  c?.endsWith("-invalid") ||
                  c?.endsWith("-unparseable"),
            );
         expect(codes).toEqual([]);
      },
      { timeout: 30000 },
   );

   it(
      "warns on a prefix Malloy cannot route",
      async () => {
         const pkg = await loadPackage({
            "model.malloy": `${BASE}
source: orders is raw extend {
  #percent
  dimension: share is amount / 100
}
`,
         });
         const [warning] = coded(pkg, ANNOTATION_MALFORMED_ROUTE_CODE);
         expect(warning).toMatchObject({
            severity: "warn",
            subject: "orders.share",
         });
         expect(warning?.message).toContain("`# …`");
      },
      { timeout: 30000 },
   );

   it(
      "reads a glued #(secure) as secure on every path, and only warns",
      async () => {
         const givens = `##! experimental.givens
#(secure)x
given: TENANT :: string
`;
         const pkg = await loadPackage({
            "model.malloy": `${givens}${BASE.replace("##! experimental { persistence }\n", "")}`,
            "report.malloy": `##! experimental.givens
## artifact { layout="linear" tiles=["by_tenant"] }
#(secure)x
given: TENANT :: string
source: r is duckdb.sql("""SELECT 'a' AS t""") extend { where: t = $TENANT }
query: by_tenant is r -> { aggregate: n is count() }
`,
         });
         // The package-wide summary is an inline field, off by default.
         expect(
            withSettings(
               { env: { PUBLISHER_PACKAGE_INLINE_FIELDS: "on" } },
               () => pkg.getPackageMetadata().secureGivens,
            ),
         ).toEqual([
            {
               name: "TENANT",
               type: "string",
               modelPaths: ["model.malloy", "report.malloy"],
            },
         ]);
         const report = await pkg.getReport("report.malloy");
         expect(report?.givens?.find((g) => g.name === "TENANT")?.secure).toBe(
            true,
         );
         expect(
            coded(pkg, ANNOTATION_NEAR_MISS_CODE).map((w) => [
               w.model,
               w.severity,
               w.subject,
            ]),
         ).toEqual([
            ["model.malloy", "warn", "TENANT"],
            ["report.malloy", "warn", "TENANT"],
         ]);
         expect(formatPublishRejections(pkg)).toBeFalsy();
      },
      { timeout: 30000 },
   );

   it(
      "reports a near miss in a shared import once, against the file that wrote it",
      async () => {
         const pkg = await loadPackage({
            "base.malloy": `${BASE}
#(Doc) the raw rows
source: base is raw
`,
            "a.malloy": `import "base.malloy"\nsource: a is base\n`,
            "b.malloy": `import "base.malloy"\nsource: b is base\n`,
         });
         expect(
            coded(pkg, ANNOTATION_NEAR_MISS_CODE).map((w) => [
               w.model,
               w.subject,
            ]),
         ).toEqual([["base.malloy", "base"]]);
      },
      { timeout: 30000 },
   );

   it(
      "reports nothing for a package whose annotations are all read",
      async () => {
         const pkg = await loadPackage({
            "model.malloy": `${BASE}
#(doc) Daily totals
#(materialize) name="daily"
source: daily is raw -> { group_by: category; aggregate: total is amount.sum() }

source: orders is raw extend {
  # percent
  dimension: share is amount / 100
  #(classification) "none"
  dimension: cat is category
}
`,
         });
         expect(
            (pkg.getPackageMetadata().warnings ?? []).filter((w) =>
               /^annotation-/.test(w.code ?? ""),
            ),
         ).toEqual([]);
      },
      { timeout: 30000 },
   );
});
