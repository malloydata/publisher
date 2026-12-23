// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#(doc)` is the one description (0.30.0, D2). Each older description form
 * names the exact `#(doc)` line to write. A given's `#(description="…")`,
 * `#(description) …` and `# description=` are in use, so they warn
 * (`description-deprecated`) and are still read when there is no `#(doc)`,
 * until 0.31.0 fails the load on them; `#(markdown)` on a source, a query or
 * a given fails the load now.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { annotationNearMisses, authoredNotes } from "./annotation_near_miss";
import { findingSeverity } from "../core/annotations/annotation_reader";
import { readGivenControlSpec } from "../governance/given";
import { testFileURL } from "../../test_helpers/test_file_url";

const duckdb = new DuckDBConnection("duckdb");
afterAll(async () => {
   await duckdb.close();
});

async function findings(text: string) {
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(
         new Map([[testFileURL("m.malloy"), text]]),
      ),
      connections: new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
   const modelDef = (
      await runtime.loadModel(new URL(testFileURL("m.malloy"))).getModel()
   )._modelDef;
   return annotationNearMisses(authoredNotes(modelDef)).map((f) => ({
      code: f.code,
      severity: findingSeverity(f),
      subject: f.subject,
      rewrite: f.rewrite,
   }));
}

const GIVENS = `##! experimental.givens\n`;
const RAW = `source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")`;
const given = (notes: string) =>
   `${GIVENS}given:\n${notes}\n  REGION :: string is 'x'\n${RAW}\n`;

describe("a given's helper text is its #(doc)", () => {
   it("loads a given described with #(doc), with no finding", async () => {
      expect(await findings(given("  #(doc) Region to focus on"))).toEqual([]);
   });

   it("reads #(doc) as the given's helper text", () => {
      expect(
         readGivenControlSpec([
            `#(doc) Region to focus on\n`,
            `# label="Region"\n`,
         ]),
      ).toEqual({ description: "Region to focus on", label: "Region" });
   });

   it("reads a #|(doc) block as the helper text, its lines kept", () => {
      expect(
         readGivenControlSpec([
            `#|(doc)\nRegion to focus on.\nLeave empty for all.\n`,
         ]),
      ).toEqual({ description: "Region to focus on.\nLeave empty for all." });
   });

   it("still reads # description=, #(description=…) and #(description) … when there is no #(doc)", () => {
      expect(readGivenControlSpec([`# description="Region"\n`])).toEqual({
         description: "Region",
      });
      expect(
         readGivenControlSpec([`#(description="Region to focus on")\n`]),
      ).toEqual({ description: "Region to focus on" });
      expect(
         readGivenControlSpec([`#(description) Region to focus on\n`]),
      ).toEqual({ description: "Region to focus on" });
   });

   it("prefers #(doc) over a deprecated spelling", () => {
      expect(
         readGivenControlSpec([
            `#(description="Old")\n`,
            `#(doc) Region to focus on\n`,
         ]),
      ).toEqual({ description: "Region to focus on" });
   });
});

describe("deprecated description forms on a given warn with the #(doc) rewrite", () => {
   it.each([
      [
         '#(description="…") with a value of several words',
         `  #(description="Region to focus on")`,
         "write `#(doc) Region to focus on` in its place",
      ],
      [
         '#(description="…") with a one-word value',
         `  #(description="Region")`,
         "write `#(doc) Region` in its place",
      ],
      [
         "#(description) followed by text",
         `  #(description) Region to focus on`,
         "write `#(doc) Region to focus on` in its place",
      ],
      [
         "# description= alone",
         `  # description="Region to focus on"`,
         "write `#(doc) Region to focus on` in its place",
      ],
      [
         "# description= beside other control keys",
         `  # label="Region" description="Region to focus on"`,
         "remove `description=` from the tag, and write `#(doc) Region to focus on` on its own line above the given",
      ],
   ])("%s", async (_name, notes, rewrite) => {
      expect(await findings(given(notes))).toEqual([
         {
            code: "description-deprecated",
            severity: "warn",
            subject: "REGION",
            rewrite,
         },
      ]);
   });

   it("warns on # description= whose value reads the environment, which is never parsed", async () => {
      expect(await findings(given(`  # description="@env.HELP"`))).toEqual([
         {
            code: "description-deprecated",
            severity: "warn",
            subject: "REGION",
            rewrite:
               "remove `description=`, and write `#(doc) <the helper text>` on its own line above the given",
         },
      ]);
   });

   it.each([
      [`  # description=""`, "remove the line"],
      [
         `  # label="Region" description=""`,
         "remove `description=` from the tag",
      ],
   ])("tells an empty %s to drop it", async (notes, rewrite) => {
      expect(await findings(given(notes))).toEqual([
         {
            code: "description-deprecated",
            severity: "warn",
            subject: "REGION",
            rewrite,
         },
      ]);
   });

   it("leaves # description= on a field alone: it is the renderer's tag there", async () => {
      expect(
         await findings(
            `${RAW} extend {\n  # description="tooltip"\n  dimension: c is a\n}\n`,
         ),
      ).toEqual([]);
   });
});

describe("#(markdown) is report prose on the model only", () => {
   it("loads a model-level ##(markdown) note and a ##|(markdown) block", async () => {
      expect(
         await findings(
            `##(markdown) Some prose\n##|(markdown) intro\nHello.\n|##\n${RAW}\n`,
         ),
      ).toEqual([]);
   });

   // It attached to a source, a query and a given until 0.30.0; a view and a
   // field it never did, and those keep the route's older code.
   it.each([
      [
         "on a source",
         `#(markdown) Rows from the raw table\n${RAW}\n`,
         "raw",
         "write `#(doc) Rows from the raw table`: `#(doc)` is the one description of what it sits on",
      ],
      [
         "on a query",
         `${RAW}\n#(markdown) Every row\nquery: q is raw -> { select: a }\n`,
         "q",
         "write `#(doc) Every row`: `#(doc)` is the one description of what it sits on",
      ],
      [
         "on a given",
         given(`  #(markdown) Region to focus on`),
         "REGION",
         "write `#(doc) Region to focus on`: `#(doc)` is the one description of what it sits on",
      ],
      [
         "as a block on a source",
         `#|(markdown)\nRows from the raw table\n|#\n${RAW}\n`,
         "raw",
         "write `#|(doc)` in place of `#|(markdown)`, its body kept: `#(doc)` is the one description of what it sits on",
      ],
      [
         "on a view",
         `${RAW} extend {\n  #(markdown) By a\n  view: v is { group_by: a }\n}\n`,
         "raw.v",
         "write `#(doc) By a`: `#(doc)` is the one description of what it sits on",
      ],
      [
         "on a dimension",
         `${RAW} extend {\n  #(markdown) The a column\n  dimension: c is a\n}\n`,
         "raw.c",
         "write `#(doc) The a column`: `#(doc)` is the one description of what it sits on",
      ],
   ])("fails %s", async (name, text, subject, rewrite) => {
      const code = ["on a view", "on a dimension"].includes(name)
         ? "markdown-invalid"
         : "markdown-misplaced";
      expect(await findings(text)).toEqual([
         { code, severity: "error", subject, rewrite },
      ]);
   });
});
