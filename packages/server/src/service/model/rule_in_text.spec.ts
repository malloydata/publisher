// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { testFileURL } from "../../test_helpers/test_file_url";
import { nearMissLogMessages } from "../compile/compile_source";
import { modelAnnotationFindings } from "./model_annotation_findings";
import {
   ANNOTATION_RULE_IN_TEXT_CODE,
   ruleInTextFindings,
} from "./rule_in_text";

const routes = (text: string) =>
   ruleInTextFindings([{ text }]).map((f) => f.route);

describe("an access rule inside another annotation's text", () => {
   const working: [string, string[]][] = [
      ["#(doc) Orders. #(authorize) false", ["authorize"]],
      ["#(doc) Orders #(authorize) 'eu' in $REGIONS", ["authorize"]],
      ["#(doc) Orders. #(access_filter) region = $REGION", ["access_filter"]],
      ['#(doc) Email. #(classification) "pii"', ["classification"]],
      ['#(doc) Orders. #(carries) ["none"]', ["carries"]],
      ["#(doc) Role. #(secure)", ["secure"]],
      ['# label="Role" #(secure)', ["secure"]],
      ["##(markdown) Notes. ##(authorize) false", ["authorize"]],
      ["#(acme/note) Orders. #(authorize) false", ["authorize"]],
      [
         "#(doc) Orders. #(authorize) false #(access_filter) region = $REGION",
         ["authorize", "access_filter"],
      ],
      ["#|(doc) Orders.\n#(authorize) false\n|#", ["authorize"]],
      ["#|(doc) Orders.\r\n  #(secure)\r\n|#", ["secure"]],
   ];
   for (const [text, expected] of working) {
      it(`warns on ${JSON.stringify(text)}`, () => {
         expect(routes(text)).toEqual(expected);
      });
   }

   const mentions = [
      "#(authorize) false",
      "  #(secure)",
      "#(doc) See the #(authorize) tag",
      "#(doc) Use #(authorize) for this",
      "#(doc) #(authorize) false closes it",
      "#(doc) Rows are kept by #(access_filter) in this source",
      "#(doc) Set by the host through #(secure)",
      "#(doc) One row per record, without #(secure) given values. More.",
      "#(doc) Closed with `#(authorize) false`",
      '#(doc) Write "#(authorize) false" to close it.',
      "#(doc) Orders. #(authorize) region",
      "#(doc) Email. #(classification) pii",
      "#(doc) Email.#(secure)",
      "#(doc) Orders. #(private)",
      "#|(doc) Close it:\n```malloy\n#(authorize) false\nsource: s is t\n```\n|#",
   ];
   for (const text of mentions) {
      it(`leaves ${JSON.stringify(text)} alone`, () => {
         expect(routes(text)).toEqual([]);
      });
   }

   it("says where the rule goes and how to name one, and nothing of a later release", () => {
      const [found] = ruleInTextFindings([
         { text: "#(doc) Orders. #(authorize) false" },
      ]);
      expect(found).toMatchObject({
         code: ANNOTATION_RULE_IN_TEXT_CODE,
         outcome: "unservable",
         message:
            "`#(authorize) false` is written inside another annotation, where it is part of the text and is not read",
         rewrite:
            "put it on a line of its own above the source, or in backticks if the text only names it",
      });
      expect(found.message).not.toContain("0.31.0");
   });
});

describe("in a model", () => {
   const duckdb = new DuckDBConnection("duckdb");
   afterAll(() => duckdb.close());
   const url = testFileURL("m.malloy");
   const compiled = async (text: string) => {
      const model = await new Runtime({
         urlReader: new InMemoryURLReader(new Map([[url, text]])),
         connections: new FixedConnectionMap(
            new Map([["duckdb", duckdb]]),
            "duckdb",
         ),
      })
         .loadModel(new URL(url))
         .getModel();
      return model._modelDef;
   };
   const findings = async (text: string) =>
      modelAnnotationFindings(await compiled(text)).map((f) => [
         f.code,
         f.route,
         f.at?.range.start.line,
      ]);
   const RAW = 'source: raw is duckdb.sql("SELECT 1 AS a")\n';
   const IN_TEXT = ANNOTATION_RULE_IN_TEXT_CODE;

   it("warns on a source, a field, a given and a run:, at the rule's line", async () => {
      expect(
         await findings(
            `##! experimental { givens }\n#(doc) Role. #(secure)\ngiven: ROLE :: string is 'x'\n${RAW}#|(doc) Orders.\n#(authorize) false\n|#\nsource: s is raw extend {\n  #(doc) A. #(classification) "pii"\n  dimension: b is a\n}\nrun: s -> {\n  # label="b" #(secure)\n  group_by: b\n}\n`,
         ),
      ).toEqual([
         [IN_TEXT, "secure", 1],
         [IN_TEXT, "authorize", 5],
         [IN_TEXT, "classification", 8],
         [IN_TEXT, "secure", 12],
      ]);
   });

   it("reports a declaration a run: reuses once", async () => {
      expect(
         await findings(
            `${RAW}#|(doc) Orders.\n#(authorize) false\n|#\nquery: q is raw -> { group_by: a }\nrun: q\n`,
         ),
      ).toEqual([[IN_TEXT, "authorize", 2]]);
   });

   it("warns in compile_model too", async () => {
      const messages = nearMissLogMessages(
         await compiled(
            `${RAW}#(doc) Orders. #(authorize) false\nsource: s is raw\n`,
         ),
      );
      expect(messages).toMatchObject([{ code: IN_TEXT, severity: "warn" }]);
   });

   it("leaves a note the load refuses to that refusal", async () => {
      const found = await findings(
         `${RAW}#(materialize) name="t" #(authorize) false\nsource: s is raw -> { group_by: a }\n`,
      );
      expect(found.map(([code]) => code)).toEqual(["materialize-bad-value"]);
   });
});
