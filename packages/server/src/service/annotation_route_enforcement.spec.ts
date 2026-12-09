// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The registry's enforcement modes (`PUBLISHER_ROUTES`): a route deprecated
 * as a whole (`replacedBy`) gets one finding per note, and a route whose
 * `enforcement` is `"warn"` reports what it would fail the load on as a
 * warning, so a package that loads today still loads.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { annotationNearMisses, authoredNotes } from "./annotation_near_miss";
import {
   deprecatedRouteCode,
   deprecatedRouteCodes,
   enforced,
} from "./annotation_placement";
import { findingSeverity, PUBLISHER_ROUTES } from "./annotation_reader";
import { testFileURL } from "../test_helpers/test_file_url";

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

const RAW = `source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")`;

describe("enforcement", () => {
   it("makes a malformed finding on a warn route a warning, and leaves the others alone", () => {
      const out = enforced([
         {
            route: "agent-hidden",
            outcome: "malformed",
            code: "x",
            message: "m",
         },
         { route: "secure", outcome: "malformed", code: "y", message: "m" },
      ]);
      expect(out.map(findingSeverity)).toEqual(["warn", "error"]);
      expect(PUBLISHER_ROUTES["agent-hidden"]?.enforcement).toBe("warn");
   });
});

describe("#(agent-hidden), deprecated", () => {
   it("warns on a source's mark, and fails nothing", async () => {
      const out = await findings(`#(agent-hidden)\n${RAW}\n`);
      expect(out).toEqual([
         expect.objectContaining({
            code: "deprecated-agent-hidden",
            severity: "warn",
            subject: "raw",
         }),
      ]);
   });

   it("names curation only where 404 by name is acceptable, never as equivalent", async () => {
      const [finding] = await findings(`#(agent-hidden)\n${RAW}\n`);
      expect(finding?.rewrite).toContain("index.malloy");
      expect(finding?.rewrite).toContain("404");
      expect(finding?.rewrite).toContain("not the same");
      expect(finding?.rewrite).toContain("keep `#(agent-hidden)` for now");
   });

   it("warns on a model file's mark", async () => {
      expect(
         (await findings(`##(agent-hidden)\n${RAW}\n`)).map((f) => [
            f.code,
            f.severity,
         ]),
      ).toEqual([["deprecated-agent-hidden", "warn"]]);
   });

   it.each(["#[agent-hidden]", "# agent-hidden", "#( agent-hidden )"])(
      "warns once on %s, a spelling the reader hides on",
      async (mark) => {
         expect(
            (await findings(`${mark}\n${RAW}\n`)).map((f) => [
               f.code,
               f.severity,
            ]),
         ).toEqual([["deprecated-agent-hidden", "warn"]]);
      },
   );

   it("warns on a field's mark too, never failing the load", async () => {
      const out = await findings(
         `${RAW} extend {\n  #(agent-hidden)\n  dimension: c is a\n}\n`,
      );
      expect(out.map((f) => [f.code, f.severity])).toEqual([
         ["deprecated-agent-hidden", "warn"],
      ]);
   });
});

describe("##(filters), deprecated", () => {
   it("is spelled by its enforcement: deprecated- while it warns", () => {
      expect(PUBLISHER_ROUTES.filters?.enforcement).toBe("warn");
      expect(deprecatedRouteCode("filters")).toBe("deprecated-filters");
      expect(deprecatedRouteCodes()).toEqual([
         "deprecated-agent-hidden",
         "deprecated-filters",
      ]);
   });

   it("warns with the given: rewrite", async () => {
      const out = await findings(`##(filters) ["raw.a"]\n${RAW}\n`);
      expect(out).toEqual([
         expect.objectContaining({
            code: "deprecated-filters",
            severity: "warn",
         }),
      ]);
      expect(out[0]?.rewrite).toContain("given:");
   });

   it("warns on a glued payload too", async () => {
      const out = await findings(`##(filters)["raw.a"]\n${RAW}\n`);
      expect(out.map((f) => [f.code, f.severity])).toEqual([
         ["deprecated-filters", "warn"],
      ]);
   });

   it("is never suggested for a near miss", async () => {
      const out = await findings(`#(filtres) x\n${RAW}\n`);
      expect(out.map((f) => f.code)).not.toContain("deprecated-filters");
   });
});
