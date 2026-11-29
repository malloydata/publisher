// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A BigQuery table path, placed: its projects, its dataset and its name, as
 * Malloy writes it, a domain-scoped project ID (`example.com:proj`) included.
 */

import { describe, expect, it } from "bun:test";
import { bqPathSegments, placeTable, sqlProjects } from "./bigquery";

describe("a BigQuery table path, placed", () => {
   it("places a domain-scoped project ID as one project", () => {
      expect(placeTable("`example.com:proj`.ds.t", ["x"])).toEqual({
         projects: ["example.com:proj"],
         dataset: "example.com:proj.ds",
         datasetName: "ds",
         name: "t",
      });
      expect(bqPathSegments("example.com:proj.ds")).toEqual([
         "example.com:proj",
         "ds",
      ]);
   });

   it("places the paths it placed before", () => {
      expect(placeTable("`p-1`.ds.t", ["x"])?.projects).toEqual(["p-1"]);
      expect(placeTable("`p-1.ds.t`", ["x"])?.dataset).toBe("p-1.ds");
      expect(placeTable("ds.t", ["x", "y"])).toEqual({
         projects: ["x", "y"],
         dataset: "ds",
         datasetName: "ds",
         name: "t",
      });
   });

   it("places no path it cannot read", () => {
      expect(placeTable("t", ["x"])).toBeUndefined();
      expect(placeTable("a.b.c.d", ["x"])).toBeUndefined();
      expect(placeTable("ds.events_*", ["x"])).toBeUndefined();
      // A colon is a project's alone, and a project is only first of three.
      expect(placeTable("example.com:proj.t", ["x"])).toBeUndefined();
      expect(placeTable("p.ds.t:x", ["x"])).toBeUndefined();
   });

   it("names a domain-scoped project SQL reads", () => {
      expect(sqlProjects("SELECT * FROM `example.com:my-proj`.ds.t")).toEqual([
         "example.com:my-proj",
      ]);
   });
});
