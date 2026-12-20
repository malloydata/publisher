// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which `# colspan` and `# subtitle` findings the load and a package-scope
 * compile report.
 *
 * The renderer validates each view on its own and calls a top-level tile tag
 * unknown. A grid report reads `# colspan` off the view each tile names, so on
 * a grid tile it is not a finding, wherever the view is defined; a linear
 * report is one column and reads no width. Any report reads `# subtitle`, so
 * on a tile of either layout it is not a finding. On a view no report names
 * neither is read, and both are findings.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { Environment } from "./environment";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { parsePackageName } from "../core/identity";

const UNKNOWN_COLSPAN = "Unknown render tag 'colspan' on field 'root'";
const UNKNOWN_SUBTITLE = "Unknown render tag 'subtitle' on field 'root'";

const FLIGHTS = `source: flights is duckdb.sql("SELECT 'AA' AS carrier, 'SFO' AS origin, 'JFK' AS dest") extend {
  measure: flight_count is count()
  # bar_chart
  view: by_origin is { group_by: origin; aggregate: flight_count }
  # colspan=2
  view: by_carrier is { group_by: carrier; aggregate: flight_count }
  # colspan=2
  view: by_dest is { group_by: dest; aggregate: flight_count }
  # colspan=2
  view: unused is { group_by: dest; aggregate: flight_count }
  # subtitle="Flights by destination"
  view: dest_subtitled is { group_by: dest; aggregate: flight_count }
  # subtitle="Nothing names this"
  view: unused_subtitled is { group_by: dest; aggregate: flight_count }
}
`;

// The shape the report builder saves: the grid width beside the artifact tag,
// and a tile's width on a view in an extension of the imported source.
const GRID_REPORT = `## artifact { layout="grid" title="Flights" tiles=["flights -> by_carrier", "flights_tiles -> by_origin_tile", "top_origins"] } dashboard { columns=3 }
import { flights } from 'flights.malloy'

source: flights_tiles is flights extend {
  # colspan=1
  view: by_origin_tile is by_origin
  # colspan=2
  view: helper is by_origin
}

# colspan=2
query: top_origins is flights -> by_origin
`;

// A linear report is one column, so a width on its tile does nothing; a
// subtitle on its tile shows.
const LINEAR_REPORT = `## artifact { layout="linear" title="Notes" tiles=["flights -> by_dest", "flights -> dest_subtitled"] }
import { flights } from 'flights.malloy'
`;

describe("render-tag findings for a tile's layout tags", () => {
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(
         path.join(os.tmpdir(), "publisher-tilelayout-"),
      );
      const envPath = path.join(rootDir, "env");
      const dir = path.join(envPath, "pkg");
      writePackageFiles(
         dir,
         {
            "flights.malloy": FLIGHTS,
            "grid.malloy": GRID_REPORT,
            "notes.malloy": LINEAR_REPORT,
         },
         { manifest: { name: "pkg", description: "fixture" } },
      );
      env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   // `model: subject` for every unknown-colspan finding, sorted. A view is
   // checked in every file that has its source in scope, so one tag can be
   // reported from more than one file.
   const subjects = (
      message: string,
      warnings:
         | readonly { model?: string; subject?: string; message?: string }[]
         | undefined,
   ): string[] =>
      (warnings ?? [])
         .filter((w) => w.message === message)
         .map((w) => `${w.model}: ${w.subject}`)
         .sort();

   // Absent: `by_carrier`, a grid tile defined in the imported file, in every
   // file that sees it, `flights_tiles -> by_carrier` (the copy the extension
   // inherits) included; `flights_tiles -> by_origin_tile`, a grid tile
   // defined in the report; and `top_origins`, a query tile.
   const EXPECTED = [
      // A tile of a linear report only, which is one column.
      "flights.malloy: flights -> by_dest",
      // No report names it.
      "flights.malloy: flights -> unused",
      "grid.malloy: flights -> by_dest",
      "grid.malloy: flights -> unused",
      "grid.malloy: flights_tiles -> by_dest",
      // In the grid report's own file, but not one of its tiles.
      "grid.malloy: flights_tiles -> helper",
      "grid.malloy: flights_tiles -> unused",
      "notes.malloy: flights -> by_dest",
      "notes.malloy: flights -> unused",
   ];

   // Absent: `dest_subtitled`, a tile of the linear report, in every file that
   // sees it.
   const EXPECTED_SUBTITLE = [
      "flights.malloy: flights -> unused_subtitled",
      "grid.malloy: flights -> unused_subtitled",
      "grid.malloy: flights_tiles -> unused_subtitled",
      "notes.malloy: flights -> unused_subtitled",
   ];

   it("drops it on a grid tile and keeps it everywhere else, at load", async () => {
      const pkg = await env.getPackage(parsePackageName("pkg"), false);
      expect(
         subjects(UNKNOWN_COLSPAN, pkg.getPackageMetadata().warnings),
      ).toEqual(EXPECTED);
   });

   it("drops a subtitle on a linear report's tile and keeps it on a view no report names, at load", async () => {
      const pkg = await env.getPackage(parsePackageName("pkg"), false);
      expect(
         subjects(UNKNOWN_SUBTITLE, pkg.getPackageMetadata().warnings),
      ).toEqual(EXPECTED_SUBTITLE);
   });

   it("reports the same at package-scope compile", async () => {
      const { problems } = await env.compileSource(
         "pkg",
         "grid.malloy",
         undefined,
         false,
         undefined,
         "package",
      );
      // A compile problem leads its message with the subject.
      const found = (message: string) =>
         problems
            .filter((p) => p.message.endsWith(`: ${message}`))
            .map(
               (p) =>
                  `${(p as { model?: string }).model}: ${p.message.slice(0, -`: ${message}`.length)}`,
            )
            .sort();
      expect(found(UNKNOWN_COLSPAN)).toEqual(EXPECTED);
      expect(found(UNKNOWN_SUBTITLE)).toEqual(EXPECTED_SUBTITLE);
   });
});
