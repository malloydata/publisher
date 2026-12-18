// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A query source's build reads the joins of the source its query reads
 * from, whether that input is named (`s2 is trips_j -> { … }`) or written in
 * place (`s2 is trips extend { join_one: s1 … } -> { … }`): a stored side
 * either joins is re-rooted on its table (`joinedStored`), the build depends
 * on it, and the build SQL reads its table rather than recomputing it. Until
 * this, an input written in place was not read for joins, so its stored
 * sides were recomputed from their origins and left out of the edges.
 */

import { describe, expect, it } from "bun:test";
import { Manifest } from "@malloydata/malloy";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import {
   sourcesIn,
   targetsIn,
} from "../../../test_helpers/materialization_test_fixtures";
import { generatedPlans } from "../../../test_helpers/materialize_spec_models";
import {
   buildSQLOf,
   compilerBuildId,
   computeSourceEntityId,
} from "./addressing";

const packages = planPackages();

const HEADER = "##! experimental.persistence";

const RAW = `source: trips_raw is duckdb.sql("""
  select * from (values (1, 's1', 10), (2, 's2', 20), (3, 's1', 5)) as t(id, station_id, minutes)
""")
source: stations_raw is duckdb.sql("""
  select * from (values ('s1', 'Uptown Station'), ('s2', 'Downtown Station')) as t(station_id, station_name)
""")`;

const S1 = `#(materialize)
source: s1 is stations_raw -> { group_by: station_id, station_name }`;

const IN_PLACE = `#(materialize)
source: s2 is trips_raw extend {
  join_one: s1 on station_id = s1.station_id
} -> { group_by: s1.station_name; aggregate: n is count() }`;

const NAMED = `source: trips_j is trips_raw extend {
  join_one: s1 on station_id = s1.station_id
}

#(materialize)
source: s2 is trips_j -> { group_by: s1.station_name; aggregate: n is count() }`;

/** An input written in place over a named source: its joins and the named one's. */
const IN_PLACE_OVER_NAMED = `source: trips_j is trips_raw extend {
  join_one: s1 on station_id = s1.station_id
}

#(materialize)
source: s2 is trips_j extend {
  join_one: s1b is s1 on station_id = s1b.station_id
} -> { group_by: s1.station_name, b is s1b.station_name; aggregate: n is count() }`;

async function planned(files: Record<string, string>) {
   const { c } = await packages.plan(files);
   const plan = (name: string) =>
      generatedPlans(c).find((p) => p.sourceName === name)!;
   const dependsOn = (name: string) =>
      c.builds.flatMap((b) => b.dependsOn[plan(name).sourceID] ?? []);
   /** `s2`'s build SQL with `s1`'s table in the build manifest. */
   const s2SQL = () => {
      const s1 = plan("s1");
      const source = sourcesIn(c)[s1.sourceID];
      const target = targetsIn(c)?.[s1.sourceID];
      const manifest = new Manifest();
      manifest.update(compilerBuildId(source, target), { tableName: "s1_tbl" });
      manifest.update(
         computeSourceEntityId(source, c.connectionDigests, target),
         { tableName: "s1_tbl" },
      );
      const s2 = plan("s2");
      return buildSQLOf(
         sourcesIn(c)[s2.sourceID],
         manifest.buildManifest,
         targetsIn(c)?.[s2.sourceID],
      );
   };
   const address = (name: string) => {
      const p = plan(name);
      return computeSourceEntityId(
         sourcesIn(c)[p.sourceID],
         c.connectionDigests,
         targetsIn(c)?.[p.sourceID],
      );
   };
   return { c, plan, dependsOn, s2SQL, address };
}

const sameFile = (s2: string) => ({
   "m.malloy": [HEADER, RAW, S1, s2].join("\n\n"),
});
const otherFile = (s2: string) => ({
   "a.malloy": [HEADER, RAW, S1].join("\n\n"),
   "b.malloy": [HEADER, 'import "a.malloy"', s2].join("\n\n"),
});

const SHAPES: [string, Record<string, string>][] = [
   ["named, in its file", sameFile(NAMED)],
   ["named, in another file", otherFile(NAMED)],
   ["written in place, in its file", sameFile(IN_PLACE)],
   ["written in place, in another file", otherFile(IN_PLACE)],
   ["written in place over a named source", sameFile(IN_PLACE_OVER_NAMED)],
];

describe("a query source's build reads its input's joined stored sides", () => {
   for (const [label, files] of SHAPES) {
      it(
         `input ${label}: depends on s1 and reads its table`,
         async () => {
            const p = await planned(files);
            expect(p.plan("s2").joinedStored?.map((j) => j.sourceName)).toEqual(
               ["s1"],
            );
            expect(p.dependsOn("s2")).toEqual([p.plan("s1").sourceID]);
            // In one file, one graph holds both.
            if ("m.malloy" in files) {
               expect(
                  p.c.builds.filter((b) =>
                     [p.plan("s1").sourceID, p.plan("s2").sourceID].some(
                        (id) => id in b.dependsOn,
                     ),
                  ),
               ).toHaveLength(1);
            }
            const sql = p.s2SQL();
            expect(sql).toContain("s1_tbl");
            expect(sql).not.toContain("Uptown Station");
         },
         { timeout: 30000 },
      );
   }

   it(
      "moves the address of a reader whose input is written in place when s1's build changes",
      async () => {
         const before = await planned(sameFile(IN_PLACE));
         const after = await planned({
            "m.malloy": [
               HEADER,
               RAW,
               `${S1} extend { dimension: extra is 1 }`,
               IN_PLACE,
            ].join("\n\n"),
         });
         expect(after.address("s1")).not.toBe(before.address("s1"));
         expect(after.address("s2")).not.toBe(before.address("s2"));
      },
      { timeout: 30000 },
   );
});
