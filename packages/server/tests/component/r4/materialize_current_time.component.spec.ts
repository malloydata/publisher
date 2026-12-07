// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` source whose query (`->`) reads the current time holds
 * the rows as of its build: nothing re-applies that query at read, only the
 * source's own `where:`. So, as for `#@ persist`, it is refused
 * (`current_time`) and answered live when it is gated, or when an access
 * decision reads it; otherwise a grant that has expired since the build
 * would still show in a gated answer.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   anInstantPassedSince,
   freshLoadPool,
   loadFixture,
   type LoadedFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";

/** The moving grant's expiry before the clock passes it. */
const AHEAD = "2100-06-01 00:00:00";

const FILES = {
   // doc 10: granted forever; doc 20: granted until AHEAD, which the clock
   // passes during the test; doc 30: the grant expired long ago.
   "data/grants.csv": `doc_id,user_id,expires_at\n10,1,2100-01-01 00:00:00\n20,1,${AHEAD}\n30,1,2001-01-01 00:00:00\n`,
   "data/docs.csv": `id,org\n10,1\n20,1\n30,1\n`,
   "m.malloy": `##! experimental { givens }
given: USER :: number
source: graw is duckdb.sql("SELECT * FROM read_csv_auto('data/grants.csv')")
source: draw is duckdb.sql("SELECT * FROM read_csv_auto('data/docs.csv')")

#(materialize) name="grants"
source: grants is graw -> { where: expires_at > now; select: doc_id, user_id }

#(access_filter) g.user_id = $USER
#(materialize) name="joins_grants"
source: joins_grants is draw -> { select: id } extend {
  join_one: g is grants on g.doc_id = id
}

#(materialize) name="visible"
source: visible is draw extend { join_one: g is graw on g.doc_id = id } -> {
  where: g.expires_at > now
  select: id, user_id is g.user_id
}
#(access_filter) user_id = $USER
source: extends_visible is visible extend {}

#(access_filter) user_id = $USER
#(materialize) name="gated_window"
source: gated_window is draw extend { join_one: g is graw on g.doc_id = id } -> {
  select: id, user_id is g.user_id, expires_at is g.expires_at
} extend { where: expires_at >= now - 1 day }

#(materialize) name="incremental" refresh="incremental" watermark="expires_at"
source: incremental is graw -> { where: expires_at > now; select: doc_id, expires_at }

#(access_filter) user_id = $USER
#(materialize) name="gated_own"
source: gated_own is draw extend { join_one: g is graw on g.doc_id = id } -> {
  where: g.expires_at > now
  select: id, user_id is g.user_id
} extend {}
`,
};

const QUERIES = ["joins_grants", "extends_visible", "gated_own"].map(
   (s) => `run: ${s} -> { group_by: id; order_by: id }`,
);

function ids(o: Outcome): number[] | string {
   if ("error" in o) return `ERROR ${o.error.slice(0, 200)}`;
   return o.answer.rows.map((r) => Number(r.id)).sort((x, y) => x - y);
}

describe("a #(materialize) source whose query reads the current time, under an access decision", () => {
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: LoadedFixture;
   let builtAt: number;
   beforeAll(async () => {
      await freshLoadPool();
      loader = await loadFixture(FILES);
      fixture = await loader.bind();
      builtAt = Date.now();
   }, 300_000);
   afterAll(async () => {
      await fixture?.dispose();
      await freshLoadPool();
   });

   it("refuses the grant table, the relation a gate extends and the gated source, as current_time", () => {
      const refused = Object.values(
         fixture.pkg.getBuildPlan()?.refusedSources ?? {},
      )
         .map((r) => `${r.name}:${r.reason}`)
         .sort();
      expect(refused).toEqual([
         "gated_own:current_time",
         "grants:current_time",
         "incremental:current_time",
         "visible:current_time",
      ]);
      // A rolling window in a gated source's own extend block is applied
      // again at every read, so it builds.
      expect(fixture.built.map((b) => b.name).sort()).toEqual([
         "gated_window",
         "joins_grants",
      ]);
      expect(
         fixture.warnings
            .filter((w) => w.code === "materialize-not-built")
            .map((w) => w.subject)
            .sort(),
      ).toEqual(["gated_own", "grants", "incremental", "visible"]);
   });

   it("leaves the expired grant out of every answer once it expires, as live does", async () => {
      for (const q of QUERIES) {
         expect({
            q,
            ids: ids(await fixture.run("m.malloy", q, { USER: 1 })),
         }).toEqual({ q, ids: [10, 20] });
      }
      const passed = await anInstantPassedSince(builtAt);
      const csv = path.join(loader.pkg.getPackagePath(), "data", "grants.csv");
      fs.writeFileSync(
         csv,
         fs
            .readFileSync(csv, "utf8")
            .replace(`20,1,${AHEAD}`, `20,1,${passed}`),
      );
      for (const q of QUERIES) {
         expect({
            q,
            ids: ids(await fixture.run("m.malloy", q, { USER: 1 })),
         }).toEqual({ q, ids: [10] });
      }
   });
});
