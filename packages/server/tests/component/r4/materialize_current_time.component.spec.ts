// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` source whose query (`->`) reads the current time holds
 * the rows as of its build: nothing re-applies that query at read, only the
 * source's own `where:`. So, as for `#(materialize)`, it is refused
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
   updateStoredRows,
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
} extend { where: expires_at > now }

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

const QUERIES = [
   "joins_grants",
   "extends_visible",
   "gated_own",
   "gated_window",
].map((s) => `run: ${s} -> { group_by: id; order_by: id }`);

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
      // The rolling window's table stores the grant's expiry; time passing
      // moves it there too. No refused relation holds it.
      expect(
         await updateStoredRows(loader, {
            set: `expires_at = TIMESTAMP '${passed}'`,
            where: "id = 20",
            columns: ["id", "user_id", "expires_at"],
         }),
      ).toHaveLength(1);
      for (const q of QUERIES) {
         expect({
            q,
            ids: ids(await fixture.run("m.malloy", q, { USER: 1 })),
         }).toEqual({ q, ids: [10] });
      }
      // The rolling window is still answered from its table, applied again
      // at the read's own clock.
      const window = await fixture.run(
         "m.malloy",
         "run: gated_window -> { group_by: id; order_by: id }",
         { USER: 1 },
      );
      expect("answer" in window && window.answer.servedBy).toBe("materialized");
   });
});

describe("an ungated #(materialize) source whose query reads the current time", () => {
   const day = (offset: number) =>
      new Date(Date.now() + offset * 86_400_000).toISOString().slice(0, 10);
   let fixture: LoadedFixture;
   let live: Outcome;
   const QUERY = "run: recent -> { group_by: id; order_by: id }";
   beforeAll(async () => {
      await freshLoadPool();
      const loader = await loadFixture({
         "data/ev.csv": `id,ts\n1,${day(-3)} 12:00:00\n2,2001-01-01 00:00:00\n`,
         "m.malloy": `##! experimental { givens }
given: ID :: number
source: ev is duckdb.sql("SELECT id, ts FROM read_csv_auto('data/ev.csv')")

#(materialize) name="recent"
source: recent is ev -> { where: ts ~ f'last 7 days'; select: id }

#(materialize) name="window"
source: window is ev extend { where: ts >= now - 7 days }
`,
      });
      live = await loader.run("m.malloy", QUERY);
      fixture = await loader.bind();
   }, 300_000);
   afterAll(async () => {
      await fixture?.dispose();
      await freshLoadPool();
   });

   it("builds it as of its build, with a warning, and flags it for a rebuild on every run", () => {
      expect(fixture.built.map((b) => b.name).sort()).toEqual([
         "recent",
         "window",
      ]);
      const sources = Object.values(fixture.pkg.getBuildPlan()?.sources ?? {});
      expect(
         sources.filter((s) => s.asOfBuild === true).map((s) => s.name),
      ).toEqual(["recent"]);
      const warned = fixture.warnings.filter(
         (w) => w.code === "materialize-reads-current-time",
      );
      expect(warned.map((w) => w.subject)).toEqual(["recent"]);
      expect(warned[0].message).toContain("as of its last build");
      expect(warned[0].message).toContain("f'last 7 days'");
      expect(
         fixture.warnings.filter(
            (w) => w.code === "persist-reads-current-time",
         ),
      ).toEqual([]);
   });

   it("serves it from its table, equal to live, and says so in the serve verdict", async () => {
      const served = await fixture.run("m.malloy", QUERY);
      expect(ids(served)).toEqual(ids(live));
      expect("answer" in served && served.answer.servedBy).toBe("materialized");
      const verdict = fixture.pkg
         .materialization()
         .serveVerdicts()
         .find((v) => v.sourceName === "recent");
      expect(verdict?.verdict).toBe("serves");
      expect(verdict?.message).toContain("as of its last build");
   });

   it("answers a query that reads a given over it live", async () => {
      const scoped = await fixture.run(
         "m.malloy",
         "run: recent -> { where: id = $ID; group_by: id }",
         { ID: 1 },
      );
      expect(ids(scoped)).toEqual([1]);
      expect("answer" in scoped && scoped.answer.servedBy).toBe("live");
   });
});
