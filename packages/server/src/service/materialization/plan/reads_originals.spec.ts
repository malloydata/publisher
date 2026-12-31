// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which stored tables build from the original data because a time zone other
 * than UTC is set in what they read (`readsInATimeZone`), or an argument other
 * than its default reaches a stored source (`readsWithOtherArguments`), for each way a
 * source reads another stored one, in one file and across files: no link to
 * the other table is planned. A base that is a table is used throughout:
 * Malloy records no edge from an extension of one to its base.
 */

import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { readsOriginals, type TablePlan } from "../domain/table_plans";

const packages = planPackages();
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "reads-originals-"));
const csv = path.join(dir, "ev.csv").replaceAll("\\", "/");
fs.writeFileSync(csv, "id,ts\n1,2025-12-31 23:30:00\n");
afterAll(() => fs.rmSync(dir, { recursive: true, force: true }));

/** The link to another stored table `t` builds over, if any. */
const linkOf = (t: TablePlan) =>
   t.materialize?.buildsOver ||
   t.materialize?.joinedStored ||
   (t as { overStoredBase?: unknown }).overStoredBase;

/** Plans `files`, and says of each table whether it reads the original data. */
async function originalsOf(
   files: Record<string, string>,
): Promise<Record<string, boolean>> {
   const { c } = await packages.plan(files);
   return Object.fromEntries(
      Object.values(c.tables).map((t: TablePlan) => {
         if (readsOriginals(t)) expect(linkOf(t)).toBeFalsy();
         return [t.source.name, readsOriginals(t)];
      }),
   );
}

const base = (zone: string) => `source: raw is duckdb.table('${csv}')
source: cut is raw extend { ${zone} dimension: d is ts.day }

#(materialize) name="first_t"
source: first is cut extend { primary_key: id }
`;

const READERS = `
#(materialize) name="ext_t"
source: ext is first extend { dimension: e is id + 1 }
#(materialize) name="chain_t"
source: chain is ext extend { dimension: e2 is id + 2 }
#(materialize) name="utc_t"
source: utc is first extend { timezone: 'UTC' dimension: e is id + 1 }
#(materialize) name="over_t"
source: over is first -> { select: id, d }
#(materialize) name="joining_t"
source: joining is raw extend { join_one: first on id = first.id } -> {
  select: id, d is first.d
}
source: viewed is first extend {
  #(materialize) name="view_t"
  view: by_d is { group_by: d }
}
#(materialize) name="named_t"
query: named is first -> { group_by: d }
`;
const READER_NAMES = [
   "chain",
   "ext",
   "joining",
   "named__query",
   "over",
   "utc",
   "viewed__by_d__view",
];

const ZONES: [string, string, boolean][] = [
   ["no zone", "", false],
   ["UTC", "timezone: 'UTC'", false],
   ["another zone", "timezone: 'Europe/Paris'", true],
];

describe("a stored table whose reads set a time zone", () => {
   for (const [label, zone, originals] of ZONES) {
      const expected = {
         first: false,
         ...Object.fromEntries(READER_NAMES.map((n) => [n, originals])),
      };
      it(`${originals ? "reads the original data" : "reads the other table"} with ${label}, in one file`, async () => {
         expect(
            await originalsOf({ "m.malloy": base(zone) + READERS }),
         ).toEqual(expected);
      });

      it(`${originals ? "reads the original data" : "reads the other table"} with ${label}, across files`, async () => {
         expect(
            await originalsOf({
               "a.malloy": base(zone),
               "b.malloy": `import "a.malloy"${READERS}`,
            }),
         ).toEqual(expected);
      });

      // `c` sees no zone: `reset` sets UTC, and only `b` imports `first`.
      it(`${originals ? "reads the original data" : "reads the other table"} with ${label} that its own file cannot see`, async () => {
         expect(
            await originalsOf({
               "a.malloy": base(zone),
               "b.malloy": `import { first } from "a.malloy"
#(materialize) name="reset_t"
source: reset is first extend { timezone: 'UTC' }
`,
               "c.malloy": `import { reset } from "b.malloy"
source: raw2 is duckdb.table('${csv}')
#(materialize) name="ext_t"
source: ext is reset extend { dimension: e is id + 1 }
#(materialize) name="chain_t"
source: chain is ext extend { dimension: e2 is id + 2 }
#(materialize) name="joining_t"
source: joining is raw2 extend { join_one: reset on id = reset.id } -> {
  select: id, d is reset.d
}
`,
            }),
         ).toEqual({
            first: false,
            reset: originals,
            ext: originals,
            chain: originals,
            joining: originals,
         });
      });
   }

   it("reads the other table when only a source beside it sets a zone", async () => {
      expect(
         await originalsOf({
            "m.malloy": `${base("")}
source: aside is raw extend { timezone: 'Europe/Paris' }
#(materialize) name="over_t"
source: over is first -> { select: id, d }
`,
         }),
      ).toEqual({ first: false, over: false });
   });
});

describe("a stored table over a stored source with a parameter default", () => {
   const over = (raw: string) => `##! experimental { parameters }
source: raw is ${raw}
#(materialize) name="first_t"
source: first(n::number is 1) is raw extend { where: id >= n }
source: mid is first extend { dimension: m is 1 }
source: trimmed is raw extend { except: ts }
source: own(n::number is 2) is mid extend { dimension: e is 1 }
source: own_except(n::number is 2) is mid extend { except: ts }
#(materialize) name="default_t"
source: at_default is first -> { select: id }
#(materialize) name="over_own_t"
source: over_own is own -> { select: id }
#(materialize) name="dropped_t"
source: dropped is first(n is 2) extend { except: ts } -> { select: id }
#(materialize) name="with_default_t"
source: with_default is first -> { extend: { join_cross: o is first } select: id, o_id is o.id }
#(materialize) name="with_own_t"
source: with_own is first -> { extend: { join_cross: o is own } select: id, o_id is o.id }
#(materialize) name="with_own_except_t"
source: with_own_except is first -> { extend: { join_cross: o is own_except } select: id, o_id is o.id }
#(materialize) name="with_dropped_t"
source: with_dropped is first -> { extend: { join_cross: o is first(n is 2) extend { except: ts } } select: id, o_id is o.id }
`;
   for (const [label, raw] of [
      ["a table", `duckdb.table('${csv}')`],
      ["SQL", `duckdb.sql("SELECT * FROM '${csv}'")`],
   ]) {
      it(`reads it only where no other value reaches it, over ${label}`, async () => {
         const { c } = await packages.plan({ "m.malloy": over(raw) });
         const reading = Object.values(c.tables)
            .filter((t: TablePlan) => linkOf(t))
            .map((t: TablePlan) => t.source.name);
         expect(reading.sort()).toEqual(["at_default", "with_default"]);
      });
   }
});
