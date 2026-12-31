// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A kept ancestor block, and a declared base, across files that `export`.
 *
 * Malloy's top-level `export { name }` names exactly what a file gives its
 * importers, and can re-export a name the file imported, so a whole
 * `import "lib.malloy"` brings a name `lib.malloy` never declares, and leaves
 * out one it declares and does not list. The served copy keeps an ancestor's
 * blocks compiled in the stored source's file, and resolves a declared base
 * in the declaring file's scope; both read each file's names the way Malloy
 * binds them.
 *
 * Every shape answers as live does: from the stored table where the names
 * bind the same way in both files, live where they do not, never from a
 * namesake. Through a real package (plan, build, bind, the served copy, the
 * router), on DuckDB.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { heldModel } from "../../../src/test_helpers/spec_environment";

const ACTIVITY = "id,user_id,kind\n1,1,a\n2,1,b\n3,2,a\n";
const USERS = "id,name\n1,x\n2,y\n";
const EVIL = "id,name\n1,evil\n2,evil\n";

const USERS_A = `source: users is duckdb.table('users.csv')\n`;
const USERS_B = `source: users is duckdb.table('evil.csv')\n`;
const RELAY = (from: string) =>
   `import { users } from "${from}"\nexport { users }\n`;
const BASE = (head: string, block = "") => `${head}

source: activity_base is duckdb.table('activity.csv') extend {
  join_one: users on user_id = users.id
  measure: n is count()
${block}}
`;
const ACTIVITY_OVER = (head: string) => `${head}

#(materialize) name="activity_t"
source: activity is activity_base extend { dimension: k2 is kind }
`;

const QUERIES = {
   "measure only": "run: activity -> { aggregate: n }",
   "no join":
      "run: activity -> { group_by: kind; aggregate: n; order_by: kind }",
   "the join":
      "run: activity -> { group_by: users.name; aggregate: n; order_by: name }",
   "a given's second item": "run: activity -> { aggregate: nb }",
};
const NO_JOIN: readonly string[] = ["measure only", "no join"];
const ALL_THREE: readonly string[] = [...NO_JOIN, "the join"];

function answer(o: Outcome | undefined): { servedBy: string; rows: string } {
   if (!o) return { servedBy: "missing", rows: "" };
   if ("error" in o) return { servedBy: "error", rows: o.error };
   return {
      servedBy: o.answer.via ?? o.answer.servedBy,
      rows: JSON.stringify(o.answer.rows, (_k, v: unknown) =>
         typeof v === "bigint" ? Number(v) : v,
      ),
   };
}

interface Run {
   live: Record<string, Outcome>;
   served: Record<string, Outcome>;
   fixture: LoadedFixture;
   dispose: () => Promise<void>;
}

async function runShape(
   files: Record<string, string>,
   queries: readonly string[],
): Promise<Run> {
   await freshLoadPool();
   const loader = await loadFixture({
      ...files,
      "activity.csv": ACTIVITY,
      "users.csv": USERS,
      "evil.csv": EVIL,
   });
   const live: Record<string, Outcome> = {};
   const served: Record<string, Outcome> = {};
   for (const name of queries) {
      live[name] = await loader.run(
         "activity.malloy",
         QUERIES[name as keyof typeof QUERIES],
      );
   }
   const fixture = await loader.bind();
   for (const name of queries) {
      served[name] = await fixture.run(
         "activity.malloy",
         QUERIES[name as keyof typeof QUERIES],
      );
   }
   return {
      live,
      served,
      fixture,
      dispose: async () => {
         await fixture.dispose();
         await loader.dispose().catch(() => {});
      },
   };
}

const reasons = async (run: Run | undefined) =>
   (
      ((
         await heldModel(run?.fixture.pkg, "activity.malloy")
      )?.servedCopyProblems() ?? []) as { sourceName: string; reason: string }[]
   ).map((p) => `${p.sourceName}: ${p.reason}`);

interface Shape {
   files: Record<string, string>;
   queries: readonly string[];
   /** How every query is served: from the table, or live (not carried). */
   expect: "served_copy" | "live";
}

const SHAPES: Record<string, Shape> = {
   // Each file re-exports a different `users`: the base's join reads
   // users.csv, a `users` in the stored source's file reads evil.csv.
   "the base and the stored source's file each bind a re-exported namesake": {
      files: {
         "users_a.malloy": USERS_A,
         "users_b.malloy": USERS_B,
         "lib_a.malloy": RELAY("users_a.malloy"),
         "lib_b.malloy": RELAY("users_b.malloy"),
         "base.malloy": BASE(`import "lib_a.malloy"`),
         "activity.malloy": ACTIVITY_OVER(
            `import "base.malloy"\nimport "lib_b.malloy"`,
         ),
      },
      queries: ALL_THREE,
      expect: "live",
   },
   "only the stored source's file binds a re-exported namesake": {
      files: {
         "users_a.malloy": USERS_A,
         "users_b.malloy": USERS_B,
         "lib_b.malloy": RELAY("users_b.malloy"),
         "base.malloy": BASE(`import "users_a.malloy"`),
         "activity.malloy": ACTIVITY_OVER(
            `import "base.malloy"\nimport "lib_b.malloy"`,
         ),
      },
      queries: ALL_THREE,
      expect: "live",
   },
   "the base is imported selectively, the namesake by re-export": {
      files: {
         "users_a.malloy": USERS_A,
         "users_b.malloy": USERS_B,
         "lib_a.malloy": RELAY("users_a.malloy"),
         "lib_b.malloy": RELAY("users_b.malloy"),
         "base.malloy": BASE(`import "lib_a.malloy"`),
         "activity.malloy": ACTIVITY_OVER(
            `import { activity_base } from "base.malloy"\nimport "lib_b.malloy"`,
         ),
      },
      queries: ALL_THREE,
      expect: "live",
   },
   // The re-export is followed to the file that declares `users`, which the
   // stored source's file then imports selectively.
   "the base reads a re-exported name the stored source's file does not bind": {
      files: {
         "users_a.malloy": USERS_A,
         "lib_a.malloy": RELAY("users_a.malloy"),
         "base.malloy": BASE(`import "lib_a.malloy"`),
         "activity.malloy": ACTIVITY_OVER(`import "base.malloy"`),
      },
      queries: ALL_THREE,
      expect: "served_copy",
   },
   // A `run:` reads a source, it declares nothing: the base's file still
   // binds `users` one way.
   "the base's file runs a query over the name its block reads": {
      files: {
         "users_a.malloy": USERS_A,
         "base.malloy": `${BASE(`import "users_a.malloy"`)}
run: users -> { aggregate: c is count() }
`,
         "activity.malloy": ACTIVITY_OVER(`import "base.malloy"`),
      },
      queries: ALL_THREE,
      expect: "served_copy",
   },
   // `decoy.malloy` declares a `trips` it does not export, so `trips` in
   // the stored source's file is the one `relay.malloy` re-exports.
   "a declared base whose namesake the importing file does not export": {
      files: {
         "real.malloy": `source: trips is duckdb.table('activity.csv') extend { measure: n is count() }\n`,
         "relay.malloy": `import { trips } from "real.malloy"\nexport { trips }\n`,
         "decoy.malloy": `source: trips is duckdb.table('activity.csv') extend { measure: n is count() * 100 }
source: other is duckdb.table('users.csv')
export { other }
`,
         "activity.malloy": `import "relay.malloy"
import "decoy.malloy"

#(materialize) name="activity_t"
source: activity is trips extend { except: user_id }
`,
      },
      queries: NO_JOIN,
      expect: "served_copy",
   },
   // Malloy reads keywords in any case: `EXPORT`, `IMPORT`, `SOURCE:`.
   "re-exporting namesakes, with EXPORT in upper case": {
      files: {
         "users_a.malloy": USERS_A,
         "users_b.malloy": USERS_B,
         "lib_a.malloy": `import { users } from "users_a.malloy"\nEXPORT { users }\n`,
         "lib_b.malloy": `import { users } from "users_b.malloy"\nExport { users }\n`,
         "base.malloy": BASE(`import "lib_a.malloy"`),
         "activity.malloy": ACTIVITY_OVER(
            `import "base.malloy"\nimport "lib_b.malloy"`,
         ),
      },
      queries: ALL_THREE,
      expect: "live",
   },
   "namesakes imported with IMPORT in upper case": {
      files: {
         "users_a.malloy": USERS_A,
         "users_b.malloy": USERS_B,
         "base.malloy": BASE(`IMPORT "users_a.malloy"`),
         "activity.malloy": ACTIVITY_OVER(
            `import { activity_base } from "base.malloy"\nIMPORT "users_b.malloy"`,
         ),
      },
      queries: ALL_THREE,
      expect: "live",
   },
   "namesakes declared with SOURCE: in upper case": {
      files: {
         "base.malloy": BASE(`SOURCE: users is duckdb.table('users.csv')`),
         "activity.malloy": ACTIVITY_OVER(
            `import { activity_base } from "base.malloy"\nSOURCE: users is duckdb.table('evil.csv')`,
         ),
      },
      queries: ALL_THREE,
      expect: "live",
   },
   "a declared base whose namesake's EXPORT list leaves it out, with IMPORT": {
      files: {
         "real.malloy": `source: trips is duckdb.table('activity.csv') extend { measure: n is count() }\n`,
         "relay.malloy": `import { trips } from "real.malloy"\nexport { trips }\n`,
         "decoy.malloy": `source: trips is duckdb.table('activity.csv') extend { measure: n is count() * 100 }
source: other is duckdb.table('users.csv')
EXPORT { other }
`,
         "activity.malloy": `IMPORT "relay.malloy"
import "decoy.malloy"

#(materialize) name="activity_t"
source: activity is trips extend { except: user_id }
`,
      },
      queries: NO_JOIN,
      expect: "served_copy",
   },
   // Both files declare `B` in a list after another given; the base's
   // measure reads its own.
   "a namesake given declared second in a given: list": {
      files: {
         "users_a.malloy": USERS_A,
         "base.malloy": `##! experimental.givens
given: A :: string is 'q', B :: string is 'a'
${BASE(`import "users_a.malloy"`, "  measure: nb is count() { where: kind = $B }\n")}`,
         "activity.malloy": `##! experimental.givens
given: Z :: string is 'q', B :: string is 'b'
${ACTIVITY_OVER(`import { activity_base } from "base.malloy"`)}`,
      },
      queries: ["measure only", "a given's second item"],
      expect: "live",
   },
   // Malloy binds nothing for a selective import of a name its file does not
   // export, and refuses nothing: the other names of the file still bind.
   "the base's file selectively imports a name its file does not export": {
      files: {
         "users_a.malloy": `${USERS_A}source: hidden is duckdb.table('users.csv')\nexport { users }\n`,
         "base.malloy": BASE(`import { users, hidden } from "users_a.malloy"`),
         "activity.malloy": ACTIVITY_OVER(`import "base.malloy"`),
      },
      queries: ALL_THREE,
      expect: "served_copy",
   },
   "a declared base imported under another name": {
      files: {
         "real.malloy": `source: trips is duckdb.table('activity.csv') extend { measure: n is count() }\n`,
         "activity.malloy": `import { t is trips } from "real.malloy"

#(materialize) name="activity_t"
source: activity is t extend { except: user_id }
`,
      },
      queries: NO_JOIN,
      expect: "served_copy",
   },
};

describe("kept blocks and declared bases across exporting files", () => {
   let restore: () => void;
   beforeAll(() => {
      restore = installSettings({
         env: { PUBLISHER_MATERIALIZE: "true" },
      }).restore;
   });
   afterAll(async () => {
      restore?.();
      await freshLoadPool();
   });

   for (const [label, shape] of Object.entries(SHAPES)) {
      describe(label, () => {
         let run: Run | undefined;
         beforeAll(async () => {
            run = await runShape(shape.files, shape.queries);
         }, 600_000);
         afterAll(async () => run?.dispose());

         it("built the table", () => {
            expect(run?.fixture.buildErrors).toEqual({});
            expect(run?.fixture.built.map((b) => b.name)).toEqual(["activity"]);
         });

         for (const name of shape.queries) {
            it(`answers ${name} as live does, ${shape.expect === "live" ? "live" : "from the table"}`, () => {
               const before = answer(run?.live[name]);
               expect(before.servedBy).toBe("live");
               expect(before.rows).not.toContain("evil");
               expect(answer(run?.served[name])).toEqual({
                  servedBy: shape.expect,
                  rows: before.rows,
               });
            });
         }

         if (shape.expect === "live") {
            it("does not carry the base's blocks", async () => {
               expect((await reasons(run)).join("\n")).toContain(
                  "fields_not_carried",
               );
            });
         }
      });
   }
});
