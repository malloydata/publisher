// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A gated base's rollup through a real build: Environment,
 * MaterializationService, `createMaterialization`, then the served query
 * path, the rollup built in its base's own warehouse.
 *
 * The build's inherited-row-filter check admits a rollup on its base's
 * proven gates (`rollupGateEnforcedAtRead`), not on the rollup's own gate
 * outcome, which sees its base's gate as inherited; `govern()` grafts and
 * re-proves them on the variant at read.
 *
 * Every query, for every caller, must answer exactly as live (the same rows,
 * or the same denial), and the admitted callers' answers must come from the
 * rollup. An inherited gate's rollup is refused at plan (gated-source
 * serving beyond a table's own gate is off, and no longer a setting), and
 * answered live. A gate column off the grain is refused at plan too.
 */

import {
   describe,
   expect,
   it,
   afterEach,
   beforeEach,
   setDefaultTimeout,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { openTempStorage } from "../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";

setDefaultTimeout(120_000);
type Entry = {
   sourceName: string;
   schema?: { name: string; type: string }[];
   sourceEntityId: string;
   physicalTableName: string;
   upstreamReuse?: string;
};

const plain = (rows: Record<string, unknown>[]) =>
   rows
      .map((r) =>
         Object.fromEntries(
            Object.entries(r).map(([k, v]) => [
               k,
               typeof v === "bigint" ? Number(v) : v,
            ]),
         ),
      )
      .sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)));

/** A table: a rule over SQL is not answered from a stored one. */
const ORDERS_RAW = `CREATE TABLE orders_raw AS
  SELECT id, amt::DOUBLE AS amount, cat AS category, sub AS region, mark FROM (VALUES
    (1, 'A', 'east', 10.0, 'raw_rows_mark'), (2, 'A', 'west', 20.0, 'raw_rows_mark'),
    (3, 'B', 'east', 30.0, 'raw_rows_mark'), (4, 'B', 'west', 5.0, 'raw_rows_mark'),
    (5, 'C', 'west', 12.5, 'raw_rows_mark')
  ) AS t(id, cat, sub, amt, mark)`;

describe("a gated base's rollup, built and served", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restore: () => void;

   async function setUp(files: Record<string, string>): Promise<void> {
      writePackageFiles(path.join(envPath, PKG), files, {
         manifest: { name: PKG, description: "fixture" },
      });
      env = await Environment.create(ENV, envPath, [
         {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         } as never,
      ]);
      await (await env.getMalloyConnection("warehouse")).runSQL(ORDERS_RAW);
      await env.addPackage(PKG);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   }

   beforeEach(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await __setPackageLoadPoolForTests(null);
      const storage = await openTempStorage("gated-rollup-", {
         id: ENV_ID,
         name: ENV,
      });
      ({ root, db, repo, envPath } = storage);
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await db?.close();
      fs.rmSync(root, { recursive: true, force: true });
      restore?.();
      await __setPackageLoadPoolForTests(null);
   });

   async function build(
      options: Record<string, unknown> = {},
   ): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, PKG, options);
      const deadline = Date.now() + 120_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            const running = (
               service as unknown as {
                  runningAbortControllers: Map<string, unknown>;
               }
            ).runningAbortControllers;
            while (running.has(created.id)) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            return (await repo.getMaterializationById(created.id))!;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   const entriesOf = (m: Materialization) =>
      Object.values(
         (m.manifest as { entries: Record<string, Entry> }).entries,
      ).map((e) => e.sourceName);

   type Answer = { rows?: unknown[]; servedBy?: string; error?: string };

   /** A query names its model with a `<file>.malloy:` prefix; else m.malloy. */
   const modelOf = (q: string) =>
      /^\w+\.malloy(?=:)/.exec(q)?.[0] ?? "m.malloy";
   const textOf = (q: string) => q.replace(/^\w+\.malloy:/, "");

   async function answer(
      query: string,
      givens?: Record<string, unknown>,
   ): Promise<Answer> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      try {
         const result = await (await heldModel(pkg, modelOf(query)))!.runQuery(
            unrecordedAudit(),
            {
               query: textOf(query),
               ...(givens ? { givens } : {}),
            } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
         return {
            rows: plain(result.compactResult as Record<string, unknown>[]),
            servedBy: result.path?.servedBy?.kind ?? "live",
         };
      } catch (e) {
         return { error: (e as Error).message };
      }
   }

   const MODEL = `##! experimental { persistence givens }
given: REGION :: string
given: CAT :: string
given: ROLES :: string[]
source: orders_raw is warehouse.table('orders_raw') extend { primary_key: id }

#(access_filter) region = $REGION
source: by_region is orders_raw extend {
  #(rollup) grain=["category", "region"]
  measure: total is amount.sum()
}

#(access_filter) region = $REGION
source: gated_base is orders_raw
source: by_inherited is gated_base extend {
  #(rollup) grain=["category", "region"]
  measure: total is amount.sum()
}

#(access_filter) category = $CAT
source: ext_on_grain is by_region extend {}
source: ext_renamed is by_region extend { rename: area is region }

#(access_filter) region = $REGION
source: by_cat_only is orders_raw extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}

// A gate of the other kind stacked on an extension: a lock over a base's
// own row filter, read from the base's rollup, and (switch on) a rollup of
// an extension that adds a lock over an inherited row filter.
#(authorize) 'admin' in $ROLES
source: lock_ext is by_region extend {}
#(authorize) 'admin' in $ROLES
source: lock_inherited is gated_base extend {
  #(rollup) grain=["category", "region"]
  measure: total is amount.sum()
}

// An extension that redefines the field its inherited row filter reads:
// live refuses every caller (the filter would read another column), so a
// rollup must too.
source: redef is by_region extend {
  except: region
  dimension: region is category
}
source: redef_r is by_region extend {
  except: region
  dimension: region is category
  #(rollup) grain=["category", "region"]
  measure: t2 is amount.sum()
}
#(authorize) 'admin' in $ROLES
source: redef_r_lock is redef_r extend {}
source: renamed_r is by_region extend {
  rename: region_orig is region
  dimension: region is category
  #(rollup) grain=["category", "region"]
  measure: t4 is amount.sum()
}
source: redef_db is by_region extend {
  except: region
  dimension: region is category
  #(rollup) grain=["category", "region"]
  measure: t3 is amount.sum()
}
// A persisted view of such an extension, in the database.
source: redef_view is by_region extend {
  except: region
  dimension: region is category
  #(materialize)
  view: by_redefined is { group_by: region; aggregate: total }
}
`;

   /** Selective imports, an alias, and a rollup declared in another file. */
   const CROSS_FILE = `##! experimental { persistence givens }
import { redef, redef_r, REGION, ROLES } from "m.malloy"
import { by_region is redef } from "m.malloy"
#(authorize) 'admin' in $ROLES
source: x_redef_lock is redef extend {}
#(authorize) 'admin' in $ROLES
source: x_alias_lock is by_region extend {}
#(authorize) 'admin' in $ROLES
source: x_r_lock is redef_r extend {}
source: x_r2 is redef extend {
  #(rollup) grain=["category", "region"]
  measure: t5 is amount.sum()
}
`;

   /**
    * Plain renames: each keeps the location of the source it renames, which is in
    * another file than the one that declares the rename.
    */
   const RENAMES = {
      "one.malloy": `##! experimental { persistence givens }
import "m.malloy"
source: here is by_region
source: here_ext is here extend { dimension: one is 1 }
source: here_lock is lock_ext
source: here_redef is redef
source: here_redef_r is redef_r
`,
      "two.malloy": `##! experimental { persistence givens }
import { here, here_lock, here_redef } from "one.malloy"
import { REGION, CAT, ROLES } from "m.malloy"
source: there is here
source: there_lock is here_lock
source: there_redef is here_redef
`,
   };
   const RENAMED = [
      "one.malloy:here",
      "one.malloy:here_ext",
      "two.malloy:there",
   ];
   const RENAMED_LOCK = ["one.malloy:here_lock", "two.malloy:there_lock"];
   const RENAMED_REDEFINED = [
      ["one.malloy:here_redef", "total"],
      ["one.malloy:here_redef_r", "t2"],
      ["two.malloy:there_redef", "total"],
   ];
   const ask = (at: string, rest: string) => at.replace(":", ":run: ") + rest;

   // Every one denied live, for every caller.
   const REDEFINED = [
      ["m.malloy:", "redef", "total"],
      ["m.malloy:", "redef_r", "t2"],
      ["m.malloy:", "redef_r_lock", "t2"],
      ["m.malloy:", "renamed_r", "t4"],
      ["m.malloy:", "redef_db", "t3"],
      ["x.malloy:", "x_redef_lock", "total"],
      ["x.malloy:", "x_alias_lock", "total"],
      ["x.malloy:", "x_r_lock", "t2"],
      ["x.malloy:", "x_r2", "t5"],
   ]
      .flatMap(([file, s, m]) => {
         const at = file === "x.malloy:" ? file : "";
         return [
            `${at}run: ${s} -> { aggregate: ${m} }`,
            `${at}run: ${s} -> { group_by: region; aggregate: ${m} }`,
         ];
      })
      .concat(["run: redef_view -> by_redefined"]);
   const byCategory = (s: string) =>
      `run: ${s} -> { group_by: category; aggregate: total; order_by: category }`;
   const QUERIES = [
      byCategory("by_region"),
      "run: by_region -> { group_by: region; aggregate: total }",
      "run: by_region -> { aggregate: total }",
      "run: by_region extend { except: region } -> { group_by: category; aggregate: total }",
      byCategory("by_inherited"),
      "run: by_inherited -> { group_by: region; aggregate: total }",
      "run: by_inherited -> { aggregate: total }",
      byCategory("ext_on_grain"),
      byCategory("ext_renamed"),
      "run: ext_renamed -> { group_by: area; aggregate: total }",
      byCategory("by_cat_only"),
      "run: by_cat_only -> { aggregate: total }",
      byCategory("lock_ext"),
      "run: lock_ext -> { group_by: region; aggregate: total }",
      byCategory("lock_inherited"),
      "run: lock_inherited -> { aggregate: total }",
      ...REDEFINED,
   ];
   const CALLERS: Record<string, Record<string, unknown> | undefined> = {
      east: { REGION: "east", CAT: "A", ROLES: ["admin"] },
      west: { REGION: "west", CAT: "B", ROLES: ["admin", "x"] },
      north: { REGION: "north", CAT: "A", ROLES: ["admin"] },
      "the lock refuses": { REGION: "east", CAT: "A", ROLES: ["viewer"] },
      "missing given": undefined,
   };

   it("a plain rename in another file answers from the rollup, as live does", async () => {
      await setUp({ "m.malloy": MODEL, ...RENAMES });
      const queries = [
         ...[...RENAMED, ...RENAMED_LOCK].flatMap((s) => [
            ask(s, " -> { aggregate: total }"),
            ask(s, " -> { group_by: region; aggregate: total }"),
         ]),
         ...RENAMED_REDEFINED.flatMap(([s, m]) => [
            ask(s, ` -> { aggregate: ${m} }`),
            ask(s, ` -> { group_by: region; aggregate: ${m} }`),
         ]),
      ];
      const all = async () => {
         const answers = new Map<string, Answer>();
         for (const q of queries) {
            for (const [caller, givens] of Object.entries(CALLERS)) {
               answers.set(`${caller}|${q}`, await answer(q, givens));
            }
         }
         return answers;
      };
      const live = await all();
      expect((await build()).status).toBe("MANIFEST_FILE_READY");
      const served = await all();
      for (const [key, { rows, error }] of served) {
         const before = live.get(key)!;
         expect({ rows, error }, key).toEqual({
            rows: before.rows,
            error: before.error,
         });
      }
      const from = (caller: string, s: string, m = "total") =>
         served.get(`${caller}|${ask(s, ` -> { aggregate: ${m} }`)}`)!;
      for (const s of [...RENAMED, ...RENAMED_LOCK]) {
         // Each rename of an extension, or two files away, is answered live.
         expect(from("east", s), s).toEqual({
            rows: [{ total: 40 }],
            servedBy: s === "one.malloy:here" ? "rollup" : "live",
         });
         expect(from("missing given", s).error, s).toBeDefined();
      }
      for (const s of RENAMED_LOCK) {
         expect(from("the lock refuses", s).error, s).toMatch(/Access denied/);
      }
      // The filter would read another column: refused, whatever file renames it.
      for (const [s, m] of RENAMED_REDEFINED) {
         expect(from("east", s, m).error, s).toMatch(/Access denied/);
      }
   });

   {
      it("every caller answers as live, an inherited gate's rollup refused", async () => {
         const r = installSettings({
            env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
         }).restore;
         try {
            await setUp({ "m.malloy": MODEL, "x.malloy": CROSS_FILE });
            const pkg = await env.getPackage(parsePackageName(PKG), false);
            const plan = pkg.getBuildPlan()!;
            const planned = Object.values(plan.sources).map((s) => s.name);
            const refused = Object.values(plan.refusedSources ?? {}).map(
               (s) => s.name,
            );
            // The gate column off the grain is refused at plan.
            expect(refused).toContain("by_cat_only.total");
            expect(planned.some((n) => n.startsWith("by_cat_only__"))).toBe(
               false,
            );
            // An inherited gate's rollup: refused at plan.
            expect(refused).toContain("by_inherited.total");
            expect(
               planned.some((n) => n.startsWith("by_inherited__rollup__")),
            ).toBe(false);
            expect(
               planned.some((n) => n.startsWith("by_region__rollup__")),
            ).toBe(true);

            const live = new Map<string, Answer>();
            for (const q of QUERIES) {
               for (const [caller, givens] of Object.entries(CALLERS)) {
                  live.set(`${caller}|${q}`, await answer(q, givens));
               }
            }

            const m = await build();
            expect(m.status).toBe("MANIFEST_FILE_READY");
            expect(
               entriesOf(m).some((n) => /^by_region__rollup__/.test(n)),
            ).toBe(true);

            const fromRollup = new Set<string>();
            for (const q of QUERIES) {
               for (const [caller, givens] of Object.entries(CALLERS)) {
                  const key = `${caller}|${q}`;
                  const before = live.get(key)!;
                  const served = await answer(q, givens);
                  expect(
                     served.error === undefined
                        ? { rows: served.rows }
                        : { error: served.error },
                     key,
                  ).toEqual(
                     before.error === undefined
                        ? { rows: before.rows }
                        : { error: before.error },
                  );
                  if (served.servedBy === "rollup") fromRollup.add(key);
               }
            }
            // The denial live gives a caller missing the given is the
            // served one too (asserted above); and the admitted callers'
            // own-gate answers come from the rollup.
            for (const caller of ["east", "west", "north"]) {
               expect(fromRollup, caller).toContain(
                  `${caller}|${byCategory("by_region")}`,
               );
               expect(fromRollup, caller).toContain(
                  `${caller}|run: by_region -> { aggregate: total }`,
               );
            }
            for (const denied of ["missing given|", "the lock refuses|"]) {
               expect(
                  [...fromRollup].some(
                     (k) => k.startsWith(denied) && k.includes("lock_"),
                  ),
                  denied,
               ).toBe(false);
            }
            expect(
               [...fromRollup].some((k) => k.startsWith("missing given|")),
            ).toBe(false);
            // A row filter over a field its source redefines: denied live,
            // so denied served, and never answered from a stored table.
            for (const q of REDEFINED) {
               for (const caller of Object.keys(CALLERS)) {
                  expect(live.get(`${caller}|${q}`)?.error, q).toBeDefined();
                  expect(fromRollup.has(`${caller}|${q}`), q).toBe(false);
               }
            }
            // by_inherited is never read from a rollup: answered live.
            expect(
               [...fromRollup].some((k) => k.includes("by_inherited")),
            ).toBe(false);
            expect([...fromRollup].some((k) => k.includes("by_cat_only"))).toBe(
               false,
            );
         } finally {
            r();
         }
      });
   }
   it("a rollup over an imported gated base re-applies the base's gate for every caller, as live", async () => {
      // x.malloy runs on by_region imported from m.malloy: Malloy inlines the
      // imported source, and the rollup leg reads it under its declared name.
      const IMPORTING = `##! experimental { persistence givens }
import { by_region, REGION, CAT, ROLES } from "m.malloy"
`;
      await setUp({ "m.malloy": MODEL, "x.malloy": IMPORTING });
      const queries = [
         `x.malloy:${byCategory("by_region")}`,
         "x.malloy:run: by_region -> { aggregate: total }",
         "x.malloy:run: by_region -> { group_by: region; aggregate: total }",
      ];
      const live = new Map<string, Answer>();
      for (const q of queries) {
         for (const [caller, givens] of Object.entries(CALLERS)) {
            live.set(`${caller}|${q}`, await answer(q, givens));
         }
      }
      const m = await build();
      expect(m.status).toBe("MANIFEST_FILE_READY");
      for (const q of queries) {
         for (const [caller, givens] of Object.entries(CALLERS)) {
            const key = `${caller}|${q}`;
            const before = live.get(key)!;
            const served = await answer(q, givens);
            expect(
               served.error === undefined
                  ? { rows: served.rows }
                  : { error: served.error },
               key,
            ).toEqual(
               before.error === undefined
                  ? { rows: before.rows }
                  : { error: before.error },
            );
            if (caller === "missing given") {
               expect(served.servedBy, key).not.toBe("rollup");
            } else if (caller !== "the lock refuses") {
               // An admitted caller's answer comes from the rollup, filtered
               // to that caller's region.
               expect(served.servedBy, key).toBe("rollup");
            }
         }
      }
   });
});
