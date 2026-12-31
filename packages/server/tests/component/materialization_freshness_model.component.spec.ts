// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One freshness model: `freshness.window=` and `freshness.fallback=` mean the
 * same thing on `#(materialize)`, `#(materialize)` and `#(rollup)`, built in
 * the source's own database by a standalone run. End to end through a real
 * Environment and MaterializationService:
 *
 *  - a standalone run stamps each table's declared window, fallback and data
 *    anchor on its manifest entry, as a host stamps the manifest it binds;
 *  - a table inside its window answers; past it and within its bound (twice
 *    the window) it keeps answering from the table, marked stale, whatever
 *    its fallback; past the bound `fallback="live"` answers live (the path
 *    report says `STALE`) and `fallback="refuse"` refuses, 409
 *    `SOURCE_REFUSED` with `load-table-expired` (docs/inputs.md, §5);
 *  - the next standalone run rebuilds a table past its window rather than
 *    carrying it forward;
 *  - a host's run stamps nothing: the host's manifest decides.
 *
 * A window passes with no wait: Publisher's clock (`setSystemTime`) is set
 * past it, and stays there for the runs after it, which read the same clock.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
   setSystemTime,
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
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { openTempStorage } from "../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const ENV_ID = "env-1";
/** Long enough for a run to finish and be queried inside it. */
const WINDOW_SECONDS = 6;

// Each test runs a build.
setDefaultTimeout(120_000);

type Fallback = "live" | "refuse";

/** One source per mechanism, each declaring the same window and fallback. */
function modelOf(fallback: Fallback): string {
   const fresh = `freshness.window="${WINDOW_SECONDS}s" freshness.fallback="${fallback}"`;
   return `##! experimental.persistence
source: raw is duckdb.sql("""
  SELECT * FROM (VALUES ('a', 1.0), ('a', 2.0), ('b', 4.0)) AS t(cat, amt)
""")

#(materialize) ${fresh}
source: daily is raw -> { group_by: cat; aggregate: total is amt.sum() }

#(materialize) ${fresh}
source: orders is raw extend {
  measure: order_total is amt.sum()
}

source: sales is raw extend {
  #(rollup) grain=["cat"] ${fresh}
  measure: amount is amt.sum()
}
`;
}

const QUERIES = {
   daily: "run: daily -> { group_by: cat; aggregate: t is total.sum() }",
   orders: "run: orders -> { group_by: cat; aggregate: order_total }",
   sales: "run: sales -> { group_by: cat; aggregate: amount }",
} as const;
type QueryName = keyof typeof QUERIES;
const NAMES = Object.keys(QUERIES) as QueryName[];

type Entry = {
   sourceName: string;
   sourceEntityId: string;
   physicalTableName: string;
   dataAsOf?: string;
   freshnessWindowSeconds?: number;
   freshnessFallback?: string;
};

type Answer = {
   rows: Record<string, unknown>[];
   servedBy: { kind: string };
   considered: { kind: string; outcome: string; reason?: string }[];
};

/** A number however the connection returns it. */
function plain(row: Record<string, unknown>): Record<string, unknown> {
   return Object.fromEntries(
      Object.entries(row).map(([k, v]) => [
         k,
         typeof v === "bigint" || (typeof v === "string" && k !== "cat")
            ? Number(v)
            : v,
      ]),
   );
}

/**
 * Set the clock to `ms` past `isoInstant`, and keep it there. `setSystemTime`
 * freezes this thread's clock (it does not advance until restored) and does
 * not reach worker threads, so a loop waiting on a `Date.now()` deadline in
 * this thread never times out while it is set: such a wait must bound
 * itself otherwise, as each test's own timeout bounds `build` here.
 */
function passTo(isoInstant: string, ms: number): void {
   setSystemTime(new Date(Date.parse(isoInstant) + ms));
}

describe("one freshness model for every mechanism, on a standalone server", () => {
   let root: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restore: () => void;
   const PACKAGES: { name: string; fallback: Fallback }[] = [
      { name: "database_live", fallback: "live" },
      { name: "database_ok", fallback: "refuse" },
   ];

   beforeAll(async () => {
      restore = installSettings({
         env: {
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         },
      }).restore;
      const storage = await openTempStorage("freshness-model-", {
         id: ENV_ID,
         name: ENV,
      });
      ({ root, db, repo } = storage);
      const { envPath } = storage;
      for (const p of PACKAGES) {
         writePackageFiles(
            path.join(envPath, p.name),
            { "m.malloy": modelOf(p.fallback) },
            { manifest: { name: p.name, description: "fixture" } },
         );
      }
      env = await Environment.create(ENV, envPath, []);
      for (const p of PACKAGES) await env.addPackage(p.name);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await db?.close();
      fs.rmSync(root, { recursive: true, force: true });
      restore?.();
   });

   async function build(
      pkgName: string,
      options: Record<string, unknown> = {},
   ): Promise<Materialization> {
      const created = await service.createMaterialization(
         ENV,
         pkgName,
         options,
      );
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

   async function ask(pkgName: string, name: QueryName): Promise<Answer> {
      const pkg = await env.getPackage(parsePackageName(pkgName), false);
      const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
         unrecordedAudit(),
         { query: QUERIES[name] } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      return {
         rows: (result.compactResult as Record<string, unknown>[])
            .map(plain)
            .sort((x, y) => String(x.cat).localeCompare(String(y.cat))),
         servedBy: (result.path?.servedBy ?? { kind: "live" }) as never,
         considered: (result.path?.considered ?? []) as never,
      };
   }

   function entriesOf(m: Materialization): Record<QueryName, Entry> {
      const all = Object.values(
         (m.manifest as { entries: Record<string, Entry> }).entries,
      );
      const byName = (re: RegExp) => {
         const hits = all.filter((e) => re.test(e.sourceName));
         expect(hits).toHaveLength(1);
         return hits[0];
      };
      return {
         daily: byName(/^daily$/),
         orders: byName(/^orders$/),
         sales: byName(/^sales__rollup__cat__[0-9a-f]+$/),
      };
   }

   const LIVE_ROWS: Record<QueryName, Record<string, unknown>[]> = {
      daily: [
         { cat: "a", t: 3 },
         { cat: "b", t: 4 },
      ],
      orders: [
         { cat: "a", order_total: 3 },
         { cat: "b", order_total: 4 },
      ],
      sales: [
         { cat: "a", amount: 3 },
         { cat: "b", amount: 4 },
      ],
   };

   for (const p of PACKAGES) {
      describe(`fallback="${p.fallback}"`, () => {
         let first: Materialization;
         afterAll(() => {
            setSystemTime();
         });

         it("stamps each table's anchor on its entry, and nothing else about its freshness", async () => {
            const before = Date.now();
            first = await build(p.name);
            expect([first.status, first.error]).toEqual([
               "MANIFEST_FILE_READY",
               null,
            ]);
            expect(first.metadata).toMatchObject({ sourcesBuilt: 3 });
            for (const entry of Object.values(entriesOf(first))) {
               // The declaration alone decides the window and fallback.
               expect(entry.freshnessWindowSeconds).toBeUndefined();
               expect(entry.freshnessFallback).toBeUndefined();
               const anchor = Date.parse(entry.dataAsOf!);
               expect(anchor).toBeGreaterThanOrEqual(before - 1000);
               expect(anchor).toBeLessThanOrEqual(Date.now());
            }
         });

         it("answers from every table inside its window", async () => {
            for (const name of NAMES) {
               const answer = await ask(p.name, name);
               expect(answer.servedBy.kind).not.toBe("live");
               expect(answer.rows).toEqual(LIVE_ROWS[name]);
            }
         });

         it("keeps answering every query from its table past the window and within its bound, marked stale", async () => {
            const anchor = Object.values(entriesOf(first))[0].dataAsOf!;
            passTo(anchor, WINDOW_SECONDS * 1000 + 500);
            for (const name of NAMES) {
               const answer = await ask(p.name, name);
               expect(answer.rows).toEqual(LIVE_ROWS[name]);
               expect(answer.servedBy.kind).not.toBe("live");
               expect((answer.servedBy as { stale?: boolean }).stale).toBe(
                  true,
               );
            }
         });

         it(
            p.fallback === "live"
               ? "answers every query live past the bound, saying STALE"
               : "refuses every query past the bound, SOURCE_REFUSED load-table-expired",
            async () => {
               const anchor = Object.values(entriesOf(first))[0].dataAsOf!;
               passTo(anchor, 2 * WINDOW_SECONDS * 1000 + 500);
               for (const name of NAMES) {
                  if (p.fallback === "live") {
                     const answer = await ask(p.name, name);
                     expect(answer.rows).toEqual(LIVE_ROWS[name]);
                     expect(answer.servedBy.kind).toBe("live");
                     expect(answer.considered.map((c) => c.reason)).toContain(
                        "STALE",
                     );
                  } else {
                     const refused = await ask(p.name, name).then(
                        () => undefined,
                        (e: unknown) => e,
                     );
                     expect(
                        (refused as { finding?: { code?: string } })?.finding
                           ?.code,
                     ).toBe("load-table-expired");
                  }
               }
            },
         );

         it("rebuilds every table past its window on the next run, rather than carrying it", async () => {
            const second = await build(p.name);
            expect([second.status, second.error]).toEqual([
               "MANIFEST_FILE_READY",
               null,
            ]);
            expect(second.metadata).toMatchObject({
               sourcesBuilt: 3,
               sourcesReused: 0,
            });
            const before = entriesOf(first);
            const after = entriesOf(second);
            for (const name of NAMES) {
               expect(Date.parse(after[name].dataAsOf!)).toBeGreaterThan(
                  Date.parse(before[name].dataAsOf!),
               );
               const answer = await ask(p.name, name);
               expect(answer.servedBy.kind).not.toBe("live");
               expect(answer.rows).toEqual(LIVE_ROWS[name]);
            }
         });

         it("carries every table inside its window forward, keeping its anchor", async () => {
            const third = await build(p.name);
            expect(third.metadata).toMatchObject({
               sourcesBuilt: 0,
               sourcesReused: 3,
            });
         });
      });
   }

   it("stamps only the anchor on a host's run too: the declaration decides", async () => {
      const pkg = await env.getPackage(
         parsePackageName("database_live"),
         false,
      );
      const sources = Object.values(pkg.getBuildPlan()?.sources ?? {});
      expect(sources.length).toBe(3);
      const m = await build("database_live", {
         buildInstructions: sources.map((s) => ({
            sourceEntityId: s.sourceEntityId,
            materializedTableId: `host-${s.name}`,
            physicalTableName: `host_${s.name.replace(/[^A-Za-z0-9_]/g, "_")}`,
            generation: 1,
            realization: "COPY",
         })),
      });
      expect([m.status, m.error]).toEqual(["MANIFEST_FILE_READY", null]);
      expect(m.metadata).toMatchObject({ mode: "orchestrated" });
      for (const entry of Object.values(entriesOf(m))) {
         // Its anchor, which an extract over the table reads its age from;
         // the window and fallback are the declaration's alone.
         expect(entry.dataAsOf).toBeDefined();
         expect(entry.freshnessWindowSeconds).toBeUndefined();
         expect(entry.freshnessFallback).toBeUndefined();
      }
   });

   // The model declares a window; the host still sends its own window and
   // max on the manifest it binds (`manifestLocation`), as before 0.25.0.
   // Neither is read: the table is held to the model's declaration alone,
   // its bound twice the declared window.
   for (const [what, hostWindow, declared, ageMs, expected] of [
      [
         "the host's window and max have passed while the model's window has not",
         3600,
         "1d",
         7200_000,
         "table",
      ],
      [
         "the model's bound has passed while the host's window has not",
         86_400,
         "1h",
         10_800_000,
         "live",
      ],
   ] as const) {
      it(`holds a host-bound table to the model's declaration alone: ${what}`, async () => {
         const name = `host_${hostWindow}`;
         const dir = path.join(env.getEnvironmentPath(), name);
         const model = `##! experimental.persistence
#(materialize) freshness.window="${declared}" freshness.fallback="live"
source: daily is duckdb.sql("""
  SELECT * FROM (VALUES ('a', 1.0), ('a', 2.0), ('b', 4.0)) AS t(cat, amt)
""") -> { group_by: cat; aggregate: total is amt.sum() }
`;
         writePackageFiles(
            dir,
            { "m.malloy": model },
            { manifest: { name, description: "fixture" } },
         );
         await env.addPackage(name);
         const built = await build(name);
         expect([built.status, built.error]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         const [entry] = Object.values(
            (built.manifest as { entries: Record<string, Entry> }).entries,
         );
         const hostManifest = path.join(root, `${name}.manifest.json`);
         fs.writeFileSync(
            hostManifest,
            JSON.stringify({
               builtAt: new Date().toISOString(),
               strict: false,
               entries: {
                  [entry.sourceEntityId]: {
                     ...entry,
                     dataAsOf: new Date(Date.now() - ageMs).toISOString(),
                     freshnessWindowSeconds: hostWindow,
                     freshnessMaxSeconds: hostWindow,
                     freshnessFallback: "live",
                  },
               },
            }),
         );
         writePackageFiles(
            dir,
            { "m.malloy": model },
            {
               manifest: {
                  name,
                  description: "fixture",
                  manifestLocation: hostManifest,
               } as never,
            },
         );
         const pkg = await env.getPackage(parsePackageName(name), true);
         const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
            unrecordedAudit(),
            { query: QUERIES.daily } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
         const kind = result.path?.servedBy?.kind ?? "live";
         if (expected === "live") {
            expect(kind).toBe("live");
            expect(
               (result.path?.considered ?? []).map((c) => c.reason),
            ).toContain("STALE");
         } else {
            expect(kind).not.toBe("live");
         }
      });
   }
});
