// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The persist leg on shapes Malloy core's walk planned and the leg must plan
 * the same way: a package whose path holds `@`, a source name holding a
 * newline or `@`, parameter defaults of every kind Malloy accepts, and a
 * file that already declares the name the leg's build source would take.
 * Each is planned as a package load plans it, and pinned to the source v1
 * planned at the address a parameterless control gets. Last, the freshness
 * a table takes from the sources served through it, as v1 stamped it.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Runtime,
   type URLReader,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { installSettings } from "../../../test_helpers/settings_env";
import { splitSourceID } from "../domain/table_plans";
import {
   collectModelBuildPlan,
   derivePackagePlan,
   emptyBuildPlanParts,
   finishBuildPlan,
} from "./build_plan";
import { runLoadGateText } from "./build_plan_compile";
import { declaredFreshnessIndex } from "../run/freshness_stamp";

const dirs: string[] = [];
const connections: DuckDBConnection[] = [];
afterAll(async () => {
   for (const c of connections) await c.close().catch(() => {});
   for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

function reader(overlay: ReadonlyMap<string, string>): URLReader {
   return {
      readURL: async (url: URL) =>
         overlay.get(url.href) ?? fs.readFileSync(url, "utf8"),
   };
}

interface Planned {
   /** `name=address` of each planned source, sorted. */
   planned: string[];
   /** `name: reason` of each omission. */
   omitted: string[];
   /** `name: reason` of each refusal. */
   refused: string[];
   gate: string;
   /**
    * Each planned source's table's declared freshness, as a run stamps it
    * and the serve reads it (the narrowest window of the sources sharing
    * the table), by name.
    */
   tables: Record<string, unknown>;
   /** Each planned source's wire `freshness`, by name: what a host stamps from. */
   wire: Record<string, unknown>;
}

/**
 * Plan `text` as `m.malloy`, in a package directory at `prefix` under a fresh
 * temp root, as a package load plans it.
 */
async function plan(text: string, prefix = "p"): Promise<Planned> {
   const root = fs.mkdtempSync(path.join(os.tmpdir(), "persist-shapes-"));
   dirs.push(root);
   const dir = path.join(root, prefix);
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(path.join(dir, "t.csv"), "a,b\n1,x\n2,y\n");
   fs.writeFileSync(path.join(dir, "m.malloy"), text);
   const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   connections.push(duckdb);
   const conns = new FixedConnectionMap(
      new Map([["duckdb", duckdb]]),
      "duckdb",
   );
   const { restore } = installSettings({
      env: { PERSIST_STORAGE_MODE: "on" },
   });
   try {
      const base = pathToFileURL(dir + "/");
      const runtime = new Runtime({
         urlReader: reader(new Map()),
         connections: conns,
      });
      const parts = emptyBuildPlanParts();
      const materializer = runtime.loadModel(new URL("m.malloy", base), {
         importBaseURL: base,
      });
      await collectModelBuildPlan(parts, {
         modelPath: "m.malloy",
         packagePath: dir,
         materializer,
         malloyModel: await materializer.getModel(),
         runtime,
         getRuntime: async (overlay) => ({
            runtime: new Runtime({
               urlReader: reader(overlay),
               connections: conns,
            }),
            importBaseURL: base,
         }),
      });
      const packagePlan = derivePackagePlan(
         finishBuildPlan(parts, {
            connectionDigests: { duckdb: "digest" },
            connections: new Map(),
            versionScoped: false,
            keepIncrementalUnbuildable: true,
         }),
         null,
      );
      const wire = packagePlan.plan;
      const nameOf = (id: string) => splitSourceID(id)?.name ?? id;
      const index = declaredFreshnessIndex(wire);
      return {
         wire: Object.fromEntries(
            Object.values(wire?.sources ?? {}).map((s) => [
               s.name,
               s.freshness ?? null,
            ]),
         ),
         tables: Object.fromEntries(
            Object.values(wire?.sources ?? {}).map((s) => [
               s.name,
               index.factsAt(s.sourceEntityId) ?? null,
            ]),
         ),
         planned: Object.values(wire?.sources ?? {})
            .map((s) => `${s.name}=${s.sourceEntityId}`)
            .sort(),
         omitted: (wire?.omittedSources ?? [])
            .map((o) => `${nameOf(o.sourceID)}: ${o.reason}`)
            .sort(),
         refused: Object.values(wire?.refusedSources ?? {})
            .map((r) => `${r.name}: ${r.reason}`)
            .sort(),
         gate: runLoadGateText(packagePlan, {
            enforceCollisions: true,
            versionScoped: false,
         }),
      };
   } finally {
      restore();
   }
}

const FLAGS = "##! experimental { persistence parameters }\n";
const T = "source: t is duckdb.table('t.csv')\n";
const QUERY = "t -> { group_by: a }";

/** The address a parameterless `#@ persist` source over `QUERY` gets. */
async function controlAddress(): Promise<string> {
   const { planned } = await plan(
      `${FLAGS}${T}#@ persist\nsource: q is ${QUERY}\n`,
   );
   expect(planned).toHaveLength(1);
   return planned[0].split("=")[1];
}

describe("the persist leg plans what v1 planned", () => {
   it("in a package whose path holds @", async () => {
      const address = await controlAddress();
      const out = await plan(
         `${FLAGS}${T}#@ persist\nsource: q is ${QUERY}\n`,
         "@scope/pkg",
      );
      expect(out).toMatchObject({
         planned: [`q=${address}`],
         omitted: [],
         refused: [],
         gate: "",
      });
   });

   it("a source whose name holds a newline or an @", async () => {
      const out = await plan(
         `${FLAGS}${T}#@ persist\nsource: \`p\\nq\` is ${QUERY}\n#@ persist\nsource: \`a@b\` is t -> { group_by: b }\n`,
      );
      expect(out.planned.map((p) => p.split("=")[0])).toEqual(["a@b", "p\nq"]);
      expect(out.omitted).toEqual([]);
   });

   it("a parameter default of every kind Malloy accepts, at the address v1 gave it", async () => {
      const address = await controlAddress();
      for (const declared of [
         "p::timestamp is @2024-01-01 10:20:30[America/New_York]",
         "p::date is @2024-01",
         "p::date is @2024-Q1",
         "p::number is 1 + 1",
         "p::string is concat('a', 'b')",
         "p::timestamp is @2024-01-01 10:20:30",
         "p::date is @2024-01-01",
         "p::boolean is true",
         "p::string is 'o\\'b'",
      ]) {
         const out = await plan(
            `${FLAGS}${T}#@ persist\nsource: q(${declared}) is ${QUERY}\n`,
         );
         expect(out, declared).toMatchObject({
            planned: [`q=${address}`],
            omitted: [],
            refused: [],
            gate: "",
         });
      }
   });

   it("an unbound parameter of a filter or zoned-timestamp type, at the address v1 gave it", async () => {
      const address = await controlAddress();
      for (const declared of [
         "p::filter<number>",
         "p::filter<string>",
         "p::filter<date>",
         "p::filter<timestamp>",
         "p::filter<boolean>",
         "p::timestamptz",
      ]) {
         const reads = declared.startsWith("p::filter<number>")
            ? " extend { where: a ~ p }"
            : "";
         const out = await plan(
            `${FLAGS}${T}#@ persist\nsource: q(${declared}) is ${QUERY}${reads}\n`,
         );
         expect(out, declared).toMatchObject({
            planned: [`q=${address}`],
            omitted: [],
            refused: [],
            gate: "",
         });
      }
   });

   it("a file that already declares the build source's name: the build source takes the next free one", async () => {
      const address = await controlAddress();
      const out = await plan(
         `${FLAGS}${T}#@ persist\nsource: q is ${QUERY}\nsource: q__persist is t\nsource: q__persist_2 is t\n`,
      );
      expect(out).toMatchObject({
         planned: [`q=${address}`],
         omitted: [],
         refused: [],
         gate: "",
      });
   });

   it("an extension that turns #@ persist off and on again with a name= is answered live, as v1 answered it", async () => {
      for (const own of ['#@ persist name="e_tbl"', "#@ persist"]) {
         const out = await plan(
            `${FLAGS}${T}#@ persist\nsource: q is ${QUERY}\n#@ -persist\n${own}\nsource: e is q extend { dimension: z is 1 }\n`,
         );
         expect(
            out.planned.map((p) => p.split("=")[0]),
            own,
         ).toEqual(["q"]);
         expect(out.gate, own).toBe("");
      }
   });
});

describe("a table takes the narrowest freshness of every source served through it", () => {
   // v1 planned an inherited-only extension at its base's address, so its
   // declaration joined the table's and the narrowest window won, its
   // fallback applying too. The persist leg does not plan it (it has no
   // table of its own), and folds its effective freshness into the table it
   // reads: each case's stamped facts are the ones main c2390132f (v1)
   // stamped. The base's own wire freshness carries the fold, so a host
   // stamping from the plan and a run stamping from it agree, and the serve
   // reads what was stamped.
   const cases: [label: string, text: string, stamped: unknown][] = [
      [
         "an extension with a 1h window over a 24h base",
         `${FLAGS}${T}#@ persist freshness.window="24h"\nsource: q is ${QUERY}\n#@ freshness.window="1h"\nsource: e is q extend { dimension: z is 1 }\n`,
         { freshnessWindowSeconds: 3600 },
      ],
      [
         "an extension's window and fallback over a base with none",
         `${FLAGS}${T}#@ persist\nsource: q is ${QUERY}\n#@ freshness.window="1h" freshness.fallback="live"\nsource: e is q extend { dimension: z is 1 }\n`,
         { freshnessWindowSeconds: 3600, freshnessFallback: "live" },
      ],
      [
         "an extension's live fallback over a base's stale_ok",
         `${FLAGS}${T}#@ persist freshness.window="24h" freshness.fallback="stale_ok"\nsource: q is ${QUERY}\n#@ freshness.fallback="live"\nsource: e is q extend { dimension: z is 1 }\n`,
         { freshnessWindowSeconds: 86400, freshnessFallback: "live" },
      ],
      [
         "an unannotated parameter application with a 1h window",
         `${FLAGS}${T}#@ persist freshness.window="24h"\nsource: q(p::number is 0) is ${QUERY}\n#@ freshness.window="1h"\nsource: x is q(p is 1)\n`,
         { freshnessWindowSeconds: 3600 },
      ],
      [
         "an extension's wider window leaves the table's",
         `${FLAGS}${T}#@ persist freshness.window="1h"\nsource: q is ${QUERY}\n#@ freshness.window="24h"\nsource: e is q extend { dimension: z is 1 }\n`,
         { freshnessWindowSeconds: 3600 },
      ],
   ];
   for (const [label, text, stamped] of cases) {
      it(label, async () => {
         const control = await controlAddress();
         const out = await plan(text);
         // No table of its own, and the base's address unchanged.
         expect(out.planned).toEqual([`q=${control}`]);
         expect(out.tables).toEqual({ q: stamped });
      });
   }

   // A source served through the table with no fallback of its own votes as
   // no fallback means (stale answers live), so the fold only tightens. v1
   // stamped stale_ok in the first and third case, loosening the base.
   const fallbacks: [label: string, text: string, stamped: unknown][] = [
      [
         "a base with a window and no fallback, an extension's stale_ok, a silent sibling: no stale serving",
         `${FLAGS}${T}#@ persist freshness.window="5s"\nsource: q is ${QUERY}\n#@ freshness.fallback="stale_ok"\nsource: e is q extend { dimension: z is 1 }\nsource: e2 is q extend { dimension: y is 1 }\n`,
         { freshnessWindowSeconds: 5, freshnessFallback: "live" },
      ],
      [
         "a base's live over an extension's stale_ok: live",
         `${FLAGS}${T}#@ persist freshness.window="5s" freshness.fallback="live"\nsource: q is ${QUERY}\n#@ freshness.fallback="stale_ok"\nsource: e is q extend { dimension: z is 1 }\n`,
         { freshnessWindowSeconds: 5, freshnessFallback: "live" },
      ],
      [
         "a base with no freshness, an extension's window and stale_ok: no stale serving",
         `${FLAGS}${T}#@ persist\nsource: q is ${QUERY}\n#@ freshness.window="5s" freshness.fallback="stale_ok"\nsource: e is q extend { dimension: z is 1 }\n`,
         { freshnessWindowSeconds: 5, freshnessFallback: "live" },
      ],
      [
         "a base's fail over an extension's stale_ok: fail",
         `${FLAGS}${T}#@ persist freshness.window="5s" freshness.fallback="fail"\nsource: q is ${QUERY}\n#@ freshness.fallback="stale_ok"\nsource: e is q extend { dimension: z is 1 }\n`,
         { freshnessWindowSeconds: 5, freshnessFallback: "fail" },
      ],
      [
         "a base's stale_ok and an extension's narrower window: stale_ok kept, the extension inheriting it",
         `${FLAGS}${T}#@ persist freshness.window="1d" freshness.fallback="stale_ok"\nsource: q is ${QUERY}\n#@ freshness.window="5s"\nsource: e is q extend { dimension: z is 1 }\n`,
         { freshnessWindowSeconds: 5, freshnessFallback: "stale_ok" },
      ],
   ];
   for (const [label, text, stamped] of fallbacks) {
      it(label, async () => {
         const out = await plan(text);
         expect(out.planned.map((p) => p.split("=")[0])).toEqual(["q"]);
         expect(out.tables).toEqual({ q: stamped });
      });
   }

   it("two planned sources at one address carry the table's one freshness on the wire, as the run stamps it", async () => {
      const out = await plan(
         `${FLAGS}${T}#@ persist freshness.window="5s" freshness.fallback="stale_ok"\nsource: q is ${QUERY}\n#@ persist\nsource: q2 is ${QUERY}\n`,
      );
      expect(out.planned.map((p) => p.split("=")[0]).sort()).toEqual([
         "q",
         "q2",
      ]);
      // One table: the same address.
      expect(new Set(out.planned.map((p) => p.split("=")[1])).size).toBe(1);
      const folded = { window: "5s", fallback: "live" };
      expect(out.wire).toEqual({ q: folded, q2: folded });
      const stamped = { freshnessWindowSeconds: 5, freshnessFallback: "live" };
      expect(out.tables).toEqual({ q: stamped, q2: stamped });
   });

   it("an extension that opts out of #@ persist is not served through the table, and leaves its freshness alone", async () => {
      const out = await plan(
         `${FLAGS}${T}#@ persist freshness.window="24h"\nsource: q is ${QUERY}\n#@ -persist freshness.window="1h"\nsource: e is q extend { dimension: z is 1 }\n`,
      );
      expect(out.tables).toEqual({ q: { freshnessWindowSeconds: 86400 } });
   });
});
