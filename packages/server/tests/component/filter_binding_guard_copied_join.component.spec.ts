// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A request that extends a source whose join carries its own `where:` on a
 * given, in a package whose served file does not import the joined source.
 * Malloy's `extend` copies a join, so the guard must recognise the copy as the
 * published source's own join and prove its `where:` where a plain query of
 * that source does. Run as a real package on DuckDB: each way of writing the
 * extend answers only what the plain query answers, for each caller, and one
 * that changes the joined source, or whose joined source the model itself
 * rebinds, stays refused.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { GivenValue } from "@malloydata/malloy";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { AccessDeniedError } from "../../src/errors";
import { Environment } from "../../src/service/environment/environment";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import {
   loadTempPackage,
   writePackageFiles,
   type LoadedTempPackage,
} from "../../src/test_helpers/temp_package";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../../src/service/package/load/package_load_pool";

const FLAG = "##! experimental { access_modifiers givens composite_sources }\n";

const FILES = {
   "publisher.json": JSON.stringify({ name: "copied-join" }),
   "sales.csv": "store_id,item_id,units\n1,10,5\n1,11,7\n2,10,9\n",
   "stores.csv": "store_id,store_name\n1,North\n2,South\n",
   "regions.csv": "region_store,region\n1,East\n2,West\n",
   "tiers.csv": "t0,tier,store_name\n1,1,North\n2,2,South\n",
   "ids.malloy": `${FLAG}
given: STORE_ID :: number
source: region_ref is duckdb.table('regions.csv') extend {
   where: region_store = $STORE_ID
}
source: store_ref is duckdb.table('stores.csv') extend {
   where: store_id = $STORE_ID
   dimension: open_id is store_id
   join_one: region_ref on store_id = region_ref.region_store
}
source: look_ref is duckdb.table('tiers.csv') extend { where: tier = $STORE_ID }
`,
   // `sales_open` has no gate of its own, so only the join's where: keeps the
   // other store's name out. `rebound` reads another field under the name
   // the where: was written against.
   "metrics.malloy": `${FLAG}
import { STORE_ID, store_ref, look_ref } from "ids.malloy"
source: sales_open is duckdb.table('sales.csv') extend {
   join_one: store_ref on store_id = store_ref.store_id
   measure: units_sum is units.sum()
}
#(access_filter) store_id = $STORE_ID
source: sales_gated is duckdb.table('sales.csv') extend {
   join_one: store_ref on store_id = store_ref.store_id
   measure: units_sum is units.sum()
}
source: rebound is store_ref extend { rename: real_id is store_id } extend {
   dimension: store_id is 1
}
source: sales_rebound is duckdb.table('sales.csv') extend {
   join_one: rebound on store_id = rebound.real_id
}
source: look_good is duckdb.table('sales.csv') extend {
   join_one: look is look_ref on store_id = look.t0
}
source: mv is look_ref extend { rename: tier_id is tier } extend {
   dimension: tier is $STORE_ID
}
source: look_bad is duckdb.table('sales.csv') extend {
   join_one: look is mv on store_id = look.t0
}
// Malloy reads the first member that has every field a query names, so
// \`only_bad\` picks the second, whose \`look\` is rebound.
source: look_either is compose(
   look_good extend { dimension: only_good is 1 },
   look_bad extend { dimension: only_bad is 1 }
)
query: names_q is sales_open extend { dimension: d is item_id + 2 } -> {
   group_by: store_id, name is store_ref.store_name
   order_by: store_id
}
`,
   "index.malloy": `${FLAG}
import { STORE_ID } from "ids.malloy"
import { sales_open, sales_gated, sales_rebound, look_good, look_bad, look_either, names_q } from "metrics.malloy"
source: sales_ext is sales_open extend { dimension: d is item_id + 2 }
export { sales_open, sales_gated, sales_rebound, look_good, look_bad, look_either, sales_ext, names_q }
`,
};

let temp: LoadedTempPackage | undefined;
beforeAll(async () => {
   await __setPackageLoadPoolForTests(new PackageLoadPool(1));
   temp = await loadTempPackage(FILES, { prefix: "publisher-copied-join-" });
});
afterAll(async () => {
   await temp?.cleanup();
   await __setPackageLoadPoolForTests(null);
});

type Row = Record<string, unknown>;

async function run(
   query: string | { queryName: string },
   givens?: Record<string, GivenValue>,
): Promise<Row[]> {
   const { compactResult } = await temp!.pkg.getModel("index.malloy")!.runQuery(
      unrecordedAudit(),
      {
         ...(typeof query === "string" ? { query } : query),
         ...(givens ? { givens } : {}),
      },
      QueryPrivileges.none,
   );
   return JSON.parse(
      JSON.stringify(compactResult, (_k, v: unknown) =>
         typeof v === "bigint" ? Number(v) : v,
      ),
   ) as Row[];
}

const refusal = (query: string, givens?: Record<string, GivenValue>) =>
   run(query, givens).then(
      (rows) => ({ rows }) as unknown,
      (e: unknown) =>
         e instanceof AccessDeniedError
            ? (e.inheritedFilter ?? "gate")
            : (e as Error).constructor.name,
   );

const NAMES =
   "{ group_by: store_id, name is store_ref.store_name; order_by: store_id }";
const PLAIN = `run: sales_open -> ${NAMES}`;

describe("an extend of a source whose join's where: is declared in a file the model does not import", () => {
   // Each reads the join through a copy `extend` made of it.
   const same: Array<[string, string]> = [
      [
         "an inline extend",
         `run: sales_open extend { dimension: d is item_id + 2 } -> ${NAMES}`,
      ],
      ["an empty extend", `run: sales_open extend {} -> ${NAMES}`],
      [
         "nested extends",
         `run: sales_open extend { dimension: d is 1 } extend { dimension: e is d + 1 } -> ${NAMES}`,
      ],
      [
         "a declared source",
         `source: s is sales_open extend { dimension: d is 1 }\nrun: s -> ${NAMES}`,
      ],
      [
         "a declared source, extended again",
         `source: s is sales_open extend { dimension: d is 1 }\nsource: t is s extend { dimension: e is d }\nrun: t -> ${NAMES}`,
      ],
      [
         "a source declared from a query on the extend",
         `source: s is sales_open extend { dimension: d is 1 } -> { select: store_id, name is store_ref.store_name }\nrun: s -> { group_by: store_id, name; order_by: store_id }`,
      ],
      [
         "a view added in the extend",
         `run: sales_open extend { view: v is ${NAMES} } -> v`,
      ],
      ["the model's own source extending it", `run: sales_ext -> ${NAMES}`],
      ["the model's own named query extending it", "run: names_q"],
      // Attempts to get round the where:, which add to the source and leave
      // the join as it was.
      ["where: true", `run: sales_open extend { where: true } -> ${NAMES}`],
      [
         "a where: that would admit the other store",
         `run: sales_open extend { where: store_ref.store_name = 'South' or true } -> ${NAMES}`,
      ],
      [
         "a source of the joined source's name",
         `source: store_ref is sales_open extend { dimension: store_name is 'x' }\nrun: sales_open extend { dimension: d is 1 } -> ${NAMES}`,
      ],
   ];
   for (const [name, query] of same) {
      it(`answers as the plain query does, for every caller: ${name}`, async () => {
         expect(await run(query, { STORE_ID: 1 })).toEqual([
            { store_id: 1, name: "North" },
            { store_id: 2, name: null },
         ]);
         expect(await run(query, { STORE_ID: 2 })).toEqual([
            { store_id: 1, name: null },
            { store_id: 2, name: "South" },
         ]);
         expect(await run(query, { STORE_ID: 3 })).toEqual(
            await run(PLAIN, { STORE_ID: 3 }),
         );
         expect(await refusal(query)).toBe(await refusal(PLAIN));
         expect(await refusal(query)).toBe("MalloyError");
      });
   }

   it("answers the same by query name", async () => {
      expect(await run({ queryName: "names_q" }, { STORE_ID: 1 })).toEqual([
         { store_id: 1, name: "North" },
         { store_id: 2, name: null },
      ]);
   });

   it("gives /compile the query's verdict, at append scope", async () => {
      const root = await fs.mkdtemp(
         path.join(os.tmpdir(), "publisher-copied-join-env-"),
      );
      let env: Environment | undefined;
      try {
         const envPath = path.join(root, "env");
         await fs.mkdir(envPath);
         const created = await Environment.create("testEnv", envPath, []);
         env = created;
         const { "publisher.json": _manifest, ...models } = FILES;
         await created.installPackage("pkg", async (staging) =>
            writePackageFiles(staging, models, { manifest: { name: "pkg" } }),
         );
         const compile = (source: string) =>
            created.compileSource("pkg", "index.malloy", source, true, {
               STORE_ID: 1,
            });
         for (const [name, query] of same) {
            const { problems, sql } = await compile(query);
            expect([name, problems]).toEqual([name, []]);
            expect(sql).toContain("stores.csv");
         }
         const read = "{ group_by: store_id, rebound.store_name }";
         await expect(
            compile(
               `run: sales_rebound extend { dimension: d is 1 } -> ${read}`,
            ),
         ).rejects.toMatchObject({ inheritedFilter: "redefined_field" });
      } finally {
         await env?.closeAllConnections().catch(() => undefined);
         await fs.rm(root, { recursive: true, force: true });
      }
   });

   it("keeps the where: of a source joined to the joined source", async () => {
      const deep = (source: string) =>
         `run: ${source} -> { group_by: store_id, r is store_ref.region_ref.region; order_by: store_id }`;
      expect(
         await run(deep("sales_open extend { dimension: d is 1 }"), {
            STORE_ID: 1,
         }),
      ).toEqual([
         { store_id: 1, r: "East" },
         { store_id: 2, r: null },
      ]);
   });

   it("keeps the where: under a caller's own join, on a source and in a stage", async () => {
      for (const query of [
         "source: s is sales_open extend { dimension: d is 1 }\nrun: sales_open extend { join_many: o is s on item_id = o.item_id } -> { group_by: name is o.store_ref.store_name; order_by: name }",
         "run: sales_open -> { extend: { join_many: o is sales_open on item_id = o.item_id } group_by: name is o.store_ref.store_name; order_by: name }",
      ]) {
         const names = (await run(query, { STORE_ID: 1 })).map((r) => r.name);
         expect(names.toSorted()).toEqual(["North", null]);
      }
   });

   it("keeps the source's own #(access_filter) beside it", async () => {
      const query = `run: sales_gated extend { dimension: d is 1 } -> ${NAMES}`;
      expect(await run(query, { STORE_ID: 1 })).toEqual([
         { store_id: 1, name: "North" },
      ]);
      expect(await run(query, { STORE_ID: 3 })).toEqual([]);
      expect(await refusal(query)).toBe("gate");
      // Redefining the field the gate reads is the gate's refusal.
      expect(
         await refusal(
            `run: sales_gated extend { rename: real is store_id } extend { dimension: store_id is 1 } -> { group_by: real, store_ref.store_name }`,
            { STORE_ID: 1 },
         ),
      ).toBe("gate");
   });

   it("cannot reach another store by redefining the join's own key", async () => {
      expect(
         await run(
            "run: sales_open extend { rename: real is store_id } extend { dimension: store_id is 2 } -> { group_by: real, name is store_ref.store_name; order_by: real }",
            { STORE_ID: 1 },
         ),
      ).toEqual([
         { real: 1, name: null },
         { real: 2, name: null },
      ]);
   });

   // The text changes the joined source, so its copy is no longer the
   // published source's own join.
   for (const [name, include] of [
      // Malloy marks the join even when nothing is hidden, so any include is.
      ["changes nothing", "include { public: * }"],
      [
         "drops the field its where: reads",
         "include { public: *, store_ref.*; except: store_ref.store_id }",
      ],
      [
         "lists its fields without the one its where: reads",
         "include { public: *, store_ref.open_id, store_ref.store_name }",
      ],
      [
         "changes who may read a field",
         "include { public: *, store_ref.*; private: store_ref.store_name }",
      ],
   ]) {
      it(`refuses an include that ${name}`, async () => {
         expect(
            await refusal(
               `run: sales_open ${include} -> { group_by: store_id, store_ref.open_id }`,
               { STORE_ID: 1 },
            ),
         ).toBe("unresolved_declaration");
      });
   }

   it("refuses a joined source the model itself rebinds, extended or not", async () => {
      const read = "{ group_by: store_id, rebound.store_name }";
      for (const query of [
         `run: sales_rebound -> ${read}`,
         `run: sales_rebound extend { dimension: d is 1 } -> ${read}`,
         `source: s is sales_rebound extend { dimension: d is 1 }\nrun: s -> ${read}`,
         `run: sales_open extend { join_many: o is sales_rebound on item_id = o.item_id } -> { group_by: o.rebound.store_name }`,
      ]) {
         expect(await refusal(query, { STORE_ID: 1 })).toBe("redefined_field");
      }
   });

   it("does not prove a rebound join by another source's join of the same name", async () => {
      // `look_good` and `look_bad` each join a `look`. Only `look_bad`'s has
      // `tier` redefined to the caller's own given, so its where: is always
      // true. Matching on the join's name alone would find `look_good`'s.
      const read = "{ group_by: k is store_id, n is look.store_name }";
      expect(
         await run(
            `run: look_good extend { dimension: d is 1 } -> { group_by: k is store_id, n is look.store_name; order_by: k }`,
            { STORE_ID: 1 },
         ),
      ).toEqual([
         { k: 1, n: "North" },
         { k: 2, n: null },
      ]);
      for (const query of [
         `run: look_bad -> ${read}`,
         `run: look_bad extend { dimension: d is 1 } -> ${read}`,
         `source: s is look_bad extend { dimension: d is 1 }\nrun: s -> ${read}`,
      ]) {
         expect(await refusal(query, { STORE_ID: 1 })).toBe("redefined_field");
      }
   });

   it("proves the where: on the composite member the query reads", async () => {
      const read = (only: string) =>
         `{ group_by: k is store_id, o is ${only}, n is look.store_name; order_by: k }`;
      const extended = "look_either extend { dimension: d is 1 }";
      for (const source of [
         (only: string) => `run: ${extended} -> ${read(only)}`,
         (only: string) => `source: s is ${extended}\nrun: s -> ${read(only)}`,
      ]) {
         expect(await run(source("only_good"), { STORE_ID: 1 })).toEqual([
            { k: 1, o: 1, n: "North" },
            { k: 2, o: 1, n: null },
         ]);
         expect(await run(source("only_good"), { STORE_ID: 2 })).toEqual([
            { k: 1, o: 1, n: null },
            { k: 2, o: 1, n: "South" },
         ]);
         expect(await refusal(source("only_bad"), { STORE_ID: 1 })).toBe(
            "redefined_field",
         );
      }
      // Not extended, the check cannot follow the join on either member.
      for (const only of ["only_good", "only_bad"]) {
         expect(
            await refusal(`run: look_either -> ${read(only)}`, { STORE_ID: 1 }),
         ).toBe("unresolved_declaration");
      }
   });

   it("leaves the joined source, and every raw read of its table, out of reach", async () => {
      for (const [query, error] of [
         [
            "run: sales_open extend { join_one: x is store_ref on store_id = x.store_id } -> { group_by: x.store_name }",
            "QueryCompileError",
         ],
         [
            "run: sales_open extend { join_one: x is duckdb.table('stores.csv') on store_id = x.store_id } -> { group_by: x.store_name }",
            "QueryCompileError",
         ],
         ["run: store_ref -> { select: * }", "UnpublishedSourceError"],
      ]) {
         expect(await refusal(query, { STORE_ID: 1 })).toBe(error);
      }
   });
});
