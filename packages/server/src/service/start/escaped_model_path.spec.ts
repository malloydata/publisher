// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The stored tables of a file whose URL escapes a character of its path are read as any other file's. */

import { describe, expect, it } from "bun:test";
import { contractServer } from "../../test_helpers/contract_server";
import { heldServer } from "../../test_helpers/held_server";
import { unrecordedAudit } from "../governance/access_record";

const STORES = `#(materialize) freshness.fallback="refuse"
source: big is warehouse.table('orders') extend { dimension: twice is amount * 2 }
#(materialize) freshness.fallback="refuse"
source: src is warehouse.table('orders') -> { select: id, region, amount }
source: orders is warehouse.table('orders') extend {
   measure: n is count()
   #(materialize) freshness.fallback="refuse"
   view: by_region is { group_by: region; aggregate: n }
   #(rollup) grain=["region"]
   measure: total is amount.sum()
}
#(materialize) freshness.fallback="refuse"
query: counted is orders -> { group_by: region; aggregate: n }
`;
const READS = {
   source: "run: src -> { aggregate: c is count() }",
   view: "run: orders -> by_region",
   query: "run: counted",
   rollup: "run: orders -> { group_by: region; aggregate: total }",
};

const SERVERS = {
   "from saved models": async () => {
      const { server, close } = await heldServer();
      return { server, close };
   },
   "from a load of its own": async () => {
      const server = await contractServer();
      return { server, close: () => server.close() };
   },
};

describe.each(Object.entries(SERVERS))("a version served %s", (_, serverOf) => {
   it.each(["my models/a b.malloy", "é.malloy", "a~b.malloy", "a[1].malloy"])(
      "reads each stored table of %s, asked in it and where it is imported",
      async (path) => {
         const { server, close } = await serverOf();
         try {
            const between = `between ${path.split("/").at(-1)}`;
            await server.publish({
               [path]: STORES,
               [between]: `import "${path}"
source: middle is big extend { dimension: thrice is amount * 3 }
`,
               "top.malloy": `import "${path}"
source: mine is src extend { measure: c is count() }
#(materialize) freshness.fallback="refuse"
source: daily is src -> { group_by: region; aggregate: total is amount.sum() }
#(materialize) freshness.fallback="refuse"
source: over is big extend { dimension: four is twice * 2 }
`,
               "far.malloy": `import "${between}"
#(materialize) freshness.fallback="refuse"
source: through is middle extend { dimension: six is thrice * 2 }
`,
            });
            await server.build();
            // Each stored extension is built from its base's columns, not past it.
            const plan = (await server.loaded()).getBuildPlan()!;
            const extensions = Object.values(plan.sources).filter(({ name }) =>
               ["over", "through"].includes(name),
            );
            expect(extensions.map(({ sql }) => /^WITH /.test(sql!))).toEqual([
               true,
               true,
            ]);
            const read: Record<string, unknown> = {};
            const ask = async (at: string, name: string, query: string) => {
               const pkg = await server.loaded();
               const { servedFrom } = await pkg["withModels"]([at], ([model]) =>
                  model!.runQuery(unrecordedAudit(), { query }),
               );
               read[`${name} in ${at}`] = servedFrom;
            };
            for (const at of [path, "top.malloy"]) {
               for (const [name, query] of Object.entries(READS)) {
                  await ask(at, name, query);
               }
            }
            for (const [at, name, query] of [
               ["top.malloy", "extension", "run: mine -> { aggregate: c }"],
               [
                  "top.malloy",
                  "stored query source",
                  "run: daily -> { aggregate: s is total.sum() }",
               ],
               [
                  "top.malloy",
                  "stored extension",
                  "run: over -> { aggregate: s is four.sum() }",
               ],
               [
                  "far.malloy",
                  "stored extension",
                  "run: through -> { aggregate: s is six.sum() }",
               ],
            ] as const) {
               await ask(at, name, query);
            }

            expect(Object.keys(read)).toHaveLength(12);
            expect(read).toEqual(
               Object.fromEntries(
                  Object.keys(read).map((name) => [name, "database"]),
               ),
            );
         } finally {
            await close();
         }
      },
      60_000,
   );
});
