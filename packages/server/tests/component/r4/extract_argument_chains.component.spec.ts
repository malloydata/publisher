// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An `#(extract)` over every chain of definitions on a stored source with a
 * parameter default (#3195), itself, through an extension or a join its query
 * writes, or a query-shaped source. An extract is built over the stored
 * table, which holds the default's rows: each is refused, or its query gives
 * the same rows over that table as over the original data.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   MalloyConfig,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { ExtractBinder } from "../../../src/service/extracts/extract_binding";
import {
   EXTRACT_UPSTREAM_REFUSED,
   withStoredUpstreams,
} from "../../../src/service/extracts/extract_stored_upstreams";
import {
   managedSchemas,
   recordConnectionType,
} from "../../../src/service/connections/connection_type";
import { recordManagedScope } from "../../../src/service/connections/types/ducklake_catalog";
import { testFileURL } from "../../../src/test_helpers/test_file_url";
import { snapshotsChangingTables } from "../../../src/service/materialization/run/extract_catalog";
import {
   argumentChains,
   callsOf,
   chainFile,
} from "../../../src/test_helpers/argument_chains";

const RAW = {
   "a query": 'pg.sql("SELECT * FROM main.src")',
   "a table": "pg.table('main.src')",
};
const STORED = {
   "a query": 'pg.sql("SELECT * FROM main.stored")',
   "a table": "pg.table('main.stored')",
};
const catalog = {
   postgresConnection: {
      host: "catalog.test",
      port: 5432,
      databaseName: "lake",
   },
};

describe("an extract over a chain of definitions on a stored source", () => {
   let tmp: string;
   let lake: string;
   let origin: DuckDBConnection;
   let managed: DuckDBConnection;
   let destination: DuckDBConnection;

   beforeAll(async () => {
      tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-chains-"));
      lake = path.join(tmp, "data") + "/";
      const session = (name: string) =>
         new DuckDBConnection({
            name,
            databasePath: ":memory:",
            workingDirectory: tmp,
         });
      origin = session("pg");
      managed = recordConnectionType(session("credible"), "ducklake", {
         managed: true,
         schemas: managedSchemas(),
         config: {
            name: "credible",
            type: "ducklake",
            managed: true,
            ducklakeConnection: { catalog, storage: { bucketUrl: lake } },
         },
      });
      recordManagedScope(managed, "credible", [`${lake}main/`]);
      destination = session("credible_dest");
      for (const sql of [
         "INSTALL ducklake",
         "LOAD ducklake",
         `ATTACH 'ducklake:${path.join(tmp, "meta.ducklake")}' AS credible (DATA_PATH '${lake}')`,
         "CREATE SCHEMA credible.extracts",
      ]) {
         await destination.runSQL(sql);
      }
      await origin.runSQL(
         "CREATE TABLE main.src AS SELECT * FROM (VALUES (1, 'A', 0), (2, 'A', 0), (3, 'B', 0), (4, 'C', 0)) AS t(id, category, spare)",
      );
      // What the build stores of `s`: the rows and the values of its default.
      await origin.runSQL(
         "CREATE TABLE main.stored AS SELECT *, true AS is_cat FROM main.src WHERE category = 'A'",
      );
   });
   afterAll(async () => {
      await Promise.all([origin, managed, destination].map((c) => c?.close()));
      fs.rmSync(tmp, { recursive: true, force: true });
   });

   for (const over of ["a query", "a table"] as const) {
      it(`is refused, or right: over ${over}`, async () => {
         const { chains, files } = argumentChains(RAW[over], 2);
         const extracts: { name: string; file: string; other: boolean }[] = [];
         const text: Record<string, string> = { ...files };
         let calls = 0;
         for (const c of chains) {
            const file = chainFile(c.file);
            const fields = (at: string) =>
               `{ group_by: id, k is ${at}${c.path}id, x is ${at}${c.path}is_cat }`;
            for (const { call, other } of callsOf(c)) {
               const queries = [
                  `${call} -> ${fields("")}`,
                  `${call} extend { dimension: z is 1 } -> ${fields("")}`,
                  `raw extend { join_one: r is ${call} on r.id = id } -> ${fields("r.")}`,
                  `raw extend { join_one: r is ${call} extend { dimension: z is 1 } on r.id = id } -> ${fields("r.")}`,
                  undefined,
               ];
               // Every form over one definition; over more, one in turn.
               const some =
                  c.depth > 1 ? [calls++ % queries.length] : [0, 1, 2, 3, 4];
               for (const query of some.map((i) => queries[i])) {
                  const name = `e${extracts.length}`;
                  if (query === undefined) {
                     text[file] +=
                        `\nsource: q_${name} is ${call} extend { dimension: z is 1 } -> ${fields("")}`;
                  }
                  text[file] +=
                     `\n#(extract) into="credible.${name}"\nquery: ${name} is ${query ?? `q_${name} -> { select: * }`}\n`;
                  extracts.push({ name, file, other });
               }
            }
         }

         const dir = path.join(tmp, over.replace(" ", "_"));
         fs.mkdirSync(dir);
         for (const [file, body] of Object.entries(text)) {
            fs.writeFileSync(path.join(dir, file), body);
         }
         const binder = new ExtractBinder(
            { packageName: "p", packagePath: dir },
            {
               environmentName: "e",
               snapshotsChangingTables,
               destinations: () => [
                  {
                     name: "credible",
                     type: "ducklake",
                     ducklakeConnection: {
                        catalog,
                        storage: { bucketUrl: lake },
                        destinationSchema: "extracts",
                     },
                  } as never,
               ],
               destinationConfig: () =>
                  ({
                     connections: { lookupConnection: async () => destination },
                  }) as unknown as MalloyConfig,
            },
            async (name) => (name === "pg" ? origin : managed),
         );
         const planned = new Map(
            withStoredUpstreams(await binder.planExtracts(), {
               sources: {
                  s: {
                     name: "s",
                     sourceID: "s@m0.malloy",
                     connectionName: "pg",
                     sourceEntityId: "s_address",
                     sql: "",
                     columns: [],
                     modelPath: "m0.malloy",
                     origin: "materialize",
                  },
               },
            }).map((p) => [p.table, p]),
         );

         const rowsOver = (model: Record<string, string>) => {
            const runtime = new Runtime({
               connections: new FixedConnectionMap(
                  new Map([["pg", origin as never]]),
                  "pg",
               ),
               urlReader: new InMemoryURLReader(
                  new Map(
                     Object.entries(model).map(([f, t]) => [testFileURL(f), t]),
                  ),
               ),
            });
            // One for each file: a new one for each query compiles the file again.
            const models = new Map(
               Object.keys(model).map((file) => [
                  file,
                  runtime.loadModel(new URL(testFileURL(file))),
               ]),
            );
            return async (file: string, name: string) => {
               try {
                  const result = await models
                     .get(file)!
                     .loadQueryByName(name)
                     .run();
                  return result.data.value
                     .map((row) =>
                        JSON.stringify(row, (_, v) =>
                           typeof v === "bigint" ? String(v) : v,
                        ),
                     )
                     .sort()
                     .join();
               } catch (error) {
                  return error as Error;
               }
            };
         };
         const live = rowsOver(text);
         const stored = rowsOver({
            ...text,
            [chainFile(0)]: text[chainFile(0)].replace(
               /source: s\(cat::string is 'A'\) is raw extend \{\n.*\n.*\n/,
               `source: s(cat::string is 'A') is ${STORED[over]} extend {\n`,
            ),
         });

         const wrong: unknown[] = [];
         const counts = { refused: 0, right: 0, unread: 0, unplanned: 0 };
         for (const { name, file, other } of extracts) {
            const p = planned.get(name);
            if (!p || p.refusal?.undecided) {
               // Its query does not compile on its own, so no build makes a
               // copy of it; the default's rows would be right.
               counts.unplanned++;
               if (other) wrong.push({ name, file, unplanned: true });
            } else if (p.refusal?.code === "extract-invalid") {
               counts.refused++;
            } else if (p.refusal) {
               expect(p.refusal.code).toBe(EXTRACT_UPSTREAM_REFUSED);
               counts[p.argumentsUnread ? "unread" : "refused"]++;
               if (!other && !p.argumentsUnread) wrong.push({ name, file, p });
            } else {
               counts.right++;
               const [rows, built] = [
                  await live(file, name),
                  await stored(file, name),
               ];
               if (rows !== built) wrong.push({ name, file, rows, built });
            }
         }
         expect(wrong).toEqual([]);
         for (const n of Object.values(counts)) expect(n).toBeGreaterThan(0);
      }, 200_000);
   }
});
