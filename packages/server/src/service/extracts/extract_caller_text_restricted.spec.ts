// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The two compiles the query route makes of a caller's text for an
 * extract's target, beside the governed one, read it in restricted mode as
 * the governed one does (model.ts `Model.runQuery`): the refused-refinement
 * check of a named query target's call (`refinedQueryRefusal`), and a view
 * call's live drill metadata (`viewCallLive`). A raw `.table()` or `.sql()`
 * read, or an `import`, in the caller's text is never resolved or fetched
 * through either, even though the governed compile refuses the query.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyError, type Connection } from "@malloydata/malloy";
import { BadRequestError } from "../../errors";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { unrecordedAudit } from "../governance/access_record";
import type { Model } from "../package/model";
import { modelFromFile } from "../../test_helpers/model_from_file";
import { registerExtractRerooter } from "./extract_rerooter";
import type { ExtractQueryTarget } from "./extract_query_checks";
import type { ViewTarget } from "./extract_reroot_query";

const MARK_Q =
   "'publisher-extract-reroot credible.q' = 'publisher-extract-reroot credible.q'";
const MARK_V =
   "'publisher-extract-reroot credible.v' = 'publisher-extract-reroot credible.v'";

/** The served model, as the binding re-roots it: `q` and `s -> v` on their copies. */
const MODEL = `source: s is duckdb.table('rt_t') extend {
  view: v is { group_by: region }
}
query: __publisher_extract__credible__v is duckdb.table('rt_t') -> { select: region; where: ${MARK_V} }
query: q is duckdb.table('rt_t') -> { select: region; where: ${MARK_Q} }
`;

/** A file a caller's `import` would reach: compiling it fetches a `.sql()` schema. */
const OTHER = `source: other is duckdb.sql("SELECT 1 AS spy_import")\n`;

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-caller-text-"));
let duckdb: DuckDBConnection;
/** Every schema fetch for a table or a `.sql()` naming `spy`. */
const spied: string[] = [];

/** `conn`, recording every schema fetch that names a spy. */
function recording(conn: DuckDBConnection): Connection {
   return new Proxy(conn, {
      get(target, key, receiver) {
         const value = Reflect.get(target, key, receiver);
         if (typeof value !== "function") return value;
         if (
            key === "fetchSchemaForTables" ||
            key === "fetchSchemaForSQLStruct"
         ) {
            return (...args: unknown[]) => {
               const asked = JSON.stringify(args[0]);
               if (asked.includes("spy")) spied.push(asked);
               return (value as (...a: unknown[]) => unknown).apply(
                  target,
                  args,
               );
            };
         }
         return value.bind(target);
      },
   }) as unknown as Connection;
}

let model: Model;

beforeAll(async () => {
   fs.writeFileSync(path.join(tmp, "m.malloy"), MODEL);
   fs.writeFileSync(path.join(tmp, "other.malloy"), OTHER);
   duckdb = new DuckDBConnection({
      name: "duckdb",
      databasePath: ":memory:",
      workingDirectory: tmp,
   });
   await duckdb.runSQL(
      "CREATE TABLE rt_t AS SELECT 'a' AS region UNION ALL SELECT 'b'",
   );
   await duckdb.runSQL("CREATE TABLE spy_t AS SELECT 1 AS x");
   const connections = new Map<string, Connection>([
      ["duckdb", recording(duckdb)],
   ]);
   const url = pathToFileURL(path.join(tmp, "m.malloy")).toString();
   const lines = MODEL.split(/\r?\n/);
   const at = (line: number, name: string) => ({
      url,
      line,
      character: lines[line].indexOf(name),
   });
   const queryTarget: ExtractQueryTarget = {
      declaredBy: {
         target: "credible.q",
         queryName: "q",
         modelPath: "m.malloy",
      },
      connection: "credible",
      table: "q",
      kind: "query",
   };
   const viewTarget: ViewTarget = {
      sourceName: "s",
      viewName: "v",
      declared: "credible.v",
      generatedQuery: "__publisher_extract__credible__v",
      sourceAt: at(0, "s is"),
      viewAt: at(1, "v is"),
      modelPath: "m.malloy",
   };
   // The package's binder, as the query route reads it: its targets.
   registerExtractRerooter(connections, {
      rerootedText: async (_modelPath: string, text: string) => text,
      queryTargets: () => [
         queryTarget,
         {
            declaredBy: {
               target: "credible.v",
               sourceName: "s",
               viewName: "v",
               modelPath: "m.malloy",
            },
            connection: "credible",
            table: "v",
            kind: "view",
         },
      ],
      viewTargets: () => [viewTarget],
      rerootedModelPaths: () => [],
      isTargetTable: () => false,
   } as never);
   model = await modelFromFile({
      packageName: "pkg",
      packagePath: tmp,
      modelPath: "m.malloy",
      connections,
   });
   model.setServedCopyContext(tmp, connections);
   spied.length = 0;
});

afterAll(async () => {
   await duckdb.close();
   fs.rmSync(tmp, { recursive: true, force: true });
});

/** `query`'s refusal through the query route, once every compile it started has settled. */
async function run(query: string): Promise<unknown> {
   spied.length = 0;
   const error = await model.runQuery(unrecordedAudit(), { query }).then(
      () => undefined,
      (e: unknown) => e,
   );
   // A view call's live compile runs beside the query: let it finish.
   await new Promise((resolve) => setTimeout(resolve, 300));
   return error;
}

describe("a caller's text for an extract target, beside the governed compile", () => {
   it("is never resolved or fetched by the refused-refinement check of a named query's call", async () => {
      for (const query of [
         "run: q + { extend: { join_one: j is duckdb.table('spy_t') on 1 = 1 }; where: nope = 1 }",
         `run: q + { extend: { join_one: j is duckdb.sql("SELECT 1 AS spy_sql") on 1 = 1 }; where: nope = 1 }`,
      ]) {
         const error = await run(query);
         expect([
            query,
            error instanceof MalloyError || error instanceof BadRequestError,
            spied,
         ]).toEqual([query, true, []]);
      }
   });

   it("records a REST call of a view target under the caller's source and view, not its copy", async () => {
      const audit = unrecordedAudit();
      await model.runQuery(audit, { sourceName: "s", queryName: "v" });
      await new Promise((resolve) => setTimeout(resolve, 300));
      expect(audit.summary?.source).toBe("s");
      expect(audit.summary?.shape?.source).toBe("s");
      expect(audit.summary?.shape?.view).toBe("v");
   });

   it("is never resolved or fetched by a view call's live drill metadata", async () => {
      for (const query of [
         `import "other.malloy"\nrun: s -> v`,
         "run: s -> v + { extend: { join_one: j is duckdb.table('spy_t') on 1 = 1 } }",
         `run: s -> v + { extend: { join_one: j is duckdb.sql("SELECT 1 AS spy_sql") on 1 = 1 } }`,
      ]) {
         const error = await run(query);
         expect([
            query,
            error instanceof MalloyError || error instanceof BadRequestError,
            spied,
         ]).toEqual([query, true, []]);
      }
   });
});
