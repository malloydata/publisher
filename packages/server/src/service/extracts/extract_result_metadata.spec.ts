// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How a view call's live drill metadata is read from caller text: compiled
 * in restricted mode, as the query route compiles caller text, so nothing a
 * caller may not reach is resolved or fetched; always resolving; and kept
 * per call text within bounds, never keeping a call that gave nothing.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime, type Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { testFileURL } from "../../test_helpers/test_file_url";
import {
   compiledLiveCall,
   LIVE_CALL_TEXT_MAX,
   LIVE_CALLS_KEPT,
   LiveCallCache,
   type LiveCall,
} from "./extract_result_metadata";

const MODEL = `source: s is pg.table('rm_t') extend {
  view: v is { group_by: region; aggregate: n is count() }
}
`;

let pg: DuckDBConnection;
/** Each URL a compile asked to read, and each `.sql()` schema it fetched. */
const urlsRead: string[] = [];
let sqlFetches = 0;

/** `pg`, recording every `.sql()` schema fetch. */
function recording(conn: Connection): Connection {
   return new Proxy(conn, {
      get(target, key, receiver) {
         const value = Reflect.get(target, key, receiver);
         if (key === "fetchSchemaForSQLStruct" && typeof value === "function") {
            return (...args: unknown[]) => {
               sqlFetches++;
               return (value as (...a: unknown[]) => unknown).apply(
                  target,
                  args,
               );
            };
         }
         return typeof value === "function" ? value.bind(target) : value;
      },
   });
}

function model() {
   const runtime = new Runtime({
      urlReader: {
         readURL: async (url: URL) => {
            urlsRead.push(url.toString());
            return url.toString().endsWith("m.malloy")
               ? MODEL
               : `source: other is pg.sql("SELECT 1 AS x")`;
         },
      },
      connections: { lookupConnection: async () => recording(pg) },
   });
   return runtime.loadModel(new URL(testFileURL("pkg", "m.malloy")));
}

beforeAll(async () => {
   pg = new DuckDBConnection("pg", ":memory:");
   await pg.runSQL(
      "CREATE OR REPLACE TABLE rm_t AS SELECT 'a' AS region UNION ALL SELECT 'b'",
   );
});

afterAll(async () => {
   await pg.close();
});

describe("a view call's live drill metadata, from caller text", () => {
   it("is read for a call of the view", async () => {
      const call = await compiledLiveCall(model(), "run: s -> v");
      expect([...(call?.outputs.keys() ?? [])]).toEqual(["region", "n"]);
   });

   it("resolves no import and fetches no .sql() schema the caller writes", async () => {
      const m = model();
      await m.getModel();
      urlsRead.length = 0;
      sqlFetches = 0;
      for (const text of [
         'import "other.malloy"\nrun: s -> v',
         'run: pg.sql("SELECT 2 AS y") -> { select: * }',
         'source: t is pg.sql("SELECT 3 AS z")\nrun: s -> v',
      ]) {
         expect([text, await compiledLiveCall(m, text)]).toEqual([
            text,
            undefined,
         ]);
      }
      expect(urlsRead).toEqual([]);
      expect(sqlFetches).toBe(0);
      // The same text compiled unrestricted would fetch it: the check above
      // is not vacuous.
      await m
         .loadQuery('run: pg.sql("SELECT 2 AS y") -> { select: * }')
         .getPreparedResult();
      expect(sqlFetches).toBe(1);
   });

   it("resolves to nothing, never rejects, when its metadata cannot be read", async () => {
      const broken = {
         loadRestrictedQuery: () => ({
            getPreparedResult: async () => ({
               get inner(): never {
                  throw new Error("Malloy's result moved");
               },
            }),
         }),
      } as unknown as Parameters<typeof compiledLiveCall>[0];
      expect(await compiledLiveCall(broken, "run: s -> v")).toBeUndefined();
   });
});

describe("a model's kept view calls", () => {
   const some = { outputs: new Map(), root: {} } as LiveCall;

   it("compiles a call once while it gives something", async () => {
      const cache = new LiveCallCache();
      let compiles = 0;
      const compile = async () => {
         compiles++;
         return some;
      };
      expect(await cache.get("run: s -> v", compile)).toBe(some);
      expect(await cache.get("run: s -> v", compile)).toBe(some);
      expect(compiles).toBe(1);
   });

   it("keeps no call that gave nothing, so a passing failure is read again", async () => {
      const cache = new LiveCallCache();
      let compiles = 0;
      const compile = async () => (compiles++ === 0 ? undefined : some);
      expect(await cache.get("run: s -> v", compile)).toBeUndefined();
      expect(await cache.get("run: s -> v", compile)).toBe(some);
      expect(compiles).toBe(2);
   });

   it("keeps no call text past its length bound, and at most its count", async () => {
      const cache = new LiveCallCache();
      const long = `run: s -> v ${" ".repeat(LIVE_CALL_TEXT_MAX)}`;
      await cache.get(long, async () => some);
      expect(cache.size).toBe(0);
      for (let i = 0; i < LIVE_CALLS_KEPT + 10; i++) {
         await cache.get(`run: s -> v // ${i}`, async () => some);
      }
      expect(cache.size).toBe(LIVE_CALLS_KEPT);
   });
});
