// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The filter-binding guard over a request's inline `X extend {...}` whose
 * inherited `where:` is declared in a file the model imports by name only.
 * The extend has no declaration of its own, so the guard proves X's children
 * in X's own compile, but only a child that is X's own, unmodified: a copy,
 * however equal, is not trusted and is refused as before.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
   type ModelDef,
   type SourceDef,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { assertInheritedSourceFiltersBind } from "../../src/service/governance/filter_binding_guard";
import {
   readPreparedQuery,
   resolveStructRef,
} from "../../src/service/governance/ir/prepared_query";
import { testFileURL } from "../../src/test_helpers/test_file_url";

const FILES: Record<string, string> = {
   "latency/turns.malloy": `
source: turn_requests is duckdb.sql("select 'r1' as request_id, 'agent' as service") extend {
   where: service != '_heartbeat'
   primary_key: request_id
}
source: turn_facts is duckdb.sql("select 'r1' as request_id, 's1' as session_id") extend {
   join_one: request is turn_requests with request_id
}
source: agent_turns is turn_facts -> {
   where: request.request_id is not null
   group_by: request_id, session_id
} extend { primary_key: request_id }
`,
   "joined/turn_activity.malloy": `
import { agent_turns } from '../latency/turns.malloy'
source: turn_activity is agent_turns extend { measure: n is count() }
`,
};
/** A package file's URL, as a package's compile names it. */
const urlOf = (file: string) => testFileURL(...file.split("/"));
const ENTRY = urlOf("joined/turn_activity.malloy");
const QUERY =
   "run: turn_activity extend { dimension: z is 1 } -> { aggregate: n is count() }";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(async () => {
   await conn.close();
});

const runtime = new Runtime({
   urlReader: new InMemoryURLReader(
      new Map(Object.entries(FILES).map(([k, v]) => [urlOf(k), v])),
   ),
   connections: new FixedConnectionMap(new Map([["duckdb", conn]]), "duckdb"),
});

const modelDefOf = async (url: string): Promise<ModelDef> =>
   (
      (await runtime.getModel(new URL(url))) as unknown as {
         _modelDef: ModelDef;
      }
   )._modelDef;

/** Each package file's own compile, by URL, as a package's sibling resolver serves them. */
async function siblings(): Promise<(url: string) => ModelDef | undefined> {
   const compiles = new Map<string, ModelDef>();
   for (const file of Object.keys(FILES)) {
      compiles.set(urlOf(file), await modelDefOf(urlOf(file)));
   }
   return (url) => compiles.get(url);
}

async function runTarget(): Promise<{ struct: SourceDef; modelDef: ModelDef }> {
   const view = await readPreparedQuery(
      runtime.loadModel(new URL(ENTRY)).loadQuery(QUERY),
   );
   const modelDef = view.modelDef as ModelDef;
   return { struct: resolveStructRef(view.structRef, modelDef)!, modelDef };
}

const verdict = (fn: () => void): string => {
   try {
      fn();
      return "ok";
   } catch (e) {
      return (e as Error).message;
   }
};

describe("an inline extend over a selectively imported query source", () => {
   it("is proven through the source it extends, in that source's own compile", async () => {
      const { struct, modelDef } = await runTarget();
      expect(struct.sourceID).toBeUndefined();
      const resolveSibling = await siblings();
      expect(
         verdict(() =>
            assertInheritedSourceFiltersBind(
               struct,
               modelDef,
               {},
               resolveSibling,
            ),
         ),
      ).toBe("ok");
   });

   it("is refused when the base it reaches is a copy, not the declaration's own", async () => {
      const { struct, modelDef } = await runTarget();
      const copy = structuredClone(struct);
      const resolveSibling = await siblings();
      expect(
         verdict(() =>
            assertInheritedSourceFiltersBind(
               copy,
               modelDef,
               {},
               resolveSibling,
            ),
         ),
      ).toContain("could not be resolved");
   });
});
