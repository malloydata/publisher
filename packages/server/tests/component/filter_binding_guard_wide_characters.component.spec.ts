// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The filter-binding guard over sources that own or inherit a `where:`, in
 * files with emojis above them. Malloy reports where a span ends short by one
 * for each, or at the end of the file; the guard answers as it does without.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
   type ModelDef,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { assertInheritedSourceFiltersBind } from "../../src/service/governance/filter_binding_guard";
import {
   readPreparedQuery,
   resolveStructRef,
} from "../../src/service/model/ir/prepared_query";
import { testFileURL } from "../../src/test_helpers/test_file_url";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(async () => {
   await conn.close();
});

const BASE = testFileURL("base.malloy");
const ENTRY = testFileURL("entry.malloy");

/** The file `/compile` appends a request's text to, after a model's own. */
const VIRTUAL = testFileURL("virtual.malloy");

const files = (emojis: number): Map<string, string> => {
   const above = `##! experimental.givens
// ${"📈".repeat(emojis)}
`;
   return new Map([
      [
         BASE,
         `${above}given: REGION :: string is 'west'
source: raw is duckdb.sql("select 1 as id, 'west' as region")
source: own is raw extend {
   primary_key: id
   dimension: place is region
   where: place = $REGION
}
source: derived is own extend { dimension: twice is id * 2 }
source: joined is raw extend { join_one: o is own with id primary_key: id }
source: shaped is own -> { group_by: id, place } extend { where: id > 0 }
source: inline is duckdb.sql("select 1 as id") extend { where: id > 0 } -> { group_by: id }
query: named is raw extend { where: region = $REGION } -> { group_by: id }
`,
      ],
      [
         ENTRY,
         `${above}import { derived, joined, shaped } from "base.malloy"
source: over is derived extend { where: twice > 0 }
source: over_joined is joined extend { dimension: far is o.place }
source: over_shaped is shaped extend { dimension: more is id + 1 }
`,
      ],
   ]);
};

const QUERIES: [string, string][] = [
   [BASE, "run: own -> { group_by: id }"],
   [BASE, "run: derived -> { group_by: id }"],
   [BASE, "run: joined -> { group_by: o.place }"],
   [BASE, "run: shaped -> { group_by: id }"],
   [BASE, "run: inline -> { group_by: id }"],
   [BASE, "run: named"],
   [BASE, "run: own extend { where: id > 0 } -> { group_by: id }"],
   [ENTRY, "run: over -> { group_by: id }"],
   [ENTRY, "run: over_joined -> { group_by: far }"],
   [ENTRY, "run: over_shaped -> { group_by: more }"],
   [ENTRY, "run: over extend { dimension: z is 1 } -> { group_by: z }"],
];

/** One runtime over {@link files} and `more`, and each saved file's own compile. */
async function compiled(emojis: number, more: [string, string][] = []) {
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(new Map([...files(emojis), ...more])),
      connections: new FixedConnectionMap(
         new Map([["duckdb", conn]]),
         "duckdb",
      ),
   });
   const compiles = new Map<string, ModelDef>();
   for (const url of [BASE, ENTRY]) {
      const model = (await runtime.getModel(new URL(url))) as unknown as {
         _modelDef: ModelDef;
      };
      compiles.set(url, model._modelDef);
   }
   return { runtime, compiles };
}

/** The guard's message for `query` on `entry`, or "ok". */
async function verdict(
   emojis: number,
   entry: string,
   query: string,
): Promise<string> {
   const { runtime, compiles } = await compiled(emojis);
   const view = await readPreparedQuery(
      runtime.loadModel(new URL(entry)).loadQuery(query),
   );
   return guardSays(view, compiles);
}

/** The same for `text` as `/compile` appends it to `saved`. */
async function appendVerdict(
   emojis: number,
   saved: string,
   text: string,
): Promise<string> {
   const own = files(emojis).get(saved)!;
   const { runtime, compiles } = await compiled(emojis, [
      [VIRTUAL, `${own}\n${text}`],
   ]);
   const view = await readPreparedQuery(
      runtime.loadModel(new URL(VIRTUAL)).loadFinalQuery(),
   );
   return guardSays(view, compiles, {
      callerText: { url: VIRTUAL, fromLine: own.split("\n").length },
      virtualUrl: VIRTUAL,
      savedUrl: saved,
   });
}

function guardSays(
   view: Awaited<ReturnType<typeof readPreparedQuery>>,
   compiles: ReadonlyMap<string, ModelDef>,
   appended: object = {},
): string {
   const modelDef = view.modelDef as ModelDef;
   try {
      assertInheritedSourceFiltersBind(
         resolveStructRef(view.structRef, modelDef)!,
         modelDef,
         { ...appended, queryLocation: view.location as never },
         (url) => compiles.get(url),
      );
      return "ok";
   } catch (err) {
      return (err as Error).message;
   }
}

/** What was refused, by the number of emojis. */
async function refusals(
   say: (emojis: number) => Promise<string>,
): Promise<Record<number, string>> {
   const refused: Record<number, string> = {};
   for (const emojis of [0, 1, 4, 8, 15, 20, 30, 60, 100, 400]) {
      const said = await say(emojis);
      if (said !== "ok") refused[emojis] = said;
   }
   return refused;
}

describe("a source's where: below emojis", () => {
   for (const [entry, query] of QUERIES) {
      it(`${query} answers with any number of them`, async () => {
         expect(await refusals((n) => verdict(n, entry, query))).toEqual({});
      });
      it(`${query} compiles appended to its file`, async () => {
         expect(await refusals((n) => appendVerdict(n, entry, query))).toEqual(
            {},
         );
      });
   }
});
