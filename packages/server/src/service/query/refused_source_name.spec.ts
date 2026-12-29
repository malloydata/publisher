// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { internalErrorToHttpError, SourceRefusedError } from "../../errors";
import { logger } from "../../logger";
import {
   loadTempPackage,
   usePackageLoadPool,
   type LoadedTempPackage,
} from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../governance/access_record";
import { classifyToolError } from "../../mcp/handler_utils";
import { QueryPrivileges } from "./model_query_request";
import { refusedSourceName } from "./refused_source_name";

usePackageLoadPool();

const REFUSE = `#(materialize) freshness.window="1h" freshness.fallback="refuse"`;
/** `base_t` and `shown` are stored, and no table of either is built. */
const FILES = {
   "t.csv": "k,n\na,1\n",
   "base.malloy": `source: raw is duckdb.table('t.csv')
${REFUSE}
source: base_t is raw -> { group_by: k }
${REFUSE}
source: shown is raw -> { group_by: k, n }
`,
   "index.malloy": `import "base.malloy"
source: joining is raw extend { join_one: b is base_t on k = b.k }
source: extending is base_t extend { dimension: up is upper(k) }
query: over_base is base_t -> { group_by: k }
export { raw, shown, joining, extending, over_base }
`,
};

describe("the refusal names the source that was queried", () => {
   let loaded: LoadedTempPackage;
   beforeAll(async () => {
      loaded = await loadTempPackage(FILES);
   });
   afterAll(() => loaded.cleanup());

   async function refusalOf(
      query: string | { queryName: string },
      includeHiddenFilesAndSources = false,
   ) {
      const info = spyOn(logger, "info");
      try {
         await loaded.pkg
            .getModel("index.malloy")!
            .runQuery(
               unrecordedAudit(),
               typeof query === "string" ? { query } : query,
               QueryPrivileges.of({ includeHiddenFilesAndSources }),
            );
      } catch (error) {
         if (!(error instanceof SourceRefusedError)) throw error;
         const calls = info.mock.calls as unknown as [string, object][];
         const logged = calls.find(([text]) =>
            text.startsWith("Query refused"),
         )?.[1] as { source: string };
         return {
            named: error.sourceName,
            says: error.message.split(":")[0],
            // What REST answers and the access record repeats, and MCP's form.
            answer: JSON.stringify([
               internalErrorToHttpError(error).json,
               classifyToolError("executeQuery", "index.malloy", error),
            ]),
            logged: logged.source,
         };
      } finally {
         info.mockRestore();
      }
      throw new Error(`answered: ${JSON.stringify(query)}`);
   }

   for (const [what, query, named] of [
      ["its own table", "run: shown -> { group_by: k }", "shown"],
      [
         "a source that it joins",
         "run: joining -> { group_by: b.k }",
         "joining",
      ],
      ["what it extends", "run: extending -> { group_by: up }", "extending"],
      [
         "a join of an extension in the query",
         "run: joining extend { dimension: z is 1 } -> { group_by: z, b.k }",
         "joining",
      ],
   ] as const) {
      it(`when the table is of ${what}`, async () => {
         const refusal = await refusalOf(query);
         expect(refusal).toMatchObject({
            named,
            says: `Source ${named} is refused`,
            logged: named === "shown" ? "shown" : "base_t",
         });
         expect(refusal.answer).not.toContain("base_t");
      });
   }

   it("and says This query where the queried source has no name to give", async () => {
      for (const query of [
         { queryName: "over_base" },
         "source: mine is joining extend { dimension: z is 1 }\nrun: mine -> { group_by: z, b.k }",
      ]) {
         const refusal = await refusalOf(query);
         expect(refusal).toMatchObject({
            named: undefined,
            says: "This query is refused",
            logged: "base_t",
         });
         expect(refusal.answer).not.toContain("base_t");
      }
   });

   it("and the table's own source to who may see every source", async () => {
      expect(
         await refusalOf("run: joining -> { group_by: b.k }", true),
      ).toMatchObject({ named: "base_t", says: "Source base_t is refused" });
   });
});

/** With no index.malloy every source is listed; what is stored is private to `v`. */
const UNCURATED = {
   "t.csv": "k,n\na,1\n",
   "m.malloy": `source: raw is duckdb.table('t.csv')
source: v is raw extend {
  measure: total is n.sum()
  ${REFUSE}
  view: stored_v is { group_by: k; aggregate: total }
}
source: r is raw extend {
  #(rollup) grain=[k] freshness.window="1h" freshness.fallback="refuse"
  measure: total is n.sum()
}
${REFUSE}
query: q is raw -> { group_by: k }
`,
};

describe("a generated name is never given", () => {
   it("for a stored view, a rollup or a stored query, whoever asks", async () => {
      const loaded = await loadTempPackage(UNCURATED);
      try {
         const says: Record<string, string> = {};
         for (const [what, query] of [
            ["view", "run: v -> stored_v"],
            ["rollup", "run: r -> { group_by: k; aggregate: total }"],
            ["query", "run: q"],
         ]) {
            for (const includeHiddenFilesAndSources of [false, true]) {
               const error = await loaded.pkg
                  .getModel("m.malloy")!
                  .runQuery(
                     unrecordedAudit(),
                     { query },
                     QueryPrivileges.of({ includeHiddenFilesAndSources }),
                  )
                  .then(
                     () => undefined,
                     (thrown: unknown) => thrown,
                  );
               if (!(error instanceof SourceRefusedError)) throw error;
               expect(error.message).not.toMatch(/__(view|query|rollup)/);
               says[`${what} ${includeHiddenFilesAndSources}`] =
                  error.message.split(":")[0];
            }
         }
         expect(says).toEqual({
            "view false": "Source v is refused",
            "view true": "Source v is refused",
            "rollup false": "Source r is refused",
            "rollup true": "Source r is refused",
            "query false": "This query is refused",
            "query true": "This query is refused",
         });
      } finally {
         await loaded.cleanup();
      }
   });

   it("nor does the finding's id depend on a source that is not listed", async () => {
      const idOf = async (hidden: string) => {
         const loaded = await loadTempPackage(
            Object.fromEntries(
               Object.entries(FILES).map(([file, text]) => [
                  file,
                  text.replaceAll("base_t", hidden),
               ]),
            ),
         );
         try {
            const error = await loaded.pkg
               .getModel("index.malloy")!
               .runQuery(unrecordedAudit(), {
                  query: "run: joining -> { group_by: b.k }",
               })
               .then(
                  () => undefined,
                  (thrown: unknown) => thrown,
               );
            if (!(error instanceof SourceRefusedError)) throw error;
            return error.finding.id;
         } finally {
            await loaded.cleanup();
         }
      };
      expect(await idOf("one_t")).toBe(await idOf("other_t"));
   });
});

describe("refusedSourceName", () => {
   it("takes the first name that the caller may see", () => {
      const sees =
         (...names: string[]) =>
         (name: string) =>
            names.includes(name);
      expect(refusedSourceName("a", "b", sees("a", "b"))).toBe("a");
      expect(refusedSourceName("a", "b", sees("b"))).toBe("b");
      expect(refusedSourceName(undefined, "b", sees("b"))).toBe("b");
      expect(refusedSourceName("a", "b", sees())).toBeUndefined();
   });
});
