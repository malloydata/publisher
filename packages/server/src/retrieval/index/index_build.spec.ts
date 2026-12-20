// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DuckDBConnection as MalloyDuckDB } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { Model } from "../../service/package/model";
import { DEFAULT_PACKAGE_RETRIEVAL } from "../../service/package/package_retrieval_settings";
import { getPackageIndex } from "../model/package_entities";
import { storeServing } from "../../test_helpers/get_context_join_fixture";
import { setRetrievalConfig } from "../config";
import { DEFAULT_PER_SOURCE_SETTINGS } from "../../service/package/package_retrieval_settings";
import { createCatalogTables } from "../../storage/duckdb/schema";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import {
   compilePerSourceFixture,
   openTempDb,
   type PerSourceFixture,
} from "../../test_helpers/per_source_fixture";
import { perSourceValueFetcher } from "../../test_helpers/per_source_index_fixture";
import {
   scriptedChat,
   stubEmbeddingProvider,
} from "../../test_helpers/get_context_llm_harness";
import { deleteEngineRows, ENGINE_TABLES } from "./catalog_store";
import { buildPerSourceIndex } from "./index_build";
import { callerKeyOf, lockedSourcesFor } from "./values_index";
import { KeywordIndex, FIELD_KEYWORD_WEIGHTS, stem, terms } from "./keyword";
import { VectorSyncError, type VectorProgress } from "./vectors";
import { SyncRequestBudget } from "../llm/llm_calls";

describe("keyword index", () => {
   it("splits names the way a person reads them and stems lightly", () => {
      expect(terms("custId total_sales orders shipped running cities")).toEqual(
         ["cust", "id", "sale", "order", "ship", "run", "city"],
      );
      expect(stem("fulfilled")).toBe("fulfill");
   });

   it("ranks by weighted BM25 within what `allow` admits", () => {
      // A field's columns: name, name again at a lower weight, doc.
      const field = (key: string, name: string, doc: string) => ({
         key,
         columns: [name, name, doc],
      });
      const index = new KeywordIndex(FIELD_KEYWORD_WEIGHTS, [
         field("a", "flight_count", "Number of flights."),
         field("b", "city", "City name."),
         field("c", "arrives_at", "Airport the flight lands at."),
      ]);
      const hits = index.search("flights to Denver", () => true);
      expect(hits.map((h) => h.key)).toEqual(["a", "c"]);
      expect(
         index.search("flights", (k) => k !== "a").map((h) => h.key),
      ).toEqual(["c"]);
   });

   it("weighs a word in the name above the same word in a doc", () => {
      const index = new KeywordIndex(FIELD_KEYWORD_WEIGHTS, [
         {
            key: "in_doc",
            columns: ["total", "total", "Sum of the shipping fee."],
         },
         {
            key: "in_name",
            columns: ["shipping_fee", "shipping_fee", "Money."],
         },
      ]);
      expect(index.search("shipping", () => true).map((h) => h.key)).toEqual([
         "in_name",
         "in_doc",
      ]);
   });
});

describe("index build", () => {
   let fixture: PerSourceFixture;
   let db: DuckDBConnection;
   let close: () => Promise<void>;
   beforeEach(async () => {
      fixture = await compilePerSourceFixture();
      ({ db, close } = await openTempDb(createCatalogTables));
   });
   afterEach(async () => close());

   const build = (llm?: Parameters<typeof buildPerSourceIndex>[0]["llm"]) =>
      buildPerSourceIndex({
         pkgIndex: fixture.pkgIndex,
         db,
         provider: stubEmbeddingProvider(),
         environmentName: "env",
         packageName: "fixture",
         settings: DEFAULT_PER_SOURCE_SETTINGS,
         ...(llm ? { llm } : {}),
      });

   it("embeds every row again when the requested vector length changes", async () => {
      const first = await build();
      expect(first.report.vectors.reused).toBe(0);
      // The same model, asked for another length (EMBEDDING_DIMENSIONS).
      const resized = Object.defineProperty(
         Object.create(stubEmbeddingProvider()),
         "dimensions",
         { value: 64 },
      );
      const again = await buildPerSourceIndex({
         pkgIndex: fixture.pkgIndex,
         db,
         provider: resized,
         environmentName: "env",
         packageName: "fixture",
         settings: DEFAULT_PER_SOURCE_SETTINGS,
      });
      expect(again.report.vectors.reused).toBe(0);
      expect(again.report.vectors.embedded).toBe(first.report.vectors.rows);
   });

   it("sends no LLM request once a budget shared with an earlier step is spent", async () => {
      const chat = scriptedChat(() => "{}");
      // Source summaries spent the build's whole maxCallsPerSync.
      const budget = new SyncRequestBudget(0);
      const built = await buildPerSourceIndex({
         pkgIndex: fixture.pkgIndex,
         db,
         provider: stubEmbeddingProvider(),
         environmentName: "env",
         packageName: "fixture",
         settings: DEFAULT_PER_SOURCE_SETTINGS,
         llm: { chat: chat.model, concurrency: 1, maxCallsPerSync: 100 },
         budget,
      });
      expect(chat.prompts).toHaveLength(0);
      expect(built.report.keyphrases.written).toBe(0);
      expect(built.report.keyphrases.skipped).toBe(
         "the per-sync LLM call limit ran out",
      );
   });

   it("embeds one keyphrase row per field and none for a source, and reuses every row on a rebuild", async () => {
      const first = await build();
      // 43 fields (30 dimensions, 7 measures, 2 views, 4 joins); 8 sources.
      expect(first.report.vectors).toEqual({
         rows: 43,
         embedded: 43,
         reused: 0,
         deleted: 0,
         charsEmbedded: first.report.vectors.charsEmbedded,
         dims: 64,
      });
      expect(
         [...first.vectors.keys()].some((k) => k.startsWith("source:")),
      ).toBe(false);
      expect(
         [...first.vectors.values()].every(
            (facets) => facets.length === 1 && facets[0]!.facet === "keyphrase",
         ),
      ).toBe(true);
      // With no LLM: a short doc as written; a long one's first sentence.
      expect(first.report.keyphrases.skipped).toBe("no LLM is configured");
      expect(
         first.keyphrases.get("dimension:orders@shop.malloy:is_fulfilled"),
      ).toBe("The order has shipped.");
      // A long doc without a model: its first sentence, not its rule.
      expect(first.keyphrases.get("measure:orders@shop.malloy:sales")).toBe(
         "Order amount in dollars.",
      );
      const second = await build();
      expect(second.report.vectors).toMatchObject({
         rows: 43,
         embedded: 0,
         reused: 43,
         deleted: 0,
      });
   });

   it("reports the vectors step's progress after each stored batch, and reused rows at once", async () => {
      const batched = Object.defineProperty(
         Object.create(stubEmbeddingProvider()),
         "maxBatch",
         { value: 20 },
      );
      const seen: VectorProgress[] = [];
      const run = () =>
         buildPerSourceIndex({
            pkgIndex: fixture.pkgIndex,
            db,
            provider: batched,
            environmentName: "env",
            packageName: "fixture",
            settings: DEFAULT_PER_SOURCE_SETTINGS,
            onVectorProgress: (p) => seen.push(p),
         });
      await run();
      // One derived row per node, so rows and entities move together here.
      expect(seen.map((p) => [p.embeddedRows, p.embeddedEntities])).toEqual([
         [0, 0],
         [20, 20],
         [40, 40],
         [43, 43],
      ]);
      expect(
         new Set(seen.map((p) => `${p.totalRows}/${p.totalEntities}`)),
      ).toEqual(new Set(["43/43"]));
      seen.length = 0;
      await run();
      expect(seen).toEqual([
         {
            totalRows: 43,
            embeddedRows: 43,
            totalEntities: 43,
            embeddedEntities: 43,
         },
      ]);
   });

   it("names the vectors step, its progress and the deadline when embedding fails", async () => {
      const stub = stubEmbeddingProvider();
      const failing = Object.create(stub) as typeof stub;
      const deadlines: number[] = [];
      failing.embedBatch = async (_texts, timeoutMs) => {
         deadlines.push(timeoutMs);
         throw new Error("Embedding request failed: timed out after 30000ms");
      };
      const build = () =>
         buildPerSourceIndex({
            pkgIndex: fixture.pkgIndex,
            db,
            provider: failing,
            environmentName: "env",
            packageName: "fixture",
            settings: DEFAULT_PER_SOURCE_SETTINGS,
         }).then(
            () => undefined,
            (e: Error) => e,
         );
      const err = await build();
      expect(err).toBeInstanceOf(VectorSyncError);
      expect(err!.message).toBe(
         "The vectors step failed after embedding 0 of 43 new rows (0 reused): " +
            "Embedding request failed: timed out after 30000ms. Each embedding request of up to " +
            "256 rows has a 30000 ms deadline (retrieval.embedding.timeoutMs), and a timeout, a 429 " +
            "or a 5xx is retried up to 5 attempts. The rows already embedded are stored, so the " +
            "next build embeds only the rest.",
      );

      setRetrievalConfig({
         embedding: { queryPrefix: "", documentPrefix: "", timeoutMs: 120_000 },
      });
      try {
         expect((await build())!.message).toContain(
            "has a 120000 ms deadline (retrieval.embedding.timeoutMs)",
         );
      } finally {
         setRetrievalConfig(undefined);
      }
      expect(deadlines).toEqual([30_000, 120_000]);
   });

   describe("value vectors", () => {
      afterEach(() => setRetrievalConfig(undefined));
      const withValues = (
         settings = DEFAULT_PER_SOURCE_SETTINGS,
         provider = stubEmbeddingProvider(),
      ) =>
         buildPerSourceIndex({
            pkgIndex: fixture.pkgIndex,
            db,
            provider,
            environmentName: "env",
            packageName: "fixture",
            settings,
            valueRead: {
               environmentStore: {} as never,
               fetcher: perSourceValueFetcher,
            },
         });
      const VALUES = [
         "Denver",
         "Boulder",
         "Denver International (DIA)",
         "Chicago O'Hare (ORD)",
      ];

      it("embeds no stored value when there is no embedding provider, and says why", async () => {
         const built = await withValues(
            DEFAULT_PER_SOURCE_SETTINGS,
            null as never,
         );
         expect(built.values.embedded).toBe(0);
         expect(built.report.valueVectors).toMatchObject({
            values: 4,
            embedded: 0,
            skipped: "no embedding provider is configured",
         });
         const rows = await db.all("SELECT * FROM value_embeddings");
         expect(rows).toEqual([]);
      });

      it("reads no stored value when the operator turned value search off", async () => {
         setRetrievalConfig({ dimensionValues: { enabled: false } });
         const built = await withValues();
         expect(built.values.size).toBe(0);
         expect(built.report.values).toEqual({
            skipped:
               "retrieval.dimensionValues.enabled is false in publisher.config.json",
         });
      });

      it("leaves no row in any engine table once the package is deleted", async () => {
         await withValues();
         const count = async (table: string) =>
            Number(
               (
                  await db.all<{ n: number }>(
                     `SELECT count(*) AS n FROM ${table} WHERE environment_name = 'env' AND package_name = 'fixture'`,
                  )
               )[0].n,
            );
         expect(await count("dimension_values")).toBeGreaterThan(0);
         expect(await count("value_embeddings")).toBeGreaterThan(0);
         await deleteEngineRows(db, "env", "fixture");
         for (const table of ENGINE_TABLES) {
            expect([table, await count(table)]).toEqual([table, 0]);
         }
      });

      it("embeds each distinct stored value once, and reuses them on a rebuild", async () => {
         const first = await withValues();
         expect(first.values.distinctValues()).toEqual(VALUES);
         expect(first.values.embedded).toBe(4);
         expect(first.report.valueVectors).toEqual({
            values: 4,
            embedded: 4,
            reused: 0,
            deleted: 0,
            charsEmbedded: VALUES.join("").length,
            ms: first.report.valueVectors.ms,
         });
         const rows = await db.all<{ node_key: string; facet: string }>(
            "SELECT node_key, facet FROM value_embeddings ORDER BY node_key",
         );
         expect(rows.map((r) => [r.node_key, r.facet])).toEqual(
            [...VALUES].sort().map((v) => [v, "value"]),
         );
         // The field rows are untouched by the value rows.
         expect(first.report.vectors.rows).toBe(43);
         const second = await withValues();
         expect(second.report.valueVectors).toMatchObject({
            embedded: 0,
            reused: 4,
         });
         expect(second.values.embedded).toBe(4);
      });

      it("embeds nothing with valueEmbeddings off", async () => {
         const off = await withValues({
            ...DEFAULT_PER_SOURCE_SETTINGS,
            valueEmbeddings: false,
         });
         expect(off.report.valueVectors).toEqual({
            values: 4,
            embedded: 0,
            reused: 0,
            deleted: 0,
            charsEmbedded: 0,
            ms: 0,
            skipped: "retrieval.perSource.valueEmbeddings is false",
         });
         expect(off.values.embedded).toBe(0);
         const rows = await db.all("SELECT * FROM value_embeddings");
         expect(rows).toEqual([]);
      });

      it("keeps the build when the values cannot be embedded, and says so", async () => {
         const stub = stubEmbeddingProvider();
         const failing = Object.create(stub) as typeof stub;
         failing.embedBatch = async (texts, timeoutMs, retry) => {
            if (texts.includes("Boulder")) throw new Error("rate limited");
            return stub.embedBatch(texts, timeoutMs, retry);
         };
         const built = await withValues(DEFAULT_PER_SOURCE_SETTINGS, failing);
         expect(built.report.vectors.embedded).toBe(43);
         expect(built.values.embedded).toBe(0);
         expect(built.report.valueVectors.failure).toStartWith(
            "The value vectors step failed after embedding 0 of 4 new rows (0 reused): rate limited.",
         );
      });
   });

   it("sends no keyphrase to the model when the package turns keyphrases off, or nothing would embed them", async () => {
      const chat = scriptedChat(() => JSON.stringify({ keyphrase: "kp." }));
      const llm = { chat: chat.model, concurrency: 2, maxCallsPerSync: 100 };
      const off = await buildPerSourceIndex({
         pkgIndex: fixture.pkgIndex,
         db,
         provider: stubEmbeddingProvider(),
         environmentName: "env",
         packageName: "fixture",
         settings: { ...DEFAULT_PER_SOURCE_SETTINGS, keyphrases: false },
         llm,
      });
      expect(chat.prompts).toHaveLength(0);
      expect(off.report.keyphrases.skipped).toBe(
         "retrieval.perSource.keyphrases is false",
      );
      const unembedded = await buildPerSourceIndex({
         pkgIndex: fixture.pkgIndex,
         db,
         provider: null,
         environmentName: "env",
         packageName: "fixture",
         settings: DEFAULT_PER_SOURCE_SETTINGS,
         llm,
      });
      expect(chat.prompts).toHaveLength(0);
      expect(unembedded.report.keyphrases.skipped).toContain(
         "no embedding provider",
      );
   });

   it("embeds the keyphrase the model writes for a field with a long doc or none", async () => {
      const chat = scriptedChat((prompt) => {
         const name = /^Field name: (.*)$/m.exec(prompt)?.[1];
         return JSON.stringify({ keyphrase: `kp ${name}.` });
      });
      const index = await build({
         chat: chat.model,
         concurrency: 2,
         maxCallsPerSync: 100,
      });
      expect(index.report.keyphrases).toMatchObject({
         fields: 43,
         fromDoc: 12,
         fallback: 0,
      });
      expect(index.report.keyphrases.written).toBe(31);
      expect(index.keyphrases.get("measure:orders@shop.malloy:sales")).toBe(
         "kp sales.",
      );
      expect(index.report.vectors.rows).toBe(43);
   });
});

describe("the value index on a model with access gates", () => {
   // Every gated source here carries an #(index) dimension, so only the
   // derivation of `gated` and `partitionKey` (catalogInputOf) decides which
   // are read.
   const GATED_FILES: Record<string, string> = {
      "gates.malloy": `##! experimental.givens
given:
  ROLE :: string
  TENANTS :: string[]

#(authorize) 'analyst' = $ROLE
source: authorized is duckdb.sql("select 'a' as label") extend {
  #(index)
  dimension: tag is label
}

#(access_filter) label in $TENANTS
source: filtered is duckdb.sql("select 'f' as label") extend {
  #(index)
  dimension: tag is label
}

source: authorized_ext is authorized extend {
  #(index)
  dimension: tag2 is label
}

source: open is duckdb.sql("select 'o' as label") extend {
  #(index)
  dimension: tag is label
}

#(access_filter) label = $ROLE
source: keyed is duckdb.sql("select 'k' as label") extend {
  #(index)
  dimension: tag is label
}

#(access_filter) label = $ROLE
source: keyed_join is duckdb.sql("select 'j' as label") extend {
  join_one: authorized on label = authorized.label
  #(index)
  dimension: tag is label
}
`,
      // A #(secure) given is in scope for every source of its file, so each
      // source it defines counts as gated: the safe side. It also imports
      // gates.malloy, so \`open\` is served here too, beside a secure given it
      // cannot read: \`open\` must stay ungated, decided by the file that
      // defines it.
      "secure.malloy": `##! experimental.givens
import "gates.malloy"

#(secure)
given: TENANT :: string is 'w'

source: secure_reader is duckdb.sql("select 's' as label") extend {
  where: label = $TENANT
  #(index)
  dimension: tag is label
}
`,
      "reports.malloy": `import "gates.malloy"

source: imported_ext is authorized extend {
  #(index)
  dimension: tag3 is label
}
`,
   };

   it("reads an ungated or lock-only source, keeps a lock-only one's values under its lock, and skips the rest", async () => {
      // Real Models: the compiled sources carry the gates (getSources), which
      // the compiler-only fixture does not.
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "perSource-gated-"));
      const duckdb = new MalloyDuckDB("duckdb", ":memory:", dir);
      const models = new Map<string, Model>();
      for (const [file, text] of Object.entries(GATED_FILES)) {
         fs.writeFileSync(path.join(dir, file), text);
      }
      for (const file of Object.keys(GATED_FILES)) {
         const model = await Model.create(
            "fixture",
            dir,
            file,
            new Map<string, Connection>([["duckdb", duckdb]]),
         );
         expect(
            (model as unknown as { compilationError?: Error }).compilationError,
         ).toBeUndefined();
         models.set(file, model);
      }
      const pkg = {
         getPackageName: () => "fixture",
         getRetrievalSettings: () => DEFAULT_PACKAGE_RETRIEVAL,
         defaultSkills: () => ({ skills: [], overrides: [] }),
         listModels: async () => [...models.keys()].map((p) => ({ path: p })),
         getModel: (p: string) => models.get(p),
      };
      const pkgIndex = await getPackageIndex(
         new WeakMap(),
         storeServing(pkg),
         "env",
         "fixture",
      );
      const { db, close } = await openTempDb(createCatalogTables);
      const asked: string[] = [];
      try {
         const built = await buildPerSourceIndex({
            pkgIndex,
            db,
            provider: stubEmbeddingProvider(),
            environmentName: "env",
            packageName: "fixture",
            settings: DEFAULT_PER_SOURCE_SETTINGS,
            valueRead: {
               environmentStore: {} as never,
               fetcher: async (req) => {
                  asked.push(`${req.modelPath}:${req.source}.${req.dimension}`);
                  return {
                     values: [{ value: `${req.source}-value`, count: 1 }],
                     truncated: false,
                  };
               },
            },
         });
         // `filtered` (`in`, not `=`) and `secure_reader` (a secure given)
         // stay unread; a lock does not split rows, so the locked sources
         // and their extensions are read.
         expect(asked.sort()).toEqual([
            "gates.malloy:authorized.tag",
            "gates.malloy:authorized_ext.tag",
            "gates.malloy:open.tag",
            "reports.malloy:imported_ext.tag",
         ]);
         expect(
            built.values.values.map((v) => `${v.value}:${v.key ?? "-"}`).sort(),
         ).toEqual([
            "authorized-value:",
            "authorized_ext-value:",
            "imported_ext-value:",
            "open-value:-",
         ]);
         // A source that joins a locked one keys nothing: the search checks
         // only the source's own lock.
         expect(
            built.catalog.sources.get("keyed@gates.malloy")?.partitionKey,
         ).toEqual([{ column: "label", given: "ROLE", type: "string" }]);
         expect(
            built.catalog.sources.get("keyed_join@gates.malloy")?.partitionKey,
         ).toBeUndefined();
         // At search time the lock is the query path's own check.
         const catalog = built.catalog;
         const locked = (givens?: Record<string, unknown>) =>
            lockedSourcesFor(catalog, givens, (p) => models.get(p));
         const names = async (givens?: Record<string, unknown>) => {
            const refused = await locked(givens);
            const key = callerKeyOf(catalog, givens, refused);
            return built.values
               .search("value", (d, k) => k === undefined || key(d) === k)
               .map((m) => m.value)
               .sort();
         };
         expect(await names()).toEqual(["open-value"]);
         expect(await names({ ROLE: "viewer" })).toEqual(["open-value"]);
         expect(await names({ ROLE: "analyst" })).toEqual([
            "authorized-value",
            "authorized_ext-value",
            "imported_ext-value",
            "open-value",
         ]);
      } finally {
         setRetrievalConfig(undefined);
         await close();
         await duckdb.close();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
