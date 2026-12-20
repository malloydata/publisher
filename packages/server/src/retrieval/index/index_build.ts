// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Stage 0 of find, connect, judge: build everything the request-time stages
 * search, once per package load.
 *
 *   catalog -> keyphrases -> value index -> vectors -> value vectors ->
 *   keyword index
 *
 * A field is embedded by its keyphrase alone (keyphrases.ts), a source is
 * never embedded, and
 * keywords are scored over weighted name, summary and doc columns
 * (keyword.ts).
 *
 * The build runs in a process-wide queue shared by every package (one
 * provider, one rate limit) and its result is held per Package
 * instance, so a reload builds a new one and the old one is dropped with its
 * Package. Every step that calls a model is cached by content, so a reload
 * that changed nothing costs no model call and no embedding.
 *
 * A step that needs the chat model and cannot get it (none configured, or its
 * calls fail) is skipped and named in the build report; the index is still
 * built and still answers. Only an embedding failure fails the build, because
 * without vectors the closeness ranking the find stage leans on is gone.
 */

import type { ChatModel, EmbeddingModel } from "../llm/types";
import type { PerSourceSettings } from "../../service/package/package_retrieval_settings";
import type { PackageLookup } from "../../service/server_root/environment_ports";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { logger } from "../../logger";
import { SyncRequestBudget } from "../llm/llm_calls";
import type { PackageIndex } from "../model/types";
import type { StoredSourceSummary } from "./source_summaries";
import { summaryKey } from "./source_summaries";
import {
   buildCatalog,
   catalogInputOf,
   type Catalog,
   type CatalogNode,
   type CatalogReport,
} from "../model/catalog";
import { catalogReportLine, saveCatalog } from "./catalog_store";
import { resolveKeyphrases, type KeyphraseReport } from "./keyphrases";
import { getDimensionValueSettings } from "../config";
import {
   CatalogKeywordIndex,
   FIELD_KEYWORD_WEIGHTS,
   KeywordIndex,
   SOURCE_KEYWORD_WEIGHTS,
} from "./keyword";
import {
   buildValueIndex,
   ValueIndex,
   type IndexValueFetcher,
   type ValueBuildReport,
} from "./values_index";
import type { ValueRefresh } from "./value_refresh";
import {
   syncVectors,
   type Facet,
   type VectorProgress,
   type VectorRow,
} from "./vectors";

/**
 * Joined copies a field of an unserved source gets on the served sources
 * that reach it (catalog.ts, `unservedCopies`), shortest path first.
 */
const UNSERVED_COPIES = 3;

/**
 * How long after a build that left keyphrases unwritten (the per-sync call
 * budget ran out, or the provider failed) a request starts the next one,
 * which writes more of them.
 */
const KEYPHRASE_RETRY_MS = 60 * 60 * 1000;

/** What the build did, for the load log and the index-status endpoint. */
interface PerSourceBuildReport {
   catalog: CatalogReport;
   summaries: { stored: number; sources: number };
   keyphrases: KeyphraseReport;
   vectors: {
      rows: number;
      embedded: number;
      reused: number;
      deleted: number;
      charsEmbedded: number;
      dims: number;
      skipped?: string;
   };
   keywordDocs: number;
   values: ValueBuildReport | { skipped: string };
   /** The value index's embeddings (`valueEmbeddings`); cost is about charsEmbedded / 4 tokens. */
   valueVectors: {
      values: number;
      embedded: number;
      reused: number;
      deleted: number;
      charsEmbedded: number;
      ms: number;
      skipped?: string;
      failure?: string;
   };
   ms: number;
}

export interface PerSourceIndex {
   catalog: Catalog;
   /** Each field's keyphrase by node key: the text its vector embeds. */
   keyphrases: Map<string, string>;
   /** Embedding rows by field node key, unit length. Empty with no provider. */
   vectors: Map<string, Facet[]>;
   keyword: CatalogKeywordIndex;
   /** Stored values of `#(index)` dimensions. */
   values: ValueIndex;
   /**
    * When the earliest read of a live-source `#(index)` dimension comes due
    * again (value_refresh.ts), in epoch ms; absent with none.
    */
   valuesDueAt?: number;
   /**
    * When a build should try again for the keyphrases this one could not
    * write (the call budget ran out, or the provider failed), in epoch ms;
    * absent when none is missing for that reason.
    */
   keyphrasesDueAt?: number;
   /** One-line summary by source key, when stored. */
   summaries: Map<string, string>;
   /** The provider the vectors were made with; null when there is none. */
   provider: EmbeddingModel | null;
   report: PerSourceBuildReport;
}

/** The model-facing steps, resolved by the caller from the package and the operator's LLM. */
interface PerSourceLlm {
   chat: ChatModel;
   concurrency: number;
   maxCallsPerSync: number;
}

export async function buildPerSourceIndex(args: {
   pkgIndex: PackageIndex;
   db: DuckDBConnection;
   provider: EmbeddingModel | null;
   environmentName: string;
   packageName: string;
   settings: PerSourceSettings;
   llm?: PerSourceLlm;
   /** Stored source summaries by summaryKey(modelPath, source); see source_summaries.ts. */
   storedSummaries?: ReadonlyMap<string, StoredSourceSummary>;
   /** Where `#(index)` dimensions are read from; absent: no values. */
   valueRead?: {
      environmentStore: PackageLookup;
      /** The read; indexValueFetcherFor in production, a stand-in in a spec. */
      fetcher: IndexValueFetcher;
      /** See buildValueIndex's `read.boundData`. */
      boundData?: (node: CatalogNode) => string;
      /** See buildValueIndex's `refresh`. */
      refresh?: (node: CatalogNode) => ValueRefresh;
   };
   /**
    * The build's LLM request budget, shared with the steps that ran before
    * this one (source summaries). Absent: a fresh one of
    * `llm.maxCallsPerSync`.
    */
   budget?: SyncRequestBudget;
   shouldStop?: () => boolean;
   /** Progress of the entity vectors step (not the value vectors). */
   onVectorProgress?: (
      progress: VectorProgress,
      lastWrittenAt?: number,
   ) => void;
}): Promise<PerSourceIndex> {
   const started = Date.now();
   const { db, environmentName, packageName, settings } = args;
   const catalog = buildCatalog({
      ...(await catalogInputOf(args.pkgIndex)),
      unservedCopies: UNSERVED_COPIES,
   });
   const searched = [...catalog.nodes.values()];

   // Summaries: any model path of the source may carry the stored row.
   const summaries = new Map<string, string>();
   for (const source of catalog.sources.values()) {
      for (const modelPath of source.modelPaths) {
         const stored = args.storedSummaries?.get(
            summaryKey(modelPath, source.name),
         );
         if (stored?.oneLineSummary) {
            summaries.set(source.key, stored.oneLineSummary);
            break;
         }
      }
   }

   const budget =
      args.budget ?? new SyncRequestBudget(args.llm?.maxCallsPerSync ?? 0);

   // Keyphrases: the one text embedded per field. Written by the model only
   // when the package allows it and something will embed them.
   const keyphraseLlm =
      args.llm && settings.keyphrases !== false && args.provider
         ? args.llm
         : undefined;
   const noKeyphraseLlm = !args.llm
      ? "no LLM is configured"
      : settings.keyphrases === false
        ? "retrieval.perSource.keyphrases is false"
        : "no embedding provider is configured: a keyphrase is only embedded";
   const kp = await resolveKeyphrases({
      catalog,
      db,
      environmentName,
      packageName,
      ...(keyphraseLlm
         ? {
              llm: {
                 chat: keyphraseLlm.chat,
                 concurrency: keyphraseLlm.concurrency,
                 budget,
              },
           }
         : { noLlmReason: noKeyphraseLlm }),
      ...(args.shouldStop ? { shouldStop: args.shouldStop } : {}),
   });
   const keyphrases = kp.keyphrases;
   const keyphrasesDueAt = kp.incomplete
      ? Date.now() + KEYPHRASE_RETRY_MS
      : undefined;

   // Value index.
   let values = new ValueIndex([]);
   let valuesDueAt: number | undefined;
   // The operator's switch wins over the package's: with value search off,
   // no warehouse value is read at all.
   const valueSettings = getDimensionValueSettings();
   const operatorValues = valueSettings.enabled;
   const valueGivens = valueSettings.givens[packageName];
   let valueReport: PerSourceBuildReport["values"] = {
      skipped: operatorValues
         ? "retrieval.perSource.values is false"
         : "retrieval.dimensionValues.enabled is false in publisher.config.json",
   };
   if (settings.values && operatorValues) {
      const built = await buildValueIndex({
         catalog,
         cap: settings.valueCap,
         db,
         ...(args.valueRead
            ? {
                 read: {
                    environmentStore: args.valueRead.environmentStore,
                    environmentName,
                    packageName,
                    fetcher: args.valueRead.fetcher,
                    ...(args.valueRead.boundData
                       ? { boundData: args.valueRead.boundData }
                       : {}),
                 },
              }
            : {}),
         ...(args.valueRead?.refresh
            ? { refresh: args.valueRead.refresh }
            : {}),
         ...(args.shouldStop ? { shouldStop: args.shouldStop } : {}),
         ...(valueGivens ? { givens: valueGivens } : {}),
      });
      values = built.index;
      valueReport = built.report;
      valuesDueAt = built.valuesDueAt;
   }

   // Vectors: one row per field, its keyphrase. A source has none.
   const rows: VectorRow[] = [];
   for (const node of searched) {
      const text = keyphrases.get(node.key);
      if (node.kind === "source" || !text) continue;
      rows.push({ node: node.key, facet: "keyphrase", text });
   }
   let vectors = new Map<string, Facet[]>();
   let vectorReport: PerSourceBuildReport["vectors"] = {
      rows: rows.length,
      embedded: 0,
      reused: 0,
      deleted: 0,
      charsEmbedded: 0,
      dims: 0,
      ...(args.provider
         ? {}
         : { skipped: "no embedding provider is configured" }),
   };
   if (args.provider) {
      const out = await syncVectors({
         db,
         provider: args.provider,
         environmentName,
         packageName,
         rows,
         ...(args.shouldStop ? { shouldStop: args.shouldStop } : {}),
         ...(args.onVectorProgress
            ? { onProgress: args.onVectorProgress }
            : {}),
      });
      vectors = out.vectors;
      vectorReport = {
         rows: out.rows,
         embedded: out.embedded,
         reused: out.reused,
         deleted: out.deleted,
         charsEmbedded: out.charsEmbedded,
         dims: out.dims,
      };
   }

   // Value vectors: each distinct stored value, embedded once. A failure
   // leaves the values matched by spelling only and is named in the report;
   // the build goes on, unlike a failure of the vectors step above.
   const valueVectorReport = await embedValues({
      db,
      provider: args.provider,
      environmentName,
      packageName,
      values,
      enabled: settings.values && settings.valueEmbeddings,
      ...(args.shouldStop ? { shouldStop: args.shouldStop } : {}),
   });

   // Keyword index: weighted columns, fields and sources apart. A field's
   // name is its first two columns, at two weights.
   const fieldKeywords = new KeywordIndex(
      FIELD_KEYWORD_WEIGHTS,
      searched
         .filter((node) => node.kind !== "source")
         .map((node) => ({
            key: node.key,
            columns: [node.name, node.name, node.doc],
         })),
   );
   const sourceKeywords = new KeywordIndex(
      SOURCE_KEYWORD_WEIGHTS,
      searched
         .filter((node) => node.kind === "source")
         .map((node) => ({
            key: node.key,
            columns: [node.name, summaries.get(node.key) ?? "", node.doc],
         })),
   );
   const keyword = new CatalogKeywordIndex(fieldKeywords, sourceKeywords);

   // A stopping build may hold the model a replacement already superseded:
   // it leaves the stored catalog to the replacement.
   if (!args.shouldStop?.()) {
      try {
         await saveCatalog(
            db,
            environmentName,
            packageName,
            catalog,
            (k) => keyphrases.get(k) ?? "",
         );
      } catch (error) {
         logger.warn(
            "[get_context] The catalog could not be written to its tables",
            {
               environmentName,
               packageName,
               error: error instanceof Error ? error.message : String(error),
            },
         );
      }
   }

   const report: PerSourceBuildReport = {
      catalog: catalog.report,
      summaries: { stored: summaries.size, sources: catalog.sources.size },
      keyphrases: kp.report,
      vectors: vectorReport,
      keywordDocs: keyword.size,
      values: valueReport,
      valueVectors: valueVectorReport,
      ms: Date.now() - started,
   };
   logger.info("[get_context] Built the search index", {
      environmentName,
      packageName,
      catalog: catalogReportLine(catalog.report),
      report,
   });
   return {
      catalog,
      keyphrases,
      vectors,
      keyword,
      values,
      ...(valuesDueAt !== undefined ? { valuesDueAt } : {}),
      ...(keyphrasesDueAt !== undefined ? { keyphrasesDueAt } : {}),
      summaries,
      provider: args.provider,
      report,
   };
}

/** Embed the value index's distinct values into `value_embeddings` and attach them. */
async function embedValues(args: {
   db: DuckDBConnection;
   provider: EmbeddingModel | null;
   environmentName: string;
   packageName: string;
   values: ValueIndex;
   enabled: boolean;
   shouldStop?: () => boolean;
}): Promise<PerSourceBuildReport["valueVectors"]> {
   const started = Date.now();
   const texts = args.values.distinctValues();
   const report: PerSourceBuildReport["valueVectors"] = {
      values: texts.length,
      embedded: 0,
      reused: 0,
      deleted: 0,
      charsEmbedded: 0,
      ms: 0,
   };
   if (!args.enabled) {
      return {
         ...report,
         skipped: "retrieval.perSource.valueEmbeddings is false",
      };
   }
   if (!args.provider) {
      return { ...report, skipped: "no embedding provider is configured" };
   }
   try {
      const out = await syncVectors({
         db: args.db,
         provider: args.provider,
         environmentName: args.environmentName,
         packageName: args.packageName,
         rows: texts.map((t) => ({ node: t, facet: "value", text: t })),
         table: "value_embeddings",
         ...(args.shouldStop ? { shouldStop: args.shouldStop } : {}),
      });
      const byValue = new Map<string, Float32Array>();
      for (const [value, facets] of out.vectors) {
         if (facets[0]) byValue.set(value, facets[0].vec);
      }
      args.values.setVectors(byValue);
      return {
         ...report,
         embedded: out.embedded,
         reused: out.reused,
         deleted: out.deleted,
         charsEmbedded: out.charsEmbedded,
         ms: Date.now() - started,
      };
   } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      logger.warn(
         "[get_context] The stored values could not be embedded; they are matched by spelling only",
         {
            environmentName: args.environmentName,
            packageName: args.packageName,
            error: message,
         },
      );
      return {
         ...report,
         ms: Date.now() - started,
         failure: message.slice(0, 500),
      };
   }
}
