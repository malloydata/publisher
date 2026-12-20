// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The perSource fixture with its index built: the bag-of-words stub embedder (texts
 * sharing words are close, so scores are stable and readable), no LLM, and a
 * stand-in warehouse for the two `#(index)` dimensions.
 */

import { DEFAULT_PER_SOURCE_SETTINGS } from "../service/package/package_retrieval_settings";
import { createCatalogTables } from "../storage/duckdb/schema";
import {
   buildPerSourceIndex,
   type PerSourceIndex,
} from "../retrieval/index/index_build";
import type { IndexValueFetcher } from "../retrieval/index/values_index";
import {
   compilePerSourceFixture,
   openTempDb,
   type PerSourceFixture,
} from "./per_source_fixture";
import { stubEmbeddingProvider } from "./get_context_llm_harness";

/** Stands in for the warehouse: the fixture's two #(index) dimensions. */
export const PER_SOURCE_VALUES: Record<
   string,
   Array<{ value: string; count: number }>
> = {
   "cities.city": [
      { value: "Denver", count: 3 },
      { value: "Boulder", count: 1 },
   ],
   "flights.arrives_at": [
      { value: "Denver International (DIA)", count: 10 },
      { value: "Chicago O'Hare (ORD)", count: 5 },
   ],
};

export const perSourceValueFetcher: IndexValueFetcher = async (req) => {
   const all = PER_SOURCE_VALUES[`${req.source}.${req.dimension}`] ?? [];
   return {
      values: all.slice(0, req.limit),
      truncated: all.length > req.limit,
   };
};

export interface PerSourceIndexFixture extends PerSourceFixture {
   index: PerSourceIndex;
   close: () => Promise<void>;
}

/** `files` replaces the default fixture (and its imports) with other model files. */
export async function buildPerSourceIndexFixture(
   settings = DEFAULT_PER_SOURCE_SETTINGS,
   files?: Record<string, string>,
): Promise<PerSourceIndexFixture> {
   const fixture = files
      ? await compilePerSourceFixture(files, {})
      : await compilePerSourceFixture();
   const { db, close } = await openTempDb(createCatalogTables);
   const index = await buildPerSourceIndex({
      pkgIndex: fixture.pkgIndex,
      db,
      provider: stubEmbeddingProvider(),
      environmentName: "env",
      packageName: "fixture",
      settings,
      valueRead: {
         environmentStore: {} as never,
         fetcher: perSourceValueFetcher,
      },
   });
   return { ...fixture, index, close };
}
