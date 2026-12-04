// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.0.232 (#923): the vector cache of semantic get_context retrieval, one row
// per entity. Re-keyed onto (…, facet) in 0011. Nothing writes it now (the
// engine's vectors are in `catalog_embeddings`, 0014); it stays so a store from
// an earlier release keeps its shape, and deleting a package or environment
// clears its rows (retrieval/index/embedding_index.ts).

import type { Migration } from "./migration";

export const entityEmbeddings: Migration = {
   id: 6,
   name: "entity_embeddings",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS entity_embeddings (
         environment_name VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         entity_kind VARCHAR NOT NULL,
         entity_source VARCHAR NOT NULL,
         entity_name VARCHAR NOT NULL,
         model_path VARCHAR NOT NULL,
         content_hash VARCHAR NOT NULL,
         embedding_model VARCHAR NOT NULL,
         dims INTEGER NOT NULL,
         embedding FLOAT[] NOT NULL,
         updated_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_name, package_name, entity_kind, entity_source, entity_name)
      )
      `,
   ],
};
