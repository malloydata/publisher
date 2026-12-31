// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.12.0 (#1469): the find, connect, judge engine's catalog
// (retrieval/model/catalog.ts): one row per node and per edge of a package,
// rewritten whole when the package loads; its index-time LLM output (doc
// parts, node questions); its embeddings, one row per (node, facet); the
// stored values of `#(index)` dimensions and their embeddings. The engine
// searches its in-memory copy; losing these costs only a rebuild.

import type { Migration } from "./migration";

export const retrievalCatalog: Migration = {
   id: 14,
   name: "retrieval_catalog",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS catalog_nodes (
         environment_name VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         node_key VARCHAR NOT NULL,
         entity_id VARCHAR NOT NULL,
         kind VARCHAR NOT NULL,
         source_key VARCHAR NOT NULL,
         name VARCHAR NOT NULL,
         model_paths VARCHAR NOT NULL,
         derived_text VARCHAR NOT NULL,
         updated_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_name, package_name, node_key)
      )
      `,
      `
      CREATE TABLE IF NOT EXISTS catalog_edges (
         environment_name VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         kind VARCHAR NOT NULL,
         from_key VARCHAR NOT NULL,
         to_key VARCHAR NOT NULL,
         path VARCHAR NOT NULL,
         PRIMARY KEY (environment_name, package_name, kind, from_key, to_key, path)
      )
      `,
      `
      CREATE TABLE IF NOT EXISTS doc_parts (
         environment_name VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         item_key VARCHAR NOT NULL,
         input_hash VARCHAR NOT NULL,
         prompt_hash VARCHAR NOT NULL,
         model VARCHAR NOT NULL,
         output VARCHAR NOT NULL,
         created_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_name, package_name, item_key)
      )
      `,
      `
      CREATE TABLE IF NOT EXISTS node_questions (
         environment_name VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         item_key VARCHAR NOT NULL,
         input_hash VARCHAR NOT NULL,
         prompt_hash VARCHAR NOT NULL,
         model VARCHAR NOT NULL,
         output VARCHAR NOT NULL,
         created_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_name, package_name, item_key)
      )
      `,
      `
      CREATE TABLE IF NOT EXISTS catalog_embeddings (
         environment_name VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         node_key VARCHAR NOT NULL,
         facet VARCHAR NOT NULL,
         content_hash VARCHAR NOT NULL,
         embedding_model VARCHAR NOT NULL,
         dims INTEGER NOT NULL,
         embedding FLOAT[] NOT NULL,
         updated_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_name, package_name, node_key, facet)
      )
      `,
      `
      CREATE TABLE IF NOT EXISTS dimension_values (
         environment_name VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         dimension_key VARCHAR NOT NULL,
         value VARCHAR NOT NULL,
         normalized VARCHAR NOT NULL,
         count BIGINT NOT NULL,
         origin VARCHAR NOT NULL,
         updated_at TIMESTAMP NOT NULL
      )
      `,
      `
      CREATE TABLE IF NOT EXISTS value_embeddings (
         environment_name VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         node_key VARCHAR NOT NULL,
         facet VARCHAR NOT NULL,
         content_hash VARCHAR NOT NULL,
         embedding_model VARCHAR NOT NULL,
         dims INTEGER NOT NULL,
         embedding FLOAT[] NOT NULL,
         updated_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_name, package_name, node_key, facet)
      )
      `,
   ],
};
