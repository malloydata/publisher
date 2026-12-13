// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.2.4 (#1028): an entity's name and its documentation are embedded
// separately, so `facet` joins the embedding cache's key. Dropped and
// recreated: wiping this cache only costs re-embedding.

import { logger } from "../../logger";
import { hasRows, tableColumns } from "./introspect";
import type { Migration } from "./migration";

export const entityEmbeddingsFacet: Migration = {
   id: 11,
   name: "entity_embeddings_facet",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS entity_embeddings (
         environment_name VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         entity_kind VARCHAR NOT NULL,
         entity_source VARCHAR NOT NULL,
         entity_name VARCHAR NOT NULL,
         facet VARCHAR NOT NULL,
         model_path VARCHAR NOT NULL,
         content_hash VARCHAR NOT NULL,
         embedding_model VARCHAR NOT NULL,
         dims INTEGER NOT NULL,
         embedding FLOAT[] NOT NULL,
         updated_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_name, package_name, entity_kind, entity_source, entity_name, facet)
      )
      `,
   ],
   run: async (tx, applyStatements) => {
      const columns = await tableColumns(tx, "entity_embeddings");
      if (columns.length > 0 && !columns.some((c) => c.name === "facet")) {
         if (await hasRows(tx, "entity_embeddings")) {
            logger.info(
               "Re-keying the semantic entity cache onto (…, facet) so an entity's name and documentation are embedded separately; each package re-embeds once on its next getContext call",
            );
         }
         await tx.run("DROP TABLE entity_embeddings");
      }
      await applyStatements();
   },
};
