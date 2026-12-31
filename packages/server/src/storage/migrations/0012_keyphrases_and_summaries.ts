// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.9.4 (#1302): LLM-written search phrases for entities, and source
// summaries. `entity_keyphrases` is written by nothing now and stays so a
// store keeps its shape. A `source_summaries` row is reused only while its
// `input_hash` (the rendered source and fields, the prompt and the model)
// matches, so an unchanged source costs no LLM call on a restart or reload.

import type { Migration } from "./migration";

export const keyphrasesAndSummaries: Migration = {
   id: 12,
   name: "keyphrases_and_summaries",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS entity_keyphrases (
         environment_name VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         entity_key VARCHAR NOT NULL,
         input_hash VARCHAR NOT NULL,
         prompt_hash VARCHAR NOT NULL,
         model VARCHAR NOT NULL,
         keyphrase VARCHAR NOT NULL,
         created_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_name, package_name, entity_key)
      )
      `,
      `
      CREATE TABLE IF NOT EXISTS source_summaries (
         environment_name VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         model_path VARCHAR NOT NULL,
         source_name VARCHAR NOT NULL,
         input_hash VARCHAR NOT NULL,
         model VARCHAR NOT NULL,
         summary VARCHAR NOT NULL,
         one_line_summary VARCHAR NOT NULL,
         created_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_name, package_name, model_path, source_name)
      )
      `,
   ],
};
