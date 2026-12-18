// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The search index embeds one keyphrase per field (retrieval/index/
// keyphrases.ts). A model-written one is kept by the hash of everything the
// model was shown, not by field, so putting an edit back finds the phrase
// written before it. `used_at` is when a build last used the row; a build
// deletes the package's rows no build has used for 30 days.
//
// The doc split and the generated questions are gone, but `doc_parts` and
// `node_questions` stay, rows included: the release before reads them, and
// a package delete still clears them (ENGINE_TABLES).

import type { Migration } from "./migration";

export const fieldKeyphrases: Migration = {
   id: 30,
   name: "field_keyphrases",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS field_keyphrases (
         environment_name VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         input_hash VARCHAR NOT NULL,
         model VARCHAR NOT NULL,
         keyphrase VARCHAR NOT NULL,
         used_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_name, package_name, input_hash)
      )
      `,
   ],
};
