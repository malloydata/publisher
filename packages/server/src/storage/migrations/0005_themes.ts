// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.0.220 (#786): the instance-wide theme edited by the in-app Theme Editor,
// at most one row (id = "default", written with INSERT ON CONFLICT).
// publisher.config.json's `theme` block is only a boot seed written when this
// table is empty, so the editor's saves win over the file.

import type { Migration } from "./migration";

export const themes: Migration = {
   id: 5,
   name: "themes",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS themes (
         id VARCHAR PRIMARY KEY,
         payload JSON NOT NULL,
         created_at TIMESTAMP NOT NULL,
         updated_at TIMESTAMP NOT NULL
      )
      `,
   ],
};
