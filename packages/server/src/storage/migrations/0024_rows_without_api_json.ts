// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/publisher-v1.md, step 3: environment and package rows carry no
// API-shaped JSON. Their `metadata` held an API Environment and an empty
// object; nothing reads either back, the release before included (it parses
// the column and never uses it), so each is cleared. The column stays, for
// that release to read.

import type { Migration } from "./migration";

export const rowsWithoutApiJson: Migration = {
   id: 24,
   name: "rows_without_api_json",
   compatibleWithPrior: true,
   statements: [
      "UPDATE environments SET metadata = NULL WHERE metadata IS NOT NULL",
      "UPDATE packages SET metadata = NULL WHERE metadata IS NOT NULL",
   ],
};
