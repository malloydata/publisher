// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.0.206 (1673e281c, two-round materialization): a run's build manifest is
// held on its row, returned inline on the resource.
//
// The `build_manifests` table it replaced is left in place on a store that
// has it: nothing reads it, and dropping was never part of the change.

import type { Migration } from "./migration";

export const materializationsManifest: Migration = {
   id: 4,
   name: "materializations_manifest",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE materializations ADD COLUMN IF NOT EXISTS manifest JSON",
   ],
};
