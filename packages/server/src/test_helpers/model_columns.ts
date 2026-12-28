// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { ModelDef } from "@malloydata/malloy";
import {
   columnsOfModel,
   type ModelColumns,
} from "../service/inputs/watched_columns";

/** What a capture is told of each of `models`, as the load worker answers it. */
export const modelColumns = (
   models: readonly ModelDef[],
): Promise<ModelColumns[]> =>
   Promise.all(models.map((model) => columnsOfModel(model)));
