// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `drop-storage-materialized-table` for an extract's head table, over a
 * DuckLake catalog in a DuckDB file. The cases are orphan_head_cases.ts's.
 */

import { describe } from "bun:test";
import { fileLake } from "../../../test_helpers/extract_lake";
import { orphanHeadCases } from "../../../test_helpers/orphan_head_cases";

describe("the drop of an extract's head table", () => {
   orphanHeadCases(fileLake, false);
});
