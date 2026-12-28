// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe } from "bun:test";
import { buildMarkCases } from "../../../test_helpers/extract_build_mark_cases";
import { fileLake } from "../../../test_helpers/extract_lake";

describe("the id a build writes in its commit", () => {
   buildMarkCases(fileLake);
});
