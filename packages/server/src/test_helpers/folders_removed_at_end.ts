// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** bun:test preload: no folder of folders_for_run.ts outlives the last spec. */

import { afterAll } from "bun:test";
import { removeFoldersOfRun } from "./folders_for_run";

afterAll(removeFoldersOfRun);
