// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Findings whose reproductions wait on a private advisory. Each becomes a
 * spec like its neighbours here once the advisory is published.
 */

import { describe, it } from "bun:test";

describe("Malloy behaviours pending a private advisory", () => {
   it.todo("F1: pinned once its private advisory is published");
   it.todo("F2: pinned once its private advisory is published");
   it.todo("A14 parse cost: pinned once its private advisory is published");
   it.todo("Sq1 (MySQL): pinned once its private advisory is published");
});
