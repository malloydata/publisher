// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { externalEnv } from "./settings/external";

/**
 * The guard every test seam opens with: a hook that resets module state,
 * overrides a check, a timer or a limit, or reads a counter only specs read.
 * It throws outside a test process (`NODE_ENV=test`, which `bun test` sets),
 * so no production caller can reach one. test_seam_ratchet.spec.ts fails on
 * a seam that does not call it first.
 */
export function assertTestSeam(name: string): void {
   if (externalEnv("NODE_ENV") !== "test") {
      throw new Error(
         `${name} is a test seam: it runs only under NODE_ENV=test`,
      );
   }
}
