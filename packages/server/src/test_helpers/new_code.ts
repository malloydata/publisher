// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect } from "bun:test";

/**
 * A wire finding read by its 0.29 `<route>-<problem>` code. Through 0.29.x a
 * renamed finding answers its 0.28 code as `code` and lists the new code
 * second in `codes` (former_codes.ts); a spec about what a finding says, not
 * about the rename, reads it by the new code. Checks the shape first: `codes`
 * leads with `code`. Remove with the 0.28 codes in 0.30.0, when `code` is
 * the new code.
 */
export function byNewCode<T extends { code?: string; codes?: string[] }>(
   finding: T,
): T {
   if (finding.code === undefined) return finding;
   expect(finding.codes?.[0]).toBe(finding.code);
   const renamed = (finding.codes?.length ?? 0) > 1;
   const { codes: _codes, ...rest } = finding;
   return { ...rest, code: renamed ? finding.codes![1] : finding.code } as T;
}
