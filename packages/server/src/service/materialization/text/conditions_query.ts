// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The query that conditions are compiled with, to read what they compare. Text alone:
 * it runs nothing.
 */

import { identifier } from "../../core/malloy_text";

/**
 * A query that never runs, over `source` under `conditions`: what is compiled of them
 * stands last in the filters of its source.
 */
export function queryUnderConditions(
   source: string,
   conditions: readonly string[],
): string {
   const where = conditions.map((one) => `(${one}\n)`).join(", ");
   // malloy-text: gate expressions the model declares, each in its own parentheses.
   return `run: ${identifier(source)} extend { where: ${where} } -> { aggregate: conditions_rows is count() }`;
}
