// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The materialization rewriters' name helper over the statement tokens of the Malloy lexer core (`service/core/malloy_lexer_core.ts`).
 *
 * Pure.
 */

import type { Token } from "../../core/malloy_lexer_core";

/** Whether `t` can name a definition: a word or a quoted identifier. */
export function isName(t: Token | undefined): t is Token {
   return !!t && (t.kind === "word" || t.text.startsWith("`"));
}
