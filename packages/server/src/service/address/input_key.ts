// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `inputKey/1`: one input of a model, by what the model asks for: a table's
 * path as written, or the text of a `.sql()`. The key names a stored row, so
 * neither the path nor the text is kept.
 */

import { digest } from "./digest";

export const inputKey = (kind: "table" | "sql", asked: string): string =>
   digest(["inputKey/1", kind, asked]);
