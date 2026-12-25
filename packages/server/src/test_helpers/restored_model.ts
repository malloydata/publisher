// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { deserialize, serialize } from "v8";

/**
 * `value` written to bytes and read back, as a compiled model kept on disk
 * would be. The one place the specs that compare a restored model with a
 * fresh compile say how a model is kept: the format of a saved model replaces
 * the two calls here, and those specs then judge it.
 *
 * Whatever stands here must keep which objects are one object. A gate is
 * told from an equal one by the note object it came from.
 */
export function writtenAndReadBack<T>(value: T): T {
   return deserialize(serialize(value)) as T;
}
