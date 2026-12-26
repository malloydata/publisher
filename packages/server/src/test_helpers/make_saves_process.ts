// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A process of its own that makes the saves of the job in its first argument. */

import { makeSaves } from "../service/compile/saves/make_saves";

console.log(JSON.stringify(await makeSaves(JSON.parse(process.argv[2]))));
