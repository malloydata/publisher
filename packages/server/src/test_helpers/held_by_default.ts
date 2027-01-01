// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * bun:test preload: an environment that a spec makes by itself, with no store that
 * started, has a holder of its own at its first load. The boot gives a server's its
 * holder. Loaded then, not here, so a spec's own module mocks come first,
 * but in no load's async context, which a module may keep from when it loads.
 * Its folder is removed after the last spec.
 */

import { AsyncLocalStorage } from "async_hooks";
import type { Environment } from "../service/environment/environment";
import { afterAll } from "bun:test";
import { setHolderForSpecs } from "../service/environment/holder_for_specs";
import { removeFoldersOfRun } from "./folders_for_run";

afterAll(removeFoldersOfRun);

const outsideLoads = AsyncLocalStorage.snapshot();

setHolderForSpecs((environment) => {
   const { holderForSpecs } = outsideLoads(
      () =>
         // eslint-disable-next-line @typescript-eslint/no-require-imports -- an import() is not synchronous
         require("./holder_for_specs") as typeof import("./holder_for_specs"),
   );
   return holderForSpecs(environment as Environment);
});
