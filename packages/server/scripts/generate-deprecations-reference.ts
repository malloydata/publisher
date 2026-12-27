// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Rewrites the generated part of docs/deprecations.md, and the counter list
 * in docs/publisher-v1.md §5, from the deprecation register
 * (src/deprecations/registry.ts). src/deprecations/reference.spec.ts fails
 * until this has been run after a register change.
 */
import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";
import {
   COUNTERS_END,
   COUNTERS_START,
   REFERENCE_END,
   REFERENCE_START,
   withCountersList,
   withDeprecationsReference,
} from "../src/deprecations/reference";

const repo = path.resolve(
   path.dirname(fileURLToPath(import.meta.url)),
   "../../..",
);

function rewrite(
   file: string,
   start: string,
   end: string,
   generate: (doc: string) => string,
): void {
   const before = fs.readFileSync(file, "utf8");
   if (!before.includes(start) || !before.includes(end)) {
      throw new Error(`${file} has no generated deprecations part to rewrite`);
   }
   const after = generate(before);
   if (after !== before) fs.writeFileSync(file, after);
   console.log(after === before ? `${file} is up to date` : `Updated ${file}`);
}

// The reference, or another file a test names.
rewrite(
   process.argv[2] ?? path.join(repo, "docs/deprecations.md"),
   REFERENCE_START,
   REFERENCE_END,
   withDeprecationsReference,
);
if (process.argv[2] === undefined) {
   rewrite(
      path.join(repo, "docs/publisher-v1.md"),
      COUNTERS_START,
      COUNTERS_END,
      withCountersList,
   );
}
