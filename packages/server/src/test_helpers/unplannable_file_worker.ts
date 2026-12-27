// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package-load worker, as production runs it, but for one step of a
 * file's planning: it throws for a file that declares a source named
 * `unplannable`. For a spec that needs a file which compiles and cannot be
 * planned, inside the real worker, where a spec's own spies do not reach.
 * Pass its URL to `new PackageLoadPool(1, url)`.
 */
import { plugin } from "bun";

const SIGNATURE = "export function collectAccessReads(";

plugin({
   name: "unplannable-file",
   setup(build) {
      build.onLoad({ filter: /plan[\\/]access_closure\.ts$/ }, async (args) => {
         const text = await Bun.file(args.path).text();
         if (!text.includes(SIGNATURE)) {
            throw new Error("collectAccessReads moved: update this worker");
         }
         return {
            loader: "ts",
            contents: `${text.replace(SIGNATURE, "function readAccess(")}
export function collectAccessReads(contents: object, out: Set<string>): void {
   if ("unplannable" in contents) throw new Error("boom");
   readAccess(contents, out);
}
`,
         };
      });
   },
});

await import("../service/package/load/package_load_worker");
