// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as path from "path";

/**
 * When one package's in-memory DuckDB ends and the next one's begins. The copies
 * of a package that replace one another (a reload, a version evicted and loaded
 * again) share the sandbox of its folder, and with it the tables stored there. A
 * package that is unloaded or deleted leaves the folder to whatever is added next,
 * which may be another package, while its own copies still drain. So each ending
 * starts a new era of the folder, and a sandbox is shared only within one
 * (`DuckDBIsolationScope.era`).
 *
 * It keeps one number for each folder that a package was unloaded from.
 */
export class PackageSandboxEras {
   private readonly ended = new Map<string, number>();

   /** The package, or the version, served from `folder` is unloaded or deleted. */
   public end(folder: string): void {
      const at = path.resolve(folder);
      this.ended.set(at, (this.ended.get(at) ?? 0) + 1);
   }

   /** Every version placed in `packageFolder` is deleted, loaded or not. */
   public endVersions(packageFolder: string): void {
      this.end(path.join(packageFolder, "*"));
   }

   /** The era of `folder` now; undefined until one has ended there. */
   public of(folder: string): string | undefined {
      const at = path.resolve(folder);
      const own = this.ended.get(at) ?? 0;
      const withPackage = this.ended.get(path.join(path.dirname(at), "*")) ?? 0;
      return own || withPackage ? `${own}.${withPackage}` : undefined;
   }
}
