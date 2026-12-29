// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { MalloyConfig } from "@malloydata/malloy";
import {
   getPackageLoadPool,
   type LoadPackageOutcome,
   type PackageLoadPool,
} from "../service/package/load/package_load_pool";

type Request = Parameters<PackageLoadPool["loadPackage"]>[0];

/** What the load worker answers of the whole package in `packagePath`. */
export function loadJob(
   packagePath: string,
   malloyConfig: MalloyConfig,
   request: Partial<Request> = {},
): Promise<LoadPackageOutcome> {
   return getPackageLoadPool().loadPackage({
      environmentName: "env",
      packageName: "pkg",
      packagePath,
      malloyConfig,
      defaultConnectionName: "duckdb",
      ...request,
   });
}
