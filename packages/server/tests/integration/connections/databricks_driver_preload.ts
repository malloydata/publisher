// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Preloaded by databricks_driver.integration.spec.ts: a driver with no `getAgent`. */

import { createRequire } from "module";

const { connections } = createRequire(
   createRequire(import.meta.url).resolve("@malloydata/db-databricks"),
)("@databricks/sql") as typeof import("@databricks/sql");

Reflect.deleteProperty(connections.HttpConnection.prototype, "getAgent");
