// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The config a served copy compiles with ({@link servedCopyConfig}): the
 * package's connections under a config of its own, carrying only the
 * extract guard. Read by the served copy.
 */

import { MalloyConfig } from "@malloydata/malloy";
import {
   connectionAsConfigured,
   recordConnectionsAsConfigured,
} from "../../connections/connection_type";
import {
   extractRerooterOf,
   registerExtractRerooter,
} from "../../extracts/extract_rerooter";
import {
   toMalloyConfig,
   type ModelConnectionInput,
} from "../../model/model_runtime";

/**
 * The config a served copy compiles with: the package's connections, under a
 * config of its own, so the package's extract binder never re-roots the
 * copy's files. The copy serves its own copies of the package's files: a
 * file holding an extract note the load never bound is refused, and every
 * other text is read as it is.
 */
export function servedCopyConfig(
   packageConfig: ModelConnectionInput,
): MalloyConfig {
   const base = toMalloyConfig(packageConfig);
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => ({
      lookupConnection: (name?: string) =>
         base.connections.lookupConnection(name),
   }));
   const binder = extractRerooterOf(base);
   // One the package extracts into is looked up: its targets are the binder's.
   recordConnectionsAsConfigured(config, async (name) =>
      (await binder?.bindsConnection?.(name))
         ? undefined
         : connectionAsConfigured(base, name),
   );
   const guard = binder?.unboundGuard?.();
   if (guard) registerExtractRerooter(config, guard);
   return config;
}
