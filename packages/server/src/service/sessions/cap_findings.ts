// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `sessions-cap-too-small`, on each package of an environment: the attaches
 * the broker actually refused for the environment's connections, read now.
 * A federated build is refused when its connection's `build` pool holds
 * fewer than its two sessions; a long-lived DuckDB attach when
 * `sessions.total` had no room for it. Neither is forecast: pool sizes are
 * per connection, so nothing about one database decides them.
 */

import { sessionBroker } from "./instance";
import { SESSIONS_CAP_TOO_SMALL } from "./cap_messages";

export { SESSIONS_CAP_TOO_SMALL };

/** The environment each environment's Malloy config serves, for its packages' findings. */
const configured = new WeakMap<object, string>();

/** Record which environment `malloyConfig` serves. */
export function recordSessionCapConnections(
   malloyConfig: object,
   environmentName?: string,
): void {
   if (environmentName !== undefined) {
      configured.set(malloyConfig, environmentName);
   }
}

/** A package's config, to the environment config whose connections it serves. */
const inherited = new WeakMap<object, () => object>();

/**
 * Let `malloyConfig` (a package's) report the findings of the environment's
 * config `environmentConfig` returns, read at each lookup, so a connection
 * edit that replaces the environment's config is followed.
 */
export function inheritSessionCapConnections(
   malloyConfig: object,
   environmentConfig: () => object,
): void {
   inherited.set(malloyConfig, environmentConfig);
}

/**
 * The attaches the broker refused for the environment `malloyConfig`
 * serves, keyed by environment and connection, so another environment's
 * same-named connection is never reported here.
 */
export function sessionCapFindingsOf(
   malloyConfig: object,
): { code: string; connection: string; message: string }[] {
   const environment =
      configured.get(malloyConfig) ??
      configured.get(inherited.get(malloyConfig)?.() ?? {});
   return environment === undefined
      ? []
      : sessionBroker().refusalsFor(environment);
}
