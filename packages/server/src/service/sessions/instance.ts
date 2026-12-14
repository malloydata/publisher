// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The process's one session broker, over the `sessions.*` settings. */

import { settings } from "../../settings";
import { externalEnv } from "../../settings/external";
import { type BrokerLimits, SessionBroker } from "./broker";
import { observeDatabaseSessions } from "./metrics";

/** The broker's limits, from settings. */
export function brokerLimitsFromSettings(): BrokerLimits {
   return {
      perDatabase: settings.get("sessions.perDatabase"),
      total: settings.get("sessions.total"),
      waitMs: settings.get("sessions.waitMs"),
      queueMax: settings.get("sessions.queueMax"),
      idleMs: settings.get("sessions.idleMs"),
      maxLifetimeMs: settings.get("sessions.maxLifetimeMs"),
      loginsPerSecond: settings.get("sessions.loginsPerSecond"),
      loginBurst: settings.get("sessions.loginBurst"),
      statementsPerDatabase: settings.get("sessions.statementsPerDatabase"),
      breaker: settings.get("sessions.breaker"),
   };
}

let broker: SessionBroker | undefined;

/**
 * The process's broker, made on first use. A holder that asks for a second
 * lease throws in development and specs, where it is a bug to find, and is
 * logged once in production, where failing the request helps no one.
 */
export function sessionBroker(): SessionBroker {
   if (!broker) {
      const env = externalEnv("NODE_ENV");
      const made = new SessionBroker(
         brokerLimitsFromSettings,
         env === "development" || env === "test" ? "throw" : "warn",
      );
      broker = made;
   }
   // Each time: a test harness that resets the instruments observes again.
   const current = broker;
   observeDatabaseSessions(() => current.gauges());
   return broker;
}
