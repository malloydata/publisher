// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   type AppSettings,
   type BuiltApp,
   type RunningServers,
   startMainServer,
} from "../../src/boot/main_server";
import { Settings } from "../../src/settings";
import { markNotReady } from "../../src/service/server_root/health";
import type { SettingKey, SettingValue } from "../../src/settings/registry";

let booted: Promise<{ app: BuiltApp; servers: RunningServers }> | undefined;

/**
 * `settings`, except that the REST and MCP ports it leaves unset are 0, so
 * the OS picks free ones and two runs on one machine do not collide (#1034).
 * A port the run sets (`PUBLISHER_PORT`, `PUBLISHER_MCP_PORT`) is kept.
 */
export function onFreePorts(settings: Settings): AppSettings {
   return {
      get: <K extends SettingKey>(key: K): SettingValue<K> =>
         (key === "port" || key === "mcp.port") && !settings.isSet(key)
            ? (0 as SettingValue<K>)
            : settings.get(key),
   };
}

/**
 * The main server as server.ts starts it (built, listening, SIGTERM handler
 * installed), once per test process: every suite that calls this shares the
 * one server, as they shared the one module that booted it on import before
 * buildApp. Reads the settings installed at the first call, so a suite that
 * installs its own does so before calling. It listens on free ports unless
 * the run sets them (`onFreePorts`); the suites reach it through their own
 * port-0 listeners (rest_e2e.ts, mcp_test_setup.ts), never by port.
 */
export async function bootMainServer(): Promise<BuiltApp> {
   if (!booted) {
      // A suite that built an app of its own leaves this process marked ready,
      // and the suites wait on readiness: without this they call a server that
      // is still starting, and get 503.
      markNotReady();
      booted = startMainServer(onFreePorts(Settings.current()));
   }
   return (await booted).app;
}

/** The listeners `bootMainServer` bound, once each is listening. */
export async function bootedServers(): Promise<RunningServers> {
   await bootMainServer();
   const { servers } = await booted!;
   await Promise.all(
      [servers.rest, servers.mcp].map(
         (server) =>
            server &&
            !server.listening &&
            new Promise<void>((resolve, reject) => {
               server.once("listening", () => resolve());
               server.once("error", reject);
            }),
      ),
   );
   return servers;
}
