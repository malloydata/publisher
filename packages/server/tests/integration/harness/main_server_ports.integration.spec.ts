// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it, setDefaultTimeout } from "bun:test";
import type { AddressInfo } from "net";
import net from "net";
import { Settings } from "../../../src/settings";
import { bootedServers, onFreePorts } from "../../harness/main_server";

/**
 * The in-process main server the integration suites share binds free ports
 * unless the run names some (#1034), so two runs on one machine, or a run
 * beside a dev server on the defaults, do not collide. This file holds the
 * default ports, 4000 and 4040, while the server boots.
 */
setDefaultTimeout(200_000);

const DEFAULTS = [
   { port: 4000, host: "0.0.0.0" },
   { port: 4040, host: "127.0.0.1" },
];

/** Hold `port`; one another process already holds is held all the same. */
function hold(port: number, host: string): Promise<net.Server | null> {
   return new Promise((resolve, reject) => {
      const srv = net.createServer();
      srv.once("error", (error: NodeJS.ErrnoException) =>
         error.code === "EADDRINUSE" ? resolve(null) : reject(error),
      );
      srv.listen(port, host, () => resolve(srv));
   });
}

const held = await Promise.all(DEFAULTS.map((d) => hold(d.port, d.host)));

afterAll(async () => {
   await Promise.all(
      held.map(
         (srv) =>
            srv && new Promise<void>((resolve) => srv.close(() => resolve())),
      ),
   );
});

describe("the shared integration main server", () => {
   it("boots on free ports while the default ones are taken", async () => {
      const servers = await bootedServers();
      const rest = (servers.rest.address() as AddressInfo).port;
      const mcp = (servers.mcp!.address() as AddressInfo).port;
      for (const port of [rest, mcp]) {
         expect(port).toBeGreaterThan(0);
         expect([4000, 4040]).not.toContain(port);
      }
   });
});

describe("onFreePorts", () => {
   it("keeps a port the run sets and frees the others", () => {
      const unset = onFreePorts(Settings.load({ env: {} }));
      expect(unset.get("port")).toBe(0);
      expect(unset.get("mcp.port")).toBe(0);
      const set = onFreePorts(
         Settings.load({
            env: { PUBLISHER_PORT: "4123", PUBLISHER_MCP_PORT: "4124" },
         }),
      );
      expect(set.get("port")).toBe(4123);
      expect(set.get("mcp.port")).toBe(4124);
      expect(set.get("host")).toBe(Settings.load({ env: {} }).get("host"));
   });
});
