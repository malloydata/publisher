// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `publisher` proxy is recorded with the type of the connection it proxies,
 * read from the remote's `getConnection` answer where the proxy is resolved:
 * planning against a host reads the type, and the proxy's dialect (the
 * remote's) does not tell DuckDB from DuckLake.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import http from "http";
import type { AddressInfo } from "net";
import os from "os";
import path from "path";
import { installSettings } from "../../test_helpers/settings_env";
import { buildEnvironmentMalloyConfig } from "./connection";
import { connectionTypesOf } from "../materialization/plan/build_plan";
import {
   connectionTypeOf,
   proxyRemoteTypeOf,
   recordConnectionType,
   remoteConnectionTypeOf,
   resolveRemoteConnectionTypes,
} from "./connection_type";

describe("a plan's connection types", () => {
   const connections = new Map([
      [
         "warehouse",
         recordConnectionType({}, "publisher", { remoteType: "postgres" }),
      ],
      ["unnamed", recordConnectionType({}, "publisher")],
      ["direct", recordConnectionType({}, "bigquery")],
   ]) as unknown as Parameters<typeof connectionTypesOf>[0]["connections"];

   it("record a proxy as a proxy, and list none as proxied, unless the plan plans proxies as the host", () => {
      for (const planProxiesAsHost of [false, undefined]) {
         expect(connectionTypesOf({ connections, planProxiesAsHost })).toEqual({
            connectionTypes: {
               warehouse: "publisher",
               unnamed: "publisher",
               direct: "bigquery",
            },
         });
      }
   });

   it("record a proxy as its host's type, and list it, when the plan plans proxies as the host", () => {
      expect(
         connectionTypesOf({ connections, planProxiesAsHost: true }),
      ).toEqual({
         // A proxy whose host named no type stays a proxy.
         connectionTypes: {
            warehouse: "postgres",
            unnamed: "publisher",
            direct: "bigquery",
         },
         proxiedConnections: ["warehouse"],
      });
   });
});

describe("a proxy's remote connection type", () => {
   it("is read from the connection data the proxy holds, and nothing else", () => {
      expect(proxyRemoteTypeOf({ connectionData: { type: "ducklake" } })).toBe(
         "ducklake",
      );
      expect(proxyRemoteTypeOf({ connectionData: { type: "" } })).toBe(
         undefined,
      );
      expect(proxyRemoteTypeOf({ connectionData: "ducklake" })).toBe(undefined);
      expect(proxyRemoteTypeOf({})).toBe(undefined);
   });

   it("is recorded beside the proxy's own type, and on no other connection", () => {
      const proxy = recordConnectionType({}, "publisher", {
         remoteType: "duckdb",
      });
      expect(connectionTypeOf(proxy)).toBe("publisher");
      expect(remoteConnectionTypeOf(proxy)).toBe("duckdb");
      const direct = recordConnectionType({}, "postgres");
      expect(remoteConnectionTypeOf(direct)).toBe(undefined);
      expect(remoteConnectionTypeOf(undefined)).toBe(undefined);
   });

   it("is listed by name for each proxy whose host named it, and for nothing else", () => {
      const connections = new Map<string, object>([
         [
            "warehouse",
            recordConnectionType({}, "publisher", { remoteType: "postgres" }),
         ],
         ["unnamed", recordConnectionType({}, "publisher")],
         ["direct", recordConnectionType({}, "bigquery")],
      ]);
      expect(resolveRemoteConnectionTypes(connections)).toEqual({
         warehouse: "postgres",
      });
   });
});

/**
 * A remote Publisher answering the two calls a proxy makes when it is
 * created: `getConnection` for each name in `types`, and the connection test.
 */
function remotePublisher(types: Record<string, string>): http.Server {
   return http.createServer((req, res) => {
      const match = /\/api\/v0\/projects\/p\/connections\/([^/?]+)$/.exec(
         req.url ?? "",
      );
      res.setHeader("content-type", "application/json");
      if (req.method === "GET" && match && types[match[1]]) {
         res.end(
            JSON.stringify({
               name: match[1],
               type: types[match[1]],
               attributes: {
                  dialectName: "duckdb",
                  isPool: false,
                  canPersist: true,
                  canStream: true,
               },
            }),
         );
         return;
      }
      if (req.method === "POST" && req.url?.endsWith("/connections/test")) {
         req.resume();
         res.end(JSON.stringify({ status: "ok" }));
         return;
      }
      res.statusCode = 404;
      res.end("{}");
   });
}

describe("a proxy resolved through the environment's connections", () => {
   let server: http.Server;
   let root: string;
   let restore: () => void;
   let config: ReturnType<typeof buildEnvironmentMalloyConfig>;

   beforeAll(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true" },
      }).restore;
      server = remotePublisher({ lake: "ducklake", warehouse: "duckdb" });
      await new Promise<void>((resolve) =>
         server.listen(0, "127.0.0.1", resolve),
      );
      const { port } = server.address() as AddressInfo;
      const proxy = (name: string) => ({
         name,
         type: "publisher" as const,
         publisherConnection: {
            connectionUri: `http://127.0.0.1:${port}/api/v0/projects/p/connections/${name}`,
         },
      });
      root = fs.mkdtempSync(path.join(os.tmpdir(), "proxy-remote-type-"));
      config = buildEnvironmentMalloyConfig(
         [proxy("lake"), proxy("warehouse")],
         root,
      );
   });

   afterAll(async () => {
      await config?.releaseConnections().catch(() => {});
      await new Promise<void>((resolve) => server.close(() => resolve()));
      fs.rmSync(root, { recursive: true, force: true });
      restore();
   });

   it("records each proxy's remote type, which its shared dialect cannot tell apart", async () => {
      const lake =
         await config.malloyConfig.connections.lookupConnection("lake");
      const warehouse =
         await config.malloyConfig.connections.lookupConnection("warehouse");
      expect(lake.dialectName).toBe(warehouse.dialectName);
      expect(connectionTypeOf(lake)).toBe("publisher");
      expect(remoteConnectionTypeOf(lake)).toBe("ducklake");
      expect(connectionTypeOf(warehouse)).toBe("publisher");
      expect(remoteConnectionTypeOf(warehouse)).toBe("duckdb");
   });
});
