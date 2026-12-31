// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The Host check the MCP listener and the main API make while bound to loopback. */

import { afterEach, describe, expect, it } from "bun:test";
import type { Express } from "express";
import * as net from "net";
import request from "supertest";
import { mcpServicesFor } from "../test_helpers/mcp_services";
import { buildRouteApp } from "../test_helpers/route_app";
import { installSettings } from "../test_helpers/settings_env";
import { isLoopbackHost, loopbackHostGuard } from "./host_origin_guard";
import { createMcpApp } from "./mcp";

const TOKEN = "a-token-of-sixteen-or-more";

let restore: (() => void) | undefined;
afterEach(() => {
   restore?.();
   restore = undefined;
});
/** Installed until the test ends: each app reads its bind address when built. */
const env = (values: Record<string, string>) => {
   restore?.();
   restore = installSettings({ env: values }).restore;
};

/** Each listener, a request it answers with no store behind it, and how to bind it. */
const LISTENERS: {
   name: string;
   build: (tokens?: string[]) => Express;
   bind: (host: string) => Record<string, string>;
   path: string;
   answered: number;
}[] = [
   {
      name: "MCP",
      build: (tokens) => createMcpApp(mcpServicesFor({}), tokens),
      bind: (host) => ({ PUBLISHER_MCP_HOST: host }),
      path: "/mcp",
      // A GET reaches the handler, which refuses it as stateless-only.
      answered: 405,
   },
   {
      name: "main API",
      build: (tokens) =>
         buildRouteApp(
            {},
            {
               bearerTokens: tokens,
               metricsHandler: (_req, res) => void res.send("ok"),
            },
         ),
      bind: (host) => ({ PUBLISHER_HOST: host }),
      path: "/metrics",
      answered: 200,
   },
];

describe.each(LISTENERS)(
   "$name listener's Host check",
   ({ build, bind, path, answered }) => {
      const status = async (host: string, app = build()) =>
         (await request(app).get(path).set("Host", host)).status;

      it.each(["127.0.0.1", "localhost", "::1"])(
         "refuses a name that is not loopback when bound to %s",
         async (bindHost) => {
            env(bind(bindHost));
            const res = await request(build())
               .get(path)
               .set("Host", "publisher.example:4040");
            expect([res.status, res.body.code, res.body.reason]).toEqual([
               403,
               403,
               "HOST_NOT_ALLOWED",
            ]);
            // The caller's own text is not repeated.
            expect(res.text).not.toContain("publisher.example");
         },
      );

      it.each([
         "localhost.publisher.example",
         "127.0.0.1.publisher.example",
         "publisher.example@localhost",
         "localhost/x",
         "localhost, publisher.example",
         "",
      ])("refuses the Host %p", async (host) => {
         env(bind("127.0.0.1"));
         expect(await status(host)).toBe(403);
      });

      it("reads the Host header alone, not X-Forwarded-Host", async () => {
         env(bind("127.0.0.1"));
         const res = await request(build())
            .get(path)
            .set("Host", "publisher.example")
            .set("X-Forwarded-Host", "localhost");
         expect(res.status).toBe(403);
      });

      it("refuses it on the probes too", async () => {
         env(bind("127.0.0.1"));
         const res = await request(build())
            .get("/health/readiness?strict=true")
            .set("Host", "publisher.example");
         expect(res.status).toBe(403);
      });

      it.each([
         "localhost",
         "LOCALHOST:4040",
         "localhost.:4040",
         "127.0.0.1:4040",
         "127.0.0.2",
         "[::1]:4040",
         "192.168.65.254:4040",
      ])("answers the Host %p", async (host) => {
         env(bind("127.0.0.1"));
         expect(await status(host)).toBe(answered);
      });

      it("answers any Host when bound off loopback", async () => {
         env(bind("0.0.0.0"));
         expect(await status("publisher.example")).toBe(answered);
      });

      it("leaves the check to the bearer token when one is set", async () => {
         env(bind("127.0.0.1"));
         const app = build([TOKEN]);
         expect(await status("publisher.example", app)).toBe(401);
         const res = await request(app)
            .get(path)
            .set("Host", "publisher.example")
            .set("Authorization", `Bearer ${TOKEN}`);
         expect(res.status).toBe(answered);
      });
   },
);

it("checks the Host of the MCP listener on its default bind address", async () => {
   env({});
   const res = await request(createMcpApp(mcpServicesFor({})))
      .post("/mcp")
      .set("Host", "publisher.example:4040")
      .set("Accept", "application/json, text/event-stream")
      .send({ jsonrpc: "2.0", id: 1, method: "tools/list", params: {} });
   expect(res.status).toBe(403);
});

/** The status line and body of a request written as raw text, so it can leave the Host header out. */
async function rawRequest(app: Express, text: string): Promise<string> {
   const server = app.listen(0, "127.0.0.1");
   await new Promise<void>((resolve) => server.once("listening", resolve));
   try {
      const { port } = server.address() as net.AddressInfo;
      return await new Promise<string>((resolve, reject) => {
         const socket = net.connect(port, "127.0.0.1", () =>
            socket.write(text),
         );
         let answer = "";
         socket.setEncoding("utf8");
         socket.on("data", (chunk) => (answer += chunk));
         socket.on("end", () => resolve(answer));
         socket.on("error", reject);
      });
   } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
   }
}

describe.each(LISTENERS)(
   "$name listener's Host check, the other cases",
   ({ build, bind, path, answered }) => {
      it("refuses a request that carries no Host header", async () => {
         env(bind("127.0.0.1"));
         const answer = await rawRequest(
            build(),
            `GET ${path} HTTP/1.0\r\nConnection: close\r\n\r\n`,
         );
         expect(answer.split("\r\n")[0]).toContain(" 403 ");
         expect(answer).toContain("HOST_NOT_ALLOWED");
      });

      it("answers the same raw request once it names localhost", async () => {
         env(bind("127.0.0.1"));
         const answer = await rawRequest(
            build(),
            `GET ${path} HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n`,
         );
         expect(answer.split("\r\n")[0]).toContain(` ${answered} `);
      });

      it("says in the refusal what a caller behind a proxy can do", async () => {
         env(bind("127.0.0.1"));
         const res = await request(build())
            .get(path)
            .set("Host", "publisher.example");
         expect(res.status).toBe(403);
         expect(res.body.message).toContain("Host: localhost");
         expect(res.body.message).toContain("auth.bearerTokens");
      });
   },
);

describe("the MCP listener's Host check on a package's own URL", () => {
   const PACKAGE_URL = "/mcp/environments/examples/packages/storefront";

   it("refuses a name that is not loopback", async () => {
      env({});
      const res = await request(createMcpApp(mcpServicesFor({})))
         .post(PACKAGE_URL)
         .set("Host", "publisher.example:4040")
         .set("Accept", "application/json, text/event-stream")
         .send({ jsonrpc: "2.0", id: 1, method: "tools/list", params: {} });
      expect([res.status, res.body.reason]).toEqual([403, "HOST_NOT_ALLOWED"]);
   });

   it("answers localhost", async () => {
      env({});
      const res = await request(createMcpApp(mcpServicesFor({})))
         .get(PACKAGE_URL)
         .set("Host", "localhost:4040");
      // A GET reaches the handler, which refuses it as stateless-only.
      expect(res.status).toBe(405);
   });
});

describe("the main API's Host check on an /api/v0 route", () => {
   const ROUTE = "/api/v0/environments";

   it("refuses a name that is not loopback", async () => {
      env({ PUBLISHER_HOST: "127.0.0.1" });
      const res = await request(buildRouteApp())
         .get(ROUTE)
         .set("Host", "publisher.example:4000");
      expect([res.status, res.body.reason]).toEqual([403, "HOST_NOT_ALLOWED"]);
   });

   it("passes localhost on to the route", async () => {
      env({ PUBLISHER_HOST: "127.0.0.1" });
      const res = await request(buildRouteApp())
         .get(ROUTE)
         .set("Host", "localhost:4000");
      expect(res.status).not.toBe(403);
      expect(res.body.reason).not.toBe("HOST_NOT_ALLOWED");
   });

   it("answers any Host on its default bind address", async () => {
      env({});
      const res = await request(buildRouteApp())
         .get(ROUTE)
         .set("Host", "publisher.example:4000");
      expect(res.status).not.toBe(403);
   });
});

describe("the MCP listener's bind address when only the main API's is set", () => {
   const status = async () =>
      (
         await request(createMcpApp(mcpServicesFor({})))
            .get("/mcp")
            .set("Host", "publisher.example:4040")
      ).status;

   it("checks the Host when the main API is bound to loopback", async () => {
      env({ PUBLISHER_HOST: "127.0.0.1" });
      expect(await status()).toBe(403);
   });

   it("answers any Host when the main API is bound off loopback", async () => {
      env({ PUBLISHER_HOST: "0.0.0.0" });
      expect(await status()).toBe(405);
   });

   it("follows its own setting over the main API's", async () => {
      env({ PUBLISHER_HOST: "0.0.0.0", PUBLISHER_MCP_HOST: "127.0.0.1" });
      expect(await status()).toBe(403);
   });
});

describe("a bind address that is loopback", () => {
   it.each([
      "localhost",
      "LOCALHOST",
      "localhost.",
      " localhost ",
      "127.0.0.1",
      "127.0.0.1 ",
      "127.8.9.10",
      "::1",
      "[::1]",
      "::ffff:127.0.0.1",
      "[::ffff:127.0.0.1]",
      "::ffff:7f00:1",
      "::ffff:127.255.255.255",
   ])("is %p", (host) => {
      expect(isLoopbackHost(host)).toBe(true);
      expect(loopbackHostGuard(host, [])).not.toBeNull();
   });

   it.each([
      "0.0.0.0",
      "::",
      "192.168.1.9",
      "::ffff:192.168.1.9",
      "::ffff:128.0.0.1",
      "localhost..",
      "localhost.example",
      "example.localhost.",
      "",
      " ",
      ".",
   ])("is not %p", (host) => {
      expect(isLoopbackHost(host)).toBe(false);
      expect(loopbackHostGuard(host, [])).toBeNull();
   });
});

describe("the bind address that an app is built with", () => {
   it("decides the main API's check, whatever the setting says", async () => {
      env({ PUBLISHER_HOST: "0.0.0.0" });
      const app = buildRouteApp(
         {},
         {
            bindHost: "127.0.0.1",
            metricsHandler: (_req, res) => void res.send("ok"),
         },
      );
      const refused = await request(app)
         .get("/metrics")
         .set("Host", "publisher.example");
      expect(refused.status).toBe(403);
      expect(refused.body.reason).toBe("HOST_NOT_ALLOWED");
      expect(
         (await request(app).get("/metrics").set("Host", "localhost")).status,
      ).toBe(200);
   });

   it("decides the MCP listener's check, whatever the setting says", async () => {
      env({ PUBLISHER_MCP_HOST: "0.0.0.0" });
      const app = createMcpApp(mcpServicesFor({}), [], "127.0.0.1");
      const refused = await request(app)
         .get("/mcp")
         .set("Host", "publisher.example");
      expect(refused.status).toBe(403);
      expect(
         (await request(app).get("/mcp").set("Host", "localhost")).status,
      ).toBe(405);
   });
});
