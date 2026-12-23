// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Opt-in bearer-token authentication (`auth.bearerTokens`) on each listener's
 * real app: every route class with and without a token, the exempt probes and
 * status, and the default, which asks for nothing.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import express from "express";
import fs from "fs";
import os from "os";
import path from "path";
import request from "supertest";
import { BEARER_TOKENS_PATTERN } from "./constants";
import {
   configuredBearerTokens,
   logListenerAuthState,
   parseBearerTokens,
   presentedBearerToken,
   UNAUTHENTICATED_MESSAGE,
} from "./listener_auth";
import { logger } from "./logger";
import { isSecretFieldName } from "./redaction";
import { createAdminApp } from "./routes/admin";
import { createMcpApp } from "./routes/mcp";
import { Settings, settings } from "./settings";
import { markNotReady, markReady } from "./service/server_root/health";
import { mcpServicesFor } from "./test_helpers/mcp_services";
import { buildRouteApp } from "./test_helpers/route_app";
import { withSettings } from "./test_helpers/settings_env";

const TOKEN = "tok_0123456789abcdefABCDEF";
const SECOND = "second-token-0123456789";
const WRONG = "wrong-token-0123456789ab";
const bearer = (token: string) => `Bearer ${token}`;

/** A metrics handler that answers 200, so a 401 can only come from the guard. */
const metricsHandler: express.RequestHandler = (_req, res) => {
   res.status(200).send("# metrics\n");
};

function consoleRoot(): string {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "console-"));
   fs.writeFileSync(path.join(dir, "index.html"), "<html>console</html>");
   fs.writeFileSync(path.join(dir, "app.js"), "console.log(1)");
   return dir;
}

function expectUnauthenticated(res: request.Response): void {
   expect(res.status).toBe(401);
   expect(res.headers["www-authenticate"]).toBe('Bearer realm="publisher"');
   expect(res.body).toEqual({
      code: 401,
      reason: "UNAUTHENTICATED",
      message: UNAUTHENTICATED_MESSAGE,
   });
}

describe("auth.bearerTokens setting", () => {
   it("is unset by default, so no token is asked for", () => {
      withSettings({}, () => {
         expect(settings.get("auth.bearerTokens")).toBeUndefined();
         expect(configuredBearerTokens()).toEqual([]);
      });
   });

   it("reads one token or a comma-separated list from PUBLISHER_AUTH_BEARER_TOKENS", () => {
      withSettings(
         { env: { PUBLISHER_AUTH_BEARER_TOKENS: `${TOKEN} , ${SECOND}` } },
         () => expect(configuredBearerTokens()).toEqual([TOKEN, SECOND]),
      );
   });

   it("reads a whole ${VAR} reference in the file, and refuses the value itself there", () => {
      withSettings(
         {
            env: { MY_TOKENS: TOKEN },
            file: { auth: { bearerTokens: "${MY_TOKENS}" } },
         },
         () => expect(configuredBearerTokens()).toEqual([TOKEN]),
      );
      expect(() =>
         withSettings({ file: { auth: { bearerTokens: TOKEN } } }, () =>
            settings.get("auth.bearerTokens"),
         ),
      ).toThrow(/a secret in the file must be one \$\{VAR\} reference/);
   });

   it("has no flag", () => {
      withSettings({ argv: [`--auth-bearer-tokens=${TOKEN}`] }, () =>
         expect(settings.get("auth.bearerTokens")).toBeUndefined(),
      );
   });
   it("refuses a short or malformed token without quoting it", () => {
      for (const value of ["short-token", `${TOKEN}, bad token here!!`]) {
         let message = "";
         try {
            withSettings({ env: { PUBLISHER_AUTH_BEARER_TOKENS: value } }, () =>
               settings.get("auth.bearerTokens"),
            );
         } catch (error) {
            message = (error as Error).message;
         }
         expect(message).toContain("auth.bearerTokens");
         expect(message).not.toContain(value);
      }
   });

   it("matches the RFC 6750 token alphabet", () => {
      expect(BEARER_TOKENS_PATTERN.test("abcdefghijklmnop")).toBe(true);
      expect(BEARER_TOKENS_PATTERN.test("abcdefghijklmnop==")).toBe(true);
      expect(BEARER_TOKENS_PATTERN.test("abcdefghijklmno")).toBe(false);
      expect(BEARER_TOKENS_PATTERN.test("abcdefghijklmnop,")).toBe(false);
      expect(BEARER_TOKENS_PATTERN.test("abcdefghij klmnop")).toBe(false);
   });

   it("warns when the variable is present but blank, which leaves the check off", () => {
      const loaded = Settings.load({
         env: { PUBLISHER_AUTH_BEARER_TOKENS: "  " },
         cwd: "/nonexistent",
      });
      expect(loaded.get("auth.bearerTokens")).toBeUndefined();
      expect(loaded.warnings).toContainEqual({
         key: "auth.bearerTokens",
         kind: "blank",
         message: expect.stringContaining(
            "PUBLISHER_AUTH_BEARER_TOKENS is set but blank, which reads as unset: token authentication is OFF",
         ),
      });
      // A blank variable of a setting with no blankWarning says nothing.
      const other = Settings.load({
         env: { PUBLISHER_AUTHORIZE_BYPASS_SECRET: "" },
         cwd: "/nonexistent",
      });
      expect(other.warnings.filter((w) => w.kind === "blank")).toEqual([]);
   });

   describe("a blank value in the config file", () => {
      const load = (
         bearerTokens: unknown,
         env: Record<string, string> = {},
      ) => {
         const dir = fs.mkdtempSync(path.join(os.tmpdir(), "blank-tokens-"));
         try {
            fs.writeFileSync(
               path.join(dir, "publisher.config.json"),
               JSON.stringify({ auth: { bearerTokens } }),
            );
            return Settings.load({ env, cwd: dir });
         } finally {
            fs.rmSync(dir, { recursive: true, force: true });
         }
      };
      const blanks = (loaded: ReturnType<typeof load>) =>
         loaded.warnings.filter((w) => w.kind === "blank");

      it("warns that the check is off", () => {
         for (const value of ["", "  "]) {
            const loaded = load(value);
            expect(loaded.get("auth.bearerTokens")).toBeUndefined();
            expect(blanks(loaded)).toEqual([
               {
                  key: "auth.bearerTokens",
                  kind: "blank",
                  message: expect.stringMatching(
                     /^auth\.bearerTokens in .*publisher\.config\.json is set but blank, which reads as unset: token authentication is OFF/,
                  ),
               },
            ]);
         }
      });

      it("says nothing for null, which the example file ships", () => {
         expect(blanks(load(null))).toEqual([]);
      });

      it("says nothing when the variable sets the tokens, so the check is on", () => {
         const loaded = load("", { PUBLISHER_AUTH_BEARER_TOKENS: TOKEN });
         expect(loaded.get("auth.bearerTokens")).toBe(TOKEN);
         expect(blanks(loaded)).toEqual([]);
      });
   });

   it("warns at startup when callerHeader names a header that carries the token", () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      const warned = (callerHeader: string | undefined, tokens: string[]) => {
         warn.mockClear();
         withSettings(
            {
               env: callerHeader
                  ? { PUBLISHER_CALLER_HEADER: callerHeader }
                  : {},
            },
            () => logListenerAuthState(tokens, "the admin listener"),
         );
         return warn.mock.calls.map((call) => JSON.stringify(call));
      };
      try {
         for (const name of [
            "Authorization",
            "authorization",
            "X-Publisher-Auth",
            "x-PUBLISHER-auth",
         ]) {
            const lines = warned(name, [TOKEN, SECOND]);
            expect(lines).toHaveLength(1);
            expect(lines[0]).toContain("callerHeader");
            expect(lines[0]).toContain(name);
            expect(lines[0]).toContain(
               "would hold the credential in that header (the token, or the end user's own) as its caller",
            );
            expect(lines[0]).not.toContain(TOKEN);
            expect(lines[0]).not.toContain(SECOND);
         }
         // Another header, the default, and no tokens set: nothing to say.
         expect(warned("X-Caller", [TOKEN])).toEqual([]);
         expect(warned(undefined, [TOKEN])).toEqual([]);
         expect(warned("Authorization", [])).toEqual([]);
      } finally {
         info.mockRestore();
         warn.mockRestore();
      }
   });

   it("says at startup that the check is on, never the token", () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      try {
         logListenerAuthState([], "the admin listener");
         expect(info).not.toHaveBeenCalled();
         logListenerAuthState([TOKEN], "the admin listener");
         expect(info).toHaveBeenCalledTimes(1);
         const line = String(info.mock.calls[0]?.[0]);
         expect(line).toContain("Token authentication is on");
         expect(line).toContain("the admin listener");
         expect(line).not.toContain(TOKEN);
      } finally {
         info.mockRestore();
      }
   });
});

describe("presentedBearerToken", () => {
   it("takes the scheme in any case and the token exactly", () => {
      expect(presentedBearerToken(`Bearer ${TOKEN}`)).toBe(TOKEN);
      expect(presentedBearerToken(`bearer ${TOKEN}`)).toBe(TOKEN);
      expect(presentedBearerToken(`Basic ${TOKEN}`)).toBeUndefined();
      expect(presentedBearerToken(`Bearer ${TOKEN} extra`)).toBeUndefined();
      expect(presentedBearerToken(undefined)).toBeUndefined();
      expect(presentedBearerToken(["a", "b"])).toBeUndefined();
      expect(parseBearerTokens(undefined)).toEqual([]);
   });
});

describe("REST listener", () => {
   const root = consoleRoot();
   const app = buildRouteApp(
      {},
      { bearerTokens: [TOKEN, SECOND], consoleRoot: root, metricsHandler },
   );

   it("puts the CORS headers on a 401, so a browser reads the refusal", async () => {
      const res = await request(app)
         .get("/api/v0/environments")
         .set("Origin", "http://localhost:5173");
      expectUnauthenticated(res);
      expect(res.headers["access-control-allow-origin"]).toBe(
         "http://localhost:5173",
      );
   });

   it("answers the probes and GET /api/v0/status (reduced) without a token", async () => {
      for (const probe of [
         "/health",
         "/health/liveness",
         "/health/readiness",
      ]) {
         const res = await request(app).get(probe);
         expect(res.status).not.toBe(401);
      }
      const status = await request(app).get("/api/v0/status");
      expect(status.status).not.toBe(401);
   });

   it("refuses a write to the status path, which only GET exempts", async () => {
      expectUnauthenticated(await request(app).post("/api/v0/status"));
   });

   it("refuses an API route, /metrics, the Console, data apps and legacy routes without a token", async () => {
      for (const route of [
         "/api/v0/environments",
         "/api/v0/environments/e/packages/p/models/m.malloy",
         "/metrics",
         "/",
         "/index.html",
         "/app.js",
         "/some/console/route",
         "/sdk/publisher.js",
         "/environments/e/packages/p/app/index.html",
         "/api/v0/projects/x/packages",
      ]) {
         expectUnauthenticated(await request(app).get(route));
      }
      expectUnauthenticated(
         await request(app)
            .post("/api/v0/environments/e/packages/p/models/m.malloy/query")
            .send({ query: "run: x" }),
      );
   });

   it("refuses a wrong token, another scheme and a token with no scheme", async () => {
      for (const header of [
         bearer(WRONG),
         `Basic ${TOKEN}`,
         TOKEN,
         "Bearer ",
      ]) {
         expectUnauthenticated(
            await request(app).get("/metrics").set("Authorization", header),
         );
      }
   });

   it("serves every route class to a request with any configured token", async () => {
      for (const token of [TOKEN, SECOND]) {
         const metrics = await request(app)
            .get("/metrics")
            .set("Authorization", bearer(token));
         expect(metrics.status).toBe(200);
         const index = await request(app)
            .get("/")
            .set("Authorization", bearer(token));
         expect(index.status).toBe(200);
         const asset = await request(app)
            .get("/app.js")
            .set("Authorization", bearer(token));
         expect(asset.status).toBe(200);
      }
      const api = await request(app)
         .get("/api/v0/environments")
         .set("Authorization", `bearer ${TOKEN}`);
      expect(api.status).not.toBe(401);
   });

   it("lets a CORS preflight through, which carries no credential", async () => {
      const res = await request(app)
         .options("/api/v0/environments")
         .set("Origin", "http://localhost:5173")
         .set("Access-Control-Request-Method", "GET");
      expect(res.status).toBe(204);
      // An OPTIONS that is not a preflight is not exempt.
      expectUnauthenticated(await request(app).options("/api/v0/environments"));
   });

   it("asks for nothing by default", async () => {
      const open = buildRouteApp({}, { consoleRoot: root, metricsHandler });
      expect((await request(open).get("/metrics")).status).toBe(200);
      expect((await request(open).get("/")).status).toBe(200);
   });

   it("reads auth.bearerTokens when no tokens are passed", async () => {
      await withSettings(
         { env: { PUBLISHER_AUTH_BEARER_TOKENS: TOKEN } },
         async () => {
            const guarded = buildRouteApp({}, { metricsHandler });
            expectUnauthenticated(await request(guarded).get("/metrics"));
            const ok = await request(guarded)
               .get("/metrics")
               .set("Authorization", bearer(TOKEN));
            expect(ok.status).toBe(200);
         },
      );
   });
});

describe("MCP listener", () => {
   const app = createMcpApp(mcpServicesFor({}), [TOKEN]);

   it("answers the probes without a token", async () => {
      expect((await request(app).get("/health")).status).toBe(200);
   });

   it("refuses the endpoint and the package-scoped endpoint without a token", async () => {
      for (const route of ["/mcp", "/mcp/environments/e/packages/p"]) {
         expectUnauthenticated(
            await request(app)
               .post(route)
               .set("Content-Type", "application/json")
               .send({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
         );
         expectUnauthenticated(
            await request(app).get(route).set("Authorization", bearer(WRONG)),
         );
      }
   });

   it("serves the endpoint with the token", async () => {
      // A GET is refused 405 in stateless mode: past the guard, before the store.
      const res = await request(app)
         .get("/mcp")
         .set("Authorization", bearer(TOKEN));
      expect(res.status).toBe(405);
   });

   it("asks for nothing by default", async () => {
      const open = createMcpApp(mcpServicesFor({}));
      expect((await request(open).get("/mcp")).status).toBe(405);
   });
});

describe("REST listener: GET /api/v0/status with tokens set", () => {
   // A store whose full body names an environment, so the reduced one is
   // seen to leave it out rather than come back empty.
   const statusStubs = {
      environmentStore: {
         operationalState: () => "serving" as const,
         getStatus: async ({ includeLoading }: { includeLoading?: boolean }) =>
            ({
               timestamp: 1,
               initialized: true,
               operationalState: "serving",
               version: "test",
               environments: [{ name: includeLoading ? "loading" : "e" }],
            }) as never,
      },
      themeStore: { isReady: () => false },
      watchModeController: { current: () => ({ enabled: false }) as never },
   };
   const app = buildRouteApp(statusStubs, { bearerTokens: [TOKEN, SECOND] });

   it("answers a request with no credential with only the state and the marker", async () => {
      for (const res of [
         await request(app).get("/api/v0/status"),
         await request(app).get("/api/v0/status?includeLoading=true"),
      ]) {
         expect(res.status).toBe(200);
         expect(Object.keys(res.body).sort()).toEqual([
            "operationalState",
            "redacted",
         ]);
         expect(res.body.redacted).toBe(true);
         expect(res.body.operationalState).toBe("serving");
         expect(res.headers["cache-control"]).toBe("no-store");
      }
   });

   it("refuses a wrong token in either header, never answering the reduced body", async () => {
      expectUnauthenticated(
         await request(app)
            .get("/api/v0/status")
            .set("Authorization", bearer(WRONG)),
      );
      expectUnauthenticated(
         await request(app)
            .get("/api/v0/status")
            .set("X-Publisher-Auth", WRONG),
      );
      // Any Authorization header is a credential, a non-Bearer one included.
      expectUnauthenticated(
         await request(app)
            .get("/api/v0/status")
            .set("Authorization", `Basic ${TOKEN}`),
      );
      const head = await request(app)
         .head("/api/v0/status")
         .set("X-Publisher-Auth", WRONG);
      expect(head.status).toBe(401);
   });

   it("answers the whole body to a matching token in either header", async () => {
      for (const res of [
         await request(app)
            .get("/api/v0/status?includeLoading=true")
            .set("Authorization", bearer(SECOND)),
         await request(app)
            .get("/api/v0/status")
            .set("X-Publisher-Auth", TOKEN),
         // A user credential in Authorization beside a valid X-Publisher-Auth.
         await request(app)
            .get("/api/v0/status")
            .set("Authorization", "Bearer user-jwt")
            .set("X-Publisher-Auth", TOKEN),
      ]) {
         expect(res.status).toBe(200);
         expect(res.body.redacted).toBeUndefined();
         expect(res.body.environments).toHaveLength(1);
         expect(res.body.operationalState).toBe("serving");
         expect(res.body.version).toBe("test");
         expect(res.headers["cache-control"]).toBe("no-store");
      }
   });

   it("passes the full body's query parameters through for a matching token", async () => {
      const res = await request(app)
         .get("/api/v0/status?includeLoading=true")
         .set("Authorization", bearer(TOKEN));
      expect(res.body.environments).toEqual([{ name: "loading" }]);
   });

   it("still validates the full body's parameters for a matching token", async () => {
      const res = await request(app)
         .get("/api/v0/status?includeLoading=1")
         .set("Authorization", bearer(TOKEN));
      expect(res.status).toBe(400);
   });

   it("answers the whole body to everyone with no tokens set", async () => {
      const open = buildRouteApp(statusStubs, {});
      for (const res of [
         await request(open).get("/api/v0/status"),
         await request(open)
            .get("/api/v0/status")
            .set("Authorization", bearer(WRONG)),
      ]) {
         expect(res.status).toBe(200);
         expect(res.body.redacted).toBeUndefined();
         expect(res.body.environments).toHaveLength(1);
      }
   });
});

describe("admin listener", () => {
   const app = createAdminApp(null, null, {
      metrics: metricsHandler,
      bearerTokens: [TOKEN],
   });

   it("answers the probes without a token", async () => {
      expect((await request(app).get("/health")).status).toBe(200);
   });

   it("refuses its routes and /metrics without a token", async () => {
      expectUnauthenticated(await request(app).get("/api/v0/catalogs"));
      expectUnauthenticated(await request(app).get("/metrics"));
      expectUnauthenticated(
         await request(app).get("/api/v0/status").set("Authorization", "x"),
      );
   });

   it("serves its routes with the token", async () => {
      const res = await request(app)
         .get("/api/v0/catalogs")
         .set("Authorization", bearer(TOKEN));
      expect(res.status).toBe(503);
      expect(res.body.reason).toBe("CATALOG_DATABASE_NOT_CONFIGURED");
   });

   it("asks for nothing by default", async () => {
      const open = createAdminApp(null, null, { metrics: metricsHandler });
      expect((await request(open).get("/metrics")).status).toBe(200);
   });
});

describe("REST listener: what is and is not exempt", () => {
   const app = buildRouteApp({}, { bearerTokens: [TOKEN], metricsHandler });

   it("answers HEAD on the probes and the status path without a token", async () => {
      expect((await request(app).head("/health")).status).toBe(200);
      expect((await request(app).head("/api/v0/status")).status).not.toBe(401);
   });

   it("fails closed on every spelling of an exempt path but the exact one", async () => {
      for (const route of [
         "/API/V0/STATUS",
         "/api/v0/status/",
         "/api/v0/%73tatus",
         "/Health",
         "/health/",
         "//health",
      ]) {
         expectUnauthenticated(await request(app).get(route));
      }
   });

   it("holds on a build process too, whose status path stays exempt", async () => {
      const build = buildRouteApp(
         {},
         { role: "build", bearerTokens: [TOKEN], metricsHandler },
      );
      expectUnauthenticated(await request(build).get("/api/v0/environments"));
      expectUnauthenticated(await request(build).get("/metrics"));
      expect((await request(build).get("/api/v0/status")).status).not.toBe(401);
      expect((await request(build).get("/health")).status).toBe(200);
   });

   it("never logs a token, configured or presented", async () => {
      const spies = [
         spyOn(logger, "info"),
         spyOn(logger, "warn"),
         spyOn(logger, "error"),
      ];
      try {
         const logged = buildRouteApp({}, { bearerTokens: [TOKEN] });
         await request(logged)
            .get("/api/v0/environments")
            .set("Authorization", bearer(WRONG));
         await request(logged)
            .get("/api/v0/environments")
            .set("Authorization", bearer(TOKEN));
         const text = JSON.stringify(spies.map((spy) => spy.mock.calls));
         expect(text).not.toContain(TOKEN);
         expect(text).not.toContain(WRONG);
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
   });
});

describe("MCP listener: CORS and logging", () => {
   it("lets an allowed origin read the 401, and logs the refusal without the header", async () => {
      await withSettings(
         { env: { MCP_CORS_ORIGINS: "https://app.example.com" } },
         async () => {
            const warn = spyOn(logger, "warn");
            try {
               const app = createMcpApp(mcpServicesFor({}), [TOKEN]);
               const res = await request(app)
                  .post("/mcp")
                  .set("Origin", "https://app.example.com")
                  .set("Authorization", bearer(WRONG))
                  .send({});
               expectUnauthenticated(res);
               expect(res.headers["access-control-allow-origin"]).toBe(
                  "https://app.example.com",
               );
               const text = JSON.stringify(warn.mock.calls);
               expect(text).toContain("no valid token");
               expect(text).not.toContain(WRONG);
            } finally {
               warn.mockRestore();
            }
         },
      );
   });
});

describe("MCP listener: preflights", () => {
   it("answers a preflight at both endpoints without a token, and lets an allowed origin in", async () => {
      await withSettings(
         { env: { MCP_CORS_ORIGINS: "https://app.example.com" } },
         async () => {
            const app = createMcpApp(mcpServicesFor({}), [TOKEN]);
            for (const route of ["/mcp", "/mcp/environments/e/packages/p"]) {
               const res = await request(app)
                  .options(route)
                  .set("Origin", "https://app.example.com")
                  .set("Access-Control-Request-Method", "POST");
               expect(res.status).toBe(204);
               expect(res.headers["access-control-allow-origin"]).toBe(
                  "https://app.example.com",
               );
            }
         },
      );
   });
});

describe("admin listener: no CORS, so no preflight exemption", () => {
   it("refuses a preflight without a token", async () => {
      const app = createAdminApp(null, null, { bearerTokens: [TOKEN] });
      expectUnauthenticated(
         await request(app)
            .options("/api/v0/catalogs")
            .set("Origin", "http://127.0.0.1")
            .set("Access-Control-Request-Method", "GET"),
      );
   });
});

describe("the X-Publisher-Auth header", () => {
   const app = buildRouteApp({}, { bearerTokens: [TOKEN], metricsHandler });

   it("passes with the token in X-Publisher-Auth alone", async () => {
      const res = await request(app)
         .get("/metrics")
         .set("X-Publisher-Auth", TOKEN);
      expect(res.status).toBe(200);
   });

   it("passes with a valid X-Publisher-Auth beside an Authorization that is the end user's own credential", async () => {
      for (const userCredential of [
         "Bearer eyJhbGciOiJIUzI1NiJ9.e30.sig",
         "ApiKey abc123",
         bearer(WRONG),
      ]) {
         const res = await request(app)
            .get("/metrics")
            .set("Authorization", userCredential)
            .set("X-Publisher-Auth", TOKEN);
         expect(res.status).toBe(200);
      }
   });

   it("passes with a valid Authorization beside a wrong X-Publisher-Auth, and with both valid", async () => {
      for (const own of [WRONG, TOKEN]) {
         const res = await request(app)
            .get("/metrics")
            .set("Authorization", bearer(TOKEN))
            .set("X-Publisher-Auth", own);
         expect(res.status).toBe(200);
      }
   });

   it("refuses when neither header carries a valid token, still asking for Bearer", async () => {
      expectUnauthenticated(
         await request(app)
            .get("/metrics")
            .set("Authorization", "ApiKey abc123")
            .set("X-Publisher-Auth", WRONG),
      );
      expectUnauthenticated(
         await request(app)
            .get("/metrics")
            .set("X-Publisher-Auth", `Bearer ${TOKEN}`),
      );
   });

   it("works on the MCP and admin listeners", async () => {
      const mcp = createMcpApp(mcpServicesFor({}), [TOKEN]);
      expect(
         (await request(mcp).get("/mcp").set("X-Publisher-Auth", TOKEN)).status,
      ).toBe(405);
      const admin = createAdminApp(null, null, { bearerTokens: [TOKEN] });
      expect(
         (
            await request(admin)
               .get("/api/v0/catalogs")
               .set("X-Publisher-Auth", TOKEN)
         ).status,
      ).toBe(503);
   });

   it("is masked in logs as a secret header", () => {
      expect(isSecretFieldName("x-publisher-auth")).toBe(true);
      expect(isSecretFieldName("X-Publisher-Auth")).toBe(true);
   });
});

describe("GET /health/readiness?strict=true: who is told the names", () => {
   const STRICT = "/health/readiness?strict=true";
   const problems = [
      { environment: "env-one", package: "failed-pkg", message: "a.malloy" },
      {
         environment: "env-two",
         package: "stale-pkg",
         message: "b.malloy",
         stale: true,
      },
   ];
   const named = {
      status: "DOWN",
      loadErrors: [
         { environment: "env-one", package: "failed-pkg", stale: false },
         { environment: "env-two", package: "stale-pkg", stale: true },
      ],
      details: "GET /api/v0/status names the cause of each under loadErrors.",
   };
   /** Each listener that serves the probe, over a store with these problems. */
   const listeners = (
      bearerTokens: readonly string[],
      loadErrors: typeof problems = problems,
   ): [string, express.Express][] => {
      const environmentStore = {
         getLoadProblems: () => loadErrors,
         getUnrecoverable: () => [],
      };
      return [
         [
            "REST",
            buildRouteApp(
               { environmentStore: environmentStore as never },
               {
                  bearerTokens,
               },
            ),
         ],
         ["MCP", createMcpApp(mcpServicesFor(environmentStore), bearerTokens)],
         [
            "admin",
            createAdminApp(null, null, {
               loadProblems: () => loadErrors as never,
               bearerTokens,
            }),
         ],
      ];
   };
   const expectNamesNothing = (listener: string, res: request.Response) => {
      expect([listener, res.status]).toEqual([listener, 503]);
      expect(res.body).toEqual({
         status: "DOWN",
         redacted: true,
         details: expect.stringContaining("token"),
      });
      expect(res.text).not.toMatch(/env-one|env-two|failed-pkg|stale-pkg/);
   };

   beforeAll(() => markReady());
   afterAll(() => markNotReady());

   it("plain readiness is 200 to everyone, and says nothing of what failed", async () => {
      for (const [listener, app] of listeners([TOKEN])) {
         for (const headers of [
            {},
            { Authorization: bearer(WRONG) },
            { Authorization: bearer(TOKEN) },
         ]) {
            const res = await request(app)
               .get("/health/readiness")
               .set(headers);
            expect([listener, res.status, res.body]).toEqual([
               listener,
               200,
               { status: "UP" },
            ]);
         }
      }
   });

   it("strict without a token is a 503 that names nothing", async () => {
      for (const [listener, app] of listeners([TOKEN])) {
         expectNamesNothing(listener, await request(app).get(STRICT));
      }
   });

   it("strict with a wrong token is the same 503, not a 401", async () => {
      for (const [listener, app] of listeners([TOKEN])) {
         for (const headers of [
            { Authorization: bearer(WRONG) },
            { Authorization: `Basic ${TOKEN}` },
            { "X-Publisher-Auth": WRONG },
         ]) {
            expectNamesNothing(
               listener,
               await request(app).get(STRICT).set(headers),
            );
         }
      }
   });

   it("strict with a valid token, in either header, names each", async () => {
      for (const [listener, app] of listeners([TOKEN, SECOND])) {
         for (const headers of [
            { Authorization: bearer(TOKEN) },
            { "X-Publisher-Auth": SECOND },
            { Authorization: "Bearer user-jwt", "X-Publisher-Auth": TOKEN },
         ]) {
            const res = await request(app).get(STRICT).set(headers);
            expect([listener, res.status, res.body]).toEqual([
               listener,
               503,
               named,
            ]);
         }
      }
   });

   it("strict with no tokens set names each to everyone, as before", async () => {
      for (const [listener, app] of listeners([])) {
         for (const headers of [{}, { Authorization: bearer(WRONG) }]) {
            const res = await request(app).get(STRICT).set(headers);
            expect([listener, res.status, res.body]).toEqual([
               listener,
               503,
               named,
            ]);
         }
      }
   });

   it("strict is a plain 200 without a token when everything loaded", async () => {
      for (const [listener, app] of listeners([TOKEN], [])) {
         const res = await request(app).get(STRICT);
         expect([listener, res.status, res.body]).toEqual([
            listener,
            200,
            { status: "UP" },
         ]);
      }
   });
});

describe("GET /api/v0/status stays exempt", () => {
   it("answers without either header, while the rest of /api/v0 does not", async () => {
      const app = buildRouteApp({}, { bearerTokens: [TOKEN] });
      expect((await request(app).get("/api/v0/status")).status).not.toBe(401);
      expectUnauthenticated(await request(app).get("/api/v0/environments"));
   });
});

describe("auth.metricsOpen", () => {
   it("is off by default: /metrics needs the token", async () => {
      await withSettings(
         { env: { PUBLISHER_AUTH_BEARER_TOKENS: TOKEN } },
         async () => {
            const app = buildRouteApp({}, { metricsHandler });
            expectUnauthenticated(await request(app).get("/metrics"));
         },
      );
   });

   it("on, leaves /metrics open on the REST and admin listeners and nothing else", async () => {
      await withSettings(
         {
            env: {
               PUBLISHER_AUTH_BEARER_TOKENS: TOKEN,
               PUBLISHER_AUTH_METRICS_OPEN: "true",
            },
         },
         async () => {
            const app = buildRouteApp({}, { metricsHandler });
            expect((await request(app).get("/metrics")).status).toBe(200);
            expectUnauthenticated(await request(app).post("/metrics"));
            expectUnauthenticated(
               await request(app).get("/api/v0/environments"),
            );
            const admin = createAdminApp(null, null, {
               metrics: metricsHandler,
            });
            expect((await request(admin).get("/metrics")).status).toBe(200);
            expectUnauthenticated(await request(admin).get("/api/v0/catalogs"));
         },
      );
   });
});
