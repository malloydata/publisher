// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The legacy `/projects` publish and reload routes mirror `/environments`:
 * one request deadline from the request's arrival, which a client's going
 * away also cancels.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import express from "express";
import request from "supertest";
import { registerLegacyRoutes } from "./server-old";
import { BadRequestError } from "../errors";
import {
   loadLabelOf,
   packageLoadSignal,
} from "../service/sessions/package_load_deadline";
import { installSettings } from "../test_helpers/settings_env";

/** The legacy routes' prefix (server-old.ts). */
const LEGACY_API_PREFIX = "/api/v0";

/** A load that waits until its load is cancelled, as a stalled fetch does. */
async function stalled(): Promise<never> {
   const signal = packageLoadSignal();
   if (!signal) throw new Error("not under a load deadline");
   await new Promise((r) => signal.addEventListener("abort", r));
   signal.throwIfAborted();
   throw new Error("unreachable");
}

describe("the legacy /projects package routes", () => {
   let restore: () => void;
   beforeEach(() => {
      ({ restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "300" },
      }));
   });
   afterEach(() => restore());

   function app() {
      const app = express();
      app.use(express.json());
      registerLegacyRoutes(app, {
         packageController: {
            addPackage: stalled,
            getPackage: stalled,
         },
         // Route registration reads these; these specs send them nothing.
         querySlots: {
            middleware: (_req: unknown, _res: unknown, next: () => void) =>
               next(),
            tryAcquire: () => () => undefined,
            guard: <T>(handler: T) => handler,
         },
      } as unknown as Parameters<typeof registerLegacyRoutes>[1]);
      return app;
   }

   it("answers a publish past the deadline with 504 PACKAGE_LOAD_TIMEOUT", async () => {
      const res = await request(app())
         .post(`${LEGACY_API_PREFIX}/projects/p/packages`)
         .send({ name: "pkg", location: "s3://bucket/pkg" });
      expect(res.status).toBe(504);
      expect(res.body.reason).toBe("PACKAGE_LOAD_TIMEOUT");
   });

   it("answers a reload past the deadline with 504 PACKAGE_LOAD_TIMEOUT", async () => {
      const res = await request(app()).get(
         `${LEGACY_API_PREFIX}/projects/p/packages/pkg?reload=true`,
      );
      expect(res.status).toBe(504);
      expect(res.body.reason).toBe("PACKAGE_LOAD_TIMEOUT");
   });

   it("lets the controller answer a name that is not a string with 400, not a 500 from labelling it", async () => {
      const app = express();
      app.use(express.json());
      registerLegacyRoutes(app, {
         packageController: {
            addPackage: async (_env: string, body: { name: unknown }) => {
               if (typeof body.name !== "string") {
                  throw new BadRequestError("Package name must be a string.");
               }
               return undefined;
            },
         },
         querySlots: {
            middleware: (_req: unknown, _res: unknown, next: () => void) =>
               next(),
            tryAcquire: () => () => undefined,
            guard: <T>(handler: T) => handler,
         },
      } as unknown as Parameters<typeof registerLegacyRoutes>[1]);
      const res = await request(app)
         .post(`${LEGACY_API_PREFIX}/projects/p/packages`)
         .send({ name: { toString: 0 }, location: "/tmp/pkg" });
      expect(res.status).toBe(400);
      expect(loadLabelOf({ toString: 0 })).toBe("");
      expect(loadLabelOf("pkg")).toBe("pkg");
   });
});
