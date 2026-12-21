// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A publish or reload route cancels its package load when the client goes
 * away (`apiRoute`'s `cancelOnDisconnect`), logs it as cancelled and answers
 * nothing; a load past its deadline answers 504 `PACKAGE_LOAD_TIMEOUT`.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import express from "express";
import http from "node:http";
import type { AddressInfo } from "node:net";
import request from "supertest";
import * as errorsModule from "../errors";
import { logger } from "../logger";
import {
   enterLoadPhase,
   packageLoadSignal,
   withPackageLoadDeadline,
} from "../service/sessions/package_load_deadline";
import { installSettings } from "../test_helpers/settings_env";
import { apiRoute } from "./json_route";

/** A route that runs a load which waits until it is cancelled. */
function loadingApp(seen: { reason?: unknown; started?: () => void }) {
   const app = express();
   app.post(
      "/packages",
      apiRoute(
         (_req, _res, disconnect) =>
            withPackageLoadDeadline(
               "pkg",
               async () => {
                  enterLoadPhase("fetching the package");
                  const signal = packageLoadSignal()!;
                  const aborted = new Promise<void>((r) =>
                     signal.addEventListener("abort", () => r()),
                  );
                  // Listening for the cancel now: the client may go.
                  seen.started?.();
                  await aborted;
                  seen.reason = signal.reason;
                  enterLoadPhase("compiling");
               },
               {
                  ...(disconnect && { disconnect }),
                  startedAt: performance.now(),
               },
            ),
         { cancelOnDisconnect: true },
      ),
   );
   return app;
}

describe("a package load route", () => {
   let restore: () => void;
   beforeEach(() => {
      ({ restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "300" },
      }));
   });
   afterEach(() => restore());

   it("answers a load past its deadline with 504 PACKAGE_LOAD_TIMEOUT and no Retry-After", async () => {
      const res = await request(loadingApp({})).post("/packages");
      expect(res.status).toBe(504);
      expect(res.body.reason).toBe("PACKAGE_LOAD_TIMEOUT");
      expect(res.body.message).toContain("fetching the package");
      expect(res.headers["retry-after"]).toBeUndefined();
   });

   it("cancels the load when the client disconnects, logs it as cancelled and answers nothing", async () => {
      restore();
      ({ restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "60000" },
      }));
      let started!: () => void;
      const loading = new Promise<void>((r) => (started = r));
      const seen: { reason?: unknown; started?: () => void } = { started };
      const info = spyOn(logger, "info");
      // The cancel is answered nothing: no error is mapped to a response.
      const mapped = spyOn(errorsModule, "internalErrorToHttpError");
      const server = http.createServer(loadingApp(seen));
      await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
      try {
         const { port } = server.address() as AddressInfo;
         const req = http.request({
            host: "127.0.0.1",
            port,
            method: "POST",
            path: "/packages",
         });
         req.on("error", () => undefined);
         req.end();
         // Gone only once the load is under way, however slow the runner.
         await loading;
         req.destroy();
         const started = Date.now();
         while (seen.reason === undefined && Date.now() - started < 5000) {
            await new Promise((r) => setTimeout(r, 20));
         }
         expect((seen.reason as Error)?.message).toBe("client disconnected");
         await new Promise((r) => setTimeout(r, 50));
         expect(
            info.mock.calls.some(
               ([message]) =>
                  (message as unknown) ===
                  "Request cancelled: the client disconnected",
            ),
         ).toBe(true);
         expect(mapped).not.toHaveBeenCalled();
      } finally {
         info.mockRestore();
         mapped.mockRestore();
         await new Promise((r) => server.close(r));
      }
   });
});

describe("a package load route whose client went away", () => {
   it("still answers and logs a failure that is not the cancel", async () => {
      const app = express();
      let failed = false;
      app.post(
         "/packages",
         apiRoute(
            async (_req, res, disconnect) => {
               // The client goes, and then the work fails for its own reason.
               res.emit("close");
               expect(disconnect?.aborted).toBe(true);
               failed = true;
               throw new Error("the commit's metadata write failed");
            },
            { cancelOnDisconnect: true },
         ),
      );
      const info = spyOn(logger, "info");
      try {
         const res = await request(app).post("/packages");
         expect(failed).toBe(true);
         expect(res.status).toBe(500);
         expect(
            info.mock.calls.some(
               ([message]) =>
                  (message as unknown) ===
                  "Request cancelled: the client disconnected",
            ),
         ).toBe(false);
      } finally {
         info.mockRestore();
      }
   });
});
