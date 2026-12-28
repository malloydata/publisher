// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, expect, it } from "bun:test";
import express from "express";
import request from "supertest";
import { markNotReady, markReady } from "../service/server_root/health";
import { markStarting, startEnded } from "../starting";
import { startingGuard } from "./starting_guard";

afterEach(startEnded);

const app = express();
app.use("/environments", startingGuard);
app.get("/environments/*", (_req, res) => res.send("app"));
app.use(startingGuard);
app.get("*", (_req, res) => res.send("answered"));

const statusOf = async (path: string) => (await request(app).get(path)).status;

it("refuses the API and the data apps with a Retry-After, and nothing else", async () => {
   markStarting();
   const refused = await request(app).get("/api/v0/environments/e/packages");
   expect(refused.status).toBe(503);
   expect(refused.headers["retry-after"]).toBe("5");
   expect(refused.body).toMatchObject({
      code: 503,
      reason: "SERVER_STARTING",
      retry: "same_target",
   });
   expect(await statusOf("/environments/e/packages/p/index.html")).toBe(503);
   for (const path of [
      "/api/v0/status",
      "/api/v0/status/",
      "/",
      "/assets/index.js",
      "/api-doc.yaml",
      "/examples/storefront",
   ]) {
      expect([path, await statusOf(path)]).toEqual([path, 200]);
   }
});

it("refuses on while a server told to stop is still starting", async () => {
   markStarting();
   markNotReady();
   expect(await statusOf("/api/v0/environments")).toBe(503);
});

it("lets every request through once the start is done, or has failed", async () => {
   for (const end of [markReady, startEnded]) {
      markStarting();
      end();
      expect(await statusOf("/api/v0/environments")).toBe(200);
      expect(await statusOf("/environments/e/packages/p/")).toBe(200);
   }
});
