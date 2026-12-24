// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import request from "supertest";
import {
   EnvironmentNotFoundError,
   ModelNotFoundError,
   PackageNotFoundError,
} from "../errors";
import { API_PREFIX, buildRouteApp } from "../test_helpers/route_app";

// A missing environment or package is 404 with a `reason` a caller compares as
// a string; a missing model, which shares the status, carries none.

const ENV = `${API_PREFIX}/environments/env`;
const PKG = `${ENV}/packages/pkg`;

const missingEnvironment = () => {
   throw new EnvironmentNotFoundError("Environment env not found");
};
const missingPackage = () => {
   throw new PackageNotFoundError("Package pkg not found");
};

describe("a missing environment or package answers 404 with its reason", () => {
   const app = buildRouteApp({
      connectionController: { listConnections: missingEnvironment },
      packageController: {
         getPackage: missingPackage,
         deletePackage: missingEnvironment,
         listPackages: missingEnvironment,
      },
      modelController: {
         getModel: () => {
            throw new ModelNotFoundError("Model m.malloy not found");
         },
      },
   });

   it.each([
      ["GET", `${ENV}/connections`, "ENVIRONMENT_NOT_FOUND"],
      ["GET", `${ENV}/packages`, "ENVIRONMENT_NOT_FOUND"],
      ["DELETE", PKG, "ENVIRONMENT_NOT_FOUND"],
      ["GET", PKG, "PACKAGE_NOT_FOUND"],
   ])("%s %s is %s", async (method, path, reason) => {
      const res = await request(app)[method.toLowerCase() as "get"](path);
      expect(res.status).toBe(404);
      expect(res.body.reason).toBe(reason);
   });

   it("a write route answers a missing package with PACKAGE_NOT_FOUND", async () => {
      const writes = buildRouteApp({
         packageController: { deletePackage: missingPackage },
      });
      const res = await request(writes).delete(PKG);
      expect(res.status).toBe(404);
      expect(res.body.reason).toBe("PACKAGE_NOT_FOUND");
   });

   it("a missing model keeps its 404 with no reason", async () => {
      const res = await request(app).get(`${PKG}/models/m.malloy`);
      expect(res.status).toBe(404);
      expect(res.body.reason).toBeUndefined();
   });
});
